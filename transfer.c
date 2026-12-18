/* transfer.c - Member C */
#include "transfer.h"
#include "sha256.h"
#include <unistd.h>

#define FETCH_ATTEMPTS_MIN 4
#define STORE_WAIT_MS 60000

/* ------------------------------------------------------------ small helpers */
typedef struct { pthread_mutex_t mu; int next, total; void (*fn)(int, void *); void *ctx; } pool_t;

static void *pool_worker(void *arg) {
    pool_t *p = arg;
    for (;;) {
        pthread_mutex_lock(&p->mu);
        int i = p->next < p->total ? p->next++ : -1;
        pthread_mutex_unlock(&p->mu);
        if (i < 0) return NULL;
        p->fn(i, p->ctx);
    }
}

/* ntasks kaam, nworkers threads mein baant do */
void run_parallel(int nworkers, int ntasks, void (*fn)(int, void *), void *ctx) {
    if (ntasks <= 0) return;
    if (nworkers > ntasks) nworkers = ntasks;
    pool_t p = { PTHREAD_MUTEX_INITIALIZER, 0, ntasks, fn, ctx };
    pthread_t th[16];
    if (nworkers > 16) nworkers = 16;
    for (int i = 0; i < nworkers; i++) pthread_create(&th[i], NULL, pool_worker, &p);
    for (int i = 0; i < nworkers; i++) pthread_join(th[i], NULL);
}

static void mark_suspect(svc_t *s, uint32_t id) {
    pthread_mutex_lock(&s->mu);
    int slot = 0;
    for (int i = 0; i < MAX_PEERS; i++) {
        if (s->susp[i].id == id) { slot = i; break; }
        if (s->susp[i].until < s->susp[slot].until) slot = i;
    }
    s->susp[slot].id = id;
    s->susp[slot].until = now_ms() + 10000;
    pthread_mutex_unlock(&s->mu);
}

static int is_suspect(svc_t *s, uint32_t id) {
    int r = 0;
    pthread_mutex_lock(&s->mu);
    for (int i = 0; i < MAX_PEERS; i++)
        if (s->susp[i].id == id && s->susp[i].until > now_ms()) r = 1;
    pthread_mutex_unlock(&s->mu);
    return r;
}

/* me + all live peers (placement is computed on this list) */
static int all_ids(svc_t *s, uint32_t *ids, peer_info_t *peers, int *npeers) {
    int n = membership_peers(s->mem, peers, MAX_PEERS - 1);
    ids[0] = s->my_id;
    for (int i = 0; i < n; i++) ids[i + 1] = peers[i].id;
    *npeers = n;
    return n + 1;
}

static int stream_for(uint32_t idx) { return STREAM_TRANSFER + (int)(idx % TRANSFER_STREAMS); }

static void announce(svc_t *s, const char *fid, uint32_t idx, int have) {
    peer_info_t peers[MAX_PEERS];
    int n = membership_peers(s->mem, peers, MAX_PEERS);
    uint8_t pl[FID_LEN + 5];
    memcpy(pl, fid, FID_LEN);
    put32(pl + FID_LEN, idx);
    pl[FID_LEN + 4] = (uint8_t)have;
    for (int i = 0; i < n; i++) router_send(s->router, &peers[i].addr, STREAM_CONTROL, MSG_HAVE_CHUNK, pl, sizeof(pl));
}

/* ------------------------------------------------------------ message handlers */
static void on_store_chunk(const struct sockaddr_in *from, const msg_t *m, void *arg) {
    svc_t *s = arg;
    if (m->len < FID_LEN + 4 + HASH_LEN) return;
    char fid[FID_LEN + 1];
    memcpy(fid, m->payload, FID_LEN); fid[FID_LEN] = 0;
    uint32_t idx = get32(m->payload + FID_LEN);
    const uint8_t *hash = m->payload + FID_LEN + 4;
    const uint8_t *data = m->payload + FID_LEN + 4 + HASH_LEN;
    size_t dlen = m->len - (FID_LEN + 4 + HASH_LEN);
    uint8_t h[32];
    sha256_buf(data, dlen, h);
    if (memcmp(h, hash, 32) != 0 || idx >= MAX_CHUNKS) return;       /* corrupted: store mat karo */
    if (store_put(s->store, fid, idx, data, dlen) != 0) return;
    catalog_add_holder(s->cat, fid, idx, s->my_id);
    struct sockaddr_in to = *from;
    if (!membership_addr(s->mem, m->sender, &to)) to = *from;
    uint8_t pl[FID_LEN + 4];
    memcpy(pl, fid, FID_LEN);
    put32(pl + FID_LEN, idx);
    router_send(s->router, &to, STREAM_CONTROL, MSG_STORE_OK, pl, sizeof(pl));
}

static void on_store_ok(const struct sockaddr_in *from, const msg_t *m, void *arg) {
    (void)from;
    svc_t *s = arg;
    if (m->len < FID_LEN + 4) return;
    uint32_t idx = get32(m->payload + FID_LEN);
    pthread_mutex_lock(&s->mu);
    for (int i = 0; i < MAX_PST; i++)
        if (s->pst[i].used && s->pst[i].idx == (int)idx && s->pst[i].holder == m->sender &&
            memcmp(s->pst[i].fid, m->payload, FID_LEN) == 0)
            s->pst[i].ok = 1;
    pthread_cond_broadcast(&s->cv);
    pthread_mutex_unlock(&s->mu);
}

static void on_chunk_request(const struct sockaddr_in *from, const msg_t *m, void *arg) {
    svc_t *s = arg;
    if (m->len < FID_LEN + 4) return;
    char fid[FID_LEN + 1];
    memcpy(fid, m->payload, FID_LEN); fid[FID_LEN] = 0;
    uint32_t idx = get32(m->payload + FID_LEN);
    struct sockaddr_in to = *from;
    if (!membership_addr(s->mem, m->sender, &to)) to = *from;
    if (s->serve_delay_ms > 0) sleep_ms(s->serve_delay_ms);

    size_t len = 0;
    uint8_t *data = store_get(s->store, fid, idx, &len);
    if (!data) {
        uint8_t pl[FID_LEN + 4];
        memcpy(pl, fid, FID_LEN);
        put32(pl + FID_LEN, idx);
        router_send(s->router, &to, stream_for(idx), MSG_CHUNK_ERROR, pl, sizeof(pl));
        return;
    }
    uint8_t *pl = malloc(FID_LEN + 4 + HASH_LEN + len);
    memcpy(pl, fid, FID_LEN);
    put32(pl + FID_LEN, idx);
    sha256_buf(data, len, pl + FID_LEN + 4);
    memcpy(pl + FID_LEN + 4 + HASH_LEN, data, len);
    router_send(s->router, &to, stream_for(idx), MSG_CHUNK_DATA, pl, FID_LEN + 4 + HASH_LEN + len);
    __atomic_fetch_add(&s->chunks_served, 1, __ATOMIC_RELAXED);
    free(pl);
    free(data);
}

static void finish_pending(svc_t *s, const msg_t *m, int state) {
    if (m->len < FID_LEN + 4) return;
    uint32_t idx = get32(m->payload + FID_LEN);
    pthread_mutex_lock(&s->mu);
    for (int i = 0; i < MAX_PEND; i++) {
        pend_t *p = &s->pend[i];
        if (!p->used || p->state != 0 || p->idx != (int)idx || p->holder != m->sender ||
            memcmp(p->fid, m->payload, FID_LEN) != 0)
            continue;
        if (state == 1 && m->len > FID_LEN + 4 + HASH_LEN) {
            size_t dl = m->len - (FID_LEN + 4 + HASH_LEN);
            p->data = malloc(dl);
            if (p->data) { memcpy(p->data, m->payload + FID_LEN + 4 + HASH_LEN, dl); p->len = dl; p->state = 1; }
            else p->state = 2;
        } else {
            p->state = 2;
        }
    }
    pthread_cond_broadcast(&s->cv);
    pthread_mutex_unlock(&s->mu);
}

static void on_chunk_data(const struct sockaddr_in *from, const msg_t *m, void *arg) { (void)from; finish_pending(arg, m, 1); }
static void on_chunk_error(const struct sockaddr_in *from, const msg_t *m, void *arg) { (void)from; finish_pending(arg, m, 2); }

static void on_catalog_request(const struct sockaddr_in *from, const msg_t *m, void *arg) {
    svc_t *s = arg;
    struct sockaddr_in to = *from;
    if (!membership_addr(s->mem, m->sender, &to)) to = *from;
    char fids[MAX_FILES][FID_LEN + 1];
    int n = catalog_list(s->cat, fids, MAX_FILES);
    uint8_t *buf = malloc(4 + 40000);
    if (n == 0) {
        put16(buf, 0); put16(buf + 2, 0);
        router_send(s->router, &to, STREAM_CONTROL, MSG_CATALOG_REPLY, buf, 4);
    }
    for (int i = 0; i < n; i++) {
        int el = catalog_encode(s->cat, fids[i], buf + 4, 40000);
        if (el < 0) continue;
        put16(buf, (uint16_t)n); put16(buf + 2, (uint16_t)i);
        router_send(s->router, &to, STREAM_CONTROL, MSG_CATALOG_REPLY, buf, 4 + el);
    }
    free(buf);
}

static void on_catalog_reply(const struct sockaddr_in *from, const msg_t *m, void *arg) {
    (void)from;
    svc_t *s = arg;
    if (m->len < 4) return;
    int total = get16(m->payload);
    if (total > 0 && m->len > 4) catalog_merge(s->cat, m->payload + 4, m->len - 4);
    pthread_mutex_lock(&s->mu);
    if (m->sender == s->cat_from) {
        s->cat_total = total;
        s->cat_got++;
        if (s->cat_got >= total) s->cat_done = 1;
    }
    pthread_cond_broadcast(&s->cv);
    pthread_mutex_unlock(&s->mu);
}

static void on_have_chunk(const struct sockaddr_in *from, const msg_t *m, void *arg) {
    (void)from;
    svc_t *s = arg;
    if (m->len < FID_LEN + 5) return;
    char fid[FID_LEN + 1];
    memcpy(fid, m->payload, FID_LEN); fid[FID_LEN] = 0;
    uint32_t idx = get32(m->payload + FID_LEN);
    if (m->payload[FID_LEN + 4]) catalog_add_holder(s->cat, fid, idx, m->sender);
    else catalog_remove_holder(s->cat, fid, idx, m->sender);
}

/* ------------------------------------------------------------ Module 7: peer gone */
static void *rerepl_thread(void *arg) {
    svc_t *s = arg;
    sleep_ms(1000);                         /* thoda ruko, shayad aur peers bhi gaye hon */
    pthread_mutex_lock(&s->mu);
    s->rerepl_pending = 0;
    pthread_mutex_unlock(&s->mu);
    svc_rereplicate(s);
    return NULL;
}

static void on_peer_gone(uint32_t id, int reason, void *arg) {
    (void)reason;
    svc_t *s = arg;
    mark_suspect(s, id);
    pthread_mutex_lock(&s->mu);
    for (int i = 0; i < MAX_PEND; i++)                  /* intezar karne wale ko jaga do */
        if (s->pend[i].used && s->pend[i].state == 0 && s->pend[i].holder == id) s->pend[i].state = 2;
    pthread_cond_broadcast(&s->cv);
    int start = !s->rerepl_pending;
    s->rerepl_pending = 1;
    pthread_mutex_unlock(&s->mu);
    catalog_remove_peer(s->cat, id);
    if (start) {
        pthread_t th;
        if (pthread_create(&th, NULL, rerepl_thread, s) == 0) pthread_detach(th);
    }
}

void svc_init(svc_t *s, router_t *r, membership_t *m, store_t *st, catalog_t *c, uint32_t my_id) {
    memset(s, 0, sizeof(*s));
    s->my_id = my_id; s->router = r; s->mem = m; s->store = st; s->cat = c;
    s->chunk_timeout_ms = 2500;
    s->pst = calloc(MAX_PST, sizeof(pst_t));
    pthread_mutex_init(&s->mu, NULL);
    cond_init_mono(&s->cv);
    router_register(r, MSG_STORE_CHUNK, on_store_chunk, s);
    router_register(r, MSG_STORE_OK, on_store_ok, s);
    router_register(r, MSG_CHUNK_REQUEST, on_chunk_request, s);
    router_register(r, MSG_CHUNK_DATA, on_chunk_data, s);
    router_register(r, MSG_CHUNK_ERROR, on_chunk_error, s);
    router_register(r, MSG_CATALOG_REQUEST, on_catalog_request, s);
    router_register(r, MSG_CATALOG_REPLY, on_catalog_reply, s);
    router_register(r, MSG_HAVE_CHUNK, on_have_chunk, s);
    membership_on_leave(m, on_peer_gone, s);
}

/* ------------------------------------------------------------ share (Module 4) */
int svc_share_file(svc_t *s, const char *path, int replication, share_info_t *info) {
    manifest_t *man = malloc(sizeof(manifest_t));
    if (!man) return -1;
    int rc = build_manifest(path, man);
    if (rc != 0) { free(man); return rc; }

    uint32_t ids[MAX_PEERS];
    peer_info_t peers[MAX_PEERS];
    int npeers, nids = all_ids(s, ids, peers, &npeers);
    uint8_t *chunk = malloc(CHUNK_SIZE);
    uint8_t *pl = malloc(FID_LEN + 4 + HASH_LEN + CHUNK_SIZE);

    int (*wait_idx)[2] = malloc(sizeof(int[2]) * MAX_CHUNKS * MAX_HOLDERS);   /* {pst slot, holder-index} */
    uint32_t *wait_holder = malloc(sizeof(uint32_t) * MAX_CHUNKS * MAX_HOLDERS);
    int nwait = 0;
    uint8_t confirmed[MAX_CHUNKS] = {0};

    for (uint32_t idx = 0; idx < man->num_chunks; idx++) {
        long got = read_chunk_from_file(path, idx, man->chunk_size, chunk);
        if (got <= 0) continue;
        uint32_t holders[MAX_PEERS];
        int nh = assign_replicas(man->fid, idx, ids, nids, replication, holders);
        for (int h = 0; h < nh; h++) {
            if (holders[h] == s->my_id) {                       /* meri apni zimmedari */
                if (store_put(s->store, man->fid, idx, chunk, got) == 0) confirmed[idx]++;
                catalog_add_holder(s->cat, man->fid, idx, s->my_id);
                continue;
            }
            struct sockaddr_in addr;
            if (!membership_addr(s->mem, holders[h], &addr)) continue;
            pthread_mutex_lock(&s->mu);
            int slot = -1;
            for (int k = 0; k < MAX_PST; k++) if (!s->pst[k].used) { slot = k; break; }
            if (slot >= 0) {
                s->pst[slot].used = 1; s->pst[slot].ok = 0; s->pst[slot].idx = (int)idx;
                s->pst[slot].holder = holders[h];
                memcpy(s->pst[slot].fid, man->fid, FID_LEN + 1);
            }
            pthread_mutex_unlock(&s->mu);
            if (slot < 0) continue;
            memcpy(pl, man->fid, FID_LEN);
            put32(pl + FID_LEN, idx);
            memcpy(pl + FID_LEN + 4, man->chunk_hash[idx], HASH_LEN);
            memcpy(pl + FID_LEN + 4 + HASH_LEN, chunk, got);
            router_send(s->router, &addr, stream_for(idx), MSG_STORE_CHUNK, pl, FID_LEN + 4 + HASH_LEN + got);
            wait_idx[nwait][0] = slot;
            wait_idx[nwait][1] = (int)idx;
            wait_holder[nwait] = holders[h];
            nwait++;
        }
    }

    /* sends async hain: har holder ke STORE_OK ka intezar (ya jab tak wo peer zinda hai) */
    int unconfirmed = 0;
    int64_t deadline = now_ms() + STORE_WAIT_MS;
    for (int w = 0; w < nwait; w++) {
        int slot = wait_idx[w][0];
        struct sockaddr_in tmp;
        pthread_mutex_lock(&s->mu);
        while (!s->pst[slot].ok && now_ms() < deadline) {
            pthread_mutex_unlock(&s->mu);
            int alive = membership_addr(s->mem, wait_holder[w], &tmp);
            pthread_mutex_lock(&s->mu);
            if (!alive) break;
            if (!s->pst[slot].ok) cond_wait_ms(&s->cv, &s->mu, 200);
        }
        if (s->pst[slot].ok) {
            confirmed[wait_idx[w][1]]++;
            catalog_add_holder(s->cat, man->fid, (uint32_t)wait_idx[w][1], wait_holder[w]);
        } else {
            unconfirmed++;
        }
        s->pst[slot].used = 0;
        pthread_mutex_unlock(&s->mu);
    }

    /* agar kisi chunk ko kisi ne confirm nahi kiya to hum khud rakh lete hain, warna lost ho jayega */
    for (uint32_t idx = 0; idx < man->num_chunks; idx++) {
        if (confirmed[idx]) continue;
        long got = read_chunk_from_file(path, idx, man->chunk_size, chunk);
        if (got > 0 && store_put(s->store, man->fid, idx, chunk, got) == 0)
            catalog_add_holder(s->cat, man->fid, idx, s->my_id);
    }
    catalog_register(s->cat, man);

    /* poore group ko catalog bata do */
    uint8_t *buf = malloc(4 + 40000);
    int el = catalog_encode(s->cat, man->fid, buf + 4, 40000);
    if (el > 0) {
        put16(buf, 1); put16(buf + 2, 0);
        for (int i = 0; i < npeers; i++)
            router_send(s->router, &peers[i].addr, STREAM_CONTROL, MSG_CATALOG_REPLY, buf, 4 + el);
    }
    free(buf);

    if (info) {
        memcpy(info->fid, man->fid, FID_LEN + 1);
        info->num_chunks = man->num_chunks;
        info->unconfirmed = unconfirmed;
    }
    free(wait_idx); free(wait_holder); free(chunk); free(pl); free(man);
    return 0;
}

/* ------------------------------------------------------------ fetch one chunk (Module 6 + 7) */
/* persist=1: chunk disk pe rakho aur catalog me apna naam likho (join / re-replication).
   persist=0: download ke liye, taake koi peer poori file ki copy na ban jaye. */
static uint8_t *fetch_chunk(svc_t *s, const char *fid, uint32_t idx, int persist, uint32_t *src, size_t *outlen) {
    manifest_t *man = malloc(sizeof(manifest_t));
    if (!man) return NULL;
    if (!catalog_manifest(s->cat, fid, man) || idx >= man->num_chunks) { free(man); return NULL; }
    uint8_t expect[32];
    memcpy(expect, man->chunk_hash[idx], 32);
    free(man);

    size_t llen = 0;
    uint8_t *loc = store_get(s->store, fid, idx, &llen), h[32];
    if (loc) {
        sha256_buf(loc, llen, h);
        if (memcmp(h, expect, 32) == 0) { if (src) *src = s->my_id; *outlen = llen; return loc; }
        free(loc);
    }

    /* candidates: pehle jo catalog ke hisab se holder hain, phir baqi zinda peers; suspect sabse last */
    peer_info_t peers[MAX_PEERS];
    int np = membership_peers(s->mem, peers, MAX_PEERS);
    uint32_t hold[MAX_HOLDERS];
    int nh = catalog_holders(s->cat, fid, idx, hold, MAX_HOLDERS);
    struct { uint32_t id; struct sockaddr_in addr; } cand[MAX_PEERS];
    int nc = 0;

    /* Order of trying: 1) holders that are fine, 2) other peers that are fine,
       3) holders that timed out recently, 4) other peers that timed out recently.
       Simple rule: a peer that did not answer last time goes to the back of the list. */
    for (int pass = 0; pass < 4; pass++) {
        int want_holder = (pass == 0 || pass == 2);
        int want_suspect = (pass >= 2);
        for (int i = 0; i < np; i++) {
            int is_holder = 0;
            for (int k = 0; k < nh; k++) {
                if (hold[k] == peers[i].id) is_holder = 1;
            }
            int suspect = is_suspect(s, peers[i].id);
            if (is_holder == want_holder && suspect == want_suspect) {
                cand[nc].id = peers[i].id;
                cand[nc].addr = peers[i].addr;
                nc++;
            }
        }
    }
    if (nc == 0) return NULL;

    int attempts = nc + 1 > FETCH_ATTEMPTS_MIN ? nc + 1 : FETCH_ATTEMPTS_MIN;
    for (int a = 0; a < attempts; a++) {
        int ci = a % nc;
        if (a > 0) __atomic_fetch_add(&s->failovers, 1, __ATOMIC_RELAXED);
        pthread_mutex_lock(&s->mu);
        int slot = -1;
        for (int k = 0; k < MAX_PEND; k++) if (!s->pend[k].used) { slot = k; break; }
        if (slot < 0) { pthread_mutex_unlock(&s->mu); sleep_ms(50); continue; }
        pend_t *p = &s->pend[slot];
        memset(p, 0, sizeof(*p));
        p->used = 1; p->idx = (int)idx; p->holder = cand[ci].id;
        memcpy(p->fid, fid, FID_LEN + 1);
        pthread_mutex_unlock(&s->mu);

        uint8_t pl[FID_LEN + 4];
        memcpy(pl, fid, FID_LEN);
        put32(pl + FID_LEN, idx);
        router_send(s->router, &cand[ci].addr, stream_for(idx), MSG_CHUNK_REQUEST, pl, sizeof(pl));

        int64_t end = now_ms() + s->chunk_timeout_ms;
        pthread_mutex_lock(&s->mu);
        while (p->state == 0 && now_ms() < end) cond_wait_ms(&s->cv, &s->mu, 100);
        int st = p->state;
        uint8_t *data = p->data;
        size_t dlen = p->len;
        p->used = 0;
        pthread_mutex_unlock(&s->mu);

        if (st == 1 && data) {
            sha256_buf(data, dlen, h);
            if (memcmp(h, expect, 32) == 0) {
                if (persist) {
                    store_put(s->store, fid, idx, data, dlen);
                    catalog_add_holder(s->cat, fid, idx, s->my_id);
                }
                catalog_add_holder(s->cat, fid, idx, cand[ci].id);
                if (src) *src = cand[ci].id;
                *outlen = dlen;
                return data;
            }
            free(data);                                    /* hash galat: dosri replica try karo */
        } else {
            if (data) free(data);
            if (st == 0) mark_suspect(s, cand[ci].id);     /* timeout */
        }
    }
    return NULL;
}

/* ------------------------------------------------------------ download (Module 6) */
typedef struct {
    svc_t *s;
    manifest_t *man;
    uint8_t *bufs[MAX_CHUNKS];
    long lens[MAX_CHUNKS];
    uint32_t srcs[MAX_CHUNKS];
    int done;
    pthread_mutex_t mu;
    progress_cb cb;
    void *cb_arg;
} dl_t;

static void dl_task(int i, void *ctx) {
    dl_t *d = ctx;
    size_t len = 0;
    uint32_t src = 0;
    uint8_t *data = fetch_chunk(d->s, d->man->fid, (uint32_t)i, 0, &src, &len);
    pthread_mutex_lock(&d->mu);
    if (data) {
        d->bufs[i] = data;
        d->lens[i] = (long)len;
        d->srcs[i] = src;
        d->done++;
    }
    int done = d->done;
    pthread_mutex_unlock(&d->mu);
    if (data && d->cb) d->cb(i, src, done, (int)d->man->num_chunks, d->cb_arg);
}

int svc_download(svc_t *s, const char *fid, const char *out_path, progress_cb cb, void *arg,
                 char *msg, size_t msgsz) {
    dl_t *d = calloc(1, sizeof(dl_t));
    d->man = malloc(sizeof(manifest_t));
    if (!catalog_manifest(s->cat, fid, d->man)) {
        snprintf(msg, msgsz, "unknown file %s", fid);
        free(d->man); free(d);
        return -1;
    }
    d->s = s; d->cb = cb; d->cb_arg = arg;
    pthread_mutex_init(&d->mu, NULL);
    run_parallel(4, (int)d->man->num_chunks, dl_task, d);        /* 4 chunks ek saath */
    int rc;
    if (d->done != (int)d->man->num_chunks) {
        snprintf(msg, msgsz, "only %d/%u chunks could be fetched", d->done, d->man->num_chunks);
        rc = -1;
    } else {
        rc = reassemble_file(d->bufs, d->lens, d->man, out_path, msg, msgsz);
    }
    for (uint32_t i = 0; i < d->man->num_chunks; i++) free(d->bufs[i]);
    free(d->man); free(d);
    return rc;
}

/* ------------------------------------------------------------ join sync (Module 5, C side) */
typedef struct { svc_t *s; char (*fid)[FID_LEN + 1]; uint32_t *idx; int *ok; int fetched; pthread_mutex_t mu; } js_t;

static void js_task(int i, void *ctx) {
    js_t *j = ctx;
    size_t len;
    uint8_t *d = fetch_chunk(j->s, j->fid[i], j->idx[i], 1, NULL, &len);
    if (d) {
        free(d);
        j->ok[i] = 1;
        announce(j->s, j->fid[i], j->idx[i], 1);
        pthread_mutex_lock(&j->mu);
        j->fetched++;
        pthread_mutex_unlock(&j->mu);
    }
}

static int my_missing(svc_t *s, char (*fid)[FID_LEN + 1], uint32_t *idx, int max) {
    uint32_t ids[MAX_PEERS];
    peer_info_t peers[MAX_PEERS];
    int np, nids = all_ids(s, ids, peers, &np), n = 0;
    char fids[MAX_FILES][FID_LEN + 1];
    int nf = catalog_list(s->cat, fids, MAX_FILES);
    for (int f = 0; f < nf; f++) {
        manifest_t *man = malloc(sizeof(manifest_t));
        if (!catalog_manifest(s->cat, fids[f], man)) { free(man); continue; }
        for (uint32_t i = 0; i < man->num_chunks && n < max; i++) {
            uint32_t hold[MAX_PEERS];
            int nh = assign_replicas(fids[f], i, ids, nids, REPLICATION, hold);
            for (int k = 0; k < nh; k++)
                if (hold[k] == s->my_id && !store_has(s->store, fids[f], i)) {
                    memcpy(fid[n], fids[f], FID_LEN + 1);
                    idx[n++] = i;
                }
        }
        free(man);
    }
    return n;
}

int svc_join_sync(svc_t *s, int wait_for_peer_ms, int *fetched, int *failed) {
    *fetched = 0; *failed = 0;
    if (!membership_wait_for_peers(s->mem, 1, wait_for_peer_ms)) return 0;     /* pehla peer hun */

    /* discovery dheere dheere hoti hai: list stable hone tak ruko, warna zyada chunks mil jayenge */
    peer_info_t peers[MAX_PEERS];
    int last = membership_peers(s->mem, peers, MAX_PEERS);
    int64_t since = now_ms(), deadline = since + 8000;
    while (now_ms() < deadline && now_ms() - since < 2500) {
        sleep_ms(50);
        int cur = membership_peers(s->mem, peers, MAX_PEERS);
        if (cur != last) { last = cur; since = now_ms(); }
    }

    int got_catalog = 0;
    for (int attempt = 0; attempt < 5 && !got_catalog; attempt++) {
        int n = membership_peers(s->mem, peers, MAX_PEERS);
        if (n == 0) { sleep_ms(500); continue; }
        peer_info_t *p = &peers[attempt % n];
        pthread_mutex_lock(&s->mu);
        s->cat_from = p->id; s->cat_total = 0; s->cat_got = 0; s->cat_done = 0;
        pthread_mutex_unlock(&s->mu);
        router_send(s->router, &p->addr, STREAM_CONTROL, MSG_CATALOG_REQUEST, NULL, 0);
        int64_t end = now_ms() + 3000;
        pthread_mutex_lock(&s->mu);
        while (!s->cat_done && now_ms() < end) cond_wait_ms(&s->cv, &s->mu, 100);
        got_catalog = s->cat_done;
        pthread_mutex_unlock(&s->mu);
    }
    if (!got_catalog) { *failed = -1; return -1; }

    js_t j;
    j.s = s;
    j.fid = malloc((size_t)MAX_CHUNKS * MAX_FILES * (FID_LEN + 1));
    j.idx = malloc(sizeof(uint32_t) * MAX_CHUNKS * MAX_FILES);
    j.ok = calloc(MAX_CHUNKS * MAX_FILES, sizeof(int));
    j.fetched = 0;
    pthread_mutex_init(&j.mu, NULL);
    int todo = my_missing(s, j.fid, j.idx, MAX_CHUNKS * MAX_FILES);
    for (int round = 0; round < 2 && todo > 0; round++) {
        memset(j.ok, 0, sizeof(int) * (size_t)todo);
        run_parallel(4, todo, js_task, &j);
        todo = my_missing(s, j.fid, j.idx, MAX_CHUNKS * MAX_FILES);   /* jo reh gaye wo dobara */
        if (todo > 0 && round == 0) sleep_ms(500);
    }
    *fetched = j.fetched;
    *failed = todo;
    free(j.fid); free(j.idx); free(j.ok);
    return 0;
}

/* ------------------------------------------------------------ re-replication (Module 7) */
int svc_rereplicate(svc_t *s) {
    uint32_t ids[MAX_PEERS];
    peer_info_t peers[MAX_PEERS];
    int np, nids = all_ids(s, ids, peers, &np), copied = 0;
    char fids[MAX_FILES][FID_LEN + 1];
    int nf = catalog_list(s->cat, fids, MAX_FILES);
    for (int f = 0; f < nf; f++) {
        manifest_t *man = malloc(sizeof(manifest_t));
        if (!catalog_manifest(s->cat, fids[f], man)) { free(man); continue; }
        for (uint32_t i = 0; i < man->num_chunks; i++) {
            uint32_t hold[MAX_PEERS];
            int nh = assign_replicas(fids[f], i, ids, nids, REPLICATION, hold), mine = 0;
            for (int k = 0; k < nh; k++) if (hold[k] == s->my_id) mine = 1;
            if (!mine || store_has(s->store, fids[f], i)) continue;
            uint32_t cur[MAX_HOLDERS];
            if (catalog_holders(s->cat, fids[f], i, cur, MAX_HOLDERS) == 0) continue;   /* koi copy source nahi */
            size_t len;
            uint8_t *d = fetch_chunk(s, fids[f], i, 1, NULL, &len);
            if (d) {
                free(d);
                copied++;
                __atomic_fetch_add(&s->rereplicated, 1, __ATOMIC_RELAXED);
                announce(s, fids[f], i, 1);
            }
        }
        free(man);
    }
    return copied;
}

int svc_check(svc_t *s, const char *fid, int *full_copy) {
    manifest_t *man = malloc(sizeof(manifest_t));
    int minrep = 0;
    *full_copy = 0;
    if (!catalog_manifest(s->cat, fid, man)) { free(man); return 0; }
    peer_info_t peers[MAX_PEERS];
    int np = membership_peers(s->mem, peers, MAX_PEERS);
    uint32_t alive[MAX_PEERS + 1];
    alive[0] = s->my_id;
    for (int i = 0; i < np; i++) alive[i + 1] = peers[i].id;
    int count[MAX_PEERS + 1] = {0};
    minrep = 1 << 30;
    for (uint32_t i = 0; i < man->num_chunks; i++) {
        uint32_t hold[MAX_HOLDERS];
        int nh = catalog_holders(s->cat, fid, i, hold, MAX_HOLDERS), live = 0;
        for (int k = 0; k < nh; k++)
            for (int a = 0; a <= np; a++) if (alive[a] == hold[k]) { live++; count[a]++; }
        if (live < minrep) minrep = live;
    }
    for (int a = 0; a <= np; a++) if (count[a] == (int)man->num_chunks && man->num_chunks > 1) (*full_copy)++;
    free(man);
    return minrep == (1 << 30) ? 0 : minrep;
}
