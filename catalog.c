/* catalog.c */
#include "catalog.h"

void catalog_init(catalog_t *c) {
    memset(c, 0, sizeof(*c));
    pthread_mutex_init(&c->mu, NULL);
}

static cfile_t *find_locked(catalog_t *c, const char *fid, int create) {
    for (int i = 0; i < MAX_FILES; i++)
        if (c->files[i] && strncmp(c->files[i]->man.fid, fid, FID_LEN) == 0) return c->files[i];
    if (!create) return NULL;
    for (int i = 0; i < MAX_FILES; i++)
        if (!c->files[i]) {
            c->files[i] = calloc(1, sizeof(cfile_t));
            if (!c->files[i]) return NULL;
            c->files[i]->used = 1;
            memcpy(c->files[i]->man.fid, fid, FID_LEN);
            c->files[i]->man.fid[FID_LEN] = 0;
            return c->files[i];
        }
    return NULL;
}

void catalog_register(catalog_t *c, const manifest_t *m) {
    pthread_mutex_lock(&c->mu);
    cfile_t *f = find_locked(c, m->fid, 1);
    if (f && f->man.num_chunks == 0) f->man = *m;          /* stub bhar do */
    pthread_mutex_unlock(&c->mu);
}

static void add_locked(cfile_t *f, uint32_t idx, uint32_t peer) {
    if (idx >= MAX_CHUNKS) return;
    for (int i = 0; i < f->nh[idx]; i++) if (f->holders[idx][i] == peer) return;
    if (f->nh[idx] < MAX_HOLDERS) f->holders[idx][f->nh[idx]++] = peer;
}

static void remove_locked(cfile_t *f, uint32_t idx, uint32_t peer) {
    for (int i = 0; i < f->nh[idx]; i++)
        if (f->holders[idx][i] == peer) {
            f->holders[idx][i] = f->holders[idx][--f->nh[idx]];
            return;
        }
}

void catalog_add_holder(catalog_t *c, const char *fid, uint32_t idx, uint32_t peer) {
    pthread_mutex_lock(&c->mu);
    cfile_t *f = find_locked(c, fid, 1);
    if (f) add_locked(f, idx, peer);
    pthread_mutex_unlock(&c->mu);
}

void catalog_remove_holder(catalog_t *c, const char *fid, uint32_t idx, uint32_t peer) {
    pthread_mutex_lock(&c->mu);
    cfile_t *f = find_locked(c, fid, 0);
    if (f && idx < MAX_CHUNKS) remove_locked(f, idx, peer);
    pthread_mutex_unlock(&c->mu);
}

void catalog_remove_peer(catalog_t *c, uint32_t peer) {
    pthread_mutex_lock(&c->mu);
    for (int i = 0; i < MAX_FILES; i++)
        if (c->files[i])
            for (uint32_t k = 0; k < MAX_CHUNKS; k++) remove_locked(c->files[i], k, peer);
    pthread_mutex_unlock(&c->mu);
}

int catalog_holders(catalog_t *c, const char *fid, uint32_t idx, uint32_t *out, int max) {
    int n = 0;
    pthread_mutex_lock(&c->mu);
    cfile_t *f = find_locked(c, fid, 0);
    if (f && idx < MAX_CHUNKS)
        for (int i = 0; i < f->nh[idx] && n < max; i++) out[n++] = f->holders[idx][i];
    pthread_mutex_unlock(&c->mu);
    return n;
}

int catalog_manifest(catalog_t *c, const char *fid, manifest_t *out) {
    int ok = 0;
    pthread_mutex_lock(&c->mu);
    cfile_t *f = find_locked(c, fid, 0);
    if (f && f->man.num_chunks > 0) { *out = f->man; ok = 1; }
    pthread_mutex_unlock(&c->mu);
    return ok;
}

int catalog_list(catalog_t *c, char fids[][FID_LEN + 1], int max) {
    int n = 0;
    pthread_mutex_lock(&c->mu);
    for (int i = 0; i < MAX_FILES && n < max; i++)
        if (c->files[i] && c->files[i]->man.num_chunks > 0) {
            memcpy(fids[n], c->files[i]->man.fid, FID_LEN + 1);
            n++;
        }
    pthread_mutex_unlock(&c->mu);
    return n;
}

int catalog_find_prefix(catalog_t *c, const char *prefix, char *fid_out) {
    int found = 0;
    pthread_mutex_lock(&c->mu);
    for (int i = 0; i < MAX_FILES && !found; i++)
        if (c->files[i] && c->files[i]->man.num_chunks > 0 &&
            strncmp(c->files[i]->man.fid, prefix, strlen(prefix)) == 0) {
            memcpy(fid_out, c->files[i]->man.fid, FID_LEN + 1);
            found = 1;
        }
    pthread_mutex_unlock(&c->mu);
    return found;
}

/* wire format of one entry:
   fid(16) | namelen(1) name | size(8) | chunk_size(4) | num_chunks(4) | file_hash(32)
   | chunk_hash(32) x n | for each chunk: nholders(1) + nholders x id(4) */
int catalog_encode(catalog_t *c, const char *fid, uint8_t *buf, size_t cap) {
    int len = -1;
    pthread_mutex_lock(&c->mu);
    cfile_t *f = find_locked(c, fid, 0);
    if (f && f->man.num_chunks > 0) {
        manifest_t *m = &f->man;
        size_t nl = strlen(m->filename);
        size_t need = 16 + 1 + nl + 8 + 4 + 4 + 32 + (size_t)m->num_chunks * 32;
        for (uint32_t i = 0; i < m->num_chunks; i++) need += 1 + 4 * (size_t)f->nh[i];
        if (need <= cap) {
            uint8_t *p = buf;
            memcpy(p, m->fid, 16); p += 16;
            *p++ = (uint8_t)nl; memcpy(p, m->filename, nl); p += nl;
            put64(p, m->size); p += 8;
            put32(p, m->chunk_size); p += 4;
            put32(p, m->num_chunks); p += 4;
            memcpy(p, m->file_hash, 32); p += 32;
            for (uint32_t i = 0; i < m->num_chunks; i++) { memcpy(p, m->chunk_hash[i], 32); p += 32; }
            for (uint32_t i = 0; i < m->num_chunks; i++) {
                *p++ = f->nh[i];
                for (int k = 0; k < f->nh[i]; k++) { put32(p, f->holders[i][k]); p += 4; }
            }
            len = (int)(p - buf);
        }
    }
    pthread_mutex_unlock(&c->mu);
    return len;
}

int catalog_merge(catalog_t *c, const uint8_t *buf, size_t len) {
    if (len < 16 + 1) return -1;
    manifest_t *m = calloc(1, sizeof(manifest_t));
    if (!m) return -1;
    const uint8_t *p = buf, *end = buf + len;
    memcpy(m->fid, p, 16); m->fid[16] = 0; p += 16;
    size_t nl = *p++;
    if (nl > 127 || p + nl + 8 + 4 + 4 + 32 > end) { free(m); return -1; }
    memcpy(m->filename, p, nl); p += nl;
    m->size = get64(p); p += 8;
    m->chunk_size = get32(p); p += 4;
    m->num_chunks = get32(p); p += 4;
    memcpy(m->file_hash, p, 32); p += 32;
    if (m->num_chunks == 0 || m->num_chunks > MAX_CHUNKS || p + (size_t)m->num_chunks * 32 > end) { free(m); return -1; }
    for (uint32_t i = 0; i < m->num_chunks; i++) { memcpy(m->chunk_hash[i], p, 32); p += 32; }
    catalog_register(c, m);
    for (uint32_t i = 0; i < m->num_chunks; i++) {
        if (p >= end) break;
        int nh = *p++;
        for (int k = 0; k < nh && p + 4 <= end; k++) { catalog_add_holder(c, m->fid, i, get32(p)); p += 4; }
    }
    free(m);
    return 0;
}
