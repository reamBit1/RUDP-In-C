/* rudp.c - Reliable UDP, Member A's protocol, packaged as a library for the whole project.
 *
 * WHAT IS A's (kept exactly): the 25-byte header, CRC-32, Selective Repeat with a 64-packet window,
 *   cumulative ACK + echoed sequence number (selective ACK), adaptive RTO (RFC 6298, Karn's rule),
 *   per-packet exponential backoff, fast retransmit after 3 skips, flow control by the advertised window,
 *   independent sequence space per (peer, stream), and the loss / duplication / reordering simulator.
 *   Parts that are A's code are marked  [A].
 *
 * WHAT WAS ADDED so that A's single-threaded program can serve a multi-threaded peer:
 *   1. ONE I/O thread owns the socket and ALL channel state (so A's logic needs no locks, as in the original).
 *   2. A's blocking rudp_send() loop became a non-blocking state machine (chan_pump). Application threads
 *      only queue messages (rudp_send_async) or queue-and-wait (rudp_send), so one dead peer can never
 *      stall traffic to the others.
 *   3. Channels are allocated on demand (A's fixed table of 32 channels with exit(1) would crash a
 *      group of 10+ peers) and freed by rudp_forget().
 *   4. Complete messages are handed to the application by 8 delivery workers. A message of stream S always
 *      goes to worker S % 8, so messages of one stream are delivered IN ORDER and slow handlers on one
 *      stream cannot delay the others.
 *   5. The library API (rudp.h) replaced A's main(); the old command-line demo lives on in rudp_demo.c.
 */
#define _GNU_SOURCE
#include "rudp.h"
#include "common.h"
#include <arpa/inet.h>
#include <errno.h>
#include <fcntl.h>
#include <sys/select.h>
#include <sys/socket.h>
#include <unistd.h>

#define HDR          25                 /* [A] */
#define MSS          1000               /* [A] payload bytes per packet */
#define WINDOW       64                 /* [A] packets in flight / receive buffer */
#define MAX_RETX     12                 /* [A] give up on a packet after this many resends */
#define RTO_INIT     0.2                /* [A] seconds */
#define RTO_MIN      0.05
#define RTO_MAX      2.0
#define SEND_TIMEOUT 30.0               /* a single message must be fully ACKed within this time */
#define MAX_MSG      (4 * 1024 * 1024)  /* sanity limit for the length prefix of a message */
#define MAX_CMDS     20000              /* queued, not yet started sends (all peers together) */
#define MAX_CHAN_Q   2000               /* queued messages for one (peer, stream) */
#define NWORKERS     8

enum { T_DATA = 0x00, T_ACK = 0x20 };   /* [A] */
enum { F_ACK = 0x01, F_RETX = 0x08 };   /* [A] */

/* ------------------------------------------------------------------ CRC-32 [A] (table driven for speed) */
static uint32_t crc_table[256];
static pthread_once_t crc_once = PTHREAD_ONCE_INIT;
static void crc_make(void) {
    for (uint32_t i = 0; i < 256; i++) {
        uint32_t c = i;
        for (int k = 0; k < 8; k++) c = (c & 1) ? 0xEDB88320u ^ (c >> 1) : c >> 1;
        crc_table[i] = c;
    }
}
static uint32_t crc32_calc(const uint8_t *p, size_t n, uint32_t c) {      /* chainable through c */
    c = ~c;
    while (n--) c = crc_table[(c ^ *p++) & 0xFF] ^ (c >> 8);
    return ~c;
}

/* ------------------------------------------------------------------ data structures */
typedef struct { uint8_t type, flags; int stream, wnd, len; uint32_t seq, ack, sender; } Hdr;   /* [A] */
typedef struct { int live, retx, skips, len; uint32_t seq; double sent, deadline; uint8_t buf[HDR + MSS]; } Pkt;  /* [A] */

typedef struct comp { pthread_mutex_t mu; pthread_cond_t cv; int done, rc; } comp_t;   /* for blocking rudp_send */
typedef struct qmsg { struct qmsg *next; uint8_t *data; size_t len; comp_t *comp; } qmsg_t;

typedef struct Chan {                                    /* one per (peer, stream)  [A] */
    struct sockaddr_in addr; int stream;
    /* sender side [A] */
    uint32_t next_seq, base; int peer_wnd; double srtt, rttvar, rto; Pkt un[WINDOW];
    /* the locals of A's rudp_send() loop, now kept here between pump calls */
    qmsg_t *qh, *qt; int qlen;                           /* messages waiting to be sent */
    int active; uint8_t *fr; size_t total; uint32_t npk, idx; double send_end; comp_t *comp;
    int failed;                                          /* peer unreachable: new sends fail at once */
    /* receiver side [A] */
    uint32_t rcv_base; int nbuf, have[WINDOW], plen[WINDOW]; uint8_t pbuf[WINDOW][MSS];
    uint8_t *sb; size_t sn, scap;                        /* reassembly buffer for the byte stream */
} Chan;

typedef struct cmd { struct cmd *next; int kind; struct sockaddr_in to; int stream; uint8_t *data; size_t len; comp_t *comp; } cmd_t;
enum { CMD_SEND, CMD_FORGET };

typedef struct dnode { struct dnode *next; struct sockaddr_in from; int stream; size_t len; uint8_t *data; } dnode_t;
typedef struct { pthread_t th; pthread_mutex_t mu; pthread_cond_t cv; dnode_t *h, *t; } worker_t;

struct rudp {
    int fd, port, wake[2];
    uint32_t id;
    int closing;                                         /* accessed with __atomic builtins */
    pthread_t io;
    pthread_mutex_t cmu; cmd_t *ch, *ct; int ncmd;       /* commands: app threads -> I/O thread */
    worker_t workers[NWORKERS];                          /* delivery: I/O thread -> application */
    pthread_mutex_t cbmu; rudp_recv_cb cb; void *cb_arg;
    /* everything below is touched ONLY by the I/O thread */
    Chan **chans; int nchans, cap; Chan *last;
    double p_loss, p_dup, p_reorder;                     /* network simulator [A]; set by app threads, read by the I/O thread */
    uint32_t rs;
    uint8_t held[HDR + MSS]; int held_len; struct sockaddr_in held_to; double held_at;
    long st_sent, st_dropped, st_retx, st_dup_rx, st_bad; /* written by the I/O thread only; read with ld() */
};

#define CLOSING(r)      __atomic_load_n(&(r)->closing, __ATOMIC_ACQUIRE)
#define STAT_INC(f)     __atomic_fetch_add(&(f), 1, __ATOMIC_RELAXED)
#define STAT_GET(f)     __atomic_load_n(&(f), __ATOMIC_RELAXED)
static double dget(const double *p) { double v; __atomic_load(p, &v, __ATOMIC_RELAXED); return v; }
static void dset(double *p, double v) { __atomic_store(p, &v, __ATOMIC_RELAXED); }

static double now_s(void) { struct timespec t; clock_gettime(CLOCK_MONOTONIC, &t); return (double)t.tv_sec + (double)t.tv_nsec / 1e9; }

/* ------------------------------------------------------------------ packets [A] */
static int pack(rudp_t *r, uint8_t *o, int type, int flags, int stream, uint32_t seq, uint32_t ack, int wnd,
                const uint8_t *pl, int len) {
    o[0] = 1; o[1] = (uint8_t)type; o[2] = (uint8_t)flags; put16(o + 3, (uint16_t)stream); put32(o + 5, seq);
    put32(o + 9, ack); put16(o + 13, (uint16_t)wnd); put16(o + 15, (uint16_t)len); put32(o + 17, r->id); put32(o + 21, 0);
    if (len) memcpy(o + HDR, pl, (size_t)len);
    put32(o + 21, crc32_calc(o, (size_t)(HDR + len), 0));          /* CRC over header (crc field = 0) + payload */
    return HDR + len;
}

static int unpack(const uint8_t *p, int n, Hdr *h) {               /* 1 = valid, 0 = drop silently */
    static const uint8_t zero[4];
    if (n < HDR || p[0] != 1) return 0;
    h->type = p[1]; h->flags = p[2]; h->stream = get16(p + 3); h->seq = get32(p + 5); h->ack = get32(p + 9);
    h->wnd = get16(p + 13); h->len = get16(p + 15); h->sender = get32(p + 17);
    if (h->len > MSS || n != HDR + h->len) return 0;
    uint32_t c = crc32_calc(p, 21, 0);
    c = crc32_calc(zero, 4, c);
    c = crc32_calc(p + HDR, (size_t)h->len, c);
    return c == get32(p + 21);
}

/* ------------------------------------------------------------------ network simulator [A] */
static double rnd(rudp_t *r) { r->rs ^= r->rs << 13; r->rs ^= r->rs >> 17; r->rs ^= r->rs << 5; return r->rs / 4294967296.0; }
static void emit(rudp_t *r, const uint8_t *b, int n, const struct sockaddr_in *to) {
    sendto(r->fd, b, (size_t)n, 0, (const struct sockaddr *)to, sizeof *to);
}
static void sim_send(rudp_t *r, const uint8_t *b, int n, const struct sockaddr_in *to) {
    STAT_INC(r->st_sent);
    if (rnd(r) < dget(&r->p_loss)) { STAT_INC(r->st_dropped); return; }
    for (int copies = rnd(r) < dget(&r->p_dup) ? 2 : 1; copies--;) {
        if (!r->held_len && rnd(r) < dget(&r->p_reorder)) {
            memcpy(r->held, b, (size_t)n); r->held_len = n; r->held_to = *to; r->held_at = now_s(); continue;
        }
        emit(r, b, n, to);
        if (r->held_len) { emit(r, r->held, r->held_len, &r->held_to); r->held_len = 0; }   /* held packet leaves after a later one */
    }
}

/* ------------------------------------------------------------------ channels */
static Chan *chan_get(rudp_t *r, const struct sockaddr_in *a, int stream, int create) {
    Chan *l = r->last;
    if (l && l->stream == stream && l->addr.sin_addr.s_addr == a->sin_addr.s_addr && l->addr.sin_port == a->sin_port) return l;
    for (int i = 0; i < r->nchans; i++) {
        Chan *c = r->chans[i];
        if (c->stream == stream && c->addr.sin_addr.s_addr == a->sin_addr.s_addr && c->addr.sin_port == a->sin_port) return r->last = c;
    }
    if (!create) return NULL;
    if (r->nchans == r->cap) {
        int nc = r->cap ? r->cap * 2 : 32;
        Chan **n = realloc(r->chans, (size_t)nc * sizeof *n);
        if (!n) return NULL;
        r->chans = n; r->cap = nc;
    }
    Chan *c = calloc(1, sizeof *c);
    if (!c) return NULL;
    c->addr = *a; c->stream = stream; c->peer_wnd = WINDOW; c->rto = RTO_INIT;
    r->chans[r->nchans++] = c;
    return r->last = c;
}

static void comp_finish(comp_t *c, int rc) {
    if (!c) return;
    pthread_mutex_lock(&c->mu);
    c->rc = rc; c->done = 1;
    pthread_cond_broadcast(&c->cv);
    pthread_mutex_unlock(&c->mu);
}

static void chan_free(Chan *c) {                  /* fail everything still pending, then release memory */
    if (c->active) { comp_finish(c->comp, -1); free(c->fr); }
    while (c->qh) { qmsg_t *m = c->qh; c->qh = m->next; comp_finish(m->comp, -1); free(m->data); free(m); }
    free(c->sb);
    free(c);
}

/* ------------------------------------------------------------------ receive path [A] */
static void deliver(rudp_t *r, const struct sockaddr_in *from, int stream, const uint8_t *data, size_t len) {
    dnode_t *n = malloc(sizeof *n);
    if (!n) return;
    n->data = malloc(len ? len : 1);
    if (!n->data) { free(n); return; }
    memcpy(n->data, data, len);
    n->len = len; n->from = *from; n->stream = stream; n->next = NULL;
    worker_t *w = &r->workers[(unsigned)stream % NWORKERS];     /* same stream -> same worker -> in order */
    pthread_mutex_lock(&w->mu);
    if (w->t) w->t->next = n; else w->h = n;
    w->t = n;
    pthread_cond_signal(&w->cv);
    pthread_mutex_unlock(&w->mu);
}

static void extract(rudp_t *r, Chan *c) {         /* cut complete length-prefixed messages out of the byte stream */
    while (c->sn >= 4) {
        uint32_t n = get32(c->sb);
        if (n > MAX_MSG) { c->sn = 0; return; }                 /* corrupt framing: drop the buffer */
        if (c->sn < 4 + (size_t)n) break;
        deliver(r, &c->addr, c->stream, c->sb + 4, n);
        c->sn -= 4 + n; memmove(c->sb, c->sb + 4 + n, c->sn);
    }
}

static void on_data(rudp_t *r, const struct sockaddr_in *from, const Hdr *h, const uint8_t *pl) {
    Chan *c = chan_get(r, from, h->stream, 1);
    if (!c) return;
    if (h->seq < c->rcv_base) STAT_INC(r->st_dup_rx);                    /* already delivered: just re-ACK */
    else if (h->seq < c->rcv_base + WINDOW) {
        int s = (int)(h->seq % WINDOW);
        if (c->have[s]) STAT_INC(r->st_dup_rx);
        else { memcpy(c->pbuf[s], pl, (size_t)h->len); c->plen[s] = h->len; c->have[s] = 1; c->nbuf++; }
        while (c->have[c->rcv_base % WINDOW]) {                  /* slide the window over in-order packets */
            int k = (int)(c->rcv_base % WINDOW);
            if (c->sn + (size_t)c->plen[k] > c->scap) {
                size_t nc = (c->sn + (size_t)c->plen[k]) * 2 + 4096;
                uint8_t *nb = realloc(c->sb, nc);
                if (!nb) return;
                c->sb = nb; c->scap = nc;
            }
            memcpy(c->sb + c->sn, c->pbuf[k], (size_t)c->plen[k]); c->sn += (size_t)c->plen[k];
            c->have[k] = 0; c->nbuf--; c->rcv_base++;
        }
        extract(r, c);
    } else return;                                               /* beyond window: ignore, no ACK */
    uint8_t b[HDR + 4], echo[4]; put32(echo, h->seq);
    sim_send(r, b, pack(r, b, T_ACK, F_ACK, c->stream, 0, c->rcv_base, WINDOW - c->nbuf, echo, 4), &c->addr);
}

static void rtt_sample(Chan *c, double rtt) {                    /* [A] RFC 6298 */
    if (c->srtt == 0) { c->srtt = rtt; c->rttvar = rtt / 2; }
    else {
        double d = rtt > c->srtt ? rtt - c->srtt : c->srtt - rtt;
        c->rttvar = 0.75 * c->rttvar + 0.25 * d; c->srtt = 0.875 * c->srtt + 0.125 * rtt;
    }
    c->rto = c->srtt + 4 * c->rttvar;
    if (c->rto < RTO_MIN) c->rto = RTO_MIN;
    if (c->rto > RTO_MAX) c->rto = RTO_MAX;
}

static void on_ack(rudp_t *r, const struct sockaddr_in *from, const Hdr *h, const uint8_t *pl) {
    Chan *c = chan_get(r, from, h->stream, 0);
    if (!c) return;                                              /* ACK from a peer we forgot */
    c->peer_wnd = h->wnd;
    if (h->len >= 4) {                                           /* echoed seq = selective ACK */
        uint32_t echo = get32(pl); Pkt *p = &c->un[echo % WINDOW];
        if (p->live && p->seq == echo) {
            if (p->retx == 0) rtt_sample(c, now_s() - p->sent);  /* Karn: never sample a resent packet */
            p->live = 0;
            for (int i = 0; i < WINDOW; i++) if (c->un[i].live && c->un[i].seq < echo) c->un[i].skips++;
        }
    }
    for (int i = 0; i < WINDOW; i++) if (c->un[i].live && c->un[i].seq < h->ack) c->un[i].live = 0;   /* cumulative */
}

static void drain_rx(rudp_t *r, int max) {                       /* handle up to `max` waiting packets */
    uint8_t buf[2048];
    for (int k = 0; k < max; k++) {
        struct sockaddr_in from; socklen_t fl = sizeof from;
        ssize_t n = recvfrom(r->fd, buf, sizeof buf, MSG_DONTWAIT, (struct sockaddr *)&from, &fl);
        if (n < 0) { if (errno == EINTR) continue; return; }
        Hdr h;
        if (!unpack(buf, (int)n, &h)) { STAT_INC(r->st_bad); continue; }
        if (h.type == T_ACK) on_ack(r, &from, &h, buf + HDR);
        else if (h.type == T_DATA) on_data(r, &from, &h, buf + HDR);
    }
}

/* ------------------------------------------------------------------ send path: A's rudp_send() as a state machine */
static void chan_finish(Chan *c, int rc) {                       /* the current message is done (rc 0) or failed */
    comp_finish(c->comp, rc);
    c->comp = NULL; free(c->fr); c->fr = NULL; c->active = 0;
    if (rc) {                                                    /* [A] abandon this send */
        for (int i = 0; i < WINDOW; i++) c->un[i].live = 0;
        c->base = c->next_seq;
        c->failed = 1;                                           /* later sends fail at once until rudp_forget() */
    }
}

/* Advances the channel's sending. Returns via *next the earliest time something needs attention. */
static void chan_pump(rudp_t *r, Chan *c, double t, double *next) {
    for (;;) {
        if (!c->active) {
            if (!c->qh) return;
            qmsg_t *m = c->qh; c->qh = m->next; if (!c->qh) c->qt = NULL; c->qlen--;
            if (c->failed) { comp_finish(m->comp, -1); free(m->data); free(m); continue; }
            c->total = m->len + 4; c->fr = malloc(c->total);
            if (!c->fr) { comp_finish(m->comp, -1); free(m->data); free(m); continue; }
            put32(c->fr, (uint32_t)m->len); memcpy(c->fr + 4, m->data, m->len);      /* [A] length prefix */
            c->npk = (uint32_t)((c->total + MSS - 1) / MSS); c->idx = 0; c->send_end = t + SEND_TIMEOUT;
            c->comp = m->comp; c->active = 1;
            free(m->data); free(m);
        }
        while (c->base < c->next_seq && !c->un[c->base % WINDOW].live) c->base++;    /* [A] base = oldest unACKed */
        if (c->idx == c->npk && c->base == c->next_seq) { chan_finish(c, 0); continue; }   /* everything ACKed */
        if (t > c->send_end) { chan_finish(c, -2); continue; }
        int win = c->peer_wnd < WINDOW ? c->peer_wnd : WINDOW; if (win < 1) win = 1;
        while (c->idx < c->npk && c->next_seq - c->base < (uint32_t)win) {           /* [A] 1) fill the window */
            size_t off = (size_t)c->idx * MSS, len = c->total - off < MSS ? c->total - off : MSS;
            Pkt *p = &c->un[c->next_seq % WINDOW];
            p->len = pack(r, p->buf, T_DATA, 0, c->stream, c->next_seq, 0, WINDOW, c->fr + off, (int)len);
            p->seq = c->next_seq; p->live = 1; p->retx = p->skips = 0; p->sent = t; p->deadline = t + c->rto;
            sim_send(r, p->buf, p->len, &c->addr); c->next_seq++; c->idx++;
        }
        double nxt = c->send_end;
        for (uint32_t s = c->base; s < c->next_seq; s++) {                           /* [A] 2) resend what timed out */
            Pkt *p = &c->un[s % WINDOW];
            if (!p->live) continue;
            if (t >= p->deadline || (p->skips >= 3 && t - p->sent >= 0.01)) {       /* timer, or fast retransmit */
                if (p->retx >= MAX_RETX) { chan_finish(c, -1); goto again; }
                p->retx++; p->skips = 0; p->sent = t; STAT_INC(r->st_retx);
                p->buf[2] |= F_RETX; put32(p->buf + 21, 0); put32(p->buf + 21, crc32_calc(p->buf, (size_t)p->len, 0));
                sim_send(r, p->buf, p->len, &c->addr);
                double w = c->rto; for (int i = 0; i < p->retx && w < RTO_MAX; i++) w *= 2;     /* backoff per packet */
                p->deadline = t + (w > RTO_MAX ? RTO_MAX : w);
            }
            if (p->deadline < nxt) nxt = p->deadline;
        }
        if (nxt < *next) *next = nxt;
        return;
    again:;
    }
}

/* ------------------------------------------------------------------ commands from application threads */
static void process_commands(rudp_t *r) {
    pthread_mutex_lock(&r->cmu);
    cmd_t *list = r->ch; r->ch = r->ct = NULL; r->ncmd = 0;
    pthread_mutex_unlock(&r->cmu);
    while (list) {
        cmd_t *cm = list; list = cm->next;
        if (cm->kind == CMD_FORGET) {
            for (int i = 0; i < r->nchans;) {
                Chan *c = r->chans[i];
                if (c->addr.sin_addr.s_addr == cm->to.sin_addr.s_addr && c->addr.sin_port == cm->to.sin_port) {
                    if (r->last == c) r->last = NULL;
                    chan_free(c);
                    r->chans[i] = r->chans[--r->nchans];
                } else i++;
            }
        } else {
            Chan *c = cm->len <= MAX_MSG ? chan_get(r, &cm->to, cm->stream, 1) : NULL;
            qmsg_t *m = c && c->qlen < MAX_CHAN_Q ? malloc(sizeof *m) : NULL;
            if (!m) { comp_finish(cm->comp, -1); free(cm->data); }
            else {
                m->next = NULL; m->data = cm->data; m->len = cm->len; m->comp = cm->comp;
                if (c->qt) c->qt->next = m; else c->qh = m;
                c->qt = m; c->qlen++;
            }
        }
        free(cm);
    }
}

static int post(rudp_t *r, cmd_t *cm) {
    pthread_mutex_lock(&r->cmu);
    if (CLOSING(r) || r->ncmd >= MAX_CMDS) { pthread_mutex_unlock(&r->cmu); return -1; }
    if (r->ct) r->ct->next = cm; else r->ch = cm;
    r->ct = cm; r->ncmd++;
    pthread_mutex_unlock(&r->cmu);
    char b = 'x';
    if (write(r->wake[1], &b, 1) < 0) { /* pipe full: the I/O thread is already awake */ }
    return 0;
}

static void *io_loop(void *arg) {
    rudp_t *r = arg;
    while (!CLOSING(r)) {
        process_commands(r);
        double t = now_s(), next = t + 0.05;
        for (int i = 0; i < r->nchans; i++) {
            Chan *c = r->chans[i];
            if (c->active || c->qh) chan_pump(r, c, t, &next);
        }
        if (r->held_len && t - r->held_at > 0.02) { emit(r, r->held, r->held_len, &r->held_to); r->held_len = 0; }
        if (r->held_len && next > r->held_at + 0.02) next = r->held_at + 0.02;
        double wait = next - now_s();
        if (wait < 0) wait = 0;
        fd_set fs; FD_ZERO(&fs); FD_SET(r->fd, &fs); FD_SET(r->wake[0], &fs);
        int mx = (r->fd > r->wake[0] ? r->fd : r->wake[0]) + 1;
        struct timeval tv = { (long)wait, (long)((wait - (long)wait) * 1e6) };
        if (select(mx, &fs, NULL, NULL, &tv) <= 0) continue;
        if (FD_ISSET(r->wake[0], &fs)) { char junk[64]; while (read(r->wake[0], junk, sizeof junk) > 0) { } }
        if (FD_ISSET(r->fd, &fs)) drain_rx(r, 256);
    }
    return NULL;
}

static void *worker_loop(void *arg) {
    rudp_t *r = arg;
    worker_t *w = NULL;
    for (int i = 0; i < NWORKERS; i++) if (pthread_equal(r->workers[i].th, pthread_self())) w = &r->workers[i];
    for (;;) {
        pthread_mutex_lock(&w->mu);
        while (!w->h && !CLOSING(r)) pthread_cond_wait(&w->cv, &w->mu);
        if (!w->h) { pthread_mutex_unlock(&w->mu); return NULL; }     /* closing and queue empty */
        dnode_t *n = w->h; w->h = n->next; if (!w->h) w->t = NULL;
        pthread_mutex_unlock(&w->mu);
        pthread_mutex_lock(&r->cbmu);
        rudp_recv_cb cb = r->cb; void *ca = r->cb_arg;
        pthread_mutex_unlock(&r->cbmu);
        if (cb) cb(&n->from, n->stream, n->data, n->len, ca);
        free(n->data); free(n);
    }
}

/* ------------------------------------------------------------------ public API */
rudp_t *rudp_open(const char *host, int port, uint32_t my_id) {
    pthread_once(&crc_once, crc_make);
    rudp_t *r = calloc(1, sizeof *r);
    if (!r) return NULL;
    r->id = my_id;
    r->rs = (my_id * 2654435761u) ^ (uint32_t)(now_s() * 1e6); if (!r->rs) r->rs = 1;
    r->fd = socket(AF_INET, SOCK_DGRAM, 0);
    if (r->fd < 0) { free(r); return NULL; }
    int big = 4 << 20;
    setsockopt(r->fd, SOL_SOCKET, SO_RCVBUF, &big, sizeof big);
    setsockopt(r->fd, SOL_SOCKET, SO_SNDBUF, &big, sizeof big);
    struct sockaddr_in a; memset(&a, 0, sizeof a);
    a.sin_family = AF_INET; a.sin_port = htons((uint16_t)port);
    if (inet_pton(AF_INET, host, &a.sin_addr) != 1 || bind(r->fd, (struct sockaddr *)&a, sizeof a) < 0 || pipe(r->wake) != 0) {
        close(r->fd); free(r); return NULL;
    }
    socklen_t al = sizeof a; getsockname(r->fd, (struct sockaddr *)&a, &al); r->port = ntohs(a.sin_port);
    for (int i = 0; i < 2; i++) fcntl(r->wake[i], F_SETFL, fcntl(r->wake[i], F_GETFL, 0) | O_NONBLOCK);
    pthread_mutex_init(&r->cmu, NULL); pthread_mutex_init(&r->cbmu, NULL);
    for (int i = 0; i < NWORKERS; i++) { pthread_mutex_init(&r->workers[i].mu, NULL); pthread_cond_init(&r->workers[i].cv, NULL); }
    pthread_create(&r->io, NULL, io_loop, r);
    for (int i = 0; i < NWORKERS; i++) pthread_create(&r->workers[i].th, NULL, worker_loop, r);
    return r;
}

int  rudp_port(rudp_t *r) { return r->port; }
void rudp_on_message(rudp_t *r, rudp_recv_cb cb, void *arg) {
    pthread_mutex_lock(&r->cbmu); r->cb = cb; r->cb_arg = arg; pthread_mutex_unlock(&r->cbmu);
}
void rudp_set_sim(rudp_t *r, double loss, double dup, double reorder) { dset(&r->p_loss, loss); dset(&r->p_dup, dup); dset(&r->p_reorder, reorder); }
void rudp_set_loss(rudp_t *r, double loss) { dset(&r->p_loss, loss); }

static cmd_t *new_cmd(int kind, const struct sockaddr_in *to, int stream, const uint8_t *data, size_t len, comp_t *comp) {
    cmd_t *cm = calloc(1, sizeof *cm);
    if (!cm) return NULL;
    cm->kind = kind; cm->to = *to; cm->stream = stream; cm->comp = comp;
    if (len) {
        cm->data = malloc(len);
        if (!cm->data) { free(cm); return NULL; }
        memcpy(cm->data, data, len);
    }
    cm->len = len;
    return cm;
}

int rudp_send_async(rudp_t *r, const struct sockaddr_in *to, int stream, const uint8_t *data, size_t len) {
    if (len > MAX_MSG) return -1;
    cmd_t *cm = new_cmd(CMD_SEND, to, stream, data, len, NULL);
    if (!cm) return -1;
    if (post(r, cm) != 0) { free(cm->data); free(cm); return -1; }
    return 0;
}

int rudp_send(rudp_t *r, const struct sockaddr_in *to, int stream, const uint8_t *data, size_t len) {
    if (len > MAX_MSG) return -1;
    comp_t comp = { PTHREAD_MUTEX_INITIALIZER, PTHREAD_COND_INITIALIZER, 0, -1 };
    cmd_t *cm = new_cmd(CMD_SEND, to, stream, data, len, &comp);
    if (!cm) return -1;
    if (post(r, cm) != 0) { free(cm->data); free(cm); return -1; }
    pthread_mutex_lock(&comp.mu);
    while (!comp.done) pthread_cond_wait(&comp.cv, &comp.mu);       /* the I/O thread always completes it */
    pthread_mutex_unlock(&comp.mu);
    return comp.rc == 0 ? 0 : -1;
}

void rudp_forget(rudp_t *r, const struct sockaddr_in *peer) {
    cmd_t *cm = new_cmd(CMD_FORGET, peer, 0, NULL, 0, NULL);
    if (cm && post(r, cm) != 0) free(cm);
}

void rudp_stats(rudp_t *r, long *sent, long *retx, long *dropped, long *dup_rx, long *bad) {
    if (sent) *sent = STAT_GET(r->st_sent);
    if (retx) *retx = STAT_GET(r->st_retx);
    if (dropped) *dropped = STAT_GET(r->st_dropped);
    if (dup_rx) *dup_rx = STAT_GET(r->st_dup_rx);
    if (bad) *bad = STAT_GET(r->st_bad);
}

void rudp_close(rudp_t *r) {
    pthread_mutex_lock(&r->cmu); __atomic_store_n(&r->closing, 1, __ATOMIC_RELEASE); pthread_mutex_unlock(&r->cmu);
    char b = 'x'; if (write(r->wake[1], &b, 1) < 0) { }
    pthread_join(r->io, NULL);
    for (int i = 0; i < NWORKERS; i++) {                            /* wake the workers; they exit when their queue is empty */
        pthread_mutex_lock(&r->workers[i].mu); pthread_cond_broadcast(&r->workers[i].cv); pthread_mutex_unlock(&r->workers[i].mu);
    }
    for (int i = 0; i < NWORKERS; i++) pthread_join(r->workers[i].th, NULL);
    pthread_mutex_lock(&r->cmu);                                    /* fail sends that were still waiting for the I/O thread */
    while (r->ch) { cmd_t *cm = r->ch; r->ch = cm->next; comp_finish(cm->comp, -1); free(cm->data); free(cm); }
    pthread_mutex_unlock(&r->cmu);
    for (int i = 0; i < r->nchans; i++) chan_free(r->chans[i]);
    free(r->chans);
    for (int i = 0; i < NWORKERS; i++) while (r->workers[i].h) { dnode_t *n = r->workers[i].h; r->workers[i].h = n->next; free(n->data); free(n); }
    close(r->fd); close(r->wake[0]); close(r->wake[1]);
    free(r);
}
