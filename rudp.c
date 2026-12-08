/* rudp.c - Reliable UDP v1 in C (port of rudp.py).        Build: gcc -O2 -Wall -o rudp rudp.c
 *
 * Packet = 25-byte header + payload, all multi-byte fields big-endian:
 *   0 ver | 1 type | 2 flags | 3-4 stream | 5-8 seq | 9-12 ack | 13-14 window | 15-16 length | 17-20 sender | 21-24 crc32
 * Reliability: Selective Repeat window, cumulative ACK + echoed seq, adaptive RTO (RFC 6298),
 *              fast retransmit (3 skips), flow-control window, independent streams, CRC32.
 * Single thread: everything (send, receive, timers) runs in poll_once() driven by select().
 *
 * Usage:  ./rudp recv PORT OUTFILE [loss% [dup% [reorder%]]]
 *         ./rudp send IP PORT FILE [loss% [dup% [reorder%]]]      (loss/dup/reorder = network simulator)
 */
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <stdint.h>
#include <unistd.h>
#include <time.h>
#include <sys/socket.h>
#include <sys/select.h>
#include <netinet/in.h>
#include <arpa/inet.h>

#define HDR 25
#define MSS 1000                    /* payload bytes per packet */
#define WINDOW 64                   /* packets in flight / receive buffer */
#ifndef MAX_RETX
#define MAX_RETX 12                 /* give up on a packet after this many resends */
#endif
#define RTO_MIN 0.05
#define RTO_MAX 2.0
#define MAX_CHANS 32
enum { T_DATA = 0x00, T_ACK = 0x20 };
enum { F_ACK = 0x01, F_RETX = 0x08 };

/* ---------------------------------------------------------------- byte helpers (big-endian, by hand) */
static void put16(uint8_t *p, unsigned v) { p[0] = v >> 8; p[1] = v; }
static void put32(uint8_t *p, uint32_t v) { p[0] = v >> 24; p[1] = v >> 16; p[2] = v >> 8; p[3] = v; }
static unsigned get16(const uint8_t *p) { return p[0] << 8 | p[1]; }
static uint32_t get32(const uint8_t *p) { return (uint32_t)p[0] << 24 | p[1] << 16 | p[2] << 8 | p[3]; }

/* CRC32 (same polynomial as zlib / Ethernet), chainable through `c` */
static uint32_t crc32(const uint8_t *p, size_t n, uint32_t c) {
    c = ~c;
    while (n--) { c ^= *p++; for (int k = 0; k < 8; k++) c = (c >> 1) ^ (0xEDB88320u & -(c & 1)); }
    return ~c;
}

typedef struct { uint8_t type, flags; int stream, wnd, len; uint32_t seq, ack, sender; } Hdr;
static uint32_t me;                                   /* our sender id */

static int pack(uint8_t *o, int type, int flags, int stream, uint32_t seq, uint32_t ack, int wnd,
                const uint8_t *pl, int len) {
    o[0] = 1; o[1] = type; o[2] = flags; put16(o + 3, stream); put32(o + 5, seq); put32(o + 9, ack);
    put16(o + 13, wnd); put16(o + 15, len); put32(o + 17, me); put32(o + 21, 0);
    memcpy(o + HDR, pl, len);
    put32(o + 21, crc32(o, HDR + len, 0));            /* CRC over header (crc field = 0) + payload */
    return HDR + len;
}

static int unpack(const uint8_t *p, int n, Hdr *h) {  /* 1 = valid, 0 = drop silently */
    static const uint8_t zero[4];
    if (n < HDR || p[0] != 1) return 0;
    h->type = p[1]; h->flags = p[2]; h->stream = get16(p + 3); h->seq = get32(p + 5); h->ack = get32(p + 9);
    h->wnd = get16(p + 13); h->len = get16(p + 15); h->sender = get32(p + 17);
    if (h->len > MSS || n != HDR + h->len) return 0;
    uint32_t c = crc32(p, 21, 0);
    c = crc32(zero, 4, c);
    c = crc32(p + HDR, h->len, c);
    return c == get32(p + 21);
}

/* ---------------------------------------------------------------- state */
typedef struct { int live, retx, skips, len; uint32_t seq; double sent, deadline; uint8_t buf[HDR + MSS]; } Pkt;
typedef struct {
    struct sockaddr_in addr; int stream;
    uint32_t next_seq, base; int peer_wnd; double srtt, rttvar, rto; Pkt un[WINDOW];   /* sender side   */
    uint32_t rcv_base; int nbuf, have[WINDOW], plen[WINDOW]; uint8_t pbuf[WINDOW][MSS]; /* receiver side */
    uint8_t *sb; size_t sn, scap;                                                      /* stream bytes  */
} Chan;                                                                                /* one per (peer, stream) */
typedef struct Msg { struct Msg *next; struct sockaddr_in from; int stream; size_t len; uint8_t *data; } Msg;

static int fd;
static Chan *chans[MAX_CHANS]; static int nchans;
static Msg *inq_head, *inq_tail;
static long st_sent, st_dropped, st_retx, st_dup_rx, st_bad;

static double now(void) { struct timespec t; clock_gettime(CLOCK_MONOTONIC, &t); return t.tv_sec + t.tv_nsec / 1e9; }

static Chan *chan(struct sockaddr_in *a, int stream) {
    for (int i = 0; i < nchans; i++)
        if (chans[i]->stream == stream && chans[i]->addr.sin_addr.s_addr == a->sin_addr.s_addr &&
            chans[i]->addr.sin_port == a->sin_port) return chans[i];
    if (nchans == MAX_CHANS) { fprintf(stderr, "too many channels\n"); exit(1); }
    Chan *c = calloc(1, sizeof *c);
    c->addr = *a; c->stream = stream; c->peer_wnd = WINDOW; c->rto = 0.2;
    return chans[nchans++] = c;
}

/* ---------------------------------------------------------------- network simulator (loss / dup / reorder) */
static double p_loss, p_dup, p_reorder;
static uint32_t rs = 2463534242u;                                  /* xorshift32 random numbers */
static double rnd(void) { rs ^= rs << 13; rs ^= rs >> 17; rs ^= rs << 5; return rs / 4294967296.0; }
static uint8_t held[HDR + MSS]; static int held_len; static struct sockaddr_in held_to; static double held_at;

static void emit(const uint8_t *b, int n, struct sockaddr_in *to) { sendto(fd, b, n, 0, (struct sockaddr *)to, sizeof *to); }

static void sim_send(const uint8_t *b, int n, struct sockaddr_in *to) {
    st_sent++;
    if (rnd() < p_loss) { st_dropped++; return; }
    for (int copies = rnd() < p_dup ? 2 : 1; copies--;) {
        if (!held_len && rnd() < p_reorder) { memcpy(held, b, n); held_len = n; held_to = *to; held_at = now(); continue; }
        emit(b, n, to);
        if (held_len) { emit(held, held_len, &held_to); held_len = 0; }   /* held packet leaves after a later one */
    }
}

/* ---------------------------------------------------------------- receive path */
static void extract(Chan *c) {                      /* cut complete length-prefixed messages out of the byte stream */
    while (c->sn >= 4) {
        uint32_t n = get32(c->sb);
        if (c->sn < 4 + (size_t)n) break;
        Msg *m = calloc(1, sizeof *m);
        m->from = c->addr; m->stream = c->stream; m->len = n; m->data = malloc(n ? n : 1);
        memcpy(m->data, c->sb + 4, n);
        if (inq_tail) inq_tail->next = m; else inq_head = m;
        inq_tail = m;
        c->sn -= 4 + n; memmove(c->sb, c->sb + 4 + n, c->sn);
    }
}

static void on_data(struct sockaddr_in *from, Hdr *h, const uint8_t *pl) {
    Chan *c = chan(from, h->stream);
    if (h->seq < c->rcv_base) st_dup_rx++;                         /* already delivered: just re-ACK */
    else if (h->seq < c->rcv_base + WINDOW) {
        int s = h->seq % WINDOW;
        if (c->have[s]) st_dup_rx++;
        else { memcpy(c->pbuf[s], pl, h->len); c->plen[s] = h->len; c->have[s] = 1; c->nbuf++; }
        while (c->have[c->rcv_base % WINDOW]) {                    /* slide the window over in-order packets */
            int k = c->rcv_base % WINDOW;
            if (c->sn + c->plen[k] > c->scap) { c->scap = (c->sn + c->plen[k]) * 2 + 4096; c->sb = realloc(c->sb, c->scap); }
            memcpy(c->sb + c->sn, c->pbuf[k], c->plen[k]); c->sn += c->plen[k];
            c->have[k] = 0; c->nbuf--; c->rcv_base++;
        }
        extract(c);
    } else return;                                                 /* beyond window: ignore, no ACK */
    uint8_t b[HDR + 4], echo[4]; put32(echo, h->seq);
    sim_send(b, pack(b, T_ACK, F_ACK, c->stream, 0, c->rcv_base, WINDOW - c->nbuf, echo, 4), &c->addr);
}

static void rtt_sample(Chan *c, double r) {                        /* RFC 6298 */
    if (c->srtt == 0) { c->srtt = r; c->rttvar = r / 2; }
    else {
        double d = r > c->srtt ? r - c->srtt : c->srtt - r;
        c->rttvar = 0.75 * c->rttvar + 0.25 * d; c->srtt = 0.875 * c->srtt + 0.125 * r;
    }
    c->rto = c->srtt + 4 * c->rttvar;
    if (c->rto < RTO_MIN) c->rto = RTO_MIN;
    if (c->rto > RTO_MAX) c->rto = RTO_MAX;
}

static void on_ack(struct sockaddr_in *from, Hdr *h, const uint8_t *pl) {
    Chan *c = chan(from, h->stream);
    c->peer_wnd = h->wnd;
    if (h->len >= 4) {                                             /* echoed seq = selective ACK */
        uint32_t echo = get32(pl); Pkt *p = &c->un[echo % WINDOW];
        if (p->live && p->seq == echo) {
            if (p->retx == 0) rtt_sample(c, now() - p->sent);      /* Karn: never sample a resent packet */
            p->live = 0;
            for (int i = 0; i < WINDOW; i++) if (c->un[i].live && c->un[i].seq < echo) c->un[i].skips++;
        }
    }
    for (int i = 0; i < WINDOW; i++) if (c->un[i].live && c->un[i].seq < h->ack) c->un[i].live = 0;   /* cumulative */
}

static void poll_once(double wait) {                               /* wait up to `wait` s for ONE packet and handle it */
    if (held_len && now() - held_at > 0.02) { emit(held, held_len, &held_to); held_len = 0; }
    if (wait < 0) wait = 0;
    fd_set fs; FD_ZERO(&fs); FD_SET(fd, &fs);
    struct timeval tv = { (long)wait, (long)((wait - (long)wait) * 1e6) };
    if (select(fd + 1, &fs, NULL, NULL, &tv) <= 0) return;
    uint8_t buf[2048]; struct sockaddr_in from; socklen_t fl = sizeof from;
    int n = recvfrom(fd, buf, sizeof buf, 0, (struct sockaddr *)&from, &fl);
    Hdr h;
    if (n < 0) return;
    if (!unpack(buf, n, &h)) { st_bad++; return; }
    if (h.type == T_ACK) on_ack(&from, &h, buf + HDR);
    else if (h.type == T_DATA) on_data(&from, &h, buf + HDR);
}

/* ---------------------------------------------------------------- public API */
static void rudp_open(int port, double loss, double dup, double reorder) {
    fd = socket(AF_INET, SOCK_DGRAM, 0);
    int big = 4 << 20; setsockopt(fd, SOL_SOCKET, SO_RCVBUF, &big, sizeof big);
    struct sockaddr_in a; memset(&a, 0, sizeof a);
    a.sin_family = AF_INET; a.sin_addr.s_addr = htonl(INADDR_ANY); a.sin_port = htons(port);
    if (bind(fd, (struct sockaddr *)&a, sizeof a) < 0) { perror("bind"); exit(1); }
    p_loss = loss; p_dup = dup; p_reorder = reorder;
    rs ^= (uint32_t)getpid() * 2654435761u ^ (uint32_t)(now() * 1e6); if (!rs) rs = 1;
    me = rs;
}

/* Send one message on `stream`; returns when fully ACKed. 0 = ok, -1 = peer not responding, -2 = timeout. */
static int rudp_send(struct sockaddr_in *to, int stream, const uint8_t *data, size_t n, double timeout) {
    Chan *c = chan(to, stream);
    size_t total = n + 4; uint8_t *fr = malloc(total); put32(fr, n); memcpy(fr + 4, data, n);   /* length prefix */
    uint32_t npk = (total + MSS - 1) / MSS, idx = 0; double end = now() + timeout; int rc = 0;
    for (;;) {
        double t = now();
        while (c->base < c->next_seq && !c->un[c->base % WINDOW].live) c->base++;   /* base = oldest unACKed */
        if (idx == npk && c->base == c->next_seq) break;                             /* everything ACKed */
        if (t > end) { rc = -2; break; }
        int win = c->peer_wnd < WINDOW ? c->peer_wnd : WINDOW; if (win < 1) win = 1;
        while (idx < npk && c->next_seq - c->base < (uint32_t)win) {                 /* 1) fill the window */
            size_t off = (size_t)idx * MSS, len = total - off < MSS ? total - off : MSS;
            Pkt *p = &c->un[c->next_seq % WINDOW];
            p->len = pack(p->buf, T_DATA, 0, stream, c->next_seq, 0, WINDOW, fr + off, len);
            p->seq = c->next_seq; p->live = 1; p->retx = p->skips = 0; p->sent = t; p->deadline = t + c->rto;
            sim_send(p->buf, p->len, to); c->next_seq++; idx++;
        }
        double next = t + 0.05;
        for (uint32_t s = c->base; s < c->next_seq; s++) {                           /* 2) resend what timed out */
            Pkt *p = &c->un[s % WINDOW];
            if (!p->live) continue;
            if (t >= p->deadline || (p->skips >= 3 && t - p->sent >= 0.01)) {   /* timer, or fast retransmit (at most every 10 ms) */
                if (p->retx >= MAX_RETX) { rc = -1; goto out; }
                p->retx++; p->skips = 0; p->sent = t; st_retx++;
                p->buf[2] |= F_RETX; put32(p->buf + 21, 0); put32(p->buf + 21, crc32(p->buf, p->len, 0));
                sim_send(p->buf, p->len, to);
                double w = c->rto; for (int i = 0; i < p->retx && w < RTO_MAX; i++) w *= 2;   /* backoff per packet */
                p->deadline = t + (w > RTO_MAX ? RTO_MAX : w);
            }
            if (p->deadline < next) next = p->deadline;
        }
        poll_once(next - t);                                                         /* 3) wait for an ACK */
    }
out:
    if (rc) { for (int i = 0; i < WINDOW; i++) c->un[i].live = 0; c->base = c->next_seq; }   /* abandon this send */
    free(fr);
    return rc;
}

/* Next complete message from any peer/stream (caller frees data and msg), or NULL after `timeout` seconds. */
static Msg *rudp_recv(double timeout) {
    double end = now() + timeout;
    while (!inq_head) {
        double left = end - now();
        if (left <= 0) return NULL;
        poll_once(left < 0.05 ? left : 0.05);
    }
    Msg *m = inq_head; inq_head = m->next; if (!inq_head) inq_tail = NULL;
    return m;
}

/* ---------------------------------------------------------------- command line demo */
int main(int argc, char **argv) {
    int recv_mode = argc >= 4 && !strcmp(argv[1], "recv"), send_mode = argc >= 5 && !strcmp(argv[1], "send");
    if (!recv_mode && !send_mode) { fprintf(stderr, "usage: %s recv PORT OUT [loss%% dup%% reorder%%] | send IP PORT FILE [...]\n", argv[0]); return 2; }
    int o = send_mode ? 5 : 4;                                   /* index of the first optional percentage */
    double loss = argc > o ? atof(argv[o]) / 100 : 0, dup = argc > o + 1 ? atof(argv[o + 1]) / 100 : 0,
           reo = argc > o + 2 ? atof(argv[o + 2]) / 100 : 0;

    if (recv_mode) {
        rudp_open(atoi(argv[2]), loss, dup, reo);
        printf("listening on UDP %s ...\n", argv[2]);
        Msg *m = rudp_recv(600);
        if (!m) { puts("nothing received"); return 1; }
        FILE *f = fopen(argv[3], "wb"); fwrite(m->data, 1, m->len, f); fclose(f);
        printf("received %zu bytes from %s:%d stream %d  crc32=%08x\n", m->len, inet_ntoa(m->from.sin_addr),
               ntohs(m->from.sin_port), m->stream, crc32(m->data, m->len, 0));
        for (double e = now() + 2; now() < e;) poll_once(0.1);   /* linger: keep ACKing resends of the last packets */
        printf("dup packets ignored=%ld  bad packets=%ld\n", st_dup_rx, st_bad);
        return 0;
    }

    FILE *f = fopen(argv[4], "rb"); if (!f) { perror("file"); return 1; }
    fseek(f, 0, SEEK_END); long n = ftell(f); fseek(f, 0, SEEK_SET);
    uint8_t *data = malloc(n ? n : 1); if (fread(data, 1, n, f) != (size_t)n) { perror("read"); return 1; } fclose(f);
    rudp_open(0, loss, dup, reo);
    struct sockaddr_in to; memset(&to, 0, sizeof to);
    to.sin_family = AF_INET; to.sin_port = htons(atoi(argv[3])); to.sin_addr.s_addr = inet_addr(argv[2]);
    printf("sending %ld bytes  crc32=%08x\n", n, crc32(data, n, 0));
    double t0 = now(); int rc = rudp_send(&to, 0, data, n, 300); double dt = now() - t0;
    if (rc) { printf("FAILED: %s\n", rc == -1 ? "peer not responding" : "timeout"); return 1; }
    printf("delivered in %.2fs (%.2f MB/s)  packets sent=%ld dropped by simulator=%ld resent=%ld\n",
           dt, n / dt / 1e6, st_sent, st_dropped, st_retx);
    return 0;
}
