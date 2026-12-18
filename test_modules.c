/* test_modules.c - tests of Member B's modules (membership, chat) on top of A's RUDP.
 * Several peers run inside this one process, each with its own UDP sockets and threads.
 *   build/run:  make test_modules && ./test_modules
 */
#include "router.h"
#include "membership.h"
#include "chat.h"
#include <arpa/inet.h>
#include <stdio.h>

static int g_fail = 0;
#define CHECK(c, ...) do { if (!(c)) { printf("    FAIL %s:%d: ", __FILE__, __LINE__); printf(__VA_ARGS__); printf("\n"); g_fail++; } } while (0)
#define WAIT_UNTIL(cond, ms) ({ int64_t _e = now_ms() + (ms); int _ok = 0; while (now_ms() < _e) { if (cond) { _ok = 1; break; } sleep_ms(20); } _ok || (cond); })

/* ---------------------------------------------------------------- a test peer */
#define MAXEV 64
typedef struct { uint32_t id; int kind; int reason; } ev_t;           /* kind 0 = join, 1 = leave */
typedef struct tpeer {
    char name[16]; uint32_t id; rudp_t *r; router_t rt; membership_t m; chat_t chat;
    pthread_mutex_t mu; ev_t ev[MAXEV]; int nev;
    uint32_t from[8]; int nfrom; int seq[8][1024]; int cnt[8];            /* received chat: per sender list of numbers */
    int dup_or_disorder;
    struct { uint32_t id; struct sockaddr_in a; } kn[32]; int nkn;     /* like main.c: remember addresses to forget channels */
} tpeer_t;

static void on_j(uint32_t id, void *a) {
    tpeer_t *p = a;
    struct sockaddr_in ad;
    int have = membership_addr(&p->m, id, &ad);
    pthread_mutex_lock(&p->mu);
    if (p->nev < MAXEV) p->ev[p->nev++] = (ev_t){ id, 0, 0 };
    if (have && p->nkn < 32) { p->kn[p->nkn].id = id; p->kn[p->nkn].a = ad; p->nkn++; }
    pthread_mutex_unlock(&p->mu);
}
static void on_l(uint32_t id, int why, void *a) {
    tpeer_t *p = a;
    pthread_mutex_lock(&p->mu);
    if (p->nev < MAXEV) p->ev[p->nev++] = (ev_t){ id, 1, why };
    for (int i = 0; i < p->nkn; i++) if (p->kn[i].id == id) { rudp_forget(p->r, &p->kn[i].a); p->kn[i] = p->kn[--p->nkn]; break; }
    pthread_mutex_unlock(&p->mu);
}
static int count_ev(tpeer_t *p, uint32_t id, int kind, int reason) {
    int n = 0;
    pthread_mutex_lock(&p->mu);
    for (int i = 0; i < p->nev; i++) if (p->ev[i].id == id && p->ev[i].kind == kind && (reason < 0 || p->ev[i].reason == reason)) n++;
    pthread_mutex_unlock(&p->mu);
    return n;
}

static void on_text(uint32_t sender, const char *text, void *a) {
    tpeer_t *p = a;
    int n = atoi(text);
    pthread_mutex_lock(&p->mu);
    int k; for (k = 0; k < p->nfrom && p->from[k] != sender; k++) { }
    if (k == p->nfrom && p->nfrom < 8) p->from[p->nfrom++] = sender;
    if (k < 8 && p->cnt[k] < 1024) {
        if (p->cnt[k] > 0 && p->seq[k][p->cnt[k] - 1] + 1 != n) p->dup_or_disorder++;     /* must be consecutive */
        p->seq[k][p->cnt[k]++] = n;
    }
    pthread_mutex_unlock(&p->mu);
}
static int received_from(tpeer_t *p, uint32_t sender) {
    int n = 0;
    pthread_mutex_lock(&p->mu);
    for (int k = 0; k < p->nfrom; k++) if (p->from[k] == sender) n = p->cnt[k];
    pthread_mutex_unlock(&p->mu);
    return n;
}

static tpeer_t *peer_new_port(const char *name, uint32_t id, int with_membership, int port) {
    tpeer_t *p = calloc(1, sizeof *p);
    snprintf(p->name, sizeof p->name, "%s", name);
    p->id = id ? id : new_peer_id();
    pthread_mutex_init(&p->mu, NULL);
    p->r = rudp_open("127.0.0.1", port, p->id);
    if (!p->r) { printf("cannot open rudp on port %d\n", port); exit(1); }
    router_init(&p->rt, p->r, p->id);
    membership_init(&p->m);
    membership_on_join(&p->m, on_j, p);
    membership_on_leave(&p->m, on_l, p);
    if (with_membership && membership_start(&p->m, p->id, name, rudp_port(p->r), 0, NULL, 0) != 0) { printf("membership start failed\n"); exit(1); }
    chat_start(&p->chat, &p->rt, &p->m, p->id, on_text, p);
    return p;
}
static tpeer_t *peer_new(const char *name, uint32_t id, int with_membership) { return peer_new_port(name, id, with_membership, 0); }
static void peer_free(tpeer_t *p, int graceful) {
    chat_stop(&p->chat);
    membership_stop(&p->m, graceful);
    rudp_close(p->r);
    free(p);
}

/* ---------------------------------------------------------------- tests */
static void test_membership(void) {
    printf("RUN  membership: join, graceful leave (no resurrection), crash, restart\n");
    tpeer_t *a = peer_new("alice", 0, 1), *b = peer_new("bob", 0, 1), *c = peer_new("carol", 0, 1);
    CHECK(membership_wait_for_peers(&a->m, 2, 5000), "alice did not see bob and carol");
    CHECK(membership_wait_for_peers(&b->m, 2, 5000), "bob did not see alice and carol");
    CHECK(count_ev(a, b->id, 0, -1) == 1 && count_ev(a, c->id, 0, -1) == 1, "each join must be reported exactly once");

    /* graceful leave: removed immediately, reported as GRACEFUL, and NOT re-added by a late heartbeat */
    uint32_t cid = c->id;
    peer_free(c, 1);
    CHECK(WAIT_UNTIL(count_ev(a, cid, 1, LEAVE_GRACEFUL) == 1, 2000), "graceful leave not detected quickly");
    sleep_ms(4500);                                      /* longer than the peer timeout: a resurrected peer would show up */
    struct sockaddr_in tmp;
    CHECK(!membership_addr(&a->m, cid, &tmp), "departed peer came back (resurrection)");
    CHECK(count_ev(a, cid, 0, -1) == 1, "departed peer was reported as joined again");
    CHECK(count_ev(a, cid, 1, LEAVE_TIMEOUT) == 0, "graceful leave must not later produce a timeout");

    /* crash: heartbeats just stop (no LEAVE). Detected by timeout. */
    uint32_t bid = b->id;
    int64_t t0 = now_ms();
    peer_free(b, 0);
    CHECK(WAIT_UNTIL(count_ev(a, bid, 1, LEAVE_TIMEOUT) == 1, 7000), "crash not detected");
    long dt = (long)(now_ms() - t0);
    printf("    crash detected after %ld ms (timeout is %d ms)\n", dt, PEER_TIMEOUT_MS);
    /* the last heartbeat was sent up to one interval before the crash, so detection may come that much earlier */
    CHECK(dt >= PEER_TIMEOUT_MS - HEARTBEAT_MS - 200 && dt <= PEER_TIMEOUT_MS + 1500, "crash detection time %ld ms is off", dt);

    /* restart: same id, new session => reported as LEAVE_RESTART followed by a new join */
    tpeer_t *d1 = peer_new("dave", 424242, 1);
    CHECK(WAIT_UNTIL(count_ev(a, 424242, 0, -1) == 1, 5000), "dave did not join");
    peer_free(d1, 0);
    tpeer_t *d2 = peer_new("dave", 424242, 1);
    CHECK(WAIT_UNTIL(count_ev(a, 424242, 1, LEAVE_RESTART) == 1, 6000), "restart not reported");
    CHECK(WAIT_UNTIL(count_ev(a, 424242, 0, -1) == 2, 3000), "restarted peer not re-joined");
    peer_free(d2, 1);
    peer_free(a, 1);
}

static void test_chat_under_loss(void) {
    printf("RUN  chat: 3 senders x 200 msgs, 20%% loss + 10%% duplicates + 20%% reordering\n");
    enum { N = 200 };
    tpeer_t *p[3];
    p[0] = peer_new("p0", 0, 1); p[1] = peer_new("p1", 0, 1); p[2] = peer_new("p2", 0, 1);
    for (int i = 0; i < 3; i++) CHECK(membership_wait_for_peers(&p[i]->m, 2, 8000), "peer %d did not discover the others", i);
    for (int i = 0; i < 3; i++) rudp_set_sim(p[i]->r, 0.20, 0.10, 0.20);
    int64_t t0 = now_ms();
    for (int n = 0; n < N; n++)
        for (int i = 0; i < 3; i++) { char t[16]; snprintf(t, sizeof t, "%d", n); chat_send(&p[i]->chat, t); }
    int ok = WAIT_UNTIL(({ int all = 1; for (int i = 0; i < 3; i++) for (int j = 0; j < 3; j++) if (i != j && received_from(p[i], p[j]->id) != N) all = 0; all; }), 90000);
    printf("    all delivered=%d in %.1fs\n", ok, (double)(now_ms() - t0) / 1000.0);
    for (int i = 0; i < 3; i++) {
        long retx; rudp_stats(p[i]->r, NULL, &retx, NULL, NULL, NULL);
        long dl, du, re; chat_stats(&p[i]->chat, NULL, &dl, &du, &re);
        printf("    p%d: retransmissions=%ld  chat stats: delivered=%ld duplicates=%ld reordered=%ld\n", i, retx, dl, du, re);
        for (int j = 0; j < 3; j++) if (i != j) CHECK(received_from(p[i], p[j]->id) == N, "p%d got %d of %d messages from p%d", i, received_from(p[i], p[j]->id), N, j);
        CHECK(p[i]->dup_or_disorder == 0, "p%d saw %d duplicate/out-of-order deliveries", i, p[i]->dup_or_disorder);
    }
    for (int i = 0; i < 3; i++) peer_free(p[i], 1);
}

/* many brand-new senders: the sender table must not run out (the original code dropped everything from every new
   sender once 64 different senders had ever been seen), and the first two messages of a new sender must arrive
   complete and in order */
#define MS 400
static struct { uint32_t id; int n, order_ok; } ms[MS];
static int nms;
static pthread_mutex_t ms_mu = PTHREAD_MUTEX_INITIALIZER;
static void on_text_many(uint32_t sender, const char *text, void *a) {
    (void)a;
    pthread_mutex_lock(&ms_mu);
    int k; for (k = 0; k < nms && ms[k].id != sender; k++) { }
    if (k == nms && nms < MS) { ms[nms].id = sender; ms[nms].order_ok = 1; nms++; }
    if (k < MS) { if (atoi(text) != ms[k].n) ms[k].order_ok = 0; ms[k].n++; }
    pthread_mutex_unlock(&ms_mu);
}
static int ms_count(uint32_t id, int *order_ok) {
    int n = 0;
    pthread_mutex_lock(&ms_mu);
    for (int k = 0; k < nms; k++) if (ms[k].id == id) { n = ms[k].n; *order_ok = ms[k].order_ok; }
    pthread_mutex_unlock(&ms_mu);
    return n;
}

static void test_many_senders(void) {
    printf("RUN  chat: 300 new senders, first two messages of each must arrive in order\n");
    enum { T = 300 };
    membership_t mem; memset(&mem, 0, sizeof mem); membership_init(&mem);      /* never started: nobody counts as a live member */
    rudp_t *r = rudp_open("127.0.0.1", 0, 1);
    router_t rt; router_init(&rt, r, 1);
    chat_t chat; chat_start(&chat, &rt, &mem, 1, on_text_many, NULL);
    struct sockaddr_in to = { .sin_family = AF_INET, .sin_port = htons((uint16_t)rudp_port(r)) };
    inet_pton(AF_INET, "127.0.0.1", &to.sin_addr);
    int lost = 0, disorder = 0;
    for (int i = 0; i < T; i++) {
        uint32_t id = 5000 + (uint32_t)i;
        rudp_t *snd = rudp_open("127.0.0.1", 20000 + i, id);      /* distinct ports: see test_restart_same_port */
        if (!snd) { lost++; continue; }
        router_t srt; router_init(&srt, snd, id);
        uint8_t p0[5] = { 0, 0, 0, 0, '0' }, p1[5] = { 0, 0, 0, 1, '1' };
        router_send(&srt, &to, STREAM_CHAT, MSG_CHAT, p0, 5);
        router_send(&srt, &to, STREAM_CHAT, MSG_CHAT, p1, 5);
        int ord = 1, got = 0;
        WAIT_UNTIL((got = ms_count(id, &ord)) == 2, 3000);
        if (got != 2) lost++;
        if (!ord) disorder++;
        rudp_close(snd);
    }
    CHECK(lost == 0, "%d of %d new senders lost messages", lost, T);
    CHECK(disorder == 0, "%d senders were delivered out of order", disorder);
    chat_stop(&chat);
    rudp_close(r);
}


static int send_numbers(tpeer_t *from, int first, int n) { for (int i = 0; i < n; i++) { char t[16]; snprintf(t, sizeof t, "%d", first + i); chat_send(&from->chat, t); } return first + n; }

/* A peer that leaves and comes back on the SAME port (the demo: close a terminal, start it again).
   RUDP keeps sequence numbers per (ip, port); the peers must forget the old state when the old instance leaves,
   otherwise the new instance's messages look like old duplicates. */
static void test_restart_same_port(void) {
    printf("RUN  restart on the same port: after a graceful leave, and after a crash (+ detection time)\n");
    const int PORT = 21500;
    tpeer_t *a = peer_new("alice", 0, 1);
    int next_a = 0;
    for (int round = 0; round < 3; round++) {                 /* round 0 = first start, 1 = after LEAVE, 2 = after crash */
        tpeer_t *d = peer_new_port("dave", 0, 1, PORT);
        CHECK(WAIT_UNTIL(count_ev(a, d->id, 0, -1) == 1, 6000), "round %d: dave not discovered", round);
        CHECK(membership_wait_for_peers(&d->m, 1, 6000), "round %d: dave did not discover alice", round);
        next_a = send_numbers(a, next_a, 5);                  /* alice -> dave */
        send_numbers(d, 0, 5);                                /* dave -> alice */
        int ok1 = WAIT_UNTIL(received_from(d, a->id) >= 5, 5000);
        int ok2 = WAIT_UNTIL(received_from(a, d->id) == 5, 5000);
        CHECK(ok1 && ok2, "round %d: chat after restart failed (dave got %d/5 from alice, alice got %d/5 from dave)", round, received_from(d, a->id), received_from(a, d->id));
        uint32_t did = d->id;
        if (round == 0) { peer_free(d, 1); CHECK(WAIT_UNTIL(count_ev(a, did, 1, LEAVE_GRACEFUL) == 1, 3000), "graceful leave not seen"); }
        else if (round == 1) { peer_free(d, 0); CHECK(WAIT_UNTIL(count_ev(a, did, 1, LEAVE_TIMEOUT) == 1, 7000), "crash not seen"); sleep_ms(300); }
        else peer_free(d, 1);
    }
    peer_free(a, 1);
}

int main(void) {
    test_membership();
    test_chat_under_loss();
    test_many_senders();
    test_restart_same_port();
    printf(g_fail ? "\n%d CHECK(S) FAILED\n" : "\nALL MODULE TESTS PASSED\n", g_fail);
    return g_fail ? 1 : 0;
}
