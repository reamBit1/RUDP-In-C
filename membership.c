/* membership.c - MODULE 1: peer discovery and membership (Member B)
 *
 * Every peer sends a HEARTBEAT every second ("I'm alive": session, RUDP port, name).
 *   - localhost mode: heartbeats go to ports 50000..50059 on 127.0.0.1 (many peers on one PC)
 *   - broadcast mode: heartbeats go to 255.255.255.255:50000 (+ any --known hosts) on a real LAN
 * Every peer listens, keeps a table of who is alive, and tells other modules through callbacks:
 *   join     a new peer appeared
 *   leave    reason LEAVE_GRACEFUL (it said LEAVE), LEAVE_TIMEOUT (silent for 3.5 s = crashed),
 *            LEAVE_RESTART (same id, new session: the program was restarted)
 * Discovery uses plain UDP (not RUDP): heartbeats are repeated every second, so losing one is harmless,
 * and LEAVE is sent 3 times for the same reason.
 */
#define _GNU_SOURCE
#include "membership.h"
#include "router.h"
#include <sys/socket.h>
#include <arpa/inet.h>
#include <unistd.h>

uint32_t new_peer_id(void) {
    FILE *f = fopen("/dev/urandom", "rb");
    uint32_t v = 0;
    if (f) { if (fread(&v, 4, 1, f) != 1) v = 0; fclose(f); }
    if (v == 0) v = (uint32_t)time(NULL) ^ (uint32_t)getpid() << 16;
    return v ? v : 1;
}

void membership_init(membership_t *m) {
    if (m->inited) return;
    memset(m, 0, sizeof(*m));
    pthread_mutex_init(&m->mu, NULL);
    cond_init_mono(&m->cv);
    m->inited = 1;
}

/* ---------------------------------------------------------------- sending */
static void send_heartbeat_to(membership_t *m, const struct sockaddr_in *to) {
    uint8_t pl[64], pkt[128];
    size_t nl = strlen(m->name);
    put32(pl, m->session);
    put16(pl + 4, (uint16_t)m->rudp_port);
    pl[6] = (uint8_t)nl;
    memcpy(pl + 7, m->name, nl);
    size_t n = msg_encode(pkt, MSG_HEARTBEAT, m->id, pl, 7 + nl);
    sendto(m->fd, pkt, n, 0, (const struct sockaddr *)to, sizeof(*to));
}

static void send_leave_to(membership_t *m, const struct sockaddr_in *to) {
    uint8_t pl[4], pkt[32];
    put32(pl, m->session);                              /* session lets receivers ignore stale LEAVEs */
    size_t n = msg_encode(pkt, MSG_LEAVE, m->id, pl, 4);
    sendto(m->fd, pkt, n, 0, (const struct sockaddr *)to, sizeof(*to));
}

static void send_one(membership_t *m, int type, const struct sockaddr_in *to) {
    if (type == MSG_HEARTBEAT) send_heartbeat_to(m, to);
    else send_leave_to(m, to);
}

static void send_to_all(membership_t *m, int type) {
    struct sockaddr_in a;
    memset(&a, 0, sizeof(a));
    a.sin_family = AF_INET;
    if (!m->broadcast_mode) {
        inet_pton(AF_INET, "127.0.0.1", &a.sin_addr);
        for (int p = DISCOVERY_PORT; p < DISCOVERY_PORT + DISCOVERY_SPAN; p++) {
            if (p == m->my_disc_port) continue;
            a.sin_port = htons((uint16_t)p);
            send_one(m, type, &a);
        }
    } else {
        a.sin_port = htons(DISCOVERY_PORT);
        inet_pton(AF_INET, "255.255.255.255", &a.sin_addr);
        send_one(m, type, &a);
    }
    for (int i = 0; i < m->nknown; i++) {               /* Wi-Fi networks that block broadcast: send directly */
        if (inet_pton(AF_INET, m->known[i], &a.sin_addr) != 1) continue;
        a.sin_port = htons(DISCOVERY_PORT);
        send_one(m, type, &a);
    }
}

/* ---------------------------------------------------------------- callbacks (fired WITHOUT the lock) */
static void fire_join(membership_t *m, uint32_t id) {
    join_cb cb[4]; void *arg[4]; int n;
    pthread_mutex_lock(&m->mu);
    n = m->njcb; memcpy(cb, m->jcb, sizeof(cb)); memcpy(arg, m->jarg, sizeof(arg));
    pthread_mutex_unlock(&m->mu);
    for (int i = 0; i < n; i++) cb[i](id, arg[i]);
}
static void fire_leave(membership_t *m, uint32_t id, int why) {
    leave_cb cb[4]; void *arg[4]; int n;
    pthread_mutex_lock(&m->mu);
    n = m->nlcb; memcpy(cb, m->lcb, sizeof(cb)); memcpy(arg, m->larg, sizeof(arg));
    pthread_mutex_unlock(&m->mu);
    for (int i = 0; i < n; i++) cb[i](id, why, arg[i]);
}

/* removes the peer if present; returns 1 if it was there. session!=0 means "only if it matches". */
static int remove_peer(membership_t *m, uint32_t id, uint32_t session, int tombstone, int why) {
    int found = 0;
    pthread_mutex_lock(&m->mu);
    for (int i = 0; i < MAX_PEERS; i++) {
        if (!m->peers[i].used || m->peers[i].info.id != id) continue;
        if (session && m->peers[i].session != session) continue;      /* a stale LEAVE of an older run */
        if (tombstone) {
            int k = m->next_left++ % MAX_PEERS;
            m->left[k].id = id; m->left[k].session = m->peers[i].session; m->left[k].until = now_ms() + 2LL * PEER_TIMEOUT_MS;
        }
        m->peers[i].used = 0;
        found = 1;
    }
    pthread_mutex_unlock(&m->mu);
    if (found) fire_leave(m, id, why);
    return found;
}

/* ---------------------------------------------------------------- receiving */
static void handle_heartbeat(membership_t *m, const msg_t *msg, const struct sockaddr_in *src) {
    if (msg->len < 7) return;
    uint32_t session = get32(msg->payload);
    int port = get16(msg->payload + 4);
    int nl = msg->payload[6];
    if (7 + (size_t)nl > msg->len || nl > 31) return;
    int64_t now = now_ms();
    int is_new = 0, restarted = 0, slot = -1;

    pthread_mutex_lock(&m->mu);                          /* ONE critical section: no lost updates */
    for (int i = 0; i < MAX_PEERS; i++)                  /* late heartbeat of a peer that already said LEAVE */
        if (m->left[i].id == msg->sender && m->left[i].session == session && now < m->left[i].until) {
            pthread_mutex_unlock(&m->mu);
            return;
        }
    int freeslot = -1;
    for (int i = 0; i < MAX_PEERS; i++) {
        if (m->peers[i].used && m->peers[i].info.id == msg->sender) slot = i;
        else if (!m->peers[i].used && freeslot < 0) freeslot = i;
    }
    if (slot >= 0 && m->peers[slot].session != session) {          /* same id, new session: it was restarted */
        m->peers[slot].used = 0;
        restarted = 1;
        slot = -1;
        for (int i = 0; i < MAX_PEERS; i++) if (!m->peers[i].used) { freeslot = i; break; }
    }
    if (slot < 0) {
        if (freeslot < 0) { pthread_mutex_unlock(&m->mu); if (restarted) fire_leave(m, msg->sender, LEAVE_RESTART); return; }
        slot = freeslot;
        m->peers[slot].used = 1;
        is_new = 1;
    }
    peer_info_t *p = &m->peers[slot].info;
    p->id = msg->sender;
    memset(p->name, 0, sizeof(p->name));
    memcpy(p->name, msg->payload + 7, (size_t)nl);
    memset(&p->addr, 0, sizeof(p->addr));
    p->addr.sin_family = AF_INET;
    p->addr.sin_addr = src->sin_addr;                    /* the IP the heartbeat came from ... */
    p->addr.sin_port = htons((uint16_t)port);            /* ... and the RUDP port it advertises */
    m->peers[slot].session = session;
    m->peers[slot].last_seen = now;
    pthread_cond_broadcast(&m->cv);
    pthread_mutex_unlock(&m->mu);

    if (restarted) fire_leave(m, msg->sender, LEAVE_RESTART);
    if (is_new) {
        send_heartbeat_to(m, src);                       /* answer a newcomer at once so it learns about us quickly */
        fire_join(m, msg->sender);
    }
}

static void *rx_loop(void *arg) {
    membership_t *m = arg;
    uint8_t buf[512];
    while (__atomic_load_n(&m->running, __ATOMIC_ACQUIRE)) {
        struct sockaddr_in from;
        socklen_t fl = sizeof(from);
        ssize_t n = recvfrom(m->fd, buf, sizeof(buf), 0, (struct sockaddr *)&from, &fl);
        if (n <= 0) continue;
        msg_t msg;
        if (msg_decode(buf, (size_t)n, &msg) < 0 || msg.sender == m->id) continue;
        if (msg.type == MSG_HEARTBEAT) handle_heartbeat(m, &msg, &from);
        else if (msg.type == MSG_LEAVE) {
            uint32_t session = msg.len >= 4 ? get32(msg.payload) : 0;     /* old peers sent an empty LEAVE */
            remove_peer(m, msg.sender, session, 1, LEAVE_GRACEFUL);
        }
    }
    return NULL;
}

static void *hb_loop(void *arg) {
    membership_t *m = arg;
    int64_t next_hb = 0;
    while (__atomic_load_n(&m->running, __ATOMIC_ACQUIRE)) {
        int64_t now = now_ms();
        if (now >= next_hb) { send_to_all(m, MSG_HEARTBEAT); next_hb = now + HEARTBEAT_MS; }
        /* reaper: a peer that has been silent for PEER_TIMEOUT_MS has crashed */
        uint32_t dead[MAX_PEERS]; int nd = 0;
        now = now_ms();
        pthread_mutex_lock(&m->mu);
        for (int i = 0; i < MAX_PEERS; i++)
            if (m->peers[i].used && now - m->peers[i].last_seen > PEER_TIMEOUT_MS) dead[nd++] = m->peers[i].info.id;
        pthread_mutex_unlock(&m->mu);
        for (int i = 0; i < nd; i++) remove_peer(m, dead[i], 0, 0, LEAVE_TIMEOUT);
        sleep_ms(100);
    }
    return NULL;
}

/* ---------------------------------------------------------------- public API */
int membership_start(membership_t *m, uint32_t id, const char *name, int rudp_port,
                     int broadcast_mode, const char **known, int nknown) {
    membership_init(m);
    m->id = id;
    m->session = new_peer_id();                          /* changes on every program start */
    snprintf(m->name, sizeof(m->name), "%s", name);
    m->rudp_port = rudp_port;
    m->broadcast_mode = broadcast_mode;
    m->nknown = 0;
    for (int i = 0; i < nknown && i < 8; i++) snprintf(m->known[m->nknown++], 64, "%s", known[i]);

    m->fd = socket(AF_INET, SOCK_DGRAM, 0);
    if (m->fd < 0) return -1;
    struct sockaddr_in a;
    memset(&a, 0, sizeof(a));
    a.sin_family = AF_INET;
    if (broadcast_mode) {
        int one = 1;
        setsockopt(m->fd, SOL_SOCKET, SO_REUSEADDR, &one, sizeof(one));
#ifdef SO_REUSEPORT
        setsockopt(m->fd, SOL_SOCKET, SO_REUSEPORT, &one, sizeof(one));
#endif
        setsockopt(m->fd, SOL_SOCKET, SO_BROADCAST, &one, sizeof(one));
        a.sin_addr.s_addr = htonl(INADDR_ANY);
        a.sin_port = htons(DISCOVERY_PORT);
        if (bind(m->fd, (struct sockaddr *)&a, sizeof(a)) < 0) return -1;
        m->my_disc_port = DISCOVERY_PORT;
    } else {
        inet_pton(AF_INET, "127.0.0.1", &a.sin_addr);
        int ok = 0;
        for (int p = DISCOVERY_PORT; p < DISCOVERY_PORT + DISCOVERY_SPAN; p++) {
            a.sin_port = htons((uint16_t)p);
            if (bind(m->fd, (struct sockaddr *)&a, sizeof(a)) == 0) { m->my_disc_port = p; ok = 1; break; }
        }
        if (!ok) { fprintf(stderr, "no free discovery port (max %d peers on one pc)\n", DISCOVERY_SPAN); return -1; }
    }
    struct timeval tv = { 0, 200000 };
    setsockopt(m->fd, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof(tv));
    __atomic_store_n(&m->running, 1, __ATOMIC_RELEASE);
    pthread_create(&m->rx, NULL, rx_loop, m);
    pthread_create(&m->hb, NULL, hb_loop, m);
    return 0;
}

void membership_stop(membership_t *m, int graceful) {
    if (!__atomic_load_n(&m->running, __ATOMIC_ACQUIRE)) return;
    __atomic_store_n(&m->running, 0, __ATOMIC_RELEASE);                                      /* 1) stop heartbeats first, so none can follow our LEAVE */
    pthread_join(m->rx, NULL);
    pthread_join(m->hb, NULL);
    if (graceful) for (int i = 0; i < LEAVE_REPEATS; i++) { send_to_all(m, MSG_LEAVE); sleep_ms(20); }   /* 2) then say goodbye */
    close(m->fd);
}

void membership_on_join(membership_t *m, join_cb cb, void *arg) {
    membership_init(m);
    pthread_mutex_lock(&m->mu);
    if (m->njcb < 4) { m->jcb[m->njcb] = cb; m->jarg[m->njcb++] = arg; }
    pthread_mutex_unlock(&m->mu);
}
void membership_on_leave(membership_t *m, leave_cb cb, void *arg) {
    membership_init(m);
    pthread_mutex_lock(&m->mu);
    if (m->nlcb < 4) { m->lcb[m->nlcb] = cb; m->larg[m->nlcb++] = arg; }
    pthread_mutex_unlock(&m->mu);
}

int membership_peers(membership_t *m, peer_info_t *out, int max) {
    int n = 0;
    pthread_mutex_lock(&m->mu);
    for (int i = 0; i < MAX_PEERS && n < max; i++)
        if (m->peers[i].used) out[n++] = m->peers[i].info;
    pthread_mutex_unlock(&m->mu);
    return n;
}

int membership_addr(membership_t *m, uint32_t id, struct sockaddr_in *out) {
    int found = 0;
    pthread_mutex_lock(&m->mu);
    for (int i = 0; i < MAX_PEERS; i++)
        if (m->peers[i].used && m->peers[i].info.id == id) { *out = m->peers[i].info.addr; found = 1; break; }
    pthread_mutex_unlock(&m->mu);
    return found;
}

void membership_name(membership_t *m, uint32_t id, char *out, size_t n) {
    snprintf(out, n, "%u", id);
    if (id == m->id) { snprintf(out, n, "%s", m->name); return; }
    pthread_mutex_lock(&m->mu);
    for (int i = 0; i < MAX_PEERS; i++)
        if (m->peers[i].used && m->peers[i].info.id == id) { snprintf(out, n, "%s", m->peers[i].info.name); break; }
    pthread_mutex_unlock(&m->mu);
}

int membership_wait_for_peers(membership_t *m, int n, int timeout_ms) {
    int64_t end = now_ms() + timeout_ms;
    for (;;) {
        peer_info_t tmp[MAX_PEERS];
        if (membership_peers(m, tmp, MAX_PEERS) >= n) return 1;
        if (now_ms() >= end) return 0;
        sleep_ms(50);
    }
}
