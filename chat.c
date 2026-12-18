/* chat.c
 * Har sender ke messages ke upar ek sequence number hota hai. Receiver agle expected number ka
 * intezar karta hai; aage wale messages holdback buffer me rakhta hai; purane (duplicate) drop.
 * Agar gap 3 s tak band na ho to usko skip kar dete hain (peer shayad gir gaya).
 *
 * In English: every sender numbers its messages 0,1,2,... The receiver keeps, per sender, "the next number I
 * expect". A message with that number is delivered at once (and any buffered successors with it); a higher
 * number waits in a hold-back buffer; a lower number is a duplicate and is dropped. If a gap stays open for
 * 3 s (the sender probably crashed) it is skipped. Loss is repaired by the transport (RUDP), so chat itself
 * needs no retransmission. This relies on RUDP delivering the messages of one stream in order, which the
 * integrated rudp.c guarantees (stream S is always handled by worker S % 8).
 */
#include "chat.h"

#define GAP_TIMEOUT_MS 3000

static void clear_sender(chat_sender_t *s) {                /* free held messages, reset the slot */
    for (int i = 0; i < HOLDBACK; i++) if (s->hold[i].used) free(s->hold[i].text);
    memset(s, 0, sizeof(chat_sender_t));
}

/* Finds the receive state of one sender, creating it on first contact. The table has MAX_PEERS slots; when it is
   full, a slot of a sender that is no longer in the group is recycled (the original code silently dropped all
   messages of every new sender once 64 different senders had ever been seen). */
static chat_sender_t *find_sender(chat_t *c, uint32_t id) {
    for (int i = 0; i < MAX_PEERS; i++) if (c->senders[i].used && c->senders[i].id == id) return &c->senders[i];
    for (int i = 0; i < MAX_PEERS; i++)
        if (!c->senders[i].used) { clear_sender(&c->senders[i]); c->senders[i].used = 1; c->senders[i].id = id; return &c->senders[i]; }
    if (c->mem) {
        for (int i = 0; i < MAX_PEERS; i++) {
            struct sockaddr_in tmp;
            if (!membership_addr(c->mem, c->senders[i].id, &tmp)) {      /* sender left the group: reuse its slot */
                clear_sender(&c->senders[i]); c->senders[i].used = 1; c->senders[i].id = id; return &c->senders[i];
            }
        }
    }
    return NULL;
}

/* caller holds c->mu. delivers everything that is now in order; callbacks are collected to run after unlock */
typedef struct { uint32_t sender; char *text; } out_t;

static int drain(chat_t *c, chat_sender_t *s, out_t *out, int max) {
    int n = 0;
    for (;;) {
        int found = -1;
        for (int i = 0; i < HOLDBACK; i++) if (s->hold[i].used && s->hold[i].seq == s->expected) { found = i; break; }
        if (found < 0 || n >= max) break;
        out[n].sender = s->id; out[n].text = s->hold[found].text; n++;
        s->hold[found].used = 0;
        s->expected++;
        c->delivered++;
    }
    s->gap_since = 0;
    for (int i = 0; i < HOLDBACK; i++) if (s->hold[i].used) { s->gap_since = now_ms(); break; }
    return n;
}

static void run_out(chat_t *c, out_t *out, int n) {
    for (int i = 0; i < n; i++) {
        if (c->cb) c->cb(out[i].sender, out[i].text, c->cb_arg);
        free(out[i].text);
    }
}

static void on_chat(const struct sockaddr_in *from, const msg_t *m, void *arg) {
    (void)from;
    chat_t *c = arg;
    if (m->len < 4) return;
    uint32_t seq = get32(m->payload);
    size_t tl = m->len - 4;
    out_t out[HOLDBACK + 1];
    int n = 0;

    pthread_mutex_lock(&c->mu);
    chat_sender_t *s = find_sender(c, m->sender);
    if (!s) { pthread_mutex_unlock(&c->mu); return; }
    if (!s->started) { s->started = 1; s->expected = seq; }     /* late joiner: pehle ka history nahi */
    if (seq < s->expected) {
        c->duplicates++;
    } else if (seq - s->expected >= HOLDBACK) {
        /* bohot aage, ignore */
    } else {
        int dup = 0, slot = -1;
        for (int i = 0; i < HOLDBACK; i++) {
            if (s->hold[i].used && s->hold[i].seq == seq) dup = 1;
            if (!s->hold[i].used && slot < 0) slot = i;
        }
        if (dup) c->duplicates++;
        else if (slot >= 0) {
            char *t = malloc(tl + 1);
            memcpy(t, m->payload + 4, tl);
            t[tl] = 0;
            s->hold[slot].used = 1; s->hold[slot].seq = seq; s->hold[slot].text = t;
            if (seq != s->expected) c->reordered++;
            n = drain(c, s, out, HOLDBACK);
        }
    }
    pthread_mutex_unlock(&c->mu);
    run_out(c, out, n);
}

static void *tick_loop(void *arg) {
    chat_t *c = arg;
    while (__atomic_load_n(&c->running, __ATOMIC_ACQUIRE)) {
        sleep_ms(500);
        out_t out[HOLDBACK + 1];
        int n = 0;
        pthread_mutex_lock(&c->mu);
        for (int i = 0; i < MAX_PEERS && n == 0; i++) {
            chat_sender_t *s = &c->senders[i];
            if (!s->used || !s->gap_since || now_ms() - s->gap_since < GAP_TIMEOUT_MS) continue;
            uint32_t low = 0xFFFFFFFFu;                      /* gap skip: sabse chota held seq lo */
            for (int k = 0; k < HOLDBACK; k++) if (s->hold[k].used && s->hold[k].seq < low) low = s->hold[k].seq;
            s->expected = low;
            n = drain(c, s, out, HOLDBACK);
        }
        pthread_mutex_unlock(&c->mu);
        run_out(c, out, n);
    }
    return NULL;
}

void chat_start(chat_t *c, router_t *r, membership_t *m, uint32_t my_id, chat_cb cb, void *arg) {
    memset(c, 0, sizeof(*c));
    c->router = r; c->mem = m; c->my_id = my_id; c->cb = cb; c->cb_arg = arg;
    pthread_mutex_init(&c->mu, NULL);
    router_register(r, MSG_CHAT, on_chat, c);
    __atomic_store_n(&c->running, 1, __ATOMIC_RELEASE);
    pthread_create(&c->tick, NULL, tick_loop, c);
}

void chat_stop(chat_t *c) {
    __atomic_store_n(&c->running, 0, __ATOMIC_RELEASE);
    pthread_join(c->tick, NULL);
    pthread_mutex_lock(&c->mu);
    for (int i = 0; i < MAX_PEERS; i++) clear_sender(&c->senders[i]);
    pthread_mutex_unlock(&c->mu);
}

void chat_send(chat_t *c, const char *text) {
    size_t tl = strlen(text);
    if (tl > 1000) tl = 1000;
    uint8_t pl[1004];
    pthread_mutex_lock(&c->mu);
    uint32_t seq = c->my_seq++;
    c->sent++;
    pthread_mutex_unlock(&c->mu);
    put32(pl, seq);
    memcpy(pl + 4, text, tl);
    peer_info_t peers[MAX_PEERS];
    int n = membership_peers(c->mem, peers, MAX_PEERS);
    for (int i = 0; i < n; i++) router_send(c->router, &peers[i].addr, STREAM_CHAT, MSG_CHAT, pl, 4 + tl);
}

void chat_stats(chat_t *c, long *sent, long *delivered, long *duplicates, long *reordered) {
    pthread_mutex_lock(&c->mu);
    if (sent) *sent = c->sent;
    if (delivered) *delivered = c->delivered;
    if (duplicates) *duplicates = c->duplicates;
    if (reordered) *reordered = c->reordered;
    pthread_mutex_unlock(&c->mu);
}
