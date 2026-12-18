/* chat.h - Module 2: group chat, per-sender order, duplicates removed (Member B) */
#ifndef CHAT_H
#define CHAT_H
#include "router.h"
#include "membership.h"

#define HOLDBACK 64

typedef void (*chat_cb)(uint32_t sender, const char *text, void *arg);

typedef struct {
    int used;
    uint32_t id, expected;
    int started;
    int64_t gap_since;
    struct { int used; uint32_t seq; char *text; } hold[HOLDBACK];
} chat_sender_t;

typedef struct {
    router_t *router;
    membership_t *mem;
    uint32_t my_id, my_seq;
    chat_sender_t senders[MAX_PEERS];
    pthread_mutex_t mu;
    chat_cb cb; void *cb_arg;
    int running;                       /* accessed with __atomic builtins */
    pthread_t tick;
    long sent, delivered, duplicates, reordered;
} chat_t;

void chat_start(chat_t *c, router_t *r, membership_t *m, uint32_t my_id, chat_cb cb, void *arg);
void chat_stop(chat_t *c);
void chat_send(chat_t *c, const char *text);

/* Thread-safe snapshot of the counters (the fields are updated under the chat lock). */
void chat_stats(chat_t *c, long *sent, long *delivered, long *duplicates, long *reordered);

#endif
