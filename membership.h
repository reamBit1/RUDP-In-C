/* membership.h - Module 1: peer discovery, heartbeat, join/leave/crash detection (Member B) */
#ifndef MEMBERSHIP_H
#define MEMBERSHIP_H
#include "common.h"

#define LEAVE_GRACEFUL 0
#define LEAVE_TIMEOUT  1
#define LEAVE_RESTART  2

typedef struct {
    uint32_t id;
    char name[32];
    struct sockaddr_in addr;     /* rudp address of this peer */
} peer_info_t;

typedef void (*join_cb)(uint32_t id, void *arg);
typedef void (*leave_cb)(uint32_t id, int reason, void *arg);

typedef struct {
    uint32_t id, session;
    char name[32];
    int rudp_port;
    int fd;
    int broadcast_mode;
    char known[8][64];
    int nknown;
    struct { int used; peer_info_t info; uint32_t session; int64_t last_seen; } peers[MAX_PEERS];
    /* tombstones: peers that said LEAVE. A late heartbeat of that session is ignored so the peer
       cannot "come back" for a few seconds (UDP may reorder packets). */
    struct { uint32_t id, session; int64_t until; } left[MAX_PEERS];
    int next_left;
    int inited;
    pthread_mutex_t mu;
    pthread_cond_t cv;
    join_cb jcb[4]; void *jarg[4]; int njcb;
    leave_cb lcb[4]; void *larg[4]; int nlcb;
    int running;                       /* accessed with __atomic builtins */
    int my_disc_port;
    pthread_t rx, hb;
} membership_t;

/* Prepares the locks. Call once BEFORE registering callbacks (membership_on_* and membership_start call it
   themselves if you forget, as long as the struct was zero-initialised, e.g. a static variable). */
void membership_init(membership_t *m);

/* mode: "localhost" or "broadcast". known = extra hosts to send heartbeats to */
int  membership_start(membership_t *m, uint32_t id, const char *name, int rudp_port,
                      int broadcast_mode, const char **known, int nknown);
void membership_stop(membership_t *m, int graceful);
void membership_on_join(membership_t *m, join_cb cb, void *arg);
void membership_on_leave(membership_t *m, leave_cb cb, void *arg);
int  membership_peers(membership_t *m, peer_info_t *out, int max);
int  membership_addr(membership_t *m, uint32_t id, struct sockaddr_in *out);
void membership_name(membership_t *m, uint32_t id, char *out, size_t n);
int  membership_wait_for_peers(membership_t *m, int n, int timeout_ms);
uint32_t new_peer_id(void);

#endif
