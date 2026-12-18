/* router.h - ek hi rudp callback ko alag alag modules tak pohanchata hai (type ke hisab se) */
#ifndef ROUTER_H
#define ROUTER_H
#include "common.h"
#include "rudp.h"

typedef struct {
    uint8_t type;
    uint32_t sender;
    const uint8_t *payload;      /* chunk bytes (blob) are the tail of the payload */
    size_t len;
} msg_t;

typedef void (*handler_fn)(const struct sockaddr_in *from, const msg_t *m, void *arg);

#define MAX_HANDLERS 4
typedef struct router {
    rudp_t *rudp;
    uint32_t my_id;
    handler_fn fn[256][MAX_HANDLERS];
    void *arg[256][MAX_HANDLERS];
    int nh[256];
    pthread_mutex_t mu;                    /* protects the handler table (registered while messages may already arrive) */
} router_t;

void router_init(router_t *r, rudp_t *rudp, uint32_t my_id);
void router_register(router_t *r, int type, handler_fn fn, void *arg);
int  router_send(router_t *r, const struct sockaddr_in *to, int stream, int type,
                 const uint8_t *payload, size_t len);

/* message = version(1) type(1) sender(4) payload_len(4) payload. Heartbeats use this too */
size_t msg_encode(uint8_t *buf, int type, uint32_t sender, const uint8_t *payload, size_t len);
int    msg_decode(const uint8_t *data, size_t len, msg_t *out);

#endif
