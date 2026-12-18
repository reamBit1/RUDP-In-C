/* router.c */
#include "router.h"

size_t msg_encode(uint8_t *buf, int type, uint32_t sender, const uint8_t *payload, size_t len) {
    buf[0] = APP_VERSION;
    buf[1] = (uint8_t)type;
    put32(buf + 2, sender);
    put32(buf + 6, (uint32_t)len);
    if (len) memcpy(buf + APP_HDR_LEN, payload, len);
    return APP_HDR_LEN + len;
}

int msg_decode(const uint8_t *data, size_t len, msg_t *out) {
    if (len < APP_HDR_LEN || data[0] != APP_VERSION) return -1;
    uint32_t plen = get32(data + 6);
    if (APP_HDR_LEN + (size_t)plen > len) return -1;
    out->type = data[1];
    out->sender = get32(data + 2);
    out->payload = data + APP_HDR_LEN;
    out->len = plen;
    return 0;
}

static void on_raw(const struct sockaddr_in *from, int stream, const uint8_t *data, size_t len, void *arg) {
    (void)stream;
    router_t *r = arg;
    msg_t m;
    if (msg_decode(data, len, &m) < 0) return;          /* garbage packet */
    if (m.sender == r->my_id) return;
    handler_fn fn[MAX_HANDLERS]; void *ag[MAX_HANDLERS]; int n;
    pthread_mutex_lock(&r->mu);                         /* copy the handlers, call them WITHOUT the lock */
    n = r->nh[m.type];
    memcpy(fn, r->fn[m.type], sizeof(fn)); memcpy(ag, r->arg[m.type], sizeof(ag));
    pthread_mutex_unlock(&r->mu);
    for (int i = 0; i < n; i++) fn[i](from, &m, ag[i]);
}

void router_init(router_t *r, rudp_t *rudp, uint32_t my_id) {
    memset(r, 0, sizeof(*r));
    pthread_mutex_init(&r->mu, NULL);
    r->rudp = rudp;
    r->my_id = my_id;
    rudp_on_message(rudp, on_raw, r);
}

void router_register(router_t *r, int type, handler_fn fn, void *arg) {
    pthread_mutex_lock(&r->mu);
    if (r->nh[type] < MAX_HANDLERS) {
        r->fn[type][r->nh[type]] = fn;
        r->arg[type][r->nh[type]] = arg;
        r->nh[type]++;
    }
    pthread_mutex_unlock(&r->mu);
}

int router_send(router_t *r, const struct sockaddr_in *to, int stream, int type,
                const uint8_t *payload, size_t len) {
    uint8_t *buf = malloc(APP_HDR_LEN + len);
    if (!buf) return -1;
    size_t n = msg_encode(buf, type, r->my_id, payload, len);
    int rc = rudp_send_async(r->rudp, to, stream, buf, n);
    free(buf);
    return rc;
}
