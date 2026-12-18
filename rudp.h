/* rudp.h - Reliable UDP (Member A's protocol, packaged as a thread-safe library).
   Selective repeat window, ACKs, retransmission, streams. No congestion control. */
#ifndef RUDP_H
#define RUDP_H

#include <stdint.h>
#include <stddef.h>
#include <netinet/in.h>

typedef struct rudp rudp_t;

/* called for every complete message that arrives */
typedef void (*rudp_recv_cb)(const struct sockaddr_in *from, int stream,
                             const uint8_t *data, size_t len, void *arg);

rudp_t *rudp_open(const char *host, int port, uint32_t my_id);   /* port 0 = any free port */
int     rudp_port(rudp_t *r);
void    rudp_on_message(rudp_t *r, rudp_recv_cb cb, void *arg);

/* blocking: returns 0 when the whole message is ACKed, -1 on failure */
int  rudp_send(rudp_t *r, const struct sockaddr_in *to, int stream, const uint8_t *data, size_t len);
/* non-blocking: copies data and a per (peer,stream) thread sends it. returns 0 if queued */
int  rudp_send_async(rudp_t *r, const struct sockaddr_in *to, int stream, const uint8_t *data, size_t len);

void rudp_forget(rudp_t *r, const struct sockaddr_in *peer);     /* peer left: drop its channels */
void rudp_set_loss(rudp_t *r, double loss);                      /* simulate packet loss (0..1) */
void rudp_set_sim(rudp_t *r, double loss, double dup, double reorder);   /* A's simulator: loss, duplication, reordering (0..1) */
void rudp_stats(rudp_t *r, long *sent, long *retx, long *dropped, long *dup_rx, long *bad);
void rudp_close(rudp_t *r);

#endif
