/* rudp_demo.c - Member A's original command-line tool, now running on the integrated library (rudp.c).
 *
 *   ./rudp_demo recv PORT OUTFILE [loss% [dup% [reorder%]]]
 *   ./rudp_demo send IP PORT FILE [loss% [dup% [reorder%]]]     (loss/dup/reorder = network simulator)
 *
 * It sends one whole file as ONE message and the receiver writes it out; CRC-32 of both sides is printed so
 * you can compare them. Same behaviour and output as A's standalone rudp.c, but through the library API.
 */
#include "rudp.h"
#include "common.h"
#include <arpa/inet.h>
#include <semaphore.h>
#include <unistd.h>

static uint32_t make_id(void) { return ((uint32_t)getpid() << 16) ^ (uint32_t)time(NULL) ^ 0x5bd1e995u; }

static uint32_t crc32_of(const uint8_t *p, size_t n) {
    uint32_t c = 0xFFFFFFFFu;
    while (n--) { c ^= *p++; for (int k = 0; k < 8; k++) c = (c >> 1) ^ (0xEDB88320u & (uint32_t)-(int32_t)(c & 1)); }
    return ~c;
}

static sem_t got;
static uint8_t *msg; static size_t msg_len; static struct sockaddr_in msg_from; static int msg_stream;
static void on_msg(const struct sockaddr_in *from, int stream, const uint8_t *data, size_t len, void *arg) {
    (void)arg;
    msg = malloc(len ? len : 1); memcpy(msg, data, len); msg_len = len; msg_from = *from; msg_stream = stream;
    sem_post(&got);
}

int main(int argc, char **argv) {
    int recv_mode = argc >= 4 && !strcmp(argv[1], "recv"), send_mode = argc >= 5 && !strcmp(argv[1], "send");
    if (!recv_mode && !send_mode) { fprintf(stderr, "usage: %s recv PORT OUT [loss%% dup%% reorder%%] | send IP PORT FILE [...]\n", argv[0]); return 2; }
    int o = send_mode ? 5 : 4;                                  /* index of the first optional percentage */
    double loss = argc > o ? atof(argv[o]) / 100 : 0, dup = argc > o + 1 ? atof(argv[o + 1]) / 100 : 0,
           reo = argc > o + 2 ? atof(argv[o + 2]) / 100 : 0;

    if (recv_mode) {
        rudp_t *r = rudp_open("0.0.0.0", atoi(argv[2]), make_id());
        if (!r) { perror("rudp_open"); return 1; }
        rudp_set_sim(r, loss, dup, reo);
        sem_init(&got, 0, 0);
        rudp_on_message(r, on_msg, NULL);
        printf("listening on UDP %s ...\n", argv[2]);
        struct timespec ts; clock_gettime(CLOCK_REALTIME, &ts); ts.tv_sec += 600;
        if (sem_timedwait(&got, &ts) != 0) { puts("nothing received"); return 1; }
        FILE *f = fopen(argv[3], "wb"); fwrite(msg, 1, msg_len, f); fclose(f);
        printf("received %zu bytes from %s:%d stream %d  crc32=%08x\n", msg_len, inet_ntoa(msg_from.sin_addr),
               ntohs(msg_from.sin_port), msg_stream, crc32_of(msg, msg_len));
        sleep_ms(2000);                                         /* linger: keep ACKing resends of the last packets */
        long dup_rx, bad; rudp_stats(r, NULL, NULL, NULL, &dup_rx, &bad);
        printf("dup packets ignored=%ld  bad packets=%ld\n", dup_rx, bad);
        rudp_close(r);
        return 0;
    }

    FILE *f = fopen(argv[4], "rb"); if (!f) { perror("file"); return 1; }
    fseek(f, 0, SEEK_END); long n = ftell(f); fseek(f, 0, SEEK_SET);
    uint8_t *data = malloc(n ? (size_t)n : 1); if (fread(data, 1, (size_t)n, f) != (size_t)n) { perror("read"); return 1; } fclose(f);
    rudp_t *r = rudp_open("0.0.0.0", 0, make_id());
    if (!r) { perror("rudp_open"); return 1; }
    rudp_set_sim(r, loss, dup, reo);
    struct sockaddr_in to; memset(&to, 0, sizeof to);
    to.sin_family = AF_INET; to.sin_port = htons((uint16_t)atoi(argv[3])); to.sin_addr.s_addr = inet_addr(argv[2]);
    printf("sending %ld bytes  crc32=%08x\n", n, crc32_of(data, (size_t)n));
    int64_t t0 = now_ms();
    int rc = rudp_send(r, &to, 0, data, (size_t)n);
    double dt = (double)(now_ms() - t0) / 1000.0;
    if (rc) { printf("FAILED: peer not responding or timeout\n"); rudp_close(r); return 1; }
    long sent, retx, dropped; rudp_stats(r, &sent, &retx, &dropped, NULL, NULL);
    printf("delivered in %.2fs (%.2f MB/s)  packets sent=%ld dropped by simulator=%ld resent=%ld\n", dt, (double)n / (dt > 0 ? dt : 1e-9) / 1e6, sent, dropped, retx);
    rudp_close(r);
    return 0;
}
