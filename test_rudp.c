/* test_rudp.c - RUDP ko loss ke saath test karta hai (2 MB transfer, 3 streams ek saath) */
#include "rudp.h"
#include "common.h"
#include "sha256.h"
#include <unistd.h>
#include <arpa/inet.h>

static pthread_mutex_t mu = PTHREAD_MUTEX_INITIALIZER;
static pthread_cond_t cv = PTHREAD_COND_INITIALIZER;
static uint8_t got_hash[8][32];
static int got_count[8];

static void on_msg(const struct sockaddr_in *from, int stream, const uint8_t *d, size_t n, void *arg) {
    (void)from; (void)arg;
    pthread_mutex_lock(&mu);
    sha256_buf(d, n, got_hash[stream]);
    got_count[stream]++;
    pthread_cond_broadcast(&cv);
    pthread_mutex_unlock(&mu);
}

typedef struct { rudp_t *r; struct sockaddr_in to; int stream; uint8_t *data; size_t len; int rc; } job_t;

static void *sender(void *p) {
    job_t *j = p;
    j->rc = rudp_send(j->r, &j->to, j->stream, j->data, j->len);
    return NULL;
}

static int run(double loss, size_t size, int nstreams, double *secs, long *retx) {
    rudp_t *a = rudp_open("127.0.0.1", 0, 1), *b = rudp_open("127.0.0.1", 0, 2);
    rudp_set_loss(a, loss);
    rudp_set_loss(b, loss);
    rudp_on_message(b, on_msg, NULL);
    memset(got_count, 0, sizeof(got_count));
    struct sockaddr_in to = { .sin_family = AF_INET, .sin_port = htons(rudp_port(b)) };
    inet_pton(AF_INET, "127.0.0.1", &to.sin_addr);

    job_t jobs[4]; pthread_t th[4]; uint8_t want[4][32];
    for (int i = 0; i < nstreams; i++) {
        jobs[i] = (job_t){ a, to, i, malloc(size), size, -1 };
        for (size_t k = 0; k < size; k++) jobs[i].data[k] = (uint8_t)(rand() >> 3);
        sha256_buf(jobs[i].data, size, want[i]);
    }
    int64_t t0 = now_ms();
    for (int i = 0; i < nstreams; i++) pthread_create(&th[i], NULL, sender, &jobs[i]);
    for (int i = 0; i < nstreams; i++) pthread_join(th[i], NULL);
    /* wait for delivery */
    pthread_mutex_lock(&mu);
    for (int w = 0; w < 100; w++) {
        int all = 1;
        for (int i = 0; i < nstreams; i++) if (!got_count[i]) all = 0;
        if (all) break;
        cond_wait_ms(&cv, &mu, 100);
    }
    pthread_mutex_unlock(&mu);
    *secs = (now_ms() - t0) / 1000.0;
    int ok = 1;
    pthread_mutex_lock(&mu);                       /* the delivery workers write got_* under this lock */
    for (int i = 0; i < nstreams; i++) {
        if (jobs[i].rc != 0 || got_count[i] != 1 || memcmp(got_hash[i], want[i], 32) != 0) ok = 0;
        free(jobs[i].data);
    }
    pthread_mutex_unlock(&mu);
    long r1; rudp_stats(a, NULL, &r1, NULL, NULL, NULL);
    *retx = r1;
    rudp_close(a);
    rudp_close(b);
    return ok;
}

int main(void) {
    double losses[] = { 0.0, 0.01, 0.05, 0.10, 0.20 };
    int failed = 0;
    printf("loss%%  streams  size(MB)  time(s)  Mbit/s  retx  result\n");
    for (int i = 0; i < 5; i++) {
        double secs; long retx;
        int ok = run(losses[i], 2 * 1024 * 1024, 1, &secs, &retx);
        printf("%5.0f  %7d  %8.1f  %7.2f  %6.1f  %4ld  %s\n", losses[i] * 100, 1, 2.0, secs,
               2.0 * 8 / (secs > 0 ? secs : 0.001), retx, ok ? "PASS" : "FAIL");
        if (!ok) failed = 1;
    }
    double secs; long retx;
    int ok = run(0.05, 1024 * 1024, 3, &secs, &retx);
    printf("%5d  %7d  %8.1f  %7.2f  %6s  %4ld  %s   (3 streams at once, hashes checked)\n",
           5, 3, 3.0, secs, "-", retx, ok ? "PASS" : "FAIL");
    if (!ok) failed = 1;
    printf(failed ? "SOME TESTS FAILED\n" : "ALL RUDP TESTS PASSED\n");
    return failed;
}
