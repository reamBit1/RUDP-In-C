/* common.h - shared constants and small helpers (sab files yehi use karti hain) */
#ifndef COMMON_H
#define COMMON_H

#include <stdint.h>
#include <stddef.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <pthread.h>
#include <time.h>
#include <netinet/in.h>

/* ---- limits ---- */
#define MAX_PEERS     64
#define MAX_FILES     16
#define MAX_CHUNKS    256            /* 256 chunks x 256 KB = 64 MB max file */
#define MAX_HOLDERS   12
#define FID_LEN       16             /* file id = first 16 hex chars of file hash */
#define HASH_LEN      32
#define CHUNK_SIZE    (256 * 1024)
#define REPLICATION   2              /* every chunk on at least 2 peers */

/* ---- discovery / membership ---- */
#define DISCOVERY_PORT   50000
#define DISCOVERY_SPAN   60          /* localhost mode: max 60 peers on one pc */
#define HEARTBEAT_MS     1000
#define LEAVE_REPEATS    3
#define PEER_TIMEOUT_MS  3500

/* ---- rudp streams ---- */
#define STREAM_CONTROL   0
#define STREAM_CHAT      1
#define STREAM_TRANSFER  2           /* chunk streams are 2..5 */
#define TRANSFER_STREAMS 4

/* ---- application message types (same numbers as the protocol spec) ---- */
#define MSG_HEARTBEAT        0x01
#define MSG_LEAVE            0x04
#define MSG_CHAT             0x10
#define MSG_CATALOG_REQUEST  0x30
#define MSG_CATALOG_REPLY    0x31
#define MSG_HAVE_CHUNK       0x32
#define MSG_STORE_CHUNK      0x40
#define MSG_STORE_OK         0x41
#define MSG_CHUNK_REQUEST    0x42
#define MSG_CHUNK_DATA       0x43
#define MSG_CHUNK_ERROR      0x44

#define APP_VERSION 1
#define APP_HDR_LEN 10               /* version(1) type(1) sender(4) payload_len(4) */

/* ---- tiny helpers ---- */
static inline int64_t now_ms(void) {
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return (int64_t)ts.tv_sec * 1000 + ts.tv_nsec / 1000000;
}

static inline void sleep_ms(int ms) {
    struct timespec ts = { ms / 1000, (long)(ms % 1000) * 1000000L };
    nanosleep(&ts, NULL);
}

/* big-endian (network order) read / write */
static inline void put16(uint8_t *p, uint16_t v) { p[0] = v >> 8; p[1] = (uint8_t)v; }
static inline void put32(uint8_t *p, uint32_t v) {
    p[0] = v >> 24; p[1] = v >> 16; p[2] = v >> 8; p[3] = (uint8_t)v;
}
static inline void put64(uint8_t *p, uint64_t v) { put32(p, (uint32_t)(v >> 32)); put32(p + 4, (uint32_t)v); }
static inline uint16_t get16(const uint8_t *p) { return (uint16_t)((p[0] << 8) | p[1]); }
static inline uint32_t get32(const uint8_t *p) {
    return ((uint32_t)p[0] << 24) | ((uint32_t)p[1] << 16) | ((uint32_t)p[2] << 8) | p[3];
}
static inline uint64_t get64(const uint8_t *p) { return ((uint64_t)get32(p) << 32) | get32(p + 4); }

/* condition variable that uses monotonic clock, wait in milliseconds.
   returns 1 if signalled, 0 if timed out */
static inline void cond_init_mono(pthread_cond_t *cv) {
    pthread_condattr_t at;
    pthread_condattr_init(&at);
    pthread_condattr_setclock(&at, CLOCK_MONOTONIC);
    pthread_cond_init(cv, &at);
    pthread_condattr_destroy(&at);
}

static inline int cond_wait_ms(pthread_cond_t *cv, pthread_mutex_t *mu, int ms) {
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    ts.tv_sec += ms / 1000;
    ts.tv_nsec += (long)(ms % 1000) * 1000000L;
    if (ts.tv_nsec >= 1000000000L) { ts.tv_sec++; ts.tv_nsec -= 1000000000L; }
    return pthread_cond_timedwait(cv, mu, &ts) == 0;
}

#endif
