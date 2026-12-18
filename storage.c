/* storage.c - Member C, Module 4 (chunking / placement) */
#include "storage.h"
#include "sha256.h"
#include <sys/stat.h>
#include <dirent.h>
#include <unistd.h>
#include <errno.h>

int build_manifest(const char *path, manifest_t *m) {
    FILE *f = fopen(path, "rb");
    if (!f) return -1;
    memset(m, 0, sizeof(*m));
    sha256_ctx whole;
    sha256_init(&whole);
    uint8_t *buf = malloc(CHUNK_SIZE);
    if (!buf) { fclose(f); return -1; }
    uint64_t total = 0;
    uint32_t n = 0;
    for (;;) {
        size_t got = fread(buf, 1, CHUNK_SIZE, f);
        if (got == 0) break;
        if (n >= MAX_CHUNKS) { free(buf); fclose(f); return -2; }     /* file too big */
        sha256_buf(buf, got, m->chunk_hash[n]);
        sha256_update(&whole, buf, got);
        total += got;
        n++;
    }
    free(buf);
    fclose(f);
    if (n == 0) return -1;
    uint8_t fh[32];
    char hex[65];
    sha256_final(&whole, fh);
    memcpy(m->file_hash, fh, 32);
    hash_to_hex(fh, hex);
    memcpy(m->fid, hex, FID_LEN);
    m->fid[FID_LEN] = 0;
    const char *base = strrchr(path, '/');
    snprintf(m->filename, sizeof(m->filename), "%s", base ? base + 1 : path);
    m->size = total;
    m->chunk_size = CHUNK_SIZE;
    m->num_chunks = n;
    return 0;
}

long read_chunk_from_file(const char *path, uint32_t idx, uint32_t chunk_size, uint8_t *buf) {
    FILE *f = fopen(path, "rb");
    if (!f) return -1;
    fseek(f, (long)idx * chunk_size, SEEK_SET);
    long n = (long)fread(buf, 1, chunk_size, f);
    fclose(f);
    return n;
}

int assign_replicas(const char *fid, uint32_t idx, const uint32_t *peer_ids, int npeers,
                    int replication, uint32_t *out) {
    uint8_t score[MAX_PEERS][32];
    int used[MAX_PEERS] = {0};
    if (npeers > MAX_PEERS) npeers = MAX_PEERS;
    for (int i = 0; i < npeers; i++) {
        char key[64];
        int kl = snprintf(key, sizeof(key), "%s:%u:%u", fid, idx, peer_ids[i]);
        sha256_buf((uint8_t *)key, kl, score[i]);
    }
    int k = replication < npeers ? replication : npeers;
    for (int r = 0; r < k; r++) {                    /* har round me sabse bada score uthao */
        int best = -1;
        for (int i = 0; i < npeers; i++)
            if (!used[i] && (best < 0 || memcmp(score[i], score[best], 32) > 0)) best = i;
        used[best] = 1;
        out[r] = peer_ids[best];
    }
    return k;
}

int reassemble_file(uint8_t *const *chunks, const long *lens, const manifest_t *m,
                    const char *out_path, char *msg, size_t msgsz) {
    FILE *f = fopen(out_path, "wb");
    if (!f) { snprintf(msg, msgsz, "cannot open %s", out_path); return -1; }
    sha256_ctx whole;
    sha256_init(&whole);
    for (uint32_t i = 0; i < m->num_chunks; i++) {
        uint8_t h[32];
        if (!chunks[i] || lens[i] <= 0) { snprintf(msg, msgsz, "missing chunk %u", i); fclose(f); return -1; }
        sha256_buf(chunks[i], lens[i], h);
        if (memcmp(h, m->chunk_hash[i], 32) != 0) { snprintf(msg, msgsz, "chunk %u hash mismatch", i); fclose(f); return -1; }
        fwrite(chunks[i], 1, lens[i], f);
        sha256_update(&whole, chunks[i], lens[i]);
    }
    fclose(f);
    uint8_t fh[32];
    char hex[65];
    sha256_final(&whole, fh);
    hash_to_hex(fh, hex);
    if (memcmp(fh, m->file_hash, 32) != 0) { snprintf(msg, msgsz, "final file hash mismatch"); return -1; }
    snprintf(msg, msgsz, "verified OK (sha256=%.16s...)", hex);
    return 0;
}

/* ---------------------------------------------------------- disk store */
static void mkdir_p(const char *path) {
    char tmp[512];
    snprintf(tmp, sizeof(tmp), "%s", path);
    for (char *p = tmp + 1; *p; p++) {
        if (*p == '/') { *p = 0; mkdir(tmp, 0755); *p = '/'; }
    }
    mkdir(tmp, 0755);
}

int store_init(store_t *s, const char *base_dir, uint32_t peer_id) {
    snprintf(s->dir, sizeof(s->dir), "%s/peer_%u/chunks", base_dir, peer_id);
    mkdir_p(s->dir);
    return 0;
}

static void chunk_path(store_t *s, const char *fid, uint32_t idx, char *out, size_t n) {
    snprintf(out, n, "%s/%s_%06u.bin", s->dir, fid, idx);
}

void store_clear(store_t *s) {
    DIR *d = opendir(s->dir);
    if (!d) return;
    struct dirent *e;
    while ((e = readdir(d))) {
        size_t l = strlen(e->d_name);
        if (l > 4 && strcmp(e->d_name + l - 4, ".bin") == 0) {
            char p[1100];
            snprintf(p, sizeof(p), "%s/%s", s->dir, e->d_name);
            unlink(p);
        }
    }
    closedir(d);
}

int store_has(store_t *s, const char *fid, uint32_t idx) {
    char p[600];
    chunk_path(s, fid, idx, p, sizeof(p));
    return access(p, F_OK) == 0;
}

int store_put(store_t *s, const char *fid, uint32_t idx, const uint8_t *data, size_t len) {
    char p[600], tmp[620];
    chunk_path(s, fid, idx, p, sizeof(p));
    snprintf(tmp, sizeof(tmp), "%s.tmp%lu", p, (unsigned long)pthread_self());
    FILE *f = fopen(tmp, "wb");
    if (!f) return -1;
    size_t w = fwrite(data, 1, len, f);
    fclose(f);
    if (w != len) { unlink(tmp); return -1; }
    return rename(tmp, p);                                   /* atomic: half chunk kabhi visible nahi */
}

uint8_t *store_get(store_t *s, const char *fid, uint32_t idx, size_t *len) {
    char p[600];
    chunk_path(s, fid, idx, p, sizeof(p));
    FILE *f = fopen(p, "rb");
    if (!f) return NULL;
    uint8_t *buf = malloc(CHUNK_SIZE);
    if (!buf) { fclose(f); return NULL; }
    *len = fread(buf, 1, CHUNK_SIZE, f);
    fclose(f);
    return buf;
}

void store_delete(store_t *s, const char *fid, uint32_t idx) {
    char p[600];
    chunk_path(s, fid, idx, p, sizeof(p));
    unlink(p);
}

int store_count(store_t *s, const char *fid) {
    DIR *d = opendir(s->dir);
    if (!d) return 0;
    int n = 0;
    struct dirent *e;
    while ((e = readdir(d))) {
        size_t l = strlen(e->d_name);
        if (l > 4 && strcmp(e->d_name + l - 4, ".bin") == 0 &&
            (!fid || strncmp(e->d_name, fid, FID_LEN) == 0)) n++;
    }
    closedir(d);
    return n;
}
