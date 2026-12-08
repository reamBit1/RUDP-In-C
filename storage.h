/* storage.h - Member C: chunking, hashing, replica placement, disk chunk store */
#ifndef STORAGE_H
#define STORAGE_H
#include "common.h"

typedef struct {
    char fid[FID_LEN + 1];
    char filename[128];
    uint64_t size;
    uint32_t chunk_size;
    uint32_t num_chunks;         /* 0 means: we only know the id so far (stub) */
    uint8_t file_hash[HASH_LEN];
    uint8_t chunk_hash[MAX_CHUNKS][HASH_LEN];
} manifest_t;

typedef struct { char dir[512]; } store_t;

/* chunking + manifest */
int  build_manifest(const char *path, manifest_t *m);                       /* 0 ok, -1 error */
long read_chunk_from_file(const char *path, uint32_t idx, uint32_t chunk_size, uint8_t *buf);

/* placement: rendezvous (highest random weight) hashing. Sab peers same answer nikalte hain,
   kisi se baat kiye baghair. Returns how many holders were written to out[]. */
int  assign_replicas(const char *fid, uint32_t idx, const uint32_t *peer_ids, int npeers,
                     int replication, uint32_t *out);

/* reassemble: verifies every chunk hash and then the whole file hash */
int  reassemble_file(uint8_t *const *chunks, const long *lens, const manifest_t *m,
                     const char *out_path, char *msg, size_t msgsz);

/* disk store */
int  store_init(store_t *s, const char *base_dir, uint32_t peer_id);
void store_clear(store_t *s);
int  store_has(store_t *s, const char *fid, uint32_t idx);
int  store_put(store_t *s, const char *fid, uint32_t idx, const uint8_t *data, size_t len);
uint8_t *store_get(store_t *s, const char *fid, uint32_t idx, size_t *len);   /* malloc'ed or NULL */
void store_delete(store_t *s, const char *fid, uint32_t idx);
int  store_count(store_t *s, const char *fid);                                /* fid NULL = all files */

#endif
