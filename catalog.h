/* catalog.h - Member C: shared catalog (which files exist, chunk hashes, who holds which chunk) */
#ifndef CATALOG_H
#define CATALOG_H
#include "storage.h"

typedef struct {
    int used;
    manifest_t man;
    uint32_t holders[MAX_CHUNKS][MAX_HOLDERS];
    uint8_t nh[MAX_CHUNKS];
} cfile_t;

typedef struct {
    pthread_mutex_t mu;
    cfile_t *files[MAX_FILES];
} catalog_t;

void catalog_init(catalog_t *c);
void catalog_register(catalog_t *c, const manifest_t *m);
void catalog_add_holder(catalog_t *c, const char *fid, uint32_t idx, uint32_t peer);
void catalog_remove_holder(catalog_t *c, const char *fid, uint32_t idx, uint32_t peer);
void catalog_remove_peer(catalog_t *c, uint32_t peer);
int  catalog_holders(catalog_t *c, const char *fid, uint32_t idx, uint32_t *out, int max);
int  catalog_manifest(catalog_t *c, const char *fid, manifest_t *out);      /* 1 if known */
int  catalog_list(catalog_t *c, char fids[][FID_LEN + 1], int max);          /* known files */
int  catalog_find_prefix(catalog_t *c, const char *prefix, char *fid_out);
/* serialise one file entry (manifest + locations) for CATALOG_REPLY */
int  catalog_encode(catalog_t *c, const char *fid, uint8_t *buf, size_t cap);
int  catalog_merge(catalog_t *c, const uint8_t *buf, size_t len);

#endif
