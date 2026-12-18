/* transfer.h - Member C: Module 4 (share), 6 (multi-source download), 7 (fault tolerance),
   and the C side of Module 5 (join sync). Sab kuch Router ke upar chalta hai. */
#ifndef TRANSFER_H
#define TRANSFER_H
#include "router.h"
#include "membership.h"
#include "catalog.h"

#define MAX_PEND 64
#define MAX_PST  4096

typedef struct {
    int used, idx, state;                 /* state: 0 waiting, 1 got data, 2 failed */
    char fid[FID_LEN + 1];
    uint32_t holder;
    uint8_t *data;
    size_t len;
} pend_t;

typedef struct {
    int used, idx, ok;
    char fid[FID_LEN + 1];
    uint32_t holder;
} pst_t;

typedef struct { uint32_t id; int64_t until; } suspect_t;

typedef struct svc {
    uint32_t my_id;
    router_t *router;
    membership_t *mem;
    store_t *store;
    catalog_t *cat;
    pthread_mutex_t mu;
    pthread_cond_t cv;
    pend_t pend[MAX_PEND];
    pst_t *pst;
    suspect_t susp[MAX_PEERS];
    int chunk_timeout_ms;                 /* wait per replica before trying the next one */
    int serve_delay_ms;                   /* demo option: serve chunks slowly */
    int rerepl_pending;
    long rereplicated, failovers, chunks_served;
    /* join sync: waiting for catalog */
    uint32_t cat_from;
    int cat_total, cat_got, cat_done;
} svc_t;

typedef struct {
    char fid[FID_LEN + 1];
    uint32_t num_chunks;
    int unconfirmed;
} share_info_t;

typedef void (*progress_cb)(int idx, uint32_t src, int done, int total, void *arg);

void svc_init(svc_t *s, router_t *r, membership_t *m, store_t *st, catalog_t *c, uint32_t my_id);
int  svc_share_file(svc_t *s, const char *path, int replication, share_info_t *info);
int  svc_download(svc_t *s, const char *fid, const char *out_path, progress_cb cb, void *arg,
                  char *msg, size_t msgsz);
int  svc_join_sync(svc_t *s, int wait_for_peer_ms, int *fetched, int *failed);
int  svc_rereplicate(svc_t *s);
/* checks replication: returns min replicas on live peers; *full_copy = peers holding every chunk */
int  svc_check(svc_t *s, const char *fid, int *full_copy);

void run_parallel(int nworkers, int ntasks, void (*fn)(int, void *), void *ctx);

#endif
