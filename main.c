/* main.c - interactive peer (har terminal me ek chalao)
 *   ./p2p --name alice --port 6001
 * Commands: text = chat | /peers /share /files /get /stats /check /sync /quit
 */
#define _GNU_SOURCE
#include "common.h"
#include "rudp.h"
#include "router.h"
#include "membership.h"
#include "chat.h"
#include "catalog.h"
#include "transfer.h"
#include <unistd.h>
#include <signal.h>
#include <arpa/inet.h>

static rudp_t *g_rudp;
static membership_t g_mem;
static router_t g_router;
static chat_t g_chat;
static store_t g_store;
static catalog_t g_cat;
static svc_t g_svc;
static const char *g_data_dir = "./peer_runtime";
static uint32_t g_id;
static char g_name[32];
static int g_port;

static void name_of(uint32_t id, char *out, size_t n) { membership_name(&g_mem, id, out, n); }

static void on_chat_msg(uint32_t sender, const char *text, void *arg) {
    (void)arg;
    char nm[32];
    name_of(sender, nm, sizeof(nm));
    printf("[%s] %s\n", nm, text);
    fflush(stdout);
}

static void on_join(uint32_t id, void *arg) {
    (void)arg;
    char nm[32];
    name_of(id, nm, sizeof(nm));
    printf("* %s joined\n", nm);
    fflush(stdout);
}


/* peer nikalne ke baad uska address membership se nahi milta, isliye yahan yaad rakhte hain
   taake rudp channels band kar sakein */
static struct { uint32_t id; struct sockaddr_in addr; char name[32]; } g_known[MAX_PEERS];
static pthread_mutex_t g_known_mu = PTHREAD_MUTEX_INITIALIZER;

static void remember_peer(uint32_t id, void *arg) {
    (void)arg;
    struct sockaddr_in a;
    if (!membership_addr(&g_mem, id, &a)) return;
    pthread_mutex_lock(&g_known_mu);
    int slot = 0;
    for (int i = 0; i < MAX_PEERS; i++) { if (g_known[i].id == id) { slot = i; break; } if (g_known[i].id == 0) slot = i; }
    g_known[slot].id = id;
    g_known[slot].addr = a;
    membership_name(&g_mem, id, g_known[slot].name, sizeof(g_known[slot].name));
    pthread_mutex_unlock(&g_known_mu);
}

static void forget_peer(uint32_t id, int why, void *arg) {
    (void)arg;
    static const char *w[] = { "leave", "timeout", "restart" };
    pthread_mutex_lock(&g_known_mu);
    for (int i = 0; i < MAX_PEERS; i++)
        if (g_known[i].id == id) {
            rudp_forget(g_rudp, &g_known[i].addr);
            printf("* %s left (%s)\n", g_known[i].name, w[why]);
            fflush(stdout);
            g_known[i].id = 0;
        }
    pthread_mutex_unlock(&g_known_mu);
}

static void *join_thread(void *arg) {
    (void)arg;
    int fetched, failed;
    int rc = svc_join_sync(&g_svc, 5000, &fetched, &failed);
    printf("* join sync: rc=%d fetched=%d failed=%d\n", rc, fetched, failed);
    fflush(stdout);
    return NULL;
}

typedef struct { char path[512]; int repl; } share_job_t;

static void *share_thread(void *arg) {
    share_job_t *j = arg;
    share_info_t info;
    int rc = svc_share_file(&g_svc, j->path, j->repl, &info);
    if (rc == 0)
        printf("* Shared '%s' id=%s (%u chunks, R=%d, unconfirmed=%d)\n", j->path, info.fid, info.num_chunks, j->repl, info.unconfirmed);
    else
        printf("* share failed (rc=%d). File too big (max 64 MB) or unreadable?\n", rc);
    fflush(stdout);
    free(j);
    return NULL;
}

typedef struct { char fid[FID_LEN + 1]; char out[1000]; } get_job_t;

static void on_progress(int idx, uint32_t src, int done, int total, void *arg) {
    (void)arg;
    char nm[32];
    name_of(src, nm, sizeof(nm));
    printf("  [chunk %d <- %s] (%d/%d)\n", idx, nm, done, total);
    fflush(stdout);
}

static void *get_thread(void *arg) {
    get_job_t *j = arg;
    char msg[256];
    int64_t t0 = now_ms();
    int rc = svc_download(&g_svc, j->fid, j->out, on_progress, NULL, msg, sizeof(msg));
    printf("* download %s in %.2fs: %s -> %s\n", rc == 0 ? "OK" : "FAILED", (now_ms() - t0) / 1000.0, msg, j->out);
    fflush(stdout);
    free(j);
    return NULL;
}

static void usage(void) {
    fprintf(stderr, "usage: p2p --name NAME --port PORT [--mode localhost|broadcast] [--host IP]\n"
                    "           [--known IP]... [--data-dir DIR] [--loss 0.05] [--slow MS]\n");
}

int main(int argc, char **argv) {
    const char *host = "127.0.0.1", *known[8];
    int nknown = 0, broadcast = 0, slow = 0;
    double loss = 0;
    g_port = 0;
    g_name[0] = 0;
    for (int i = 1; i < argc; i++) {
        if (!strcmp(argv[i], "--name") && i + 1 < argc) snprintf(g_name, sizeof(g_name), "%s", argv[++i]);
        else if (!strcmp(argv[i], "--port") && i + 1 < argc) g_port = atoi(argv[++i]);
        else if (!strcmp(argv[i], "--mode") && i + 1 < argc) broadcast = !strcmp(argv[++i], "broadcast");
        else if (!strcmp(argv[i], "--host") && i + 1 < argc) host = argv[++i];
        else if (!strcmp(argv[i], "--known") && i + 1 < argc && nknown < 8) known[nknown++] = argv[++i];
        else if (!strcmp(argv[i], "--data-dir") && i + 1 < argc) g_data_dir = argv[++i];
        else if (!strcmp(argv[i], "--loss") && i + 1 < argc) loss = atof(argv[++i]);
        else if (!strcmp(argv[i], "--slow") && i + 1 < argc) slow = atoi(argv[++i]);
        else { usage(); return 1; }
    }
    if (!g_name[0] || g_port <= 0) { usage(); return 1; }
    signal(SIGPIPE, SIG_IGN);
    setvbuf(stdout, NULL, _IOLBF, 0);

    g_id = new_peer_id();
    g_rudp = rudp_open(host, g_port, g_id);
    if (!g_rudp) { fprintf(stderr, "cannot open rudp socket on %s:%d (port busy?)\n", host, g_port); return 1; }
    rudp_set_loss(g_rudp, loss);
    router_init(&g_router, g_rudp, g_id);

    char dir[600];
    snprintf(dir, sizeof(dir), "%s/%s_%d", g_data_dir, g_name, g_port);
    store_init(&g_store, dir, g_id);
    store_clear(&g_store);                         /* purane run ke chunks hata do */
    catalog_init(&g_cat);

    membership_init(&g_mem);
    membership_on_join(&g_mem, remember_peer, NULL);
    membership_on_join(&g_mem, on_join, NULL);
    membership_on_leave(&g_mem, forget_peer, NULL);
    if (membership_start(&g_mem, g_id, g_name, rudp_port(g_rudp), broadcast, known, nknown) != 0) {
        fprintf(stderr, "membership start failed\n");
        return 1;
    }
    svc_init(&g_svc, &g_router, &g_mem, &g_store, &g_cat, g_id);
    g_svc.serve_delay_ms = slow;
    chat_start(&g_chat, &g_router, &g_mem, g_id, on_chat_msg, NULL);

    printf("I am %s (id %u) on RUDP %s:%d. Commands: /peers /share /files /get /stats /check /sync /quit\n",
           g_name, g_id, host, rudp_port(g_rudp));
    pthread_t th;
    pthread_create(&th, NULL, join_thread, NULL);
    pthread_detach(th);

    char line[1100];
    while (fgets(line, sizeof(line), stdin)) {
        line[strcspn(line, "\r\n")] = 0;
        if (!line[0]) continue;
        if (!strcmp(line, "/quit")) break;
        if (!strcmp(line, "/sync")) {              /* run join sync again: ask peers for the catalog, fetch my chunks */
            pthread_t st;
            pthread_create(&st, NULL, join_thread, NULL);
            pthread_detach(st);
        } else if (!strcmp(line, "/peers")) {
            peer_info_t p[MAX_PEERS];
            int n = membership_peers(&g_mem, p, MAX_PEERS);
            for (int i = 0; i < n; i++)
                printf("  %s  id=%u  %s:%d\n", p[i].name, p[i].id, inet_ntoa(p[i].addr.sin_addr), ntohs(p[i].addr.sin_port));
            if (n == 0) printf("  (no peers)\n");
        } else if (!strcmp(line, "/files")) {
            char fids[MAX_FILES][FID_LEN + 1];
            int n = catalog_list(&g_cat, fids, MAX_FILES);
            if (n == 0) printf("  (no files in catalog yet)\n");
            for (int i = 0; i < n; i++) {
                manifest_t *m = malloc(sizeof(manifest_t));
                catalog_manifest(&g_cat, fids[i], m);
                printf("  %s  name=%s  size=%llu  chunks=%u\n", fids[i], m->filename, (unsigned long long)m->size, m->num_chunks);
                free(m);
            }
        } else if (!strncmp(line, "/share", 6)) {
            share_job_t *j = calloc(1, sizeof(*j));
            j->repl = REPLICATION;
            if (sscanf(line + 6, " %511s %d", j->path, &j->repl) < 1) { printf("  usage: /share <path> [R]\n"); free(j); continue; }
            if (access(j->path, R_OK) != 0) { printf("  file not found: %s\n", j->path); free(j); continue; }
            pthread_create(&th, NULL, share_thread, j);
            pthread_detach(th);
        } else if (!strncmp(line, "/get", 4)) {
            char prefix[64] = "", out[512] = "";
            int n = sscanf(line + 4, " %63s %511s", prefix, out);
            if (n < 1) { printf("  usage: /get <file id prefix> [out_path]\n"); continue; }
            get_job_t *j = calloc(1, sizeof(*j));
            if (!catalog_find_prefix(&g_cat, prefix, j->fid)) { printf("  no catalog file matching '%s'\n", prefix); free(j); continue; }
            manifest_t *m = malloc(sizeof(manifest_t));
            catalog_manifest(&g_cat, j->fid, m);
            if (n >= 2) snprintf(j->out, sizeof(j->out), "%s", out);
            else snprintf(j->out, sizeof(j->out), "%s/dl_%s", dir, m->filename);
            free(m);
            pthread_create(&th, NULL, get_thread, j);
            pthread_detach(th);
        } else if (!strcmp(line, "/stats")) {
            long sent, retx, dropped, dup, bad;
            rudp_stats(g_rudp, &sent, &retx, &dropped, &dup, &bad);
            long cs_sent, cs_delivered, cs_dup, cs_reordered;
            chat_stats(&g_chat, &cs_sent, &cs_delivered, &cs_dup, &cs_reordered);
            printf("  chat: sent=%ld delivered=%ld dup=%ld reordered=%ld | local_chunks=%d | rudp: sent=%ld retx=%ld dropped=%ld dup_rx=%ld bad=%ld | rereplicated=%ld failovers=%ld\n",
                   cs_sent, cs_delivered, cs_dup, cs_reordered, store_count(&g_store, NULL),
                   sent, retx, dropped, dup, bad, g_svc.rereplicated, g_svc.failovers);
        } else if (!strncmp(line, "/check", 6)) {
            char prefix[64] = "", fid[FID_LEN + 1];
            sscanf(line + 6, " %63s", prefix);
            if (!catalog_find_prefix(&g_cat, prefix, fid)) { printf("  no such file\n"); continue; }
            int full;
            int minrep = svc_check(&g_svc, fid, &full);
            printf("  min replicas per chunk (live peers): %d | peers holding the whole file: %d\n", minrep, full);
        } else if (line[0] == '/') {
            printf("  unknown command\n");
        } else {
            chat_send(&g_chat, line);
        }
    }

    chat_stop(&g_chat);
    membership_stop(&g_mem, 1);
    rudp_close(g_rudp);
    return 0;
}
