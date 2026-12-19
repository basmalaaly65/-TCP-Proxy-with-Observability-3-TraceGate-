/*
 * tg_gui.c — Pure C11 GUI Launcher & HTTP/1.1 Control Bridge for TraceGate.
 *
 * Eliminates any Node/TypeScript/React dependency for the required deliverable GUI:
 *   1. Starts 3 loopback TCP echo backends (alpha, beta, gamma) in C threads
 *      with live configurable latency delay and fault injection.
 *   2. Forks/execs ./bin/tcp_proxy pointing at those backends.
 *   3. Serves gui/dashboard.html on http://127.0.0.1:3000 (configurable).
 *   4. Proxies observability/control requests directly to the C proxy's admin
 *      port (127.0.0.1:9090) and drives real TCP traffic bursts, latency spikes,
 *      slow-reader backpressure tests, and failover tests using POSIX sockets.
 *   5. Executes ./bin/test_algorithms, ./bin/test_proxy, and ./bin/bench_proxy.
 *
 * Compile: gcc -std=c11 -O2 -Wall -Wextra -Werror -D_GNU_SOURCE -pthread tools/tg_gui.c -o bin/tg_gui
 */

#include <arpa/inet.h>
#include <errno.h>
#include <fcntl.h>
#include <netinet/in.h>
#include <poll.h>
#include <pthread.h>
#include <signal.h>
#include <stdatomic.h>
#include <stdbool.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <sys/types.h>
#include <sys/wait.h>
#include <time.h>
#include <unistd.h>

#define GUI_DEFAULT_PORT   3000
#define PROXY_LISTEN_PORT  8080
#define PROXY_ADMIN_PORT   9090
#define NUM_BACKENDS       3

typedef struct {
    int             index;
    const char     *name;
    uint16_t        port;
    int             listen_fd;
    atomic_int      delay_ms;
    atomic_bool     offline;
    pthread_t       thread;
} sim_backend_t;

static atomic_bool   g_running = true;
static pid_t         g_proxy_pid = -1;
static uint16_t      g_gui_port = GUI_DEFAULT_PORT;
static sim_backend_t g_backends[NUM_BACKENDS] = {
    { 0, "alpha", 9101, -1, 0, false, 0 },
    { 1, "beta",  9102, -1, 0, false, 0 },
    { 2, "gamma", 9103, -1, 0, false, 0 },
};

static void on_signal(int sig) {
    (void)sig;
    atomic_store(&g_running, false);
}

static uint64_t now_us(void) {
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return (uint64_t)ts.tv_sec * 1000000ULL + (uint64_t)(ts.tv_nsec / 1000L);
}

static void sleep_ms(int ms) {
    if (ms <= 0) return;
    struct timespec req;
    req.tv_sec  = ms / 1000;
    req.tv_nsec = (long)(ms % 1000) * 1000000L;
    nanosleep(&req, NULL);
}

static void send_all(int fd, const char *buf, size_t len) {
    size_t sent = 0;
    while (sent < len) {
        ssize_t n = send(fd, buf + sent, len - sent, MSG_NOSIGNAL);
        if (n <= 0) {
            if (n < 0 && errno == EINTR) continue;
            break;
        }
        sent += (size_t)n;
    }
}

static void send_http(int fd, int status, const char *status_text,
                      const char *ctype, const char *body, size_t body_len) {
    char hdr[512];
    int hlen = snprintf(
        hdr, sizeof(hdr),
        "HTTP/1.1 %d %s\r\n"
        "Content-Type: %s\r\n"
        "Content-Length: %zu\r\n"
        "Cache-Control: no-store\r\n"
        "Connection: close\r\n\r\n",
        status, status_text, ctype, body_len
    );
    if (hlen > 0) send_all(fd, hdr, (size_t)hlen);
    if (body && body_len > 0) send_all(fd, body, body_len);
}

static int json_escape_into(const char *src, char *dst, size_t dst_cap) {
    size_t o = 0;
    for (const unsigned char *p = (const unsigned char *)src; *p && o + 8 < dst_cap; p++) {
        unsigned char c = *p;
        if (c == '"' || c == '\\') {
            dst[o++] = '\\';
            dst[o++] = (char)c;
        } else if (c == '\n') {
            dst[o++] = '\\';
            dst[o++] = 'n';
        } else if (c == '\r') {
            dst[o++] = '\\';
            dst[o++] = 'r';
        } else if (c == '\t') {
            dst[o++] = '\\';
            dst[o++] = 't';
        } else if (c < 0x20) {
            o += (size_t)snprintf(dst + o, dst_cap - o, "\\u%04x", (unsigned)c);
        } else {
            dst[o++] = (char)c;
        }
    }
    dst[o] = '\0';
    return (int)o;
}

static bool json_get_string(const char *json, const char *key, char *out, size_t sz) {
    char pat[64];
    snprintf(pat, sizeof(pat), "\"%s\"", key);
    const char *p = strstr(json, pat);
    if (!p) return false;
    p += strlen(pat);
    while (*p == ' ' || *p == '\t' || *p == ':') p++;
    if (*p != '"') return false;
    p++;
    size_t i = 0;
    while (*p && *p != '"' && i + 1 < sz) out[i++] = *p++;
    out[i] = '\0';
    return true;
}

static bool json_get_int(const char *json, const char *key, int *out) {
    char pat[64];
    snprintf(pat, sizeof(pat), "\"%s\"", key);
    const char *p = strstr(json, pat);
    if (!p) return false;
    p += strlen(pat);
    while (*p == ' ' || *p == '\t' || *p == ':') p++;
    if ((*p < '0' || *p > '9') && *p != '-') return false;
    *out = (int)strtol(p, NULL, 10);
    return true;
}

static bool json_get_bool(const char *json, const char *key, bool *out) {
    char pat[64];
    snprintf(pat, sizeof(pat), "\"%s\"", key);
    const char *p = strstr(json, pat);
    if (!p) return false;
    p += strlen(pat);
    while (*p == ' ' || *p == '\t' || *p == ':') p++;
    if (strncmp(p, "true", 4) == 0)  { *out = true;  return true; }
    if (strncmp(p, "false", 5) == 0) { *out = false; return true; }
    return false;
}

/* ── Loopback Echo Backends (pure C pthreads) ── */
typedef struct {
    int cfd;
    int delay_ms;
} echo_conn_t;

static void *echo_conn_worker(void *arg) {
    echo_conn_t *ec = (echo_conn_t *)arg;
    int cfd = ec->cfd;
    int dms = ec->delay_ms;
    free(ec);

    char *buf = (char *)malloc(262144);
    if (!buf) {
        close(cfd);
        return NULL;
    }

    size_t total = 0;
    while (total < 262144) {
        struct pollfd pfd = { .fd = cfd, .events = POLLIN, .revents = 0 };
        if (poll(&pfd, 1, 3000) <= 0) break;
        ssize_t n = recv(cfd, buf + total, 262144 - total, 0);
        if (n <= 0) break;
        total += (size_t)n;
    }

    if (dms > 0) sleep_ms(dms);
    if (total > 0) {
        send_all(cfd, buf, total);
    }
    shutdown(cfd, SHUT_WR);
    close(cfd);
    free(buf);
    return NULL;
}

static void *backend_loop(void *arg) {
    sim_backend_t *bk = (sim_backend_t *)arg;
    while (atomic_load(&g_running)) {
        struct pollfd pfd = { .fd = bk->listen_fd, .events = POLLIN, .revents = 0 };
        if (poll(&pfd, 1, 150) <= 0) continue;

        int cfd = accept(bk->listen_fd, NULL, NULL);
        if (cfd < 0) continue;

        if (atomic_load(&bk->offline)) {
            close(cfd);
            continue;
        }

        echo_conn_t *ec = (echo_conn_t *)malloc(sizeof(*ec));
        if (!ec) {
            close(cfd);
            continue;
        }
        ec->cfd = cfd;
        ec->delay_ms = atomic_load(&bk->delay_ms);

        pthread_t th;
        pthread_attr_t attr;
        pthread_attr_init(&attr);
        pthread_attr_setdetachstate(&attr, PTHREAD_CREATE_DETACHED);
        if (pthread_create(&th, &attr, echo_conn_worker, ec) != 0) {
            free(ec);
            close(cfd);
        }
        pthread_attr_destroy(&attr);
    }
    return NULL;
}

static int start_listen_tcp(uint16_t port) {
    int fd = socket(AF_INET, SOCK_STREAM, 0);
    if (fd < 0) return -1;
    int one = 1;
    setsockopt(fd, SOL_SOCKET, SO_REUSEADDR, &one, sizeof(one));

    struct sockaddr_in addr;
    memset(&addr, 0, sizeof(addr));
    addr.sin_family = AF_INET;
    addr.sin_port = htons(port);
    addr.sin_addr.s_addr = htonl(INADDR_LOOPBACK);

    if (bind(fd, (struct sockaddr *)&addr, sizeof(addr)) != 0 || listen(fd, 128) != 0) {
        close(fd);
        return -1;
    }
    return fd;
}

static int connect_loopback(uint16_t port) {
    int fd = socket(AF_INET, SOCK_STREAM, 0);
    if (fd < 0) return -1;

    struct sockaddr_in addr;
    memset(&addr, 0, sizeof(addr));
    addr.sin_family = AF_INET;
    addr.sin_port = htons(port);
    addr.sin_addr.s_addr = htonl(INADDR_LOOPBACK);

    if (connect(fd, (struct sockaddr *)&addr, sizeof(addr)) != 0) {
        close(fd);
        return -1;
    }
    return fd;
}

/* ── Forward HTTP request to TraceGate admin port (127.0.0.1:9090) ── */
static int proxy_admin_request(const char *method, const char *path,
                               const char *body, size_t body_len,
                               char **out_body, size_t *out_len, int *out_status) {
    int fd = connect_loopback(PROXY_ADMIN_PORT);
    if (fd < 0) return -1;

    char req[8192];
    int n = snprintf(req, sizeof(req),
                     "%s %s HTTP/1.1\r\n"
                     "Host: 127.0.0.1:%u\r\n"
                     "Content-Type: application/json\r\n"
                     "Content-Length: %zu\r\n"
                     "Connection: close\r\n\r\n",
                     method, path, PROXY_ADMIN_PORT, body_len);
    if (n > 0) send_all(fd, req, (size_t)n);
    if (body && body_len > 0) send_all(fd, body, body_len);

    size_t cap = 262144;
    char *resp = (char *)malloc(cap);
    if (!resp) {
        close(fd);
        return -1;
    }
    size_t total = 0;
    while (total + 1 < cap) {
        struct pollfd pfd = { .fd = fd, .events = POLLIN, .revents = 0 };
        if (poll(&pfd, 1, 3000) <= 0) break;
        ssize_t r = recv(fd, resp + total, cap - 1 - total, 0);
        if (r <= 0) break;
        total += (size_t)r;
    }
    resp[total] = '\0';
    close(fd);

    int status = 502;
    (void)sscanf(resp, "HTTP/%*s %d", &status);
    *out_status = status;

    char *hdr_end = strstr(resp, "\r\n\r\n");
    if (!hdr_end) {
        free(resp);
        return -1;
    }
    size_t blen = total - (size_t)((hdr_end + 4) - resp);
    char *b = (char *)malloc(blen + 1);
    if (!b) {
        free(resp);
        return -1;
    }
    memcpy(b, hdr_end + 4, blen);
    b[blen] = '\0';
    free(resp);

    *out_body = b;
    *out_len  = blen;
    return 0;
}

/* ── Real TCP Traffic Generator (Burst / Spike / Slow Reader / Failover) ── */
typedef struct {
    int      count;
    size_t   payload_bytes;
    bool     slow_reader;
    atomic_int *succeeded;
    atomic_int *failed;
    atomic_ullong *total_bytes;
    atomic_ullong *total_us;
} traffic_job_t;

static void *traffic_worker(void *arg) {
    traffic_job_t *job = (traffic_job_t *)arg;
    size_t sz = job->payload_bytes;
    if (sz < 64) sz = 64;
    if (sz > 131072) sz = 131072;

    char *tx = (char *)malloc(sz);
    char *rx = (char *)malloc(sz);
    if (!tx || !rx) {
        free(tx);
        free(rx);
        return NULL;
    }
    memset(tx, 'T', sz);

    for (int i = 0; i < job->count; i++) {
        uint64_t t0 = now_us();
        int fd = connect_loopback(PROXY_LISTEN_PORT);
        if (fd < 0) {
            atomic_fetch_add(job->failed, 1);
            continue;
        }
        send_all(fd, tx, sz);
        shutdown(fd, SHUT_WR);

        size_t got = 0;
        while (got < sz) {
            if (job->slow_reader) sleep_ms(12);
            struct pollfd pfd = { .fd = fd, .events = POLLIN, .revents = 0 };
            if (poll(&pfd, 1, 5000) <= 0) break;
            size_t chunk = job->slow_reader ? 4096 : (sz - got);
            if (chunk > sz - got) chunk = sz - got;
            ssize_t n = recv(fd, rx + got, chunk, 0);
            if (n <= 0) break;
            got += (size_t)n;
        }
        close(fd);
        uint64_t dt = now_us() - t0;

        if (got == sz) {
            atomic_fetch_add(job->succeeded, 1);
            atomic_fetch_add(job->total_bytes, (unsigned long long)(sz * 2));
            atomic_fetch_add(job->total_us, (unsigned long long)dt);
        } else {
            atomic_fetch_add(job->failed, 1);
        }
    }

    free(tx);
    free(rx);
    return NULL;
}

static void handle_traffic(int cfd, const char *body) {
    char mode[32] = "burst";
    int count = 24;
    int concurrency = 4;
    int payload_bytes = 4096;

    (void)json_get_string(body, "mode", mode, sizeof(mode));
    (void)json_get_int(body, "count", &count);
    (void)json_get_int(body, "concurrency", &concurrency);
    (void)json_get_int(body, "payload_bytes", &payload_bytes);

    if (count < 1) count = 1;
    if (count > 200) count = 200;
    if (concurrency < 1) concurrency = 1;
    if (concurrency > 16) concurrency = 16;
    if (payload_bytes < 64) payload_bytes = 64;
    if (payload_bytes > 131072) payload_bytes = 131072;

    bool slow_reader = (strcmp(mode, "slow_reader") == 0);
    bool spike       = (strcmp(mode, "spike") == 0);
    bool failover    = (strcmp(mode, "failover") == 0);

    int saved_delay[NUM_BACKENDS];
    bool saved_off[NUM_BACKENDS];
    for (int i = 0; i < NUM_BACKENDS; i++) {
        saved_delay[i] = atomic_load(&g_backends[i].delay_ms);
        saved_off[i]   = atomic_load(&g_backends[i].offline);
    }

    if (spike) {
        atomic_store(&g_backends[2].delay_ms, 28);
        atomic_store(&g_backends[1].delay_ms, 10);
    } else if (failover) {
        atomic_store(&g_backends[2].offline, true);
    } else if (slow_reader) {
        if (payload_bytes < 65536) payload_bytes = 98304;
        if (count > 6) count = 6;
    }

    atomic_int succeeded = 0, failed = 0;
    atomic_ullong total_bytes = 0, total_us = 0;

    int per_thread = count / concurrency;
    int rem = count % concurrency;
    pthread_t ths[16];
    traffic_job_t jobs[16];

    for (int i = 0; i < concurrency; i++) {
        jobs[i].count = per_thread + (i < rem ? 1 : 0);
        jobs[i].payload_bytes = (size_t)payload_bytes;
        jobs[i].slow_reader = slow_reader;
        jobs[i].succeeded = &succeeded;
        jobs[i].failed = &failed;
        jobs[i].total_bytes = &total_bytes;
        jobs[i].total_us = &total_us;
        if (jobs[i].count > 0) {
            pthread_create(&ths[i], NULL, traffic_worker, &jobs[i]);
        }
    }
    for (int i = 0; i < concurrency; i++) {
        if (jobs[i].count > 0) pthread_join(ths[i], NULL);
    }

    if (spike || failover) {
        for (int i = 0; i < NUM_BACKENDS; i++) {
            atomic_store(&g_backends[i].delay_ms, saved_delay[i]);
            atomic_store(&g_backends[i].offline, saved_off[i]);
        }
    }

    int ok_n = atomic_load(&succeeded);
    int fail_n = atomic_load(&failed);
    unsigned long long b_tot = atomic_load(&total_bytes);
    double avg_ms = ok_n > 0 ? ((double)atomic_load(&total_us) / (double)ok_n) / 1000.0 : 0.0;

    char resp[512];
    int len = snprintf(
        resp, sizeof(resp),
        "{\"ok\":true,\"mode\":\"%s\",\"sent\":%d,\"succeeded\":%d,"
        "\"failed\":%d,\"total_bytes\":%llu,\"avg_ms\":%.2f}",
        mode, count, ok_n, fail_n, b_tot, avg_ms
    );
    send_http(cfd, 200, "OK", "application/json", resp, (size_t)len);
}

/* ── Fixed-command runner for Tests & Benchmarks (zero user input passed to shell) ── */
static void handle_exec_fixed(int cfd, const char *cmd) {
    FILE *fp = popen(cmd, "r");
    if (!fp) {
        const char *err = "{\"ok\":false,\"output\":\"failed to start process\"}";
        send_http(cfd, 500, "Internal Server Error", "application/json", err, strlen(err));
        return;
    }

    char *raw = (char *)malloc(32768);
    char *esc = (char *)malloc(65536);
    if (!raw || !esc) {
        free(raw);
        free(esc);
        pclose(fp);
        return;
    }

    size_t n = 0;
    while (n + 1 < 32768) {
        size_t r = fread(raw + n, 1, 32768 - 1 - n, fp);
        if (r == 0) break;
        n += r;
    }
    raw[n] = '\0';
    int status = pclose(fp);
    bool ok = (status == 0);

    json_escape_into(raw, esc, 65536);
    size_t out_cap = strlen(esc) + 128;
    char *json = (char *)malloc(out_cap);
    if (json) {
        int jlen = snprintf(json, out_cap, "{\"ok\":%s,\"output\":\"%s\"}",
                            ok ? "true" : "false", esc);
        send_http(cfd, 200, "OK", "application/json", json, (size_t)jlen);
        free(json);
    }
    free(raw);
    free(esc);
}

static void serve_dashboard_html(int cfd) {
    FILE *fp = fopen("gui/dashboard.html", "rb");
    if (!fp) {
        const char *err = "<h1>gui/dashboard.html not found</h1>";
        send_http(cfd, 404, "Not Found", "text/html; charset=utf-8", err, strlen(err));
        return;
    }
    fseek(fp, 0, SEEK_END);
    long sz = ftell(fp);
    fseek(fp, 0, SEEK_SET);
    if (sz <= 0 || sz > 2 * 1024 * 1024) {
        fclose(fp);
        const char *err = "Invalid dashboard file size";
        send_http(cfd, 500, "Internal Server Error", "text/plain", err, strlen(err));
        return;
    }
    char *buf = (char *)malloc((size_t)sz);
    if (!buf) {
        fclose(fp);
        return;
    }
    size_t got = fread(buf, 1, (size_t)sz, fp);
    fclose(fp);
    send_http(cfd, 200, "OK", "text/html; charset=utf-8", buf, got);
    free(buf);
}

static void handle_http_client(int cfd) {
    char req[16384];
    struct pollfd pfd = { .fd = cfd, .events = POLLIN, .revents = 0 };
    if (poll(&pfd, 1, 2000) <= 0) {
        close(cfd);
        return;
    }
    ssize_t n = recv(cfd, req, sizeof(req) - 1, 0);
    if (n <= 0) {
        close(cfd);
        return;
    }
    size_t total = (size_t)n;
    req[total] = '\0';

    char *hdr_end = strstr(req, "\r\n\r\n");
    if (hdr_end) {
        const char *cl = strcasestr(req, "Content-Length:");
        if (cl) {
            size_t clen = (size_t)strtoul(cl + 15, NULL, 10);
            size_t have = total - (size_t)((hdr_end + 4) - req);
            while (have < clen && total + 1 < sizeof(req)) {
                if (poll(&pfd, 1, 1000) <= 0) break;
                n = recv(cfd, req + total, sizeof(req) - 1 - total, 0);
                if (n <= 0) break;
                total += (size_t)n;
                req[total] = '\0';
                have += (size_t)n;
            }
        }
    }

    char method[16] = {0};
    char path[256]  = {0};
    if (sscanf(req, "%15s %255s", method, path) != 2) {
        const char *err = "{\"error\":\"bad request\"}";
        send_http(cfd, 400, "Bad Request", "application/json", err, strlen(err));
        close(cfd);
        return;
    }
    char *q = strchr(path, '?');
    if (q) *q = '\0';
    const char *body = hdr_end ? (hdr_end + 4) : "";
    size_t body_len = strlen(body);

    if (strcmp(method, "GET") == 0 && (strcmp(path, "/") == 0 || strcmp(path, "/index.html") == 0)) {
        serve_dashboard_html(cfd);
    } else if (strcmp(method, "GET") == 0 && strcmp(path, "/api/snapshot") == 0) {
        char *ab = NULL; size_t al = 0; int st = 502;
        if (proxy_admin_request("GET", "/api/snapshot", NULL, 0, &ab, &al, &st) == 0) {
            send_http(cfd, st, st == 200 ? "OK" : "Error", "application/json", ab, al);
            free(ab);
        } else {
            const char *err = "{\"error\":\"proxy admin unreachable\"}";
            send_http(cfd, 502, "Bad Gateway", "application/json", err, strlen(err));
        }
    } else if (strcmp(method, "GET") == 0 && strcmp(path, "/api/metrics") == 0) {
        char *ab = NULL; size_t al = 0; int st = 502;
        if (proxy_admin_request("GET", "/metrics", NULL, 0, &ab, &al, &st) == 0) {
            send_http(cfd, st, st == 200 ? "OK" : "Error", "text/plain; version=0.0.4", ab, al);
            free(ab);
        } else {
            const char *err = "proxy admin unreachable\n";
            send_http(cfd, 502, "Bad Gateway", "text/plain", err, strlen(err));
        }
    } else if (strcmp(method, "POST") == 0 && strcmp(path, "/api/config") == 0) {
        char *ab = NULL; size_t al = 0; int st = 502;
        if (proxy_admin_request("POST", "/api/config", body, body_len, &ab, &al, &st) == 0) {
            send_http(cfd, st, st == 200 ? "OK" : "Error", "application/json", ab, al);
            free(ab);
        } else {
            const char *err = "{\"error\":\"proxy admin unreachable\"}";
            send_http(cfd, 502, "Bad Gateway", "application/json", err, strlen(err));
        }
    } else if (strcmp(method, "POST") == 0 && strcmp(path, "/api/backend") == 0) {
        char *ab = NULL; size_t al = 0; int st = 502;
        if (proxy_admin_request("POST", "/api/backend", body, body_len, &ab, &al, &st) == 0) {
            send_http(cfd, st, st == 200 ? "OK" : "Error", "application/json", ab, al);
            free(ab);
        } else {
            const char *err = "{\"error\":\"proxy admin unreachable\"}";
            send_http(cfd, 502, "Bad Gateway", "application/json", err, strlen(err));
        }
    } else if (strcmp(method, "POST") == 0 && strcmp(path, "/api/backend/sim") == 0) {
        int idx = -1, dms = 0;
        bool off = false;
        if (!json_get_int(body, "index", &idx) || idx < 0 || idx >= NUM_BACKENDS) {
            const char *err = "{\"error\":\"invalid backend index\"}";
            send_http(cfd, 400, "Bad Request", "application/json", err, strlen(err));
        } else {
            if (json_get_int(body, "delay_ms", &dms)) {
                if (dms < 0) dms = 0;
                if (dms > 2000) dms = 2000;
                atomic_store(&g_backends[idx].delay_ms, dms);
            }
            if (json_get_bool(body, "offline", &off)) {
                atomic_store(&g_backends[idx].offline, off);
            }
            const char *ok = "{\"ok\":true}";
            send_http(cfd, 200, "OK", "application/json", ok, strlen(ok));
        }
    } else if (strcmp(method, "POST") == 0 && strcmp(path, "/api/traffic") == 0) {
        handle_traffic(cfd, body);
    } else if (strcmp(method, "POST") == 0 && strcmp(path, "/api/tests/run") == 0) {
        handle_exec_fixed(cfd, "./bin/test_algorithms && ./bin/test_proxy 2>&1");
    } else if (strcmp(method, "POST") == 0 && strcmp(path, "/api/bench/run") == 0) {
        handle_exec_fixed(cfd, "./bin/bench_proxy 2>&1");
    } else {
        const char *err = "{\"error\":\"not found\"}";
        send_http(cfd, 404, "Not Found", "application/json", err, strlen(err));
    }

    close(cfd);
}

static pid_t spawn_tcp_proxy(void) {
    pid_t pid = fork();
    if (pid == 0) {
        char *args[] = {
            "./bin/tcp_proxy",
            "--listen", "127.0.0.1:8080",
            "--admin",  "127.0.0.1:9090",
            "--backend","alpha=127.0.0.1:9101",
            "--backend","beta=127.0.0.1:9102",
            "--backend","gamma=127.0.0.1:9103",
            "--policy", "p2c_ewma",
            NULL
        };
        execv(args[0], args);
        perror("execv ./bin/tcp_proxy");
        _exit(127);
    }
    return pid;
}

int main(int argc, char **argv) {
    signal(SIGPIPE, SIG_IGN);
    signal(SIGINT,  on_signal);
    signal(SIGTERM, on_signal);

    for (int i = 1; i + 1 < argc; i++) {
        if (strcmp(argv[i], "--port") == 0) {
            long p = strtol(argv[++i], NULL, 10);
            if (p > 0 && p <= 65535) g_gui_port = (uint16_t)p;
        }
    }

    for (int i = 0; i < NUM_BACKENDS; i++) {
        g_backends[i].listen_fd = start_listen_tcp(g_backends[i].port);
        if (g_backends[i].listen_fd < 0) {
            fprintf(stderr, "[tg_gui] Failed to bind backend %s on port %u: %s\n",
                    g_backends[i].name, g_backends[i].port, strerror(errno));
            return 1;
        }
        pthread_create(&g_backends[i].thread, NULL, backend_loop, &g_backends[i]);
    }

    g_proxy_pid = spawn_tcp_proxy();
    if (g_proxy_pid < 0) {
        fprintf(stderr, "[tg_gui] Failed to spawn ./bin/tcp_proxy\n");
        return 1;
    }

    /* Give proxy a moment to bind admin & listen sockets */
    sleep_ms(250);

    int http_fd = start_listen_tcp(g_gui_port);
    if (http_fd < 0) {
        fprintf(stderr, "[tg_gui] Failed to bind GUI HTTP server on 127.0.0.1:%u: %s\n",
                g_gui_port, strerror(errno));
        kill(g_proxy_pid, SIGTERM);
        waitpid(g_proxy_pid, NULL, 0);
        return 1;
    }

    fprintf(stdout,
            "[tg_gui] TraceGate pure-C11 GUI ready at http://127.0.0.1:%u\n"
            "[tg_gui] Proxy listening on 127.0.0.1:%u (admin 127.0.0.1:%u)\n"
            "[tg_gui] Press Ctrl+C to stop cleanly.\n",
            g_gui_port, PROXY_LISTEN_PORT, PROXY_ADMIN_PORT);
    fflush(stdout);

    while (atomic_load(&g_running)) {
        struct pollfd pfd = { .fd = http_fd, .events = POLLIN, .revents = 0 };
        if (poll(&pfd, 1, 200) <= 0) continue;
        int cfd = accept(http_fd, NULL, NULL);
        if (cfd < 0) continue;
        handle_http_client(cfd);
    }

    fprintf(stdout, "\n[tg_gui] Shutting down...\n");
    close(http_fd);
    if (g_proxy_pid > 0) {
        kill(g_proxy_pid, SIGTERM);
        waitpid(g_proxy_pid, NULL, 0);
    }
    for (int i = 0; i < NUM_BACKENDS; i++) {
        pthread_join(g_backends[i].thread, NULL);
        if (g_backends[i].listen_fd >= 0) close(g_backends[i].listen_fd);
    }
    return 0;
}
