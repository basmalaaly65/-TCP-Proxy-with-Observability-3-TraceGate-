#include "metrics_http.h"
#include <sys/socket.h>
#include <netinet/in.h>
#include <arpa/inet.h>
#include <unistd.h>
#include <poll.h>

static void send_all(int fd, const char *data, size_t len) {
    size_t sent = 0;
    while (sent < len) {
        ssize_t n = send(fd, data + sent, len - sent, MSG_NOSIGNAL);
        if (n <= 0) {
            if (n < 0 && errno == EINTR) continue;
            break;
        }
        sent += (size_t)n;
    }
}

static void send_response(int fd, int status, const char *status_text,
                          const char *content_type, const char *body, size_t body_len) {
    char header[512];
    int hlen = snprintf(
        header, sizeof(header),
        "HTTP/1.1 %d %s\r\n"
        "Content-Type: %s\r\n"
        "Content-Length: %zu\r\n"
        "Cache-Control: no-store\r\n"
        "Connection: close\r\n\r\n",
        status, status_text, content_type, body_len
    );
    if (hlen > 0) {
        send_all(fd, header, (size_t)hlen);
    }
    if (body && body_len > 0) {
        send_all(fd, body, body_len);
    }
}

/* Minimal, safe JSON field extractors for simple flat control payloads. */
static bool json_get_string(const char *json, const char *key, char *out, size_t out_sz) {
    char pat[64];
    snprintf(pat, sizeof(pat), "\"%s\"", key);
    const char *p = strstr(json, pat);
    if (!p) return false;
    p += strlen(pat);
    while (*p == ' ' || *p == '\t' || *p == ':') p++;
    if (*p != '"') return false;
    p++;
    size_t i = 0;
    while (*p && *p != '"' && i + 1 < out_sz) {
        out[i++] = *p++;
    }
    out[i] = '\0';
    return true;
}

static bool json_get_uint64(const char *json, const char *key, uint64_t *out) {
    char pat[64];
    snprintf(pat, sizeof(pat), "\"%s\"", key);
    const char *p = strstr(json, pat);
    if (!p) return false;
    p += strlen(pat);
    while (*p == ' ' || *p == '\t' || *p == ':') p++;
    if (*p < '0' || *p > '9') return false;
    *out = strtoull(p, NULL, 10);
    return true;
}

static bool json_get_bool(const char *json, const char *key, bool *out) {
    char pat[64];
    snprintf(pat, sizeof(pat), "\"%s\"", key);
    const char *p = strstr(json, pat);
    if (!p) return false;
    p += strlen(pat);
    while (*p == ' ' || *p == '\t' || *p == ':') p++;
    if (strncmp(p, "true", 4) == 0) {
        *out = true;
        return true;
    }
    if (strncmp(p, "false", 5) == 0) {
        *out = false;
        return true;
    }
    return false;
}

static void handle_client(tg_admin_http_t *srv, int cfd) {
    char req[8192];
    size_t total = 0;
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
    total = (size_t)n;
    req[total] = '\0';

    /* Read remainder of HTTP body if Content-Length exceeds first packet. */
    char *hdr_end = strstr(req, "\r\n\r\n");
    if (hdr_end) {
        const char *cl = strcasestr(req, "Content-Length:");
        if (cl) {
            size_t content_len = (size_t)strtoul(cl + 15, NULL, 10);
            size_t body_have = total - (size_t)((hdr_end + 4) - req);
            while (body_have < content_len && total + 1 < sizeof(req)) {
                if (poll(&pfd, 1, 1000) <= 0) break;
                n = recv(cfd, req + total, sizeof(req) - 1 - total, 0);
                if (n <= 0) break;
                total += (size_t)n;
                req[total] = '\0';
                body_have += (size_t)n;
            }
        }
    }

    char method[16] = {0};
    char path[256]  = {0};
    if (sscanf(req, "%15s %255s", method, path) != 2) {
        const char *err = "{\"error\":\"malformed request\"}";
        send_response(cfd, 400, "Bad Request", "application/json", err, strlen(err));
        close(cfd);
        return;
    }

    /* Strip query string for exact routing. */
    char *q = strchr(path, '?');
    if (q) *q = '\0';

    const char *body = hdr_end ? (hdr_end + 4) : "";

    if (strcmp(method, "GET") == 0 && strcmp(path, "/health") == 0) {
        const char *ok = "{\"status\":\"ok\"}";
        send_response(cfd, 200, "OK", "application/json", ok, strlen(ok));
    } else if (strcmp(method, "GET") == 0 && strcmp(path, "/metrics") == 0) {
        char *out = (char *)malloc(65536);
        if (out) {
            size_t len = tg_metrics_format_prometheus(srv->metrics, out, 65536);
            send_response(cfd, 200, "OK", "text/plain; version=0.0.4", out, len);
            free(out);
        }
    } else if (strcmp(method, "GET") == 0 && strcmp(path, "/api/snapshot") == 0) {
        char *out = (char *)malloc(131072);
        if (out) {
            size_t len = tg_metrics_format_json(srv->metrics, out, 131072);
            send_response(cfd, 200, "OK", "application/json", out, len);
            free(out);
        }
    } else if (strcmp(method, "POST") == 0 && strcmp(path, "/api/config") == 0) {
        char policy_str[32];
        bool zc;
        uint64_t rate;
        bool do_reset = false;

        pthread_mutex_lock(&srv->metrics->lock);
        if (json_get_string(body, "policy", policy_str, sizeof(policy_str))) {
            tg_balancer_set_policy(&srv->metrics->balancer, tg_policy_parse(policy_str));
        }
        if (json_get_bool(body, "zero_copy", &zc)) {
            srv->metrics->zero_copy_enabled = zc;
        }
        if (json_get_uint64(body, "rate_limit_bps", &rate)) {
            tg_ratelimit_set_rate(&srv->metrics->ratelimit, rate);
        }
        (void)json_get_bool(body, "reset", &do_reset);
        pthread_mutex_unlock(&srv->metrics->lock);

        if (do_reset) {
            tg_metrics_reset(srv->metrics);
        }

        const char *ok = "{\"ok\":true}";
        send_response(cfd, 200, "OK", "application/json", ok, strlen(ok));
    } else if (strcmp(method, "POST") == 0 && strcmp(path, "/api/backend") == 0) {
        uint64_t idx = 0;
        bool enabled = true;
        bool reset_cb = false;
        if (!json_get_uint64(body, "index", &idx)) {
            const char *err = "{\"error\":\"missing backend index\"}";
            send_response(cfd, 400, "Bad Request", "application/json", err, strlen(err));
            close(cfd);
            return;
        }
        pthread_mutex_lock(&srv->metrics->lock);
        int rc = 0;
        if (json_get_bool(body, "enabled", &enabled)) {
            rc = tg_balancer_set_enabled(&srv->metrics->balancer, (int)idx, enabled);
        }
        if (json_get_bool(body, "reset_cb", &reset_cb) && reset_cb) {
            rc = tg_balancer_reset_cb(&srv->metrics->balancer, (int)idx);
        }
        pthread_mutex_unlock(&srv->metrics->lock);

        if (rc == 0) {
            const char *ok = "{\"ok\":true}";
            send_response(cfd, 200, "OK", "application/json", ok, strlen(ok));
        } else {
            const char *err = "{\"error\":\"invalid backend index\"}";
            send_response(cfd, 404, "Not Found", "application/json", err, strlen(err));
        }
    } else {
        const char *err = "{\"error\":\"not found\"}";
        send_response(cfd, 404, "Not Found", "application/json", err, strlen(err));
    }

    close(cfd);
}

static void *admin_loop(void *arg) {
    tg_admin_http_t *srv = (tg_admin_http_t *)arg;
    while (atomic_load(&srv->running)) {
        struct pollfd pfd = { .fd = srv->listen_fd, .events = POLLIN, .revents = 0 };
        int rc = poll(&pfd, 1, 200);
        if (rc <= 0) continue;

        int cfd = accept(srv->listen_fd, NULL, NULL);
        if (cfd < 0) continue;
        handle_client(srv, cfd);
    }
    return NULL;
}

int tg_admin_http_start(tg_admin_http_t *srv, tg_metrics_t *metrics,
                        const char *host, uint16_t port) {
    memset(srv, 0, sizeof(*srv));
    srv->metrics = metrics;
    snprintf(srv->bind_host, sizeof(srv->bind_host), "%s", host ? host : "127.0.0.1");
    srv->bind_port = port;

    int fd = socket(AF_INET, SOCK_STREAM, 0);
    if (fd < 0) return -1;

    int one = 1;
    setsockopt(fd, SOL_SOCKET, SO_REUSEADDR, &one, sizeof(one));

    struct sockaddr_in addr;
    memset(&addr, 0, sizeof(addr));
    addr.sin_family = AF_INET;
    addr.sin_port   = htons(port);
    if (inet_pton(AF_INET, srv->bind_host, &addr.sin_addr) != 1) {
        addr.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
    }

    if (bind(fd, (struct sockaddr *)&addr, sizeof(addr)) != 0) {
        close(fd);
        return -1;
    }
    if (listen(fd, 32) != 0) {
        close(fd);
        return -1;
    }

    srv->listen_fd = fd;
    atomic_store(&srv->running, true);
    if (pthread_create(&srv->thread, NULL, admin_loop, srv) != 0) {
        atomic_store(&srv->running, false);
        close(fd);
        return -1;
    }
    return 0;
}

void tg_admin_http_stop(tg_admin_http_t *srv) {
    if (!srv) return;
    if (atomic_exchange(&srv->running, false)) {
        pthread_join(srv->thread, NULL);
    }
    if (srv->listen_fd >= 0) {
        close(srv->listen_fd);
        srv->listen_fd = -1;
    }
}
