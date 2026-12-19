#include "proxy.h"
#include "metrics_http.h"
#include <signal.h>
#include <ctype.h>

static tg_proxy_t *g_proxy = NULL;

static void handle_signal(int sig) {
    (void)sig;
    if (g_proxy) {
        tg_proxy_stop(g_proxy);
    }
}

/* Parses backend specification: [name=]host:port */
static int parse_backend_spec(const char *spec, char *name, size_t nsz,
                              char *host, size_t hsz, uint16_t *port) {
    if (!spec || !spec[0]) return -1;
    const char *eq = strchr(spec, '=');
    const char *hp = spec;
    if (eq) {
        size_t nl = (size_t)(eq - spec);
        if (nl >= nsz) nl = nsz - 1;
        memcpy(name, spec, nl);
        name[nl] = '\0';
        hp = eq + 1;
    } else {
        name[0] = '\0';
    }

    const char *colon = strrchr(hp, ':');
    if (!colon) return -1;
    size_t hl = (size_t)(colon - hp);
    if (hl == 0 || hl >= hsz) return -1;
    memcpy(host, hp, hl);
    host[hl] = '\0';

    long p = strtol(colon + 1, NULL, 10);
    if (p <= 0 || p > 65535) return -1;
    *port = (uint16_t)p;
    return 0;
}

static void print_usage(const char *prog) {
    fprintf(stderr,
            "Usage: %s [options]\n"
            "  --listen HOST:PORT    Proxy listen address (default: 127.0.0.1:8080)\n"
            "  --admin HOST:PORT     Metrics/control HTTP address (default: 127.0.0.1:9090)\n"
            "  --backend SPEC        Add backend [name=]host:port (repeatable)\n"
            "  --policy POLICY       round_robin | least_conn | p2c_ewma (default: p2c_ewma)\n"
            "  --zero-copy           Enable Linux splice(2) zero-copy fast path\n"
            "  --rate-limit BPS      Global token-bucket limit in bytes/sec (0 = unlimited)\n"
            "  --help                Show this help\n",
            prog);
}

int main(int argc, char **argv) {
    /* Ignore SIGPIPE so abruptly closed client sockets return EPIPE instead of killing proxy. */
    signal(SIGPIPE, SIG_IGN);
    signal(SIGINT,  handle_signal);
    signal(SIGTERM, handle_signal);

    char listen_host[64] = "127.0.0.1";
    uint16_t listen_port = 8080;
    char admin_host[64]  = "127.0.0.1";
    uint16_t admin_port  = 9090;
    tg_lb_policy_t policy = TG_POLICY_P2C_EWMA;
    bool zero_copy       = false;
    uint64_t rate_bps    = 0;

    typedef struct {
        char name[32];
        char host[64];
        uint16_t port;
    } bspec_t;
    bspec_t backends[TG_MAX_BACKENDS];
    size_t n_backends = 0;

    for (int i = 1; i < argc; i++) {
        if (strcmp(argv[i], "--help") == 0) {
            print_usage(argv[0]);
            return 0;
        } else if (strcmp(argv[i], "--listen") == 0 && i + 1 < argc) {
            char dummy[32];
            if (parse_backend_spec(argv[++i], dummy, sizeof(dummy),
                                   listen_host, sizeof(listen_host), &listen_port) != 0) {
                TG_LOG("ERR", "Invalid --listen value: %s", argv[i]);
                return 1;
            }
        } else if (strcmp(argv[i], "--admin") == 0 && i + 1 < argc) {
            char dummy[32];
            if (parse_backend_spec(argv[++i], dummy, sizeof(dummy),
                                   admin_host, sizeof(admin_host), &admin_port) != 0) {
                TG_LOG("ERR", "Invalid --admin value: %s", argv[i]);
                return 1;
            }
        } else if (strcmp(argv[i], "--backend") == 0 && i + 1 < argc) {
            if (n_backends >= TG_MAX_BACKENDS) {
                TG_LOG("ERR", "Maximum backends (%d) exceeded", TG_MAX_BACKENDS);
                return 1;
            }
            if (parse_backend_spec(argv[++i],
                                   backends[n_backends].name, sizeof(backends[n_backends].name),
                                   backends[n_backends].host, sizeof(backends[n_backends].host),
                                   &backends[n_backends].port) != 0) {
                TG_LOG("ERR", "Invalid --backend value: %s", argv[i]);
                return 1;
            }
            n_backends++;
        } else if (strcmp(argv[i], "--policy") == 0 && i + 1 < argc) {
            policy = tg_policy_parse(argv[++i]);
        } else if (strcmp(argv[i], "--zero-copy") == 0) {
            zero_copy = true;
        } else if (strcmp(argv[i], "--rate-limit") == 0 && i + 1 < argc) {
            rate_bps = strtoull(argv[++i], NULL, 10);
        } else {
            TG_LOG("ERR", "Unknown option: %s", argv[i]);
            print_usage(argv[0]);
            return 1;
        }
    }

    if (n_backends == 0) {
        TG_LOG("ERR", "At least one --backend is required");
        print_usage(argv[0]);
        return 1;
    }

    tg_metrics_t metrics;
    tg_metrics_init(&metrics, listen_host, listen_port, admin_host, admin_port,
                    policy, zero_copy, rate_bps);

    for (size_t i = 0; i < n_backends; i++) {
        tg_balancer_add(&metrics.balancer, backends[i].name, backends[i].host, backends[i].port);
    }

    tg_admin_http_t admin;
    if (tg_admin_http_start(&admin, &metrics, admin_host, admin_port) != 0) {
        TG_LOG("ERR", "Failed to start admin HTTP server on %s:%u: %s",
               admin_host, admin_port, strerror(errno));
        tg_metrics_destroy(&metrics);
        return 1;
    }

    tg_proxy_t proxy;
    if (tg_proxy_init(&proxy, &metrics, listen_host, listen_port) != 0) {
        TG_LOG("ERR", "Failed to start TCP proxy on %s:%u: %s",
               listen_host, listen_port, strerror(errno));
        tg_admin_http_stop(&admin);
        tg_metrics_destroy(&metrics);
        return 1;
    }

    g_proxy = &proxy;
    TG_LOG("INFO", "TraceGate C11 proxy listening on %s:%u (admin http://%s:%u, policy=%s, backends=%zu)",
           listen_host, listen_port, admin_host, admin_port, tg_policy_name(policy), n_backends);

    tg_proxy_run(&proxy);

    TG_LOG("INFO", "Shutting down gracefully...");
    tg_proxy_destroy(&proxy);
    tg_admin_http_stop(&admin);
    tg_metrics_destroy(&metrics);
    return 0;
}
