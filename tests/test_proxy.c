#include "proxy.h"
#include "metrics_http.h"
#include <assert.h>
#include <sys/socket.h>
#include <netinet/in.h>
#include <arpa/inet.h>
#include <unistd.h>
#include <pthread.h>
#include <signal.h>

typedef struct {
    int            listen_fd;
    uint16_t       port;
    _Atomic bool   running;
    pthread_t      thread;
} echo_srv_t;

static void *echo_loop(void *arg) {
    echo_srv_t *s = (echo_srv_t *)arg;
    while (atomic_load(&s->running)) {
        fd_set rfds;
        FD_ZERO(&rfds);
        FD_SET(s->listen_fd, &rfds);
        struct timeval tv = { .tv_sec = 0, .tv_usec = 100000 };
        if (select(s->listen_fd + 1, &rfds, NULL, NULL, &tv) <= 0) continue;

        int cfd = accept(s->listen_fd, NULL, NULL);
        if (cfd < 0) continue;
        uint8_t buf[4096];
        for (;;) {
            ssize_t n = recv(cfd, buf, sizeof(buf), 0);
            if (n <= 0) break;
            size_t off = 0;
            while (off < (size_t)n) {
                ssize_t w = send(cfd, buf + off, (size_t)n - off, MSG_NOSIGNAL);
                if (w <= 0) break;
                off += (size_t)w;
            }
        }
        close(cfd);
    }
    return NULL;
}

static uint16_t start_echo(echo_srv_t *s) {
    memset(s, 0, sizeof(*s));
    int fd = socket(AF_INET, SOCK_STREAM, 0);
    assert(fd >= 0);
    int one = 1;
    setsockopt(fd, SOL_SOCKET, SO_REUSEADDR, &one, sizeof(one));
    struct sockaddr_in addr = {0};
    addr.sin_family = AF_INET;
    addr.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
    addr.sin_port = 0; /* ephemeral port */
    assert(bind(fd, (struct sockaddr *)&addr, sizeof(addr)) == 0);
    assert(listen(fd, 16) == 0);
    socklen_t len = sizeof(addr);
    assert(getsockname(fd, (struct sockaddr *)&addr, &len) == 0);
    s->listen_fd = fd;
    s->port = ntohs(addr.sin_port);
    atomic_store(&s->running, true);
    assert(pthread_create(&s->thread, NULL, echo_loop, s) == 0);
    return s->port;
}

static void stop_echo(echo_srv_t *s) {
    atomic_store(&s->running, false);
    pthread_join(s->thread, NULL);
    close(s->listen_fd);
}

static int connect_loopback(uint16_t port) {
    int fd = socket(AF_INET, SOCK_STREAM, 0);
    assert(fd >= 0);
    struct sockaddr_in addr = {0};
    addr.sin_family = AF_INET;
    addr.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
    addr.sin_port = htons(port);
    assert(connect(fd, (struct sockaddr *)&addr, sizeof(addr)) == 0);
    return fd;
}

typedef struct {
    tg_proxy_t *proxy;
} proxy_arg_t;

static void *proxy_thread_fn(void *arg) {
    tg_proxy_t *p = ((proxy_arg_t *)arg)->proxy;
    tg_proxy_run(p);
    return NULL;
}

static uint16_t pick_free_port(void) {
    int fd = socket(AF_INET, SOCK_STREAM, 0);
    assert(fd >= 0);
    struct sockaddr_in addr = {0};
    addr.sin_family = AF_INET;
    addr.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
    addr.sin_port = 0;
    assert(bind(fd, (struct sockaddr *)&addr, sizeof(addr)) == 0);
    socklen_t len = sizeof(addr);
    assert(getsockname(fd, (struct sockaddr *)&addr, &len) == 0);
    uint16_t port = ntohs(addr.sin_port);
    close(fd);
    return port;
}

int main(void) {
    signal(SIGPIPE, SIG_IGN);
    printf("=== TraceGate C11 Proxy Integration Tests ===\n");

    echo_srv_t echo;
    uint16_t echo_port = start_echo(&echo);
    uint16_t proxy_port = pick_free_port();
    uint16_t admin_port = pick_free_port();
    uint16_t dead_port  = pick_free_port(); /* nothing listening -> tests failover */

    tg_metrics_t metrics;
    tg_metrics_init(&metrics, "127.0.0.1", proxy_port, "127.0.0.1", admin_port,
                    TG_POLICY_P2C_EWMA, false, 0);
    tg_balancer_add(&metrics.balancer, "dead", "127.0.0.1", dead_port);
    tg_balancer_add(&metrics.balancer, "live", "127.0.0.1", echo_port);

    tg_admin_http_t admin;
    assert(tg_admin_http_start(&admin, &metrics, "127.0.0.1", admin_port) == 0);

    tg_proxy_t proxy;
    assert(tg_proxy_init(&proxy, &metrics, "127.0.0.1", proxy_port) == 0);
    proxy_arg_t pa = { .proxy = &proxy };
    pthread_t pthr;
    assert(pthread_create(&pthr, NULL, proxy_thread_fn, &pa) == 0);

    /* Test 1: Multi-connection echo + half-close SHUT_WR trailing byte integrity */
    printf("  [RUN ] test_half_close_and_failover ... ");
    const size_t PAYLOAD_LEN = 4096;
    uint8_t tx[PAYLOAD_LEN], rx[PAYLOAD_LEN];
    for (size_t i = 0; i < PAYLOAD_LEN; i++) tx[i] = (uint8_t)(i & 0xFF);

    for (int iter = 0; iter < 6; iter++) {
        int cfd = connect_loopback(proxy_port);
        size_t sent = 0;
        while (sent < PAYLOAD_LEN) {
            ssize_t w = send(cfd, tx + sent, PAYLOAD_LEN - sent, 0);
            assert(w > 0);
            sent += (size_t)w;
        }
        /* Send FIN immediately while still reading the echoed response! */
        shutdown(cfd, SHUT_WR);

        size_t got = 0;
        while (got < PAYLOAD_LEN) {
            ssize_t r = recv(cfd, rx + got, PAYLOAD_LEN - got, 0);
            if (r == 0) break;
            assert(r > 0);
            got += (size_t)r;
        }
        assert(got == PAYLOAD_LEN);
        assert(memcmp(tx, rx, PAYLOAD_LEN) == 0);
        close(cfd);
    }
    printf("PASS\n");

    /* Test 2: Embedded HTTP JSON & Prometheus observability endpoints */
    printf("  [RUN ] test_metrics_http_endpoints ... ");
    int afd = connect_loopback(admin_port);
    const char *req = "GET /api/snapshot HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: close\r\n\r\n";
    assert(send(afd, req, strlen(req), 0) > 0);
    char resp[32768];
    size_t rlen = 0;
    for (;;) {
        ssize_t r = recv(afd, resp + rlen, sizeof(resp) - 1 - rlen, 0);
        if (r <= 0) break;
        rlen += (size_t)r;
    }
    resp[rlen] = '\0';
    close(afd);
    assert(strstr(resp, "200 OK") != NULL);
    assert(strstr(resp, "\"histogram_bands\"") != NULL);
    assert(strstr(resp, "\"cusum_pos\"") != NULL);

    int mfd = connect_loopback(admin_port);
    const char *mreq = "GET /metrics HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: close\r\n\r\n";
    assert(send(mfd, mreq, strlen(mreq), 0) > 0);
    rlen = 0;
    for (;;) {
        ssize_t r = recv(mfd, resp + rlen, sizeof(resp) - 1 - rlen, 0);
        if (r <= 0) break;
        rlen += (size_t)r;
    }
    resp[rlen] = '\0';
    close(mfd);
    assert(strstr(resp, "tracegate_ttfb_microseconds_bucket") != NULL);
    assert(strstr(resp, "tracegate_connections_total") != NULL);
    printf("PASS\n");

    tg_proxy_stop(&proxy);
    pthread_join(pthr, NULL);
    tg_proxy_destroy(&proxy);
    tg_admin_http_stop(&admin);
    tg_metrics_destroy(&metrics);
    stop_echo(&echo);

    printf("All 2 integration tests passed.\n");
    return 0;
}
