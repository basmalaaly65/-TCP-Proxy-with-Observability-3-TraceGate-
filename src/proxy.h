#ifndef TRACEGATE_PROXY_H
#define TRACEGATE_PROXY_H

#include "common.h"
#include "ringbuf.h"
#include "metrics.h"

typedef enum {
    TG_CONN_CONNECTING = 0,
    TG_CONN_RELAYING   = 1
} tg_conn_state_t;

/*
 * Per-connection state object managed by the epoll event loop.
 *
 * Half-duplex lifecycle flags:
 *   - client_eof: client sent FIN (no more bytes arriving on client_fd).
 *   - upstream_eof: backend sent FIN (no more bytes arriving on upstream_fd).
 *   - client_shut_wr: we already called shutdown(client_fd, SHUT_WR) after
 *                     draining upstream -> client buffer.
 *   - upstream_shut_wr: we already called shutdown(upstream_fd, SHUT_WR) after
 *                       draining client -> upstream buffer.
 *
 * Using SHUT_WR propagation instead of immediate close() prevents losing
 * trailing response bytes on protocols like HTTP/1.0 or netcat piped input.
 */
typedef struct tg_conn {
    uint64_t        id;
    tg_conn_state_t state;
    int             client_fd;
    int             upstream_fd;
    int             backend_idx;
    int             retries_left;
    uint32_t        tried_mask;
    char            client_addr[48];

    /* Ring buffers:
     *   c2u: bytes read from client, waiting to be written to upstream
     *   u2c: bytes read from upstream, waiting to be written to client */
    tg_ringbuf_t    c2u;
    tg_ringbuf_t    u2c;

    /* Optional Linux splice(2) kernel pipe fast path */
    bool            use_zero_copy;
    int             pipe_c2u[2];
    int             pipe_u2c[2];
    size_t          pipe_c2u_len;
    size_t          pipe_u2c_len;

    bool            client_eof;
    bool            upstream_eof;
    bool            client_shut_wr;
    bool            upstream_shut_wr;
    bool            got_first_byte;
    bool            hit_backpressure;
    bool            anomaly_flag;
    bool            closed;

    uint64_t        created_ns;
    uint64_t        connect_start_ns;
    uint64_t        connect_rtt_us;
    uint64_t        first_tx_ns;
    uint64_t        ttfb_us;
    uint64_t        last_active_ms;
    uint64_t        bytes_in;
    uint64_t        bytes_out;

    struct tg_conn *prev;
    struct tg_conn *next;
    struct tg_conn *free_next;
} tg_conn_t;

typedef struct {
    int            epoll_fd;
    int            listen_fd;
    tg_metrics_t  *metrics;
    _Atomic bool   running;
    uint64_t       next_conn_id;
    uint32_t       connect_timeout_ms;
    uint32_t       idle_timeout_ms;
    int            max_retries;
    tg_conn_t     *conns_head;
    tg_conn_t     *free_head;
} tg_proxy_t;

int  tg_proxy_init(tg_proxy_t *p, tg_metrics_t *metrics,
                   const char *host, uint16_t port);
void tg_proxy_run(tg_proxy_t *p);
void tg_proxy_stop(tg_proxy_t *p);
void tg_proxy_destroy(tg_proxy_t *p);

#endif /* TRACEGATE_PROXY_H */
