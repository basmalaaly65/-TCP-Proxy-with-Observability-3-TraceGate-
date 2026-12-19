#ifndef TRACEGATE_METRICS_H
#define TRACEGATE_METRICS_H

#include "common.h"
#include "hdr_histogram.h"
#include "anomaly.h"
#include "balancer.h"
#include "ratelimit.h"
#include <pthread.h>

typedef struct {
    uint64_t ts_ms;
    uint64_t bytes_per_sec;
    uint64_t conns_per_sec;
    double   p50_ms;
    double   p99_ms;
    double   ewma_ms;
    double   cusum_pos;
    uint64_t active_conns;
    double   ringbuf_util_pct;
} tg_history_point_t;

typedef struct {
    uint64_t id;
    uint64_t ts_ms;
    char     client_addr[48];
    char     backend_name[32];
    uint16_t backend_port;
    uint64_t bytes_in;
    uint64_t bytes_out;
    uint64_t connect_rtt_us;
    uint64_t ttfb_us;
    uint64_t duration_us;
    bool     used_zero_copy;
    bool     hit_backpressure;
    bool     anomaly_flag;
    char     close_reason[24];
} tg_conn_record_t;

typedef struct {
    pthread_mutex_t lock;

    uint64_t start_wall_ms;
    uint64_t start_mono_ns;

    /* Core counters */
    uint64_t total_conns;
    uint64_t active_conns;
    uint64_t failed_conns;
    uint64_t retries;
    uint64_t rejected_no_backend;
    uint64_t bytes_in;
    uint64_t bytes_out;
    uint64_t backpressure_events;
    uint64_t peak_ringbuf_bytes;

    /* Data path counters */
    bool     zero_copy_enabled;
    uint64_t zero_copy_conns;
    uint64_t zero_copy_bytes;
    uint64_t zero_copy_fallbacks;

    /* Current instantaneous metrics */
    uint64_t last_tick_ms;
    uint64_t prev_bytes_total;
    uint64_t prev_conns_total;
    uint64_t current_ringbuf_bytes;

    /* Live subsystems protected by mutex when mutated/snapshotted */
    tg_hdr_t       hdr_connect;   /* TCP connect handshake RTT */
    tg_hdr_t       hdr_ttfb;      /* Time to first upstream byte */
    tg_hdr_t       hdr_e2e;       /* Request/connection latency */
    tg_anomaly_t   anomaly;       /* Welford + EWMA + CUSUM */
    tg_balancer_t  balancer;      /* P2C-EWMA + Circuit Breaker */
    tg_ratelimit_t ratelimit;     /* Token bucket limiter */

    /* Rolling 60s time-series */
    tg_history_point_t history[TG_HISTORY_POINTS];
    size_t             history_head;
    size_t             history_count;

    /* Recent completed connections */
    tg_conn_record_t recent[TG_RECENT_EVENTS];
    size_t           recent_head;
    size_t           recent_count;

    /* Proxy binding info */
    char     listen_host[64];
    uint16_t listen_port;
    char     admin_host[64];
    uint16_t admin_port;
} tg_metrics_t;

void tg_metrics_init(tg_metrics_t *m, const char *listen_host, uint16_t listen_port,
                     const char *admin_host, uint16_t admin_port,
                     tg_lb_policy_t policy, bool zero_copy, uint64_t rate_bps);
void tg_metrics_destroy(tg_metrics_t *m);
void tg_metrics_reset(tg_metrics_t *m);
void tg_metrics_tick(tg_metrics_t *m, uint64_t now_ms);
void tg_metrics_push_record(tg_metrics_t *m, const tg_conn_record_t *rec);

/* Serializes complete JSON telemetry snapshot into caller-provided buffer. */
size_t tg_metrics_format_json(tg_metrics_t *m, char *buf, size_t cap);

/* Serializes Prometheus text exposition format into caller-provided buffer. */
size_t tg_metrics_format_prometheus(tg_metrics_t *m, char *buf, size_t cap);

#endif /* TRACEGATE_METRICS_H */
