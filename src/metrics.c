#include "metrics.h"
#include <stdarg.h>

static void appendf(char *buf, size_t cap, size_t *pos, const char *fmt, ...) {
    if (*pos >= cap) return;
    va_list ap;
    va_start(ap, fmt);
    int n = vsnprintf(buf + *pos, cap - *pos, fmt, ap);
    va_end(ap);
    if (n > 0) {
        size_t adv = (size_t)n;
        if (*pos + adv >= cap) {
            *pos = cap - 1;
        } else {
            *pos += adv;
        }
    }
}

static void append_json_escaped(char *buf, size_t cap, size_t *pos, const char *s) {
    if (!s) return;
    for (const unsigned char *p = (const unsigned char *)s; *p && *pos + 1 < cap; p++) {
        unsigned char c = *p;
        if (c == '"' || c == '\\') {
            appendf(buf, cap, pos, "\\%c", c);
        } else if (c == '\n') {
            appendf(buf, cap, pos, "\\n");
        } else if (c == '\r') {
            appendf(buf, cap, pos, "\\r");
        } else if (c == '\t') {
            appendf(buf, cap, pos, "\\t");
        } else if (c < 0x20) {
            appendf(buf, cap, pos, "\\u%04x", (unsigned)c);
        } else {
            buf[*pos] = (char)c;
            (*pos)++;
            buf[*pos] = '\0';
        }
    }
}

void tg_metrics_init(tg_metrics_t *m, const char *listen_host, uint16_t listen_port,
                     const char *admin_host, uint16_t admin_port,
                     tg_lb_policy_t policy, bool zero_copy, uint64_t rate_bps) {
    memset(m, 0, sizeof(*m));
    pthread_mutex_init(&m->lock, NULL);
    m->start_wall_ms = tg_wall_ms();
    m->start_mono_ns = tg_now_ns();
    m->last_tick_ms  = tg_now_ms();
    m->zero_copy_enabled = zero_copy;

    snprintf(m->listen_host, sizeof(m->listen_host), "%s", listen_host ? listen_host : "127.0.0.1");
    m->listen_port = listen_port;
    snprintf(m->admin_host, sizeof(m->admin_host), "%s", admin_host ? admin_host : "127.0.0.1");
    m->admin_port = admin_port;

    tg_hdr_init(&m->hdr_connect);
    tg_hdr_init(&m->hdr_ttfb);
    tg_hdr_init(&m->hdr_e2e);
    tg_anomaly_init(&m->anomaly);
    tg_balancer_init(&m->balancer, policy);
    tg_ratelimit_init(&m->ratelimit, rate_bps);
}

void tg_metrics_destroy(tg_metrics_t *m) {
    if (!m) return;
    pthread_mutex_destroy(&m->lock);
}

void tg_metrics_reset(tg_metrics_t *m) {
    if (!m) return;
    pthread_mutex_lock(&m->lock);
    m->total_conns          = 0;
    m->failed_conns         = 0;
    m->retries              = 0;
    m->rejected_no_backend  = 0;
    m->bytes_in             = 0;
    m->bytes_out            = 0;
    m->backpressure_events  = 0;
    m->peak_ringbuf_bytes   = 0;
    m->zero_copy_conns      = 0;
    m->zero_copy_bytes      = 0;
    m->zero_copy_fallbacks  = 0;
    m->prev_bytes_total     = 0;
    m->prev_conns_total     = 0;
    m->history_head         = 0;
    m->history_count        = 0;
    m->recent_head          = 0;
    m->recent_count         = 0;
    m->ratelimit.throttled_hits  = 0;
    m->ratelimit.throttled_bytes = 0;

    tg_hdr_reset(&m->hdr_connect);
    tg_hdr_reset(&m->hdr_ttfb);
    tg_hdr_reset(&m->hdr_e2e);
    tg_anomaly_reset(&m->anomaly);

    for (size_t i = 0; i < m->balancer.count; i++) {
        tg_backend_t *bk = &m->balancer.items[i];
        bk->total_conns          = 0;
        bk->failed_conns         = 0;
        bk->bytes_in             = 0;
        bk->bytes_out            = 0;
        bk->ewma_rtt_us          = 1000.0;
        bk->last_rtt_us          = 0;
        bk->last_score           = 0.0;
        bk->consecutive_failures = 0;
        bk->cb_state             = TG_CB_CLOSED;
        bk->cooldown_ms          = bk->base_cooldown_ms;
        bk->open_until_ms        = 0;
        bk->cb_trips             = 0;
        bk->half_open_probe_inflight = false;
    }
    pthread_mutex_unlock(&m->lock);
}

void tg_metrics_tick(tg_metrics_t *m, uint64_t now_ms) {
    if (!m) return;
    pthread_mutex_lock(&m->lock);
    uint64_t dt_ms = now_ms > m->last_tick_ms ? (now_ms - m->last_tick_ms) : 0;
    if (dt_ms < 1000) {
        pthread_mutex_unlock(&m->lock);
        return;
    }

    uint64_t total_bytes = m->bytes_in + m->bytes_out;
    uint64_t d_bytes     = total_bytes >= m->prev_bytes_total ? (total_bytes - m->prev_bytes_total) : 0;
    uint64_t d_conns     = m->total_conns >= m->prev_conns_total ? (m->total_conns - m->prev_conns_total) : 0;

    m->prev_bytes_total = total_bytes;
    m->prev_conns_total = m->total_conns;
    m->last_tick_ms     = now_ms;

    tg_hdr_summary_t s;
    tg_hdr_summarize(&m->hdr_ttfb, &s);

    tg_history_point_t pt;
    memset(&pt, 0, sizeof(pt));
    pt.ts_ms         = tg_wall_ms();
    pt.bytes_per_sec = (uint64_t)((double)d_bytes * (1000.0 / (double)dt_ms));
    pt.conns_per_sec = (uint64_t)((double)d_conns * (1000.0 / (double)dt_ms));
    pt.p50_ms        = (double)s.p50_us / 1000.0;
    pt.p99_ms        = (double)s.p99_us / 1000.0;
    pt.ewma_ms       = m->anomaly.ewma_us / 1000.0;
    pt.cusum_pos     = m->anomaly.cusum_pos;
    pt.active_conns  = m->active_conns;

    double max_possible = (double)((m->active_conns > 0 ? m->active_conns : 1) * (2 * TG_RINGBUF_CAP));
    pt.ringbuf_util_pct = ((double)m->current_ringbuf_bytes / max_possible) * 100.0;
    if (pt.ringbuf_util_pct > 100.0) pt.ringbuf_util_pct = 100.0;

    m->history[m->history_head] = pt;
    m->history_head = (m->history_head + 1) % TG_HISTORY_POINTS;
    if (m->history_count < TG_HISTORY_POINTS) m->history_count++;

    pthread_mutex_unlock(&m->lock);
}

void tg_metrics_push_record(tg_metrics_t *m, const tg_conn_record_t *rec) {
    if (!m || !rec) return;
    pthread_mutex_lock(&m->lock);
    m->recent[m->recent_head] = *rec;
    m->recent_head = (m->recent_head + 1) % TG_RECENT_EVENTS;
    if (m->recent_count < TG_RECENT_EVENTS) m->recent_count++;
    pthread_mutex_unlock(&m->lock);
}

size_t tg_metrics_format_json(tg_metrics_t *m, char *buf, size_t cap) {
    if (!m || !buf || cap == 0) return 0;
    size_t pos = 0;

    pthread_mutex_lock(&m->lock);

    uint64_t uptime_s = (tg_now_ns() - m->start_mono_ns) / 1000000000ULL;
    tg_hdr_summary_t s_conn, s_ttfb, s_e2e;
    tg_hdr_summarize(&m->hdr_connect, &s_conn);
    tg_hdr_summarize(&m->hdr_ttfb,    &s_ttfb);
    tg_hdr_summarize(&m->hdr_e2e,     &s_e2e);

    tg_hdr_band_t bands[10];
    size_t n_bands = tg_hdr_display_bands(&m->hdr_ttfb, bands, 10);

    appendf(buf, cap, &pos, "{");
    appendf(buf, cap, &pos, "\"uptime_s\":%llu,", (unsigned long long)uptime_s);
    appendf(buf, cap, &pos, "\"listen\":\"");
    append_json_escaped(buf, cap, &pos, m->listen_host);
    appendf(buf, cap, &pos, ":%u\",", m->listen_port);
    appendf(buf, cap, &pos, "\"admin\":\"");
    append_json_escaped(buf, cap, &pos, m->admin_host);
    appendf(buf, cap, &pos, ":%u\",", m->admin_port);
    appendf(buf, cap, &pos, "\"policy\":\"%s\",", tg_policy_name(m->balancer.policy));
    appendf(buf, cap, &pos, "\"zero_copy_enabled\":%s,", m->zero_copy_enabled ? "true" : "false");
    appendf(buf, cap, &pos, "\"rate_limit_bps\":%llu,", (unsigned long long)m->ratelimit.rate_bps);
    appendf(buf, cap, &pos, "\"throttled_hits\":%llu,", (unsigned long long)m->ratelimit.throttled_hits);
    appendf(buf, cap, &pos, "\"throttled_bytes\":%llu,", (unsigned long long)m->ratelimit.throttled_bytes);

    appendf(buf, cap, &pos, "\"totals\":{");
    appendf(buf, cap, &pos, "\"total_conns\":%llu,", (unsigned long long)m->total_conns);
    appendf(buf, cap, &pos, "\"active_conns\":%llu,", (unsigned long long)m->active_conns);
    appendf(buf, cap, &pos, "\"failed_conns\":%llu,", (unsigned long long)m->failed_conns);
    appendf(buf, cap, &pos, "\"retries\":%llu,", (unsigned long long)m->retries);
    appendf(buf, cap, &pos, "\"rejected_no_backend\":%llu,", (unsigned long long)m->rejected_no_backend);
    appendf(buf, cap, &pos, "\"bytes_in\":%llu,", (unsigned long long)m->bytes_in);
    appendf(buf, cap, &pos, "\"bytes_out\":%llu,", (unsigned long long)m->bytes_out);
    appendf(buf, cap, &pos, "\"backpressure_events\":%llu,", (unsigned long long)m->backpressure_events);
    appendf(buf, cap, &pos, "\"peak_ringbuf_bytes\":%llu,", (unsigned long long)m->peak_ringbuf_bytes);
    appendf(buf, cap, &pos, "\"current_ringbuf_bytes\":%llu,", (unsigned long long)m->current_ringbuf_bytes);
    appendf(buf, cap, &pos, "\"zero_copy_conns\":%llu,", (unsigned long long)m->zero_copy_conns);
    appendf(buf, cap, &pos, "\"zero_copy_bytes\":%llu,", (unsigned long long)m->zero_copy_bytes);
    appendf(buf, cap, &pos, "\"zero_copy_fallbacks\":%llu,", (unsigned long long)m->zero_copy_fallbacks);
    appendf(buf, cap, &pos, "\"p2c_picks\":%llu", (unsigned long long)m->balancer.p2c_picks);
    appendf(buf, cap, &pos, "},");

    /* Latency summaries */
    appendf(buf, cap, &pos, "\"latency\":{");
    appendf(buf, cap, &pos,
            "\"connect\":{\"count\":%llu,\"min_us\":%llu,\"max_us\":%llu,\"mean_us\":%.1f,\"p50_us\":%llu,\"p90_us\":%llu,\"p95_us\":%llu,\"p99_us\":%llu,\"p999_us\":%llu},",
            (unsigned long long)s_conn.count, (unsigned long long)s_conn.min_us, (unsigned long long)s_conn.max_us,
            s_conn.mean_us, (unsigned long long)s_conn.p50_us, (unsigned long long)s_conn.p90_us,
            (unsigned long long)s_conn.p95_us, (unsigned long long)s_conn.p99_us, (unsigned long long)s_conn.p999_us);
    appendf(buf, cap, &pos,
            "\"ttfb\":{\"count\":%llu,\"min_us\":%llu,\"max_us\":%llu,\"mean_us\":%.1f,\"p50_us\":%llu,\"p90_us\":%llu,\"p95_us\":%llu,\"p99_us\":%llu,\"p999_us\":%llu},",
            (unsigned long long)s_ttfb.count, (unsigned long long)s_ttfb.min_us, (unsigned long long)s_ttfb.max_us,
            s_ttfb.mean_us, (unsigned long long)s_ttfb.p50_us, (unsigned long long)s_ttfb.p90_us,
            (unsigned long long)s_ttfb.p95_us, (unsigned long long)s_ttfb.p99_us, (unsigned long long)s_ttfb.p999_us);
    appendf(buf, cap, &pos,
            "\"e2e\":{\"count\":%llu,\"min_us\":%llu,\"max_us\":%llu,\"mean_us\":%.1f,\"p50_us\":%llu,\"p90_us\":%llu,\"p95_us\":%llu,\"p99_us\":%llu,\"p999_us\":%llu},",
            (unsigned long long)s_e2e.count, (unsigned long long)s_e2e.min_us, (unsigned long long)s_e2e.max_us,
            s_e2e.mean_us, (unsigned long long)s_e2e.p50_us, (unsigned long long)s_e2e.p90_us,
            (unsigned long long)s_e2e.p95_us, (unsigned long long)s_e2e.p99_us, (unsigned long long)s_e2e.p999_us);

    appendf(buf, cap, &pos, "\"histogram_bands\":[");
    for (size_t i = 0; i < n_bands; i++) {
        appendf(buf, cap, &pos, "%s{\"label\":\"%s\",\"le_us\":%llu,\"count\":%llu}",
                i > 0 ? "," : "", bands[i].label,
                (unsigned long long)bands[i].le_us, (unsigned long long)bands[i].count);
    }
    appendf(buf, cap, &pos, "],\"hdr_memory_bytes\":%zu,\"hdr_buckets\":%d},",
            sizeof(tg_hdr_t), TG_HDR_TOTAL_BUCKETS);

    /* Anomaly detector state */
    appendf(buf, cap, &pos, "\"anomaly\":{");
    appendf(buf, cap, &pos, "\"count\":%llu,", (unsigned long long)m->anomaly.count);
    appendf(buf, cap, &pos, "\"warmup_samples\":%llu,", (unsigned long long)m->anomaly.warmup_samples);
    appendf(buf, cap, &pos, "\"mean_us\":%.1f,", m->anomaly.mean_us);
    appendf(buf, cap, &pos, "\"stddev_us\":%.1f,", tg_anomaly_stddev(&m->anomaly));
    appendf(buf, cap, &pos, "\"ewma_us\":%.1f,", m->anomaly.ewma_us);
    appendf(buf, cap, &pos, "\"baseline_mean_us\":%.1f,", m->anomaly.baseline_mean);
    appendf(buf, cap, &pos, "\"baseline_std_us\":%.1f,", m->anomaly.baseline_std);
    appendf(buf, cap, &pos, "\"cusum_pos\":%.3f,", m->anomaly.cusum_pos);
    appendf(buf, cap, &pos, "\"cusum_k\":%.2f,", m->anomaly.cusum_k);
    appendf(buf, cap, &pos, "\"cusum_h\":%.2f,", m->anomaly.cusum_h);
    appendf(buf, cap, &pos, "\"last_z\":%.2f,", m->anomaly.last_z);
    appendf(buf, cap, &pos, "\"last_sample_us\":%llu,", (unsigned long long)m->anomaly.last_sample_us);
    appendf(buf, cap, &pos, "\"anomaly_count\":%llu,", (unsigned long long)m->anomaly.anomaly_count);
    appendf(buf, cap, &pos, "\"spike_count\":%llu,", (unsigned long long)m->anomaly.spike_count);
    appendf(buf, cap, &pos, "\"in_anomaly\":%s", m->anomaly.in_anomaly ? "true" : "false");
    appendf(buf, cap, &pos, "},");

    /* Backends */
    appendf(buf, cap, &pos, "\"backends\":[");
    for (size_t i = 0; i < m->balancer.count; i++) {
        const tg_backend_t *bk = &m->balancer.items[i];
        appendf(buf, cap, &pos, "%s{\"index\":%zu,\"name\":\"", i > 0 ? "," : "", i);
        append_json_escaped(buf, cap, &pos, bk->name);
        appendf(buf, cap, &pos, "\",\"host\":\"");
        append_json_escaped(buf, cap, &pos, bk->host);
        appendf(buf, cap, &pos,
                "\",\"port\":%u,"
                "\"enabled\":%s,\"total_conns\":%llu,\"active_conns\":%llu,"
                "\"failed_conns\":%llu,\"bytes_in\":%llu,\"bytes_out\":%llu,"
                "\"ewma_rtt_us\":%.1f,\"last_rtt_us\":%llu,\"score\":%.1f,"
                "\"cb_state\":\"%s\",\"consecutive_failures\":%u,\"cb_trips\":%llu,"
                "\"cooldown_ms\":%llu}",
                bk->port,
                bk->enabled ? "true" : "false",
                (unsigned long long)bk->total_conns, (unsigned long long)bk->active_conns,
                (unsigned long long)bk->failed_conns, (unsigned long long)bk->bytes_in,
                (unsigned long long)bk->bytes_out, bk->ewma_rtt_us,
                (unsigned long long)bk->last_rtt_us, bk->last_score,
                tg_cb_state_name(bk->cb_state), bk->consecutive_failures,
                (unsigned long long)bk->cb_trips, (unsigned long long)bk->cooldown_ms);
    }
    appendf(buf, cap, &pos, "],");

    /* Time-series history (oldest -> newest) */
    appendf(buf, cap, &pos, "\"history\":[");
    size_t h_start = (m->history_count == TG_HISTORY_POINTS) ? m->history_head : 0;
    for (size_t i = 0; i < m->history_count; i++) {
        const tg_history_point_t *pt = &m->history[(h_start + i) % TG_HISTORY_POINTS];
        appendf(buf, cap, &pos,
                "%s{\"ts_ms\":%llu,\"bps\":%llu,\"cps\":%llu,\"p50_ms\":%.3f,"
                "\"p99_ms\":%.3f,\"ewma_ms\":%.3f,\"cusum\":%.3f,\"active\":%llu,"
                "\"ringbuf_pct\":%.1f}",
                i > 0 ? "," : "", (unsigned long long)pt->ts_ms,
                (unsigned long long)pt->bytes_per_sec, (unsigned long long)pt->conns_per_sec,
                pt->p50_ms, pt->p99_ms, pt->ewma_ms, pt->cusum_pos,
                (unsigned long long)pt->active_conns, pt->ringbuf_util_pct);
    }
    appendf(buf, cap, &pos, "],");

    /* Recent completed connections (newest -> oldest) */
    appendf(buf, cap, &pos, "\"recent_conns\":[");
    for (size_t i = 0; i < m->recent_count; i++) {
        size_t idx = (m->recent_head + TG_RECENT_EVENTS - 1 - i) % TG_RECENT_EVENTS;
        const tg_conn_record_t *r = &m->recent[idx];
        appendf(buf, cap, &pos,
                "%s{\"id\":%llu,\"ts_ms\":%llu,\"client\":\"",
                i > 0 ? "," : "", (unsigned long long)r->id, (unsigned long long)r->ts_ms);
        append_json_escaped(buf, cap, &pos, r->client_addr);
        appendf(buf, cap, &pos, "\",\"backend\":\"");
        append_json_escaped(buf, cap, &pos, r->backend_name);
        appendf(buf, cap, &pos,
                "\",\"backend_port\":%u,\"bytes_in\":%llu,\"bytes_out\":%llu,"
                "\"connect_rtt_us\":%llu,\"ttfb_us\":%llu,\"duration_us\":%llu,"
                "\"zero_copy\":%s,\"backpressure\":%s,\"anomaly\":%s,\"reason\":\"",
                r->backend_port,
                (unsigned long long)r->bytes_in, (unsigned long long)r->bytes_out,
                (unsigned long long)r->connect_rtt_us, (unsigned long long)r->ttfb_us,
                (unsigned long long)r->duration_us,
                r->used_zero_copy ? "true" : "false",
                r->hit_backpressure ? "true" : "false",
                r->anomaly_flag ? "true" : "false");
        append_json_escaped(buf, cap, &pos, r->close_reason);
        appendf(buf, cap, &pos, "\"}");
    }
    appendf(buf, cap, &pos, "]}");

    pthread_mutex_unlock(&m->lock);
    return pos;
}

size_t tg_metrics_format_prometheus(tg_metrics_t *m, char *buf, size_t cap) {
    if (!m || !buf || cap == 0) return 0;
    size_t pos = 0;

    pthread_mutex_lock(&m->lock);
    tg_hdr_summary_t s_ttfb;
    tg_hdr_summarize(&m->hdr_ttfb, &s_ttfb);
    tg_hdr_band_t bands[10];
    size_t n_bands = tg_hdr_display_bands(&m->hdr_ttfb, bands, 10);

    appendf(buf, cap, &pos,
            "# HELP tracegate_connections_total Total accepted client TCP connections.\n"
            "# TYPE tracegate_connections_total counter\n"
            "tracegate_connections_total %llu\n",
            (unsigned long long)m->total_conns);
    appendf(buf, cap, &pos,
            "# HELP tracegate_connections_active Current active proxied TCP connections.\n"
            "# TYPE tracegate_connections_active gauge\n"
            "tracegate_connections_active %llu\n",
            (unsigned long long)m->active_conns);
    appendf(buf, cap, &pos,
            "# HELP tracegate_bytes_total Total bytes relayed through the proxy.\n"
            "# TYPE tracegate_bytes_total counter\n"
            "tracegate_bytes_total{direction=\"in\"} %llu\n"
            "tracegate_bytes_total{direction=\"out\"} %llu\n",
            (unsigned long long)m->bytes_in, (unsigned long long)m->bytes_out);
    appendf(buf, cap, &pos,
            "# HELP tracegate_backpressure_events_total Times ring buffer paused EPOLLIN.\n"
            "# TYPE tracegate_backpressure_events_total counter\n"
            "tracegate_backpressure_events_total %llu\n",
            (unsigned long long)m->backpressure_events);
    appendf(buf, cap, &pos,
            "# HELP tracegate_cusum_statistic Current Page CUSUM drift score.\n"
            "# TYPE tracegate_cusum_statistic gauge\n"
            "tracegate_cusum_statistic %.4f\n",
            m->anomaly.cusum_pos);
    appendf(buf, cap, &pos,
            "# HELP tracegate_anomalies_total Total CUSUM latency drift alarms fired.\n"
            "# TYPE tracegate_anomalies_total counter\n"
            "tracegate_anomalies_total %llu\n",
            (unsigned long long)m->anomaly.anomaly_count);
    appendf(buf, cap, &pos,
            "# HELP tracegate_ttfb_microseconds Time-to-first-byte HDR histogram.\n"
            "# TYPE tracegate_ttfb_microseconds histogram\n");

    uint64_t cum = 0;
    for (size_t i = 0; i < n_bands; i++) {
        cum += bands[i].count;
        if (bands[i].le_us == UINT64_MAX) {
            appendf(buf, cap, &pos, "tracegate_ttfb_microseconds_bucket{le=\"+Inf\"} %llu\n",
                    (unsigned long long)cum);
        } else {
            appendf(buf, cap, &pos, "tracegate_ttfb_microseconds_bucket{le=\"%llu\"} %llu\n",
                    (unsigned long long)bands[i].le_us, (unsigned long long)cum);
        }
    }
    appendf(buf, cap, &pos, "tracegate_ttfb_microseconds_count %llu\n",
            (unsigned long long)s_ttfb.count);
    appendf(buf, cap, &pos, "tracegate_ttfb_microseconds_sum %.0f\n",
            s_ttfb.mean_us * (double)s_ttfb.count);

    appendf(buf, cap, &pos,
            "# HELP tracegate_backend_ewma_rtt_microseconds Peak-EWMA RTT per backend.\n"
            "# TYPE tracegate_backend_ewma_rtt_microseconds gauge\n");
    for (size_t i = 0; i < m->balancer.count; i++) {
        const tg_backend_t *bk = &m->balancer.items[i];
        appendf(buf, cap, &pos,
                "tracegate_backend_ewma_rtt_microseconds{backend=\"%s\",port=\"%u\"} %.2f\n",
                bk->name, bk->port, bk->ewma_rtt_us);
    }

    pthread_mutex_unlock(&m->lock);
    return pos;
}
