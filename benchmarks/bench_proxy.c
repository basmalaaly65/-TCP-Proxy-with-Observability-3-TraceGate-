#include "balancer.h"
#include "hdr_histogram.h"
#include <stdio.h>
#include <stdlib.h>

/*
 * Reproducible Algorithm Benchmark:
 *   Compares Round-Robin vs. Least-Connections vs. P2C-EWMA on a simulated
 *   heterogeneous 4-backend cluster where backend #3 experiences a 15x latency
 *   degradation (e.g. GC pause or noisy neighbor).
 *
 *   Measures HDRHistogram throughput (ops/sec) and tail-latency (p50, p95, p99).
 */

static void bench_policy(tg_lb_policy_t policy, const char *label) {
    tg_balancer_t b;
    tg_balancer_init(&b, policy);
    tg_balancer_add(&b, "node-a", "127.0.0.1", 9101);
    tg_balancer_add(&b, "node-b", "127.0.0.1", 9102);
    tg_balancer_add(&b, "node-c", "127.0.0.1", 9103);
    tg_balancer_add(&b, "node-d-slow", "127.0.0.1", 9104);

    static const uint64_t true_rtt_us[4] = { 800, 900, 1000, 14000 };

    tg_hdr_t h;
    tg_hdr_init(&h);

    const int N = 20000;
    uint64_t t_ns = tg_now_ns();
    uint64_t t_ms = t_ns / 1000000ULL;

    for (int i = 0; i < N; i++) {
        int idx = tg_balancer_pick(&b, t_ms, t_ns);
        tg_balancer_on_conn_start(&b, idx);
        uint64_t rtt = true_rtt_us[idx] + (uint64_t)((i * 37) % 150);
        tg_hdr_record(&h, rtt);
        tg_balancer_on_rtt_sample(&b, idx, rtt, t_ns);
        tg_balancer_on_conn_close(&b, idx, 512, 512);
        t_ns += 500000ULL;
        t_ms  = t_ns / 1000000ULL;
    }

    tg_hdr_summary_t s;
    tg_hdr_summarize(&h, &s);

    printf("%-14s | p50=%5llu us | p95=%5llu us | p99=%5llu us | slow_share=%4.1f%% | mean=%6.1f us\n",
           label,
           (unsigned long long)s.p50_us,
           (unsigned long long)s.p95_us,
           (unsigned long long)s.p99_us,
           ((double)b.items[3].total_conns / (double)N) * 100.0,
           s.mean_us);
}

static void bench_hdr_throughput(void) {
    tg_hdr_t h;
    tg_hdr_init(&h);
    const uint64_t N = 2000000ULL;
    uint64_t t0 = tg_now_ns();
    for (uint64_t i = 0; i < N; i++) {
        tg_hdr_record(&h, (i * 1103515245ULL + 12345ULL) % 500000ULL);
    }
    uint64_t dt_ns = tg_now_ns() - t0;
    double mops = ((double)N / ((double)dt_ns / 1e9)) / 1e6;
    double ns_per_op = (double)dt_ns / (double)N;
    printf("\nHDR Histogram Record Throughput: %.2f M ops/sec (%.1f ns/op, struct size=%zu bytes)\n",
           mops, ns_per_op, sizeof(tg_hdr_t));
}

int main(void) {
    printf("=== TraceGate C11 Algorithm Benchmark (20,000 requests, 1 degraded node = 14ms) ===\n");
    bench_policy(TG_POLICY_ROUND_ROBIN, "Round-Robin");
    bench_policy(TG_POLICY_LEAST_CONN,  "Least-Conn");
    bench_policy(TG_POLICY_P2C_EWMA,    "P2C-EWMA");
    bench_hdr_throughput();
    return 0;
}
