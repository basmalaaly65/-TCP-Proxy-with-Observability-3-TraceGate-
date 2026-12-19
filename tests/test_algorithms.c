#include "ringbuf.h"
#include "hdr_histogram.h"
#include "anomaly.h"
#include "balancer.h"
#include "ratelimit.h"
#include <assert.h>
#include <math.h>
#include <stdio.h>
#include <string.h>

static int g_passed = 0;

#define RUN_TEST(fn) do { \
    printf("  [RUN ] %s ... ", #fn); \
    fn(); \
    printf("PASS\n"); \
    g_passed++; \
} while (0)

static void test_ringbuf_wraparound(void) {
    tg_ringbuf_t rb;
    assert(tg_ringbuf_init(&rb, 16) == 0);
    assert(tg_ringbuf_is_empty(&rb));

    const uint8_t a[] = "0123456789"; /* 10 bytes */
    assert(tg_ringbuf_push(&rb, a, 10) == 10);
    assert(tg_ringbuf_len(&rb) == 10);
    assert(tg_ringbuf_free_space(&rb) == 6);

    uint8_t out[16] = {0};
    assert(tg_ringbuf_pop(&rb, out, 6) == 6);
    assert(memcmp(out, "012345", 6) == 0);

    /* Push 12 bytes to force wrap-around across index 16 -> 0 */
    const uint8_t b[] = "ABCDEFGHIJKL";
    assert(tg_ringbuf_push(&rb, b, 12) == 12);
    assert(tg_ringbuf_is_full(&rb));

    /* Attempting to push when full must return 0 (backpressure). */
    assert(tg_ringbuf_push(&rb, (const uint8_t *)"X", 1) == 0);

    uint8_t all[17] = {0};
    assert(tg_ringbuf_pop(&rb, all, 16) == 16);
    assert(memcmp(all, "6789ABCDEFGHIJKL", 16) == 0);
    assert(tg_ringbuf_is_empty(&rb));

    tg_ringbuf_free(&rb);
}

static void test_hdr_histogram_accuracy(void) {
    tg_hdr_t h;
    tg_hdr_init(&h);

    /* Insert 1..10000 us uniformly (10,000 samples). */
    for (uint64_t v = 1; v <= 10000; v++) {
        tg_hdr_record(&h, v);
    }

    tg_hdr_summary_t s;
    tg_hdr_summarize(&h, &s);
    assert(s.count == 10000);
    assert(s.min_us == 1);
    assert(s.max_us == 10000);

    /* Bounded relative error check (< 5% across entire dynamic range). */
    double p50_err = fabs((double)s.p50_us - 5000.0) / 5000.0;
    double p95_err = fabs((double)s.p95_us - 9500.0) / 9500.0;
    double p99_err = fabs((double)s.p99_us - 9900.0) / 9900.0;
    assert(p50_err < 0.05);
    assert(p95_err < 0.05);
    assert(p99_err < 0.05);

    /* Ensure high dynamic range works (10 seconds = 10,000,000 us) */
    tg_hdr_record(&h, 10000000ULL);
    uint64_t pmax = tg_hdr_percentile(&h, 100.0);
    assert(pmax == 10000000ULL);
}

static void test_anomaly_cusum_drift_vs_jitter(void) {
    tg_anomaly_t a;
    tg_anomaly_init(&a);

    /* 1. Warmup: 20 nominal samples around 1000 us */
    for (int i = 0; i < 20; i++) {
        uint64_t v = (i % 2 == 0) ? 950 : 1050;
        assert(tg_anomaly_update(&a, v) == false);
    }
    assert(fabs(a.baseline_mean - 1000.0) < 10.0);

    /* 2. Single isolated spike must NOT trigger a sustained CUSUM drift alarm. */
    assert(tg_anomaly_update(&a, 2000) == false);
    assert(a.anomaly_count == 0);

    /* 3. Back to normal: CUSUM decays cleanly back to 0. */
    for (int i = 0; i < 15; i++) {
        assert(tg_anomaly_update(&a, 1000) == false);
    }
    assert(a.cusum_pos == 0.0);

    /* 4. Sustained latency shift (1000 us -> 2500 us) MUST trigger CUSUM alarm. */
    bool triggered = false;
    for (int i = 0; i < 15; i++) {
        if (tg_anomaly_update(&a, 2500)) {
            triggered = true;
            break;
        }
    }
    assert(triggered);
    assert(a.in_anomaly == true);
    assert(a.anomaly_count >= 1);
}

static void test_balancer_p2c_ewma_and_cb(void) {
    tg_balancer_t b;
    tg_balancer_init(&b, TG_POLICY_P2C_EWMA);
    int i0 = tg_balancer_add(&b, "fast", "127.0.0.1", 9101);
    int i1 = tg_balancer_add(&b, "slow", "127.0.0.1", 9102);
    int i2 = tg_balancer_add(&b, "med",  "127.0.0.1", 9103);
    assert(i0 == 0 && i1 == 1 && i2 == 2);

    uint64_t now_ns = tg_now_ns();
    uint64_t now_ms = tg_now_ms();
    tg_balancer_on_rtt_sample(&b, i0, 300,   now_ns);
    tg_balancer_on_rtt_sample(&b, i1, 25000, now_ns); /* 25 ms degraded backend */
    tg_balancer_on_rtt_sample(&b, i2, 2000,  now_ns);

    int picks[3] = {0, 0, 0};
    for (int k = 0; k < 600; k++) {
        int idx = tg_balancer_pick(&b, now_ms, now_ns);
        assert(idx >= 0 && idx < 3);
        picks[idx]++;
    }
    /* P2C-EWMA must route heavily to fast (idx 0) and rarely to slow (idx 1). */
    assert(picks[0] > picks[1]);
    assert(picks[2] > picks[1]);

    /* Circuit breaker state machine: CLOSED -> OPEN -> HALF_OPEN -> CLOSED */
    b.items[i1].failure_threshold = 3;
    b.items[i1].base_cooldown_ms  = 500;
    tg_balancer_on_conn_failure(&b, i1, 1000);
    tg_balancer_on_conn_failure(&b, i1, 1001);
    assert(b.items[i1].cb_state == TG_CB_CLOSED);
    tg_balancer_on_conn_failure(&b, i1, 1002);
    assert(b.items[i1].cb_state == TG_CB_OPEN);
    assert(b.items[i1].cb_trips == 1);

    /* While OPEN before cooldown, backend must never be selected. */
    for (int k = 0; k < 50; k++) {
        assert(tg_balancer_pick(&b, 1200, now_ns) != i1);
    }

    /* After cooldown elapsed, it moves to HALF_OPEN on eligibility check. */
    tg_balancer_set_policy(&b, TG_POLICY_ROUND_ROBIN);
    b.items[i0].enabled = false;
    b.items[i2].enabled = false;
    int probe = tg_balancer_pick(&b, 2000, now_ns);
    assert(probe == i1);
    assert(b.items[i1].cb_state == TG_CB_HALF_OPEN);

    /* Probe succeeds -> back to CLOSED */
    tg_balancer_on_conn_success(&b, i1);
    assert(b.items[i1].cb_state == TG_CB_CLOSED);
}

static void test_ratelimit_token_bucket(void) {
    tg_ratelimit_t rl;
    tg_ratelimit_init(&rl, 100000); /* 100 KB/s -> burst = 25,000 B */
    uint64_t t0 = tg_now_ns();

    size_t g1 = tg_ratelimit_take(&rl, 20000, t0);
    assert(g1 == 20000);

    size_t g2 = tg_ratelimit_take(&rl, 20000, t0);
    assert(g2 == 5000);
    assert(rl.throttled_hits >= 1);

    /* Bucket depleted at same instant */
    size_t g3 = tg_ratelimit_take(&rl, 1000, t0);
    assert(g3 == 0);

    /* After 100 ms, 10,000 bytes refill */
    size_t g4 = tg_ratelimit_take(&rl, 15000, t0 + 100000000ULL);
    assert(g4 >= 9999 && g4 <= 10001);
}

int main(void) {
    printf("=== TraceGate C11 Algorithm Unit Tests ===\n");
    RUN_TEST(test_ringbuf_wraparound);
    RUN_TEST(test_hdr_histogram_accuracy);
    RUN_TEST(test_anomaly_cusum_drift_vs_jitter);
    RUN_TEST(test_balancer_p2c_ewma_and_cb);
    RUN_TEST(test_ratelimit_token_bucket);
    printf("All %d unit tests passed.\n", g_passed);
    return 0;
}
