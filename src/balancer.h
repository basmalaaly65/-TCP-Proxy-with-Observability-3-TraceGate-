#ifndef TRACEGATE_BALANCER_H
#define TRACEGATE_BALANCER_H

#include "common.h"

/*
 * BONUS ALGORITHM 3: Adaptive Power-of-Two-Choices (P2C) with Peak-EWMA
 *                    + Per-Backend Circuit Breaker
 *
 * Research Foundation:
 *   - Mitzenmacher (2001): "The Power of Two Choices in Randomized Load Balancing"
 *     Selecting 2 backends uniformly at random and picking the better one reduces
 *     maximum queue length exponentially: O(log n / log log n) -> O(log log n).
 *   - Finagle / Envoy Peak-EWMA:
 *     Measures each backend's exponentially weighted RTT with instant upward
 *     reaction on latency spikes (peak) and smooth exponential decay on recovery.
 *     Load score = (active_conns + 1) * max(ewma_rtt_us, 100.0).
 *
 * Circuit Breaker State Machine:
 *   CLOSED    --[consecutive_failures >= threshold]--> OPEN
 *   OPEN      --[cooldown elapsed]-------------------> HALF_OPEN
 *   HALF_OPEN --[probe succeeds]---------------------> CLOSED
 *   HALF_OPEN --[probe fails]------------------------> OPEN (backoff * 2, capped)
 */

typedef enum {
    TG_POLICY_ROUND_ROBIN = 0,
    TG_POLICY_LEAST_CONN  = 1,
    TG_POLICY_P2C_EWMA    = 2
} tg_lb_policy_t;

typedef enum {
    TG_CB_CLOSED    = 0,
    TG_CB_OPEN      = 1,
    TG_CB_HALF_OPEN = 2
} tg_cb_state_t;

typedef struct {
    char          name[32];
    char          host[64];
    uint16_t      port;
    bool          enabled;          /* manual admin toggle */

    /* Live traffic counters */
    uint64_t      total_conns;
    uint64_t      active_conns;
    uint64_t      failed_conns;
    uint64_t      bytes_in;
    uint64_t      bytes_out;

    /* Peak-EWMA latency tracking (microseconds) */
    double        ewma_rtt_us;
    uint64_t      last_rtt_us;
    uint64_t      last_update_ns;
    double        last_score;

    /* Circuit Breaker */
    tg_cb_state_t cb_state;
    uint32_t      consecutive_failures;
    uint32_t      failure_threshold;
    uint64_t      cooldown_ms;
    uint64_t      base_cooldown_ms;
    uint64_t      max_cooldown_ms;
    uint64_t      open_until_ms;
    uint64_t      cb_trips;
    bool          half_open_probe_inflight;
} tg_backend_t;

typedef struct {
    tg_backend_t   items[TG_MAX_BACKENDS];
    size_t         count;
    tg_lb_policy_t policy;
    size_t         rr_cursor;
    uint64_t       rng_state;   /* xorshift64* PRNG for O(1) P2C sampling */
    uint64_t       p2c_picks;
} tg_balancer_t;

void           tg_balancer_init(tg_balancer_t *b, tg_lb_policy_t policy);
int            tg_balancer_add(tg_balancer_t *b, const char *name,
                               const char *host, uint16_t port);
void           tg_balancer_set_policy(tg_balancer_t *b, tg_lb_policy_t policy);
const char    *tg_policy_name(tg_lb_policy_t policy);
tg_lb_policy_t tg_policy_parse(const char *s);
const char    *tg_cb_state_name(tg_cb_state_t st);

/* Selects a healthy backend index, or -1 if none are available. */
int  tg_balancer_pick(tg_balancer_t *b, uint64_t now_ms, uint64_t now_ns);
/* Same as tg_balancer_pick, skipping any backend bit set in exclude_mask. */
int  tg_balancer_pick_excluding(tg_balancer_t *b, uint64_t now_ms, uint64_t now_ns, uint32_t exclude_mask);

/* Lifecycle callbacks for accurate Peak-EWMA and Circuit Breaker updates. */
void tg_balancer_on_conn_start(tg_balancer_t *b, int idx);
void tg_balancer_on_rtt_sample(tg_balancer_t *b, int idx, uint64_t rtt_us, uint64_t now_ns);
void tg_balancer_on_conn_success(tg_balancer_t *b, int idx);
void tg_balancer_on_conn_failure(tg_balancer_t *b, int idx, uint64_t now_ms);
void tg_balancer_on_conn_close(tg_balancer_t *b, int idx, uint64_t bytes_in, uint64_t bytes_out);

/* Manual controls exposed via HTTP admin API. */
int  tg_balancer_set_enabled(tg_balancer_t *b, int idx, bool enabled);
int  tg_balancer_reset_cb(tg_balancer_t *b, int idx);

#endif /* TRACEGATE_BALANCER_H */
