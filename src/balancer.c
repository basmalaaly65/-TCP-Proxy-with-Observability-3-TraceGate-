#include "balancer.h"
#include <math.h>

static uint64_t xorshift64star(uint64_t *state) {
    uint64_t x = *state;
    x ^= x >> 12;
    x ^= x << 25;
    x ^= x >> 27;
    *state = x;
    return x * 2685821657736338717ULL;
}

void tg_balancer_init(tg_balancer_t *b, tg_lb_policy_t policy) {
    if (!b) return;
    memset(b, 0, sizeof(*b));
    b->policy    = policy;
    b->rng_state = tg_now_ns() ^ 0x9E3779B97F4A7C15ULL;
    if (b->rng_state == 0) b->rng_state = 0xDEADBEEFCAFEBABEULL;
}

int tg_balancer_add(tg_balancer_t *b, const char *name,
                    const char *host, uint16_t port) {
    if (!b || !host || port == 0 || b->count >= TG_MAX_BACKENDS) {
        return -1;
    }
    tg_backend_t *bk = &b->items[b->count];
    memset(bk, 0, sizeof(*bk));
    if (name && name[0]) {
        snprintf(bk->name, sizeof(bk->name), "%s", name);
    } else {
        snprintf(bk->name, sizeof(bk->name), "backend-%zu", b->count + 1);
    }
    snprintf(bk->host, sizeof(bk->host), "%s", host);
    bk->port              = port;
    bk->enabled           = true;
    bk->ewma_rtt_us       = 1000.0; /* neutral 1 ms prior */
    bk->last_update_ns    = tg_now_ns();
    bk->cb_state          = TG_CB_CLOSED;
    bk->failure_threshold = 3;
    bk->base_cooldown_ms  = 3000;
    bk->cooldown_ms       = 3000;
    bk->max_cooldown_ms   = 30000;

    int idx = (int)b->count;
    b->count++;
    return idx;
}

void tg_balancer_set_policy(tg_balancer_t *b, tg_lb_policy_t policy) {
    if (!b) return;
    b->policy = policy;
}

const char *tg_policy_name(tg_lb_policy_t policy) {
    switch (policy) {
        case TG_POLICY_ROUND_ROBIN: return "round_robin";
        case TG_POLICY_LEAST_CONN:  return "least_conn";
        case TG_POLICY_P2C_EWMA:    return "p2c_ewma";
        default:                    return "unknown";
    }
}

tg_lb_policy_t tg_policy_parse(const char *s) {
    if (!s) return TG_POLICY_P2C_EWMA;
    if (strcmp(s, "round_robin") == 0) return TG_POLICY_ROUND_ROBIN;
    if (strcmp(s, "least_conn") == 0)  return TG_POLICY_LEAST_CONN;
    return TG_POLICY_P2C_EWMA;
}

const char *tg_cb_state_name(tg_cb_state_t st) {
    switch (st) {
        case TG_CB_CLOSED:    return "closed";
        case TG_CB_OPEN:      return "open";
        case TG_CB_HALF_OPEN: return "half_open";
        default:              return "unknown";
    }
}

static bool backend_eligible(tg_backend_t *bk, uint64_t now_ms) {
    if (!bk->enabled) return false;
    if (bk->cb_state == TG_CB_CLOSED) return true;
    if (bk->cb_state == TG_CB_OPEN) {
        if (now_ms >= bk->open_until_ms) {
            bk->cb_state = TG_CB_HALF_OPEN;
            bk->half_open_probe_inflight = false;
            return true;
        }
        return false;
    }
    /* HALF_OPEN: allow a single probe request at a time. */
    return !bk->half_open_probe_inflight;
}

/*
 * Computes time-decayed Peak-EWMA cost score.
 * Decay time constant tau = 5 seconds so idle backends gradually forget stale spikes.
 */
static double backend_p2c_score(tg_backend_t *bk, uint64_t now_ns) {
    double dt_s = 0.0;
    if (now_ns > bk->last_update_ns) {
        dt_s = (double)(now_ns - bk->last_update_ns) / 1e9;
    }
    const double tau_s = 5.0;
    double decay = exp(-dt_s / tau_s);
    double decayed_rtt = bk->ewma_rtt_us * decay + 150.0 * (1.0 - decay);
    if (decayed_rtt < 100.0) decayed_rtt = 100.0;
    double score = (double)(bk->active_conns + 1ULL) * decayed_rtt;
    bk->last_score = score;
    return score;
}

int tg_balancer_pick(tg_balancer_t *b, uint64_t now_ms, uint64_t now_ns) {
    return tg_balancer_pick_excluding(b, now_ms, now_ns, 0U);
}

int tg_balancer_pick_excluding(tg_balancer_t *b, uint64_t now_ms, uint64_t now_ns, uint32_t exclude_mask) {
    if (!b || b->count == 0) return -1;

    int eligible[TG_MAX_BACKENDS];
    size_t n_elig = 0;
    for (size_t i = 0; i < b->count; i++) {
        if (exclude_mask & (1U << i)) continue;
        if (backend_eligible(&b->items[i], now_ms)) {
            eligible[n_elig++] = (int)i;
        }
    }

    if (n_elig == 0) {
        return -1;
    }

    int chosen = eligible[0];

    if (b->policy == TG_POLICY_ROUND_ROBIN) {
        size_t start = b->rr_cursor % b->count;
        for (size_t offset = 0; offset < b->count; offset++) {
            int idx = (int)((start + offset) % b->count);
            if (exclude_mask & (1U << idx)) continue;
            if (b->items[idx].enabled &&
                (b->items[idx].cb_state == TG_CB_CLOSED ||
                 (b->items[idx].cb_state == TG_CB_HALF_OPEN &&
                  !b->items[idx].half_open_probe_inflight))) {
                chosen = idx;
                b->rr_cursor = (size_t)(idx + 1) % b->count;
                break;
            }
        }
    } else if (b->policy == TG_POLICY_LEAST_CONN) {
        uint64_t best_conns = UINT64_MAX;
        size_t start = b->rr_cursor % n_elig;
        for (size_t k = 0; k < n_elig; k++) {
            int idx = eligible[(start + k) % n_elig];
            if (b->items[idx].active_conns < best_conns) {
                best_conns = b->items[idx].active_conns;
                chosen = idx;
            }
        }
        b->rr_cursor = (b->rr_cursor + 1) % n_elig;
    } else {
        /* TG_POLICY_P2C_EWMA */
        b->p2c_picks++;
        if (n_elig == 1) {
            chosen = eligible[0];
            (void)backend_p2c_score(&b->items[chosen], now_ns);
        } else {
            size_t r1 = (size_t)(xorshift64star(&b->rng_state) % n_elig);
            size_t r2 = (size_t)(xorshift64star(&b->rng_state) % (n_elig - 1));
            if (r2 >= r1) r2++;
            int i1 = eligible[r1];
            int i2 = eligible[r2];
            double s1 = backend_p2c_score(&b->items[i1], now_ns);
            double s2 = backend_p2c_score(&b->items[i2], now_ns);
            chosen = (s1 <= s2) ? i1 : i2;
        }
    }

    if (b->items[chosen].cb_state == TG_CB_HALF_OPEN) {
        b->items[chosen].half_open_probe_inflight = true;
    }
    return chosen;
}

void tg_balancer_on_conn_start(tg_balancer_t *b, int idx) {
    if (!b || idx < 0 || (size_t)idx >= b->count) return;
    tg_backend_t *bk = &b->items[idx];
    bk->total_conns++;
    bk->active_conns++;
}

void tg_balancer_on_rtt_sample(tg_balancer_t *b, int idx, uint64_t rtt_us, uint64_t now_ns) {
    if (!b || idx < 0 || (size_t)idx >= b->count) return;
    tg_backend_t *bk = &b->items[idx];
    double x = (double)(rtt_us > 0 ? rtt_us : 1);
    bk->last_rtt_us = rtt_us;

    /*
     * Peak-EWMA asymmetric update:
     *   - If latency spikes ABOVE current EWMA, react immediately (peak tracking).
     *   - If latency drops BELOW current EWMA, decay smoothly with time constant tau.
     */
    if (x > bk->ewma_rtt_us) {
        bk->ewma_rtt_us = x;
    } else {
        double dt_s = 0.0;
        if (now_ns > bk->last_update_ns) {
            dt_s = (double)(now_ns - bk->last_update_ns) / 1e9;
        }
        const double tau_s = 2.0;
        double w = exp(-dt_s / tau_s);
        if (w > 0.85) w = 0.85; /* ensure steady downward adaptation on burst traffic */
        bk->ewma_rtt_us = w * bk->ewma_rtt_us + (1.0 - w) * x;
    }
    bk->last_update_ns = now_ns;
    (void)backend_p2c_score(bk, now_ns);
}

void tg_balancer_on_conn_success(tg_balancer_t *b, int idx) {
    if (!b || idx < 0 || (size_t)idx >= b->count) return;
    tg_backend_t *bk = &b->items[idx];
    bk->consecutive_failures = 0;
    if (bk->cb_state == TG_CB_HALF_OPEN) {
        bk->cb_state = TG_CB_CLOSED;
        bk->cooldown_ms = bk->base_cooldown_ms;
        bk->half_open_probe_inflight = false;
    }
}

void tg_balancer_on_conn_failure(tg_balancer_t *b, int idx, uint64_t now_ms) {
    if (!b || idx < 0 || (size_t)idx >= b->count) return;
    tg_backend_t *bk = &b->items[idx];
    bk->failed_conns++;
    bk->consecutive_failures++;

    if (bk->cb_state == TG_CB_HALF_OPEN) {
        bk->cb_state = TG_CB_OPEN;
        bk->half_open_probe_inflight = false;
        bk->cooldown_ms *= 2;
        if (bk->cooldown_ms > bk->max_cooldown_ms) {
            bk->cooldown_ms = bk->max_cooldown_ms;
        }
        bk->open_until_ms = now_ms + bk->cooldown_ms;
        bk->cb_trips++;
    } else if (bk->cb_state == TG_CB_CLOSED &&
               bk->consecutive_failures >= bk->failure_threshold) {
        bk->cb_state = TG_CB_OPEN;
        bk->cooldown_ms = bk->base_cooldown_ms;
        bk->open_until_ms = now_ms + bk->cooldown_ms;
        bk->cb_trips++;
    }
}

void tg_balancer_on_conn_close(tg_balancer_t *b, int idx, uint64_t bytes_in, uint64_t bytes_out) {
    if (!b || idx < 0 || (size_t)idx >= b->count) return;
    tg_backend_t *bk = &b->items[idx];
    if (bk->active_conns > 0) {
        bk->active_conns--;
    }
    bk->bytes_in  += bytes_in;
    bk->bytes_out += bytes_out;
}

int tg_balancer_set_enabled(tg_balancer_t *b, int idx, bool enabled) {
    if (!b || idx < 0 || (size_t)idx >= b->count) return -1;
    b->items[idx].enabled = enabled;
    if (enabled && b->items[idx].cb_state == TG_CB_OPEN) {
        b->items[idx].cb_state = TG_CB_CLOSED;
        b->items[idx].consecutive_failures = 0;
        b->items[idx].cooldown_ms = b->items[idx].base_cooldown_ms;
        b->items[idx].half_open_probe_inflight = false;
    }
    return 0;
}

int tg_balancer_reset_cb(tg_balancer_t *b, int idx) {
    if (!b || idx < 0 || (size_t)idx >= b->count) return -1;
    b->items[idx].cb_state = TG_CB_CLOSED;
    b->items[idx].consecutive_failures = 0;
    b->items[idx].cooldown_ms = b->items[idx].base_cooldown_ms;
    b->items[idx].open_until_ms = 0;
    b->items[idx].half_open_probe_inflight = false;
    return 0;
}
