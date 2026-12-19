#include "ratelimit.h"

void tg_ratelimit_init(tg_ratelimit_t *rl, uint64_t rate_bps) {
    if (!rl) return;
    memset(rl, 0, sizeof(*rl));
    rl->last_refill_ns = tg_now_ns();
    tg_ratelimit_set_rate(rl, rate_bps);
}

void tg_ratelimit_set_rate(tg_ratelimit_t *rl, uint64_t rate_bps) {
    if (!rl) return;
    rl->rate_bps = (double)rate_bps;
    if (rate_bps == 0) {
        rl->burst_bytes = 0.0;
        rl->tokens      = 0.0;
    } else {
        /* Burst capacity defaults to 250 ms worth of traffic (min 16 KiB). */
        double b = (double)rate_bps * 0.25;
        if (b < 16384.0) b = 16384.0;
        rl->burst_bytes = b;
        if (rl->tokens > rl->burst_bytes || rl->tokens <= 0.0) {
            rl->tokens = rl->burst_bytes;
        }
    }
    rl->last_refill_ns = tg_now_ns();
}

size_t tg_ratelimit_take(tg_ratelimit_t *rl, size_t want_bytes, uint64_t now_ns) {
    if (!rl || rl->rate_bps <= 0.0) {
        return want_bytes;
    }
    if (now_ns > rl->last_refill_ns) {
        double elapsed_s = (double)(now_ns - rl->last_refill_ns) / 1e9;
        rl->tokens += elapsed_s * rl->rate_bps;
        if (rl->tokens > rl->burst_bytes) {
            rl->tokens = rl->burst_bytes;
        }
        rl->last_refill_ns = now_ns;
    }
    if (rl->tokens < 1.0) {
        rl->throttled_hits++;
        rl->throttled_bytes += want_bytes;
        return 0;
    }
    size_t allow = (size_t)rl->tokens;
    if (allow > want_bytes) {
        allow = want_bytes;
    } else {
        rl->throttled_hits++;
        rl->throttled_bytes += (want_bytes - allow);
    }
    rl->tokens -= (double)allow;
    return allow;
}
