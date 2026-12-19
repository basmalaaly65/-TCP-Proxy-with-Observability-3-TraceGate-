#ifndef TRACEGATE_RATELIMIT_H
#define TRACEGATE_RATELIMIT_H

#include "common.h"

/*
 * Monotonic-Clock Token Bucket Rate Limiter (Bytes/sec).
 *
 * Allows short bursts up to `burst_bytes` while enforcing a long-term average
 * rate of `rate_bps` bytes per second. Setting rate_bps == 0 disables limiting.
 */
typedef struct {
    double   rate_bps;       /* refill rate in bytes per second (0 = unlimited) */
    double   burst_bytes;    /* maximum bucket capacity */
    double   tokens;         /* currently available tokens */
    uint64_t last_refill_ns; /* monotonic timestamp of last refill */
    uint64_t throttled_hits; /* count of times a transfer was capped/deferred */
    uint64_t throttled_bytes;/* bytes delayed by rate limit */
} tg_ratelimit_t;

void   tg_ratelimit_init(tg_ratelimit_t *rl, uint64_t rate_bps);
void   tg_ratelimit_set_rate(tg_ratelimit_t *rl, uint64_t rate_bps);

/*
 * Requests up to `want_bytes` tokens. Returns the number of bytes permitted
 * right now (may be 0 if the bucket is temporarily depleted).
 */
size_t tg_ratelimit_take(tg_ratelimit_t *rl, size_t want_bytes, uint64_t now_ns);

#endif /* TRACEGATE_RATELIMIT_H */
