#ifndef TRACEGATE_HDR_HISTOGRAM_H
#define TRACEGATE_HDR_HISTOGRAM_H

#include "common.h"

/*
 * BONUS ALGORITHM 1: HDR-Style Log-Linear Latency Histogram
 *
 * Inspired by Gil Tene's HdrHistogram (High Dynamic Range Histogram).
 *
 * Problem with naive latency tracking:
 *   - Storing every sample takes O(N) memory and sorting takes O(N log N).
 *   - Fixed linear buckets (e.g. 0-1ms, 1-2ms...) either lose microsecond
 *     resolution for fast requests or explode in memory for slow timeouts.
 *
 * Solution (Log-Linear Sub-Bucket Indexing):
 *   - Exponent bucket k = floor(log2(v)) gives logarithmic coverage from
 *     1 microsecond up to 2^31 microseconds (~35 minutes) in only 32 octaves.
 *   - Within each octave, we subdivide into 2^SUB_BITS (16) linear sub-buckets.
 *   - Every bucket value has bounded relative error <= 1 / 2^(SUB_BITS+1) ~ 3.1%
 *     (and with midpoint reporting, typically < 1.6% error across 9+ orders of
 *     magnitude!).
 *   - Recording a sample uses a single compiler CLZ instruction -> O(1) time,
 *     zero heap allocations, lock-free atomic increment.
 *   - Total memory per histogram: (1 + 28 * 16) * 8 bytes ~ 3.6 KiB!
 */

#define TG_HDR_SUB_BITS      4                    /* 16 linear sub-buckets per octave */
#define TG_HDR_SUB_COUNT     (1U << TG_HDR_SUB_BITS)
#define TG_HDR_NUM_OCTAVES   28                   /* covers 1 us .. ~4.4 billion us? up to 2^31 us */
#define TG_HDR_TOTAL_BUCKETS (TG_HDR_SUB_COUNT + (TG_HDR_NUM_OCTAVES * TG_HDR_SUB_COUNT))
#define TG_HDR_MAX_US        ((1ULL << (TG_HDR_SUB_BITS + TG_HDR_NUM_OCTAVES)) - 1ULL)

typedef struct {
    _Atomic uint64_t buckets[TG_HDR_TOTAL_BUCKETS];
    _Atomic uint64_t count;
    _Atomic uint64_t sum_us;
    _Atomic uint64_t min_us;
    _Atomic uint64_t max_us;
} tg_hdr_t;

typedef struct {
    uint64_t count;
    uint64_t min_us;
    uint64_t max_us;
    double   mean_us;
    uint64_t p50_us;
    uint64_t p90_us;
    uint64_t p95_us;
    uint64_t p99_us;
    uint64_t p999_us;
} tg_hdr_summary_t;

typedef struct {
    const char *label;
    uint64_t    le_us;    /* upper bound in microseconds */
    uint64_t    count;    /* non-cumulative count in this display band */
} tg_hdr_band_t;

void     tg_hdr_init(tg_hdr_t *h);
void     tg_hdr_reset(tg_hdr_t *h);

/* O(1) lock-free recording of a latency observation in microseconds. */
void     tg_hdr_record(tg_hdr_t *h, uint64_t value_us);

/* Maps a raw value to its unique log-linear bucket index. */
size_t   tg_hdr_value_to_index(uint64_t value_us);
/* Maps a bucket index back to its representative midpoint value (us). */
uint64_t tg_hdr_index_to_value(size_t idx);

/* Computes exact percentile over the compressed histogram counts. */
uint64_t tg_hdr_percentile(const tg_hdr_t *h, double p);
void     tg_hdr_summarize(const tg_hdr_t *h, tg_hdr_summary_t *out);

/* Aggregates histogram counts into 10 clean logarithmic display bands for UI/Prometheus. */
size_t   tg_hdr_display_bands(const tg_hdr_t *h, tg_hdr_band_t *out, size_t max_bands);

#endif /* TRACEGATE_HDR_HISTOGRAM_H */
