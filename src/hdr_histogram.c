#include "hdr_histogram.h"

void tg_hdr_init(tg_hdr_t *h) {
    if (!h) return;
    tg_hdr_reset(h);
}

void tg_hdr_reset(tg_hdr_t *h) {
    if (!h) return;
    for (size_t i = 0; i < TG_HDR_TOTAL_BUCKETS; i++) {
        atomic_store_explicit(&h->buckets[i], 0, memory_order_relaxed);
    }
    atomic_store_explicit(&h->count,  0, memory_order_relaxed);
    atomic_store_explicit(&h->sum_us, 0, memory_order_relaxed);
    atomic_store_explicit(&h->min_us, UINT64_MAX, memory_order_relaxed);
    atomic_store_explicit(&h->max_us, 0, memory_order_relaxed);
}

/*
 * Log-linear bucket mapping:
 *   - For values < 16 us (exact unit buckets): index = value.
 *   - For values >= 16 us:
 *       msb    = floor(log2(value))
 *       octave = msb - SUB_BITS
 *       sub    = (value >> octave) & (SUB_COUNT - 1)   (the next 4 bits after MSB)
 *       index  = (octave + 1) * SUB_COUNT + sub
 *
 * Complexity: O(1) using hardware BSR/CLZ (__builtin_clzll).
 */
size_t tg_hdr_value_to_index(uint64_t value_us) {
    if (value_us > TG_HDR_MAX_US) {
        value_us = TG_HDR_MAX_US;
    }
    if (value_us < TG_HDR_SUB_COUNT) {
        return (size_t)value_us;
    }
    unsigned int msb    = 63U - (unsigned int)__builtin_clzll(value_us);
    unsigned int octave = msb - TG_HDR_SUB_BITS;
    if (octave >= TG_HDR_NUM_OCTAVES) {
        return TG_HDR_TOTAL_BUCKETS - 1;
    }
    unsigned int sub = (unsigned int)((value_us >> octave) & (TG_HDR_SUB_COUNT - 1U));
    size_t idx = (size_t)(octave + 1U) * TG_HDR_SUB_COUNT + sub;
    if (idx >= TG_HDR_TOTAL_BUCKETS) {
        idx = TG_HDR_TOTAL_BUCKETS - 1;
    }
    return idx;
}

uint64_t tg_hdr_index_to_value(size_t idx) {
    if (idx < TG_HDR_SUB_COUNT) {
        return (uint64_t)idx;
    }
    if (idx >= TG_HDR_TOTAL_BUCKETS) {
        idx = TG_HDR_TOTAL_BUCKETS - 1;
    }
    size_t octave = (idx / TG_HDR_SUB_COUNT) - 1;
    size_t sub    = idx % TG_HDR_SUB_COUNT;
    uint64_t base = ((uint64_t)TG_HDR_SUB_COUNT + sub) << octave;
    uint64_t half = (octave > 0) ? (1ULL << (octave - 1)) : 0;
    return base + half;
}

void tg_hdr_record(tg_hdr_t *h, uint64_t value_us) {
    if (!h) return;
    size_t idx = tg_hdr_value_to_index(value_us);
    atomic_fetch_add_explicit(&h->buckets[idx], 1, memory_order_relaxed);
    atomic_fetch_add_explicit(&h->count,        1, memory_order_relaxed);
    atomic_fetch_add_explicit(&h->sum_us, value_us, memory_order_relaxed);

    /* Lock-free CAS loop to update min_us. */
    uint64_t cur_min = atomic_load_explicit(&h->min_us, memory_order_relaxed);
    while (value_us < cur_min) {
        if (atomic_compare_exchange_weak_explicit(
                &h->min_us, &cur_min, value_us,
                memory_order_relaxed, memory_order_relaxed)) {
            break;
        }
    }

    /* Lock-free CAS loop to update max_us. */
    uint64_t cur_max = atomic_load_explicit(&h->max_us, memory_order_relaxed);
    while (value_us > cur_max) {
        if (atomic_compare_exchange_weak_explicit(
                &h->max_us, &cur_max, value_us,
                memory_order_relaxed, memory_order_relaxed)) {
            break;
        }
    }
}

uint64_t tg_hdr_percentile(const tg_hdr_t *h, double p) {
    if (!h) return 0;
    uint64_t total = atomic_load_explicit(&h->count, memory_order_relaxed);
    if (total == 0) return 0;

    if (p <= 0.0) return atomic_load_explicit(&h->min_us, memory_order_relaxed);
    if (p >= 100.0) return atomic_load_explicit(&h->max_us, memory_order_relaxed);

    uint64_t target = (uint64_t)((p / 100.0) * (double)total + 0.999999);
    if (target == 0) target = 1;
    if (target > total) target = total;

    uint64_t cumulative = 0;
    for (size_t i = 0; i < TG_HDR_TOTAL_BUCKETS; i++) {
        uint64_t c = atomic_load_explicit(&h->buckets[i], memory_order_relaxed);
        cumulative += c;
        if (cumulative >= target) {
            uint64_t v = tg_hdr_index_to_value(i);
            uint64_t max_v = atomic_load_explicit(&h->max_us, memory_order_relaxed);
            uint64_t min_v = atomic_load_explicit(&h->min_us, memory_order_relaxed);
            if (v > max_v) v = max_v;
            if (v < min_v) v = min_v;
            return v;
        }
    }
    return atomic_load_explicit(&h->max_us, memory_order_relaxed);
}

void tg_hdr_summarize(const tg_hdr_t *h, tg_hdr_summary_t *out) {
    if (!h || !out) return;
    memset(out, 0, sizeof(*out));
    uint64_t total = atomic_load_explicit(&h->count, memory_order_relaxed);
    out->count = total;
    if (total == 0) return;

    uint64_t sum = atomic_load_explicit(&h->sum_us, memory_order_relaxed);
    out->min_us  = atomic_load_explicit(&h->min_us, memory_order_relaxed);
    out->max_us  = atomic_load_explicit(&h->max_us, memory_order_relaxed);
    out->mean_us = (double)sum / (double)total;
    out->p50_us  = tg_hdr_percentile(h, 50.0);
    out->p90_us  = tg_hdr_percentile(h, 90.0);
    out->p95_us  = tg_hdr_percentile(h, 95.0);
    out->p99_us  = tg_hdr_percentile(h, 99.0);
    out->p999_us = tg_hdr_percentile(h, 99.9);
}

size_t tg_hdr_display_bands(const tg_hdr_t *h, tg_hdr_band_t *out, size_t max_bands) {
    static const struct {
        const char *label;
        uint64_t    le_us;
    } defs[10] = {
        { "<100us",  100ULL },
        { "250us",   250ULL },
        { "500us",   500ULL },
        { "1ms",     1000ULL },
        { "2.5ms",   2500ULL },
        { "5ms",     5000ULL },
        { "10ms",    10000ULL },
        { "25ms",    25000ULL },
        { "100ms",   100000ULL },
        { ">100ms",  UINT64_MAX }
    };

    if (!h || !out || max_bands == 0) return 0;
    size_t n = max_bands < 10 ? max_bands : 10;
    for (size_t b = 0; b < n; b++) {
        out[b].label = defs[b].label;
        out[b].le_us = defs[b].le_us;
        out[b].count = 0;
    }

    for (size_t i = 0; i < TG_HDR_TOTAL_BUCKETS; i++) {
        uint64_t c = atomic_load_explicit(&h->buckets[i], memory_order_relaxed);
        if (c == 0) continue;
        uint64_t v = tg_hdr_index_to_value(i);
        size_t target = n - 1;
        for (size_t b = 0; b < n; b++) {
            if (v <= defs[b].le_us) {
                target = b;
                break;
            }
        }
        out[target].count += c;
    }
    return n;
}
