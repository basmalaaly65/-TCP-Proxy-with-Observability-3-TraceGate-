#ifndef TRACEGATE_ANOMALY_H
#define TRACEGATE_ANOMALY_H

#include "common.h"

/*
 * BONUS ALGORITHM 2: Online Latency Anomaly & Drift Detector
 *
 * Combines three classic statistical streaming algorithms in O(1) space:
 *
 * 1. Welford's Online Algorithm (1962)
 *    Maintains numerically stable running mean and variance (M2) without
 *    storing historical samples or suffering floating-point catastrophic
 *    cancellation.
 *
 * 2. Exponentially Weighted Moving Average (EWMA)
 *    Tracks recent baseline latency with decay factor alpha (0 < alpha < 1).
 *
 * 3. Page's One-Sided CUSUM Change-Point Detector (1954)
 *    Accumulates standardized positive deviations beyond slack parameter k:
 *        S_t = max(0, S_{t-1} + (z_t - k))
 *    where z_t = (x_t - mu_0) / max(sigma_0, floor).
 *    When S_t exceeds decision threshold h, a sustained latency shift (drift)
 *    is flagged — catching subtle regressions that simple threshold alerts miss
 *    while ignoring isolated single-packet jitter!
 */

typedef struct {
    uint64_t count;          /* Total samples observed */
    double   mean_us;        /* Welford baseline mean */
    double   m2;             /* Welford sum of squared deviations */
    double   ewma_us;        /* Fast-adapting EWMA latency */
    double   alpha;          /* EWMA smoothing factor (default 0.20) */
    double   baseline_mean;  /* Frozen reference mean after warmup */
    double   baseline_std;   /* Frozen reference std dev after warmup */
    uint64_t warmup_samples; /* Number of samples to establish baseline */
    double   cusum_pos;      /* One-sided upper CUSUM statistic S_t */
    double   cusum_k;        /* Slack parameter (default 0.5 sigma) */
    double   cusum_h;        /* Alarm threshold (default 5.0 sigma) */
    double   last_z;         /* Latest standardized z-score */
    uint64_t last_sample_us;
    uint64_t anomaly_count;  /* Total CUSUM drift alarms triggered */
    uint64_t spike_count;    /* Total instantaneous spikes (z > 3.5) */
    bool     in_anomaly;     /* Currently in alarm state */
    uint64_t last_alarm_ms;  /* Monotonic timestamp of last alarm */
} tg_anomaly_t;

void   tg_anomaly_init(tg_anomaly_t *a);
void   tg_anomaly_reset(tg_anomaly_t *a);

/* Returns true if this sample triggered a CUSUM drift alarm. */
bool   tg_anomaly_update(tg_anomaly_t *a, uint64_t sample_us);

/* Current Welford standard deviation estimate in microseconds. */
double tg_anomaly_stddev(const tg_anomaly_t *a);

#endif /* TRACEGATE_ANOMALY_H */
