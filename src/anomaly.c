#include "anomaly.h"
#include <math.h>

void tg_anomaly_init(tg_anomaly_t *a) {
    if (!a) return;
    memset(a, 0, sizeof(*a));
    a->alpha          = 0.20;
    a->warmup_samples = 20;
    a->cusum_k        = 0.50;
    a->cusum_h        = 5.00;
}

void tg_anomaly_reset(tg_anomaly_t *a) {
    if (!a) return;
    double alpha = a->alpha > 0.0 ? a->alpha : 0.20;
    double k     = a->cusum_k > 0.0 ? a->cusum_k : 0.50;
    double h     = a->cusum_h > 0.0 ? a->cusum_h : 5.00;
    uint64_t wu  = a->warmup_samples > 0 ? a->warmup_samples : 20;
    memset(a, 0, sizeof(*a));
    a->alpha          = alpha;
    a->warmup_samples = wu;
    a->cusum_k        = k;
    a->cusum_h        = h;
}

double tg_anomaly_stddev(const tg_anomaly_t *a) {
    if (!a || a->count < 2) return 0.0;
    return sqrt(a->m2 / (double)(a->count - 1));
}

bool tg_anomaly_update(tg_anomaly_t *a, uint64_t sample_us) {
    if (!a) return false;
    double x = (double)sample_us;
    a->last_sample_us = sample_us;
    a->count++;

    /* Step 1: Update fast EWMA */
    if (a->count == 1) {
        a->ewma_us = x;
    } else {
        a->ewma_us = a->alpha * x + (1.0 - a->alpha) * a->ewma_us;
    }

    /* Step 2: Warmup phase builds reference distribution via Welford */
    if (a->count <= a->warmup_samples) {
        double delta  = x - a->mean_us;
        a->mean_us   += delta / (double)a->count;
        double delta2 = x - a->mean_us;
        a->m2        += delta * delta2;

        if (a->count == a->warmup_samples) {
            a->baseline_mean = a->mean_us;
            double s = tg_anomaly_stddev(a);
            /* Apply a floor (20% of baseline mean, min 50 us) to avoid divide-by-tiny */
            double floor_std = a->baseline_mean * 0.20;
            if (floor_std < 50.0) floor_std = 50.0;
            a->baseline_std = (s > floor_std) ? s : floor_std;
        }
        a->last_z = 0.0;
        a->in_anomaly = false;
        return false;
    }

    /* Step 3: Compute standardized z-score against baseline */
    double z = (x - a->baseline_mean) / a->baseline_std;
    a->last_z = z;

    if (z > 3.5) {
        a->spike_count++;
    }

    /* Step 4: One-sided Page CUSUM statistic (capped to keep charts readable) */
    double s_next = a->cusum_pos + (z - a->cusum_k);
    if (s_next < 0.0) {
        s_next = 0.0;
    } else if (s_next > a->cusum_h * 3.0) {
        s_next = a->cusum_h * 3.0;
    }
    a->cusum_pos = s_next;

    bool triggered = false;
    if (a->cusum_pos >= a->cusum_h) {
        if (!a->in_anomaly) {
            a->anomaly_count++;
            a->last_alarm_ms = tg_now_ms();
            triggered = true;
        }
        a->in_anomaly = true;
    } else {
        a->in_anomaly = false;
        /* Slowly adapt baseline only when traffic is healthy/nominal */
        double delta  = x - a->mean_us;
        a->mean_us   += delta / (double)a->count;
        double delta2 = x - a->mean_us;
        a->m2        += delta * delta2;
        if (z < 1.5 && z > -1.5) {
            a->baseline_mean = 0.995 * a->baseline_mean + 0.005 * x;
        }
    }

    return triggered;
}
