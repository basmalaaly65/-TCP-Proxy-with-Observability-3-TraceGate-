#ifndef TRACEGATE_COMMON_H
#define TRACEGATE_COMMON_H

#ifndef _GNU_SOURCE
#define _GNU_SOURCE
#endif

#include <stdint.h>
#include <stdbool.h>
#include <stddef.h>
#include <stdatomic.h>
#include <time.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <errno.h>

/* Architectural limits (kept modest & deterministic for predictable memory). */
#define TG_MAX_BACKENDS       16
#define TG_MAX_CONNECTIONS    4096
#define TG_RINGBUF_CAP        65536   /* 64 KiB per direction per connection */
#define TG_HISTORY_POINTS     60      /* 60 one-second throughput/latency samples */
#define TG_RECENT_EVENTS      32      /* Last 32 closed/completed connection records */
#define TG_MAX_EVENTS_BATCH   256     /* epoll_wait batch size */

/* Monotonic nanosecond clock: immune to wall-clock NTP jumps. */
static inline uint64_t tg_now_ns(void) {
    struct timespec ts;
    if (clock_gettime(CLOCK_MONOTONIC, &ts) != 0) {
        return 0;
    }
    return (uint64_t)ts.tv_sec * 1000000000ULL + (uint64_t)ts.tv_nsec;
}

static inline uint64_t tg_now_us(void) {
    return tg_now_ns() / 1000ULL;
}

static inline uint64_t tg_now_ms(void) {
    return tg_now_ns() / 1000000ULL;
}

/* Safe Unix epoch seconds for external timestamps / Prometheus. */
static inline uint64_t tg_wall_ms(void) {
    struct timespec ts;
    if (clock_gettime(CLOCK_REALTIME, &ts) != 0) {
        return 0;
    }
    return (uint64_t)ts.tv_sec * 1000ULL + (uint64_t)(ts.tv_nsec / 1000000L);
}

/* Lightweight logging with severity prefix. */
#define TG_LOG(level, fmt, ...) \
    fprintf(stderr, "[%s] " fmt "\n", level, ##__VA_ARGS__)

#endif /* TRACEGATE_COMMON_H */
