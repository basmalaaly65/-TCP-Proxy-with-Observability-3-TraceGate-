# TraceGate — TCP Proxy with Observability (C11 / POSIX / Linux `epoll`)

Systems Programming Project **#31: TCP Proxy with Observability** (Catalog Section 6.3, Level: **Advanced**).

Built in **pure C11** with zero external dependencies (`gcc -std=c11 -O2 -Wall -Wextra -Werror -pthread -lm`), paired with a separate live observability GUI client that connects to the running C proxy binary over HTTP/JSON and drives real TCP traffic through it.

## Project Structure

```
proxy/
├── Makefile                  # Builds proxy, unit tests, integration tests, and benchmark
├── config.example.conf       # Sample CLI configuration
├── src/
│   ├── common.h              # Shared limits, monotonic clock, logging
│   ├── ringbuf.h / .c        # O(1) circular FIFO buffer + explicit backpressure
│   ├── hdr_histogram.h / .c  # BONUS 1: O(1) lock-free log-linear HDR latency histogram
│   ├── anomaly.h / .c        # BONUS 2: Welford online variance + EWMA + Page CUSUM detector
│   ├── ratelimit.h / .c      # Monotonic token-bucket bandwidth rate limiter
│   ├── balancer.h / .c       # BONUS 3: Power-of-Two-Choices + Peak-EWMA + Circuit Breaker
│   ├── metrics.h / .c        # Observability store, history ring, JSON & Prometheus serializers
│   ├── metrics_http.h / .c   # Embedded HTTP/1.1 admin & telemetry server
│   ├── proxy.h / .c          # Non-blocking epoll TCP engine + SHUT_WR half-close + splice()
│   └── main.c                # CLI parser, signal handling, clean shutdown
├── tests/
│   ├── test_algorithms.c     # Deterministic unit tests for all algorithms
│   └── test_proxy.c          # End-to-end TCP proxy & metrics integration tests
├── benchmarks/
│   └── bench_proxy.c         # Tail-latency & HDR throughput benchmark
├── tools/
│   └── tg_gui.c              # Pure C11 GUI launcher, echo backends & HTTP control bridge
├── gui/
│   └── dashboard.html        # Zero-dependency offline HTML/SVG dashboard
└── docs/
    └── REPORT_OUTLINE.md     # Report structure aligned with project requirements
```

## Build, Test, Benchmark & Launch Pure-C GUI

```bash
cd proxy
make            # Compile tcp_proxy, test_algorithms, test_proxy, bench_proxy, tg_gui
make test       # Run unit & end-to-end integration tests
make bench      # Run RR vs. Least-Conn vs. P2C-EWMA & HDR throughput benchmark
make gui        # Launch pure-C11 GUI + 3 echo backends + proxy on http://127.0.0.1:3000
```

## Run the Proxy

```bash
./bin/tcp_proxy \
  --listen 127.0.0.1:8080 \
  --admin  127.0.0.1:9090 \
  --backend alpha=127.0.0.1:9101 \
  --backend beta=127.0.0.1:9102 \
  --backend gamma=127.0.0.1:9103 \
  --policy p2c_ewma
```

### Live Endpoints (Admin Port `9090`)
- `GET /health` — liveness check
- `GET /metrics` — Prometheus exposition format (`# HELP`, `# TYPE`, histogram buckets)
- `GET /api/snapshot` — live JSON telemetry snapshot
- `POST /api/config` — change `policy`, `zero_copy`, `rate_limit_bps`, or `reset` at runtime
- `POST /api/backend` — enable/disable a backend or reset its circuit breaker

## Bonus Research Algorithms Implemented in C
1. **Log-Linear HDR Latency Histogram (`src/hdr_histogram.c`)** — Gil Tene's HdrHistogram principle using `__builtin_clzll` + 4-bit linear sub-buckets for O(1) lock-free recording across 9 orders of magnitude in ~3.6 KiB fixed memory.
2. **Online Drift & Anomaly Detection (`src/anomaly.c`)** — Welford's online algorithm (1962) + EWMA + Page's one-sided CUSUM change-point detector (1954). Ignores isolated jitter spikes while reliably catching sustained latency shifts.
3. **Power-of-Two-Choices + Peak-EWMA Load Balancing (`src/balancer.c`)** — Mitzenmacher (2001) randomized 2-choice selection paired with Finagle/Envoy Peak-EWMA asymmetric latency cost scoring and an exponential-backoff Circuit Breaker (`CLOSED -> OPEN -> HALF_OPEN -> CLOSED`).
4. **Linux `splice(2)` Zero-Copy Path with Graceful Fallback (`src/proxy.c`)** — Kernel-to-kernel pipe forwarding when inspecting/rate-limiting is off, automatically falling back to buffered ring-buffer relay when `splice()` returns `EINVAL`/`ENOSYS` (e.g. sandboxed kernels).

## Known Limitations
- Plaintext TCP (no TLS termination).
- Single-threaded `epoll` event loop for data plane + dedicated pthread for admin HTTP server (mutex-guarded metrics snapshots).
- On restricted container kernels (e.g. gVisor), `splice(2)` may return `EINVAL`/`ENOSYS`; the proxy detects this and falls back transparently to user-space ring buffers while incrementing `zero_copy_fallbacks`.
