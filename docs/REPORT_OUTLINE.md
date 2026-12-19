# Project Report Outline — #31 TCP Proxy with Observability

Aligned with **Chapter 1.2.1 (Required Deliverables — Project Report)** of the Systems Programming Project Catalog.

## 1. Title Page & Team Information
- Project Title: **TraceGate — TCP Proxy with Observability** (#31, Level: Advanced)
- Language: Pure **C11** (`gcc -std=c11 -O2 -Wall -Wextra -Werror -pthread -lm`)
- Team Members (8–10 members): assign module ownership across:
  1. Event loop & non-blocking socket lifecycle (`proxy.c`)
  2. Circular ring buffer & backpressure (`ringbuf.c`)
  3. HDR Histogram (`hdr_histogram.c`)
  4. Welford + EWMA + CUSUM anomaly detector (`anomaly.c`)
  5. P2C-EWMA load balancer & Circuit Breaker (`balancer.c`)
  6. Token-bucket rate limiter & zero-copy `splice()` (`ratelimit.c`, `proxy.c`)
  7. Embedded HTTP/Prometheus observability server (`metrics.c`, `metrics_http.c`)
  8. Automated tests, benchmarks & GUI verification (`tests/`, `benchmarks/`, `src/`)

## 2. Project Overview & Scope
- **Problem**: Network services require transparent TCP forwarding that preserves full-duplex correctness (half-close, partial writes, backpressure) while exposing real-time latency, throughput, and fault telemetry without unbounded memory usage.
- **In Scope**: Non-blocking `epoll` TCP proxy, multi-backend failover, HDR latency histograms, CUSUM drift detection, P2C-EWMA load balancing, Circuit Breaker, token-bucket shaping, optional `splice(2)` zero-copy, JSON/Prometheus endpoints, live GUI control panel.
- **Out of Scope**: TLS termination, HTTP/2 frame parsing, eBPF kernel hooks.

## 3. Architecture & Data Flow
```
  Clients (TCP)
       │
       ▼
 ┌────────────────────────────────────────────────────────┐
 │        TraceGate C11 Proxy (epoll event loop)          │
 │  accept4(NONBLOCK) -> P2C-EWMA + Circuit Breaker       │
 │       │                                                │
 │       ├── c2u ringbuf (64 KiB) ──┐                     │
 │       └── u2c ringbuf (64 KiB) ◄─┤ (or splice() pipes) │
 │                                  ▼                     │
 │  Observers: HDR Histogram · Welford/CUSUM · RateLimit  │
 │  Admin Thread (127.0.0.1:9090): /metrics /api/snapshot │
 └────────────────────────────────────────────────────────┘
       │
       ├──► Backend Alpha (fast)
       ├──► Backend Beta  (medium)
       └──► Backend Gamma (degraded / injectable fault)
```

## 4. Bonus Algorithms & Complexity Analysis
| Algorithm | Source File | Time (hot path) | Memory | Reference |
|---|---|---|---|---|
| HDR Log-Linear Histogram | `src/hdr_histogram.c` | O(1) (`__builtin_clzll`) | Fixed ~3.6 KiB | Gil Tene, HdrHistogram |
| Welford + EWMA + CUSUM | `src/anomaly.c` | O(1) | Fixed O(1) | Welford (1962), Page (1954) |
| P2C-EWMA Load Balancer | `src/balancer.c` | O(1) | O(B) backends | Mitzenmacher (2001), Finagle |
| Circular Ring Buffer | `src/ringbuf.c` | O(1) | 64 KiB / direction | POSIX non-blocking I/O |
| Token Bucket Rate Limiter | `src/ratelimit.c` | O(1) | Fixed O(1) | RFC-style monotonic bucket |

## 5. Verification, Tests & Benchmarks
- `make test` runs deterministic unit tests (`test_algorithms`) and live loopback TCP integration tests (`test_proxy`).
- `make bench` reproduces the tail-latency comparison between Round-Robin, Least-Conn, and P2C-EWMA under a 14 ms degraded node and measures HDR histogram record throughput (millions of ops/sec).
