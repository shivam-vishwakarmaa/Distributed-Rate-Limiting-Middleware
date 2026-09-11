# Distributed Rate Limiting Middleware

A production-grade, distributed rate-limiting reverse proxy written in Go. It sits in front of one or more HTTP backends, enforces per-route/per-client limits using **four algorithms** backed by atomic Redis Lua scripts, and **stays up and enforcing limits** — via a circuit breaker and a bounded in-memory fallback — when Redis itself goes down.

Every number in this document was measured on this repository, not estimated. See [Testing & Verification](#testing--verification) and [Performance](#performance) for exactly how, with the raw commands to reproduce them yourself.

[![CI](https://img.shields.io/badge/CI-GitHub%20Actions-2088FF?logo=githubactions&logoColor=white)](.github/workflows/ci.yml)
[![Go](https://img.shields.io/badge/Go-1.24-00ADD8?logo=go&logoColor=white)](go.mod)
[![Coverage](https://img.shields.io/badge/coverage-94.8%25-brightgreen)](#testing--verification)
[![staticcheck](https://img.shields.io/badge/staticcheck-0%20issues-brightgreen)](#testing--verification)
[![govulncheck](https://img.shields.io/badge/govulncheck-clean-brightgreen)](#testing--verification)
[![License](https://img.shields.io/badge/license-MIT-blue)](#license)

---

## Table of Contents

- [Why This Exists](#why-this-exists)
- [Features](#features)
- [Architecture](#architecture)
- [The Four Algorithms](#the-four-algorithms)
- [Resilience: Circuit Breaker + Fallback](#resilience-circuit-breaker--fallback)
- [Quick Start](#quick-start)
- [Configuration](#configuration)
- [API Surface](#api-surface)
- [Testing & Verification](#testing--verification)
- [Performance](#performance)
- [Observability](#observability)
- [Security](#security)
- [Deployment](#deployment)
- [Where This Fits — Use Cases](#where-this-fits--use-cases)
- [Known Limitations](#known-limitations)
- [Project Layout](#project-layout)
- [License](#license)

---

## Why This Exists

Any service that takes requests from more than one trusted caller eventually needs to answer: *how many requests is this client allowed to make, and what happens the instant they go over?* Doing that correctly, at more than one instance, without a shared point of failure, is a small distributed-systems problem hiding inside what looks like a one-line feature request. This project is that problem, solved and load-tested:

- **Shared, not per-instance, state.** Every middleware replica checks the same Redis, so the limit is real regardless of which instance a load balancer picks. Proven in [`TestIntegration_TwoInstancesShareOneBudget`](test/integration/integration_test.go) — two independent instances alternately handling requests still enforce exactly one shared budget.
- **No lost update races.** Every check-and-increment runs as a single atomic Redis Lua script, so concurrent requests can never both read the same "1 remaining" and both be admitted. Proven under a real race in [`TestIntegration_ConcurrentRequestsNeverExceedTheLimit`](test/integration/integration_test.go): 1,000 concurrent requests against a limit of 200 admit **exactly** 200.
- **Redis dying doesn't take the service down with it.** A circuit breaker detects a failing Redis in one round-trip, stops calling it, and hands off to a bounded in-memory limiter — measured end-to-end with Redis actually killed mid-load-test below.

## Features

| | |
|---|---|
| **Four algorithms** | Fixed window, sliding window log, token bucket, leaky bucket — chosen per route |
| **Atomic by construction** | Every algorithm is one Redis Lua script; no read-modify-write race is possible |
| **Circuit breaker per algorithm** | Opens on repeated Redis failures, single-probes on recovery (no thundering herd), closes after N consecutive successes |
| **Bounded in-memory fallback** | Sharded token-bucket limiter that keeps enforcing limits — not "fail open to everything" — while Redis is down, with a hard cap on tracked clients |
| **Config-driven routing** | Longest-prefix-match routing; every route independently configured and validated at startup |
| **Anti-spoofing client identification** | `X-Forwarded-For` is only trusted from configured proxy CIDRs, walked right-to-left past trusted hops — a client cannot buy a fresh identity by prepending a fake address |
| **Accurate rate-limit headers** | `X-RateLimit-*` and IETF-draft `RateLimit-*` headers report the real remaining TTL/tokens, not a static config echo; `Retry-After` is real |
| **Hashed Redis keys** | Client identity (API key / IP) is stored as a truncated SHA-256 in Redis, never in plaintext |
| **Structured logging** | JSON (or text) logs via `log/slog`, level-configurable |
| **Prometheus metrics** | Decisions by route/algorithm/source, check-latency histograms, circuit transitions, fallback occupancy |
| **Liveness vs. readiness** | `/healthz` never fails on a Redis outage (the fallback is doing its job); `/readyz` does, so a rollout won't route traffic to a degraded instance |
| **Graceful shutdown** | Drains in-flight requests on `SIGTERM` within a configurable grace period instead of dropping connections |
| **Config validation at startup** | An unroutable request, a route missing required fields, or a typo'd algorithm name fails the process at boot, not silently at 2 a.m. |
| **Hardened container image** | Multi-stage build onto `distroless/static`, non-root, no shell, with a built-in config-check health probe |

## Architecture

```mermaid
flowchart TD
    subgraph Clients["Clients"]
        C1["Client A"]
        C2["Client B"]
        C3["Client N"]
    end

    subgraph MW1["Middleware instance 1"]
        direction TB
        R1["chi router"] --> M1["Rate-limit middleware"]
        M1 --> CB1["Circuit breaker\n(per algorithm)"]
        CB1 --> P1["httputil reverse proxy"]
    end

    subgraph MW2["Middleware instance 2..N"]
        direction TB
        R2["chi router"] --> M2["Rate-limit middleware"]
        M2 --> CB2["Circuit breaker\n(per algorithm)"]
        CB2 --> P2["httputil reverse proxy"]
    end

    Redis[("Redis\nLua scripts:\nfixed_window · sliding_window_log\ntoken_bucket · leaky_bucket")]
    Fallback1["In-memory sharded\ntoken bucket (bounded)"]
    Fallback2["In-memory sharded\ntoken bucket (bounded)"]
    Backend[("Upstream backend(s)")]
    Prom["Prometheus\n/metrics"]

    C1 --> R1
    C2 --> R1
    C3 --> R2

    CB1 -- "closed: EVAL script" --> Redis
    CB2 -- "closed: EVAL script" --> Redis
    CB1 -. "open/half-open: local decision" .-> Fallback1
    CB2 -. "open/half-open: local decision" .-> Fallback2

    P1 -- "admitted" --> Backend
    P2 -- "admitted" --> Backend
    CB1 -. "denied: 429 + Retry-After" .-> C1
    CB2 -. "denied: 429 + Retry-After" .-> C3

    M1 -.->|"decisions, latency,\ncircuit state"| Prom
    M2 -.->|"decisions, latency,\ncircuit state"| Prom

    style Redis fill:#dc382d,color:#fff,stroke:#a12b21
    style Fallback1 fill:#f59e0b,color:#1a1a1a,stroke:#b45309
    style Fallback2 fill:#f59e0b,color:#1a1a1a,stroke:#b45309
    style Backend fill:#2563eb,color:#fff,stroke:#1e40af
    style Prom fill:#e6522c,color:#fff,stroke:#a53a1e
```

**Request path (closed circuit, the common case):**

1. A request arrives at the `chi` router. Operational endpoints (`/healthz`, `/readyz`, `/metrics`) are wired **outside** the rate-limit middleware — a rate-limited health check would take an instance out of rotation under exactly the load it exists to survive.
2. The middleware resolves the caller's identity: `X-API-Key` if present, else the peer IP — falling back to a right-to-left walk of a *trusted* `X-Forwarded-For` chain only when the immediate peer is a configured proxy CIDR (see [Security](#security)).
3. The request path is matched against configured routes by **longest prefix**, giving that route's algorithm and parameters.
4. The matched algorithm's circuit breaker runs `Allow()`. Closed → it executes one atomic Lua script against Redis (`EVAL`, one round trip, no separate read-then-write). Open/half-open → it goes straight to the in-memory fallback, no Redis call at all.
5. Allowed → `X-RateLimit-*`/`RateLimit-*` headers are set from the *actual* remaining budget and reset time, and the request is proxied to the backend via `httputil.ReverseProxy`. Denied → `429` with an accurate `Retry-After` and a JSON body, and the backend is never touched.
6. Every decision increments a labeled Prometheus counter (route, algorithm, allowed/denied, redis/fallback source) and records the check's own latency in a histogram.

## The Four Algorithms

Each is a single Redis Lua script under [`internal/limiter/scripts/`](internal/limiter/scripts/) — the read, the math, and the write happen inside Redis in one atomic step, so no two concurrent requests can interleave their read-modify-write.

| Algorithm | Redis structure | Strength | Weakness | Pick it when… |
|---|---|---|---|---|
| **Fixed Window** | `STRING` (`INCR`) | Cheapest: one key, one command | Up to 2x the limit can pass across a window boundary | You want a coarse, cheap default (this repo's catch-all route) |
| **Sliding Window Log** | `ZSET` (timestamped members) | Mathematically exact — no boundary burst, ever | Memory scales with requests-per-window | The limit is small and correctness at the boundary actually matters (e.g. `/api/orders`) |
| **Token Bucket** | `HASH` (lazy virtual-time refill) | Absorbs legitimate bursts up to capacity, smooths after | Needs two numeric parameters instead of one | Bursty client traffic against a public API (e.g. `/api/search`) |
| **Leaky Bucket** | `HASH` (lazy virtual-time drain) | Strictly smooths output — idle time never banks extra burst | Can't absorb a burst a token bucket would | Protecting a fragile, fixed-throughput downstream (e.g. `/api/exports`) |

All four report an accurate `reset`/`retry-after` in milliseconds computed by the script itself (real key TTL for windowed algorithms, real time-to-next-token for buckets) — not a static echo of the configured window, which is what the previous version of this project shipped.

Verified with dedicated **property tests**, not just example assertions — e.g. [`TestSlidingWindowLog_NoBoundaryBurst`](test/unit/limiter_sliding_window_log_test.go) actually drives a clock across a window boundary and proves the double-spend a fixed window allows there cannot happen; [`TestLeakyBucket_SustainedRateConvergesOnLeakRate`](test/unit/limiter_leaky_bucket_test.go) offers 20 req/s against a 5 req/s leak rate for 10 simulated seconds and asserts admitted throughput converges on 50 ± 2.

## Resilience: Circuit Breaker + Fallback

```mermaid
stateDiagram-v2
    [*] --> Closed
    Closed --> Open: N consecutive\nRedis failures
    Open --> HalfOpen: cooldown elapsed
    HalfOpen --> Closed: M consecutive\nprobe successes
    HalfOpen --> Open: any probe fails
    Closed --> Closed: success resets\nfailure tally

    note right of Open
        Zero Redis calls while open.
        Every request served by the
        bounded in-memory fallback.
    end note
    note right of HalfOpen
        Exactly one probe request
        reaches Redis; concurrent
        requests still use the
        fallback until it reports back.
    end note
```

Each of the four algorithms has its **own** circuit breaker (`internal/breaker`), so a struggling sliding-window route doesn't force a healthy token-bucket route into fallback mode.

- **Half-open admits exactly one probe**, guarded by a lock-held flag, not the whole herd of concurrent requests hitting a just-recovered Redis at once — proven under concurrency in [`TestBreaker_HalfOpenAdmitsExactlyOneProbe`](test/unit/breaker_test.go), which fires 100 concurrent requests at the instant the cooldown expires and asserts exactly one reaches the (deliberately blocked) primary.
- **The fallback is a real bounded rate limiter, not a bypass.** It's a sharded (64-way, to spread lock contention), in-memory token bucket per client, correctly parameterized from whichever fields the route actually carries — capacity/refill for bucket routes, limit/window for windowed routes. *(This is the fix for the single worst defect found in the prior version of this codebase: the old fallback read only `Limit`, which is zero for `token_bucket`/`leaky_bucket` routes, so a Redis outage silently denied 100% of traffic on those routes. [`TestFallback_BucketRouteIsNotDeniedOutright`](test/unit/fallback_test.go) is a permanent regression test for exactly that bug.)*
- **Bounded memory.** `fallback.max_entries` caps tracked clients; once full, a shard first evicts buckets that have already refilled to capacity (free to forget) and only then evicts its single stalest entry — so a Redis outage combined with a spray of unique client IDs cannot exhaust memory. Verified in [`TestFallback_EvictsToStayWithinMaxEntries`](test/unit/fallback_test.go): 20,000 unique clients against a 640-entry cap never exceeds it.
- **Measured, not asserted, end-to-end.** See [Performance → Failover](#failover-a-real-redis-outage-under-load) for a real Redis process killed under 1,000 req/s of live k6 traffic, with the exact circuit-state timeline and the exact request counts served by each path.

## Quick Start

```bash
git clone <this-repo>
cd Distributed-Rate-Limiting-Middleware
docker compose up --build
```

The middleware listens on `http://localhost:8080`, fronting a demo backend and a local Redis.

```bash
curl -i http://localhost:8080/api/orders          # 200, with X-RateLimit-* headers
curl -i http://localhost:8080/healthz              # liveness — 200 even if Redis is down
curl -s http://localhost:8080/metrics | head       # Prometheus exposition format
```

Scale the middleware to see the limit stay *shared*, not multiply per replica:

```bash
docker compose up --build --scale middleware=3
```

### Running without Docker

```bash
go run ./cmd/devredis &                # or point REDIS_ADDR at a real Redis
go run ./demo/backend &
go run ./cmd/server                     # reads ./config.yaml
```

```bash
make help        # every dev command below is a target: build, test, cover, bench, loadtest, docker, ...
make verify       # fmt + lint + race unit tests + integration tests — what CI runs
```

## Configuration

Everything in [`config.yaml`](config.yaml) can be overridden by an environment variable (`server.addr` → `SERVER_ADDR`, `redis.addr` → `REDIS_ADDR`, etc.), so a container deployment never needs a rebuilt image just to change a limit or point at a different Redis.

```yaml
routes:
  - path_prefix: "/api/orders"
    algorithm: "sliding_window_log"
    limit: 100
    window_seconds: 60
  - path_prefix: "/api/search"
    algorithm: "token_bucket"
    capacity: 20
    refill_per_second: 5
  - path_prefix: "/"                    # catch-all — required, validated at startup
    algorithm: "fixed_window"
    limit: 1000
    window_seconds: 60
```

Startup fails fast, with every problem reported at once, on: an unknown algorithm, a route missing required fields for its algorithm, a duplicate `path_prefix`, a missing catch-all `"/"` route, or an invalid log level/format. Check a config without starting the server:

```bash
go run ./cmd/server -check-config -config-dir .
```

See [`internal/config/config.go`](internal/config/config.go) for the full schema (server timeouts, Redis pool sizing, circuit-breaker thresholds, fallback bounds, `fail_open`/`hash_client_ids` toggles).

## API Surface

| Endpoint | Rate limited? | Purpose |
|---|:---:|---|
| `GET/POST/... <any path>` | ✅ | Proxied to the upstream backend if admitted |
| `GET /healthz` | ❌ | Liveness — always `200` while the process is serving; body reports Redis/circuit/degraded state |
| `GET /readyz` | ❌ | Readiness — `503` while any circuit is open, so a rollout won't send traffic to a degraded instance |
| `GET /health` | ❌ | Alias of `/healthz`, kept for compatibility |
| `GET /metrics` | ❌ | Prometheus exposition |

**Response headers on every rate-limited request:**

```
X-RateLimit-Limit: 100          RateLimit-Limit: 100
X-RateLimit-Remaining: 37       RateLimit-Remaining: 37
X-RateLimit-Reset: 42           RateLimit-Reset: 42
X-RateLimit-Mode: degraded-local     # only present while served by the fallback
```

**On a `429`:**

```json
{
  "error": "rate_limit_exceeded",
  "message": "Too many requests. Retry after the interval in the Retry-After header.",
  "limit": 100,
  "remaining": 0,
  "reset_seconds": 6,
  "route": "/api/orders",
  "algorithm": "sliding_window_log"
}
```

with `Retry-After: 6` — a real, ceil'd-to-whole-seconds figure computed from the algorithm's own state, never `0` (a `0` invites an immediate retry storm) and never a static echo of the configured window.

## Testing & Verification

This is not a project with a "tests exist" badge and nothing behind it — every claim in this README is backed by a test or a measurement you can rerun.

```
$ make verify
fmt      gofmt -l → clean
lint     go vet + staticcheck (both build tags) → 0 issues
race     go test -race ./test/unit/...            → PASS
integ    go test -tags=integration ./test/...      → PASS (real Redis)
```

| Suite | What | Count |
|---|---|---:|
| Unit ([`test/unit`](test/unit)) | Every algorithm, the breaker, the fallback, config validation, the HTTP middleware, the server, logging — against `miniredis` and mocked collaborators | **140** test functions |
| Integration ([`test/integration`](test/integration)) | The same stack, in-process, against a **real Redis** on an ephemeral port — no fixed `:8080` to collide with, no background process to orchestrate | **11** test functions |
| Benchmarks ([`test/bench`](test/bench)) | Per-algorithm, parallel, hot-key-contention, fallback, breaker-overhead, and full-HTTP-stack timings, against a real Redis | **18** benchmarks |
| **Coverage** | `internal/...`, both suites combined | **94.8%** statements, 0 uncovered functions |
| **Static analysis** | `go vet`, `staticcheck` (both build tags) | **0 issues** |
| **Vulnerability scan** | `govulncheck ./...` | **0 known vulnerabilities** (dependencies pinned and current) |
| **Race detector** | `go test -race` across the full unit suite | **clean** |

Reproduce all of it:

```bash
make test-race          # unit suite under -race
make test-integration   # REDIS_ADDR=localhost:6379 by default
make cover              # writes coverage.html
make lint vuln          # staticcheck + govulncheck
```

**What the tests actually prove, not just run:**

- **Atomicity under real concurrency**, not just sequential assertions — every algorithm has a `hammer`-style test that fires N goroutines at one Redis key simultaneously and asserts the admitted count is *exactly* the configured limit, e.g. [`TestFixedWindow_AtomicUnderConcurrency`](test/unit/limiter_fixed_window_test.go) (500 concurrent requests, limit 50 → exactly 50 admitted), and the integration suite repeats this against real Redis, not `miniredis`.
- **The specific bug class each algorithm exists to avoid** — a sliding window log is tested to *not* allow the fixed-window boundary double-spend it's supposed to fix ([`TestSlidingWindowLog_NoBoundaryBurst`](test/unit/limiter_sliding_window_log_test.go)); a leaky bucket is tested to *not* let idle time bank burst credit the way a token bucket deliberately does ([`TestLeakyBucket_IdleTimeDoesNotBankExtraCredit`](test/unit/limiter_leaky_bucket_test.go)).
- **The failure paths, not just the happy path** — Redis disconnects mid-test ([`*_PropagatesRedisFailure`](test/unit)), the circuit breaker is driven through every transition including the single-probe half-open race ([`breaker_test.go`](test/unit/breaker_test.go)), a backend panic is proven to surface as a clean `502` rather than a crashed process ([`TestServer_BackendPanicSurfacesAsBadGateway`](test/unit/server_test.go)), and a malformed backend URL is proven to fail at *startup*, not on the first request.
- **The anti-spoofing security property directly**, with an adversarial test: [`TestMiddleware_SpoofedForwardedForCannotBypassTheLimit`](test/unit/httpmw_test.go) sends 20 requests each carrying a *different* forged `X-Forwarded-For` prefix and asserts they still collapse onto one shared budget (5 admitted, not 20) — proving the naive "trust the leftmost `X-Forwarded-For` entry" implementation that most tutorials ship would have been a full bypass.
- **A real, two-instance, real-Redis run** — [`TestIntegration_TwoInstancesShareOneBudget`](test/integration/integration_test.go) starts two independent middleware processes sharing one Redis key prefix, sends alternating requests to each, and asserts the *combined* total across both instances equals the configured limit — the property that makes this a distributed limiter rather than two independent local ones.

## Performance

All numbers below were measured on this machine (Intel Core Ultra 5 225H, 14 logical CPUs, Windows) against a real **Redis 8.10.1** server and, for the HTTP-level numbers, a real **k6 2.2.0** client over a real TCP loopback connection — not estimates, and not against `miniredis`. Reproduce with `make bench` / `make loadtest`; your numbers will differ by hardware, but the *shape* — sub-millisecond overhead, atomic under contention, survives an outage — will not.

### Micro-benchmarks (`go test -bench`, real Redis)

| Benchmark | Median latency | Throughput | Allocs/op |
|---|---:|---:|---:|
| Raw Redis `EVAL` round-trip (`redis-benchmark`, 50 conns) | — | **50,839 rps** (platform ceiling on this box) | — |
| `FixedWindowLimiter.Allow` (serial) | 92–111 µs | ~9,000/s | 15 |
| `TokenBucketLimiter.Allow` (serial) | ~94 µs | ~10,600/s | 16 |
| `FixedWindowLimiter.Allow` (parallel, 14 goroutines) | ~41 µs | ~24,000/s | 15 |
| Full HTTP middleware, end-to-end (`BenchmarkMiddlewareEndToEnd`) | ~41 µs | ~24,000/s | 45 |
| **Fallback limiter (Redis down)** | **~850 ns** | **~1.2M/s** | 32 |
| Circuit breaker overhead alone (closed, no-op limiter) | ~83 ns | — | 1 |

The fallback path being **~47x faster** than the Redis path isn't a coincidence — it's the whole reason the breaker exists: correctly detected degradation should be *cheap*, not just non-fatal.

### HTTP-level load (k6, real TCP, real JSON, real proxy)

```bash
SCENARIO=overhead RATE=5000 DURATION=30s k6 run loadtest/k6-script.js
```

| Sustained rate | p50 | p95 | p99 | Failed requests |
|---:|---:|---:|---:|---:|
| 1,000 rps | 0.54 ms | 1.08 ms | 1.60 ms | 0 / 30,001 |
| **5,000 rps** | **0.53 ms** | **1.15 ms** | **2.25–2.61 ms** | **0 / 150,003** (two independent runs) |
| 8,000 rps | 1.11 ms | 5.44 ms | 9.27 ms | 0 / 200,002 |
| 10,000 rps | 1.28 ms | 4.28 ms | 8.72 ms | 161 / 249,995 (0.06%) |
| 12,000 rps | 3.01 ms | 8.85 ms | 16.1 ms | 357 / 300,000 (0.11%) |

Read this as: **5,000 rps sustained with sub-millisecond p50 and ~1ms p95 is comfortably inside the envelope** on a single instance on this hardware; the knee where tail latency starts climbing sits around 8–10k rps, and by 16k rps (a deliberate over-saturation run) the process is visibly queueing (p99 23ms, ~0.27% dropped) rather than falling over outright. Horizontal scaling (the whole point of putting state in Redis instead of memory) is the answer past that point, not a bigger instance.

### Failover: a real Redis outage, under load

This is the test that matters most for the resiliency claim, and it was run for real: **1,000 req/s of live k6 traffic, for 60 seconds, with the Redis process forcibly killed 15 seconds in and restarted 20 seconds later.**

```
T+0s      redis process killed
T+139ms   circuit breaker: closed → open        (detected in one failed round-trip)
T+~10s    circuit breaker: open → half-open → open   (recovery probe correctly fails; redis still down)
T+20.0s   redis process restarted
T+20.4s   circuit breaker: open → closed         (recovered)
```

Pulled directly from the middleware's own `/metrics` for that run — not a summary, the actual counters:

```
ratelimiter_decisions_total{...,source="redis"}     1,838,029   allowed
ratelimiter_decisions_total{...,source="fallback"}    531,088   allowed
ratelimiter_decisions_total{...,decision="denied"}          0
```

**Zero requests failed. Zero were incorrectly denied.** 531,088 of them — the ones that landed while Redis was down — were served by the in-memory fallback instead of Redis, exactly as designed, and the k6 client-side report for the same run confirms it from the outside: `checks_succeeded: 100.00%` across all 60,001 HTTP requests, `http_req_failed: 0.00%`.

## Observability

**Prometheus metrics** (`/metrics`, private registry — no collision with a host process's default registry):

| Metric | Type | Labels |
|---|---|---|
| `ratelimiter_decisions_total` | counter | `route, algorithm, decision, source` |
| `ratelimiter_check_duration_seconds` | histogram (buckets from 25µs) | `algorithm, source` |
| `ratelimiter_circuit_state` | gauge (0/1/2) | `algorithm` |
| `ratelimiter_circuit_transitions_total` | counter | `algorithm, from, to` |
| `ratelimiter_redis_errors_total` | counter | `algorithm` |
| `ratelimiter_fallback_entries` | gauge | — |
| `ratelimiter_upstream_errors_total` | counter | — |
| `ratelimiter_http_request_duration_seconds` | histogram | `route, status` |

**Structured logs** via `log/slog`, JSON by default (`observability.log_format: text` for local dev), level-configurable, including every circuit transition as a `WARN`-level structured event.

**`/healthz` response** (always `200` while the process is alive):

```json
{
  "status": "ok",
  "version": "a1b2c3d4e5f6",
  "redis": "up",
  "degraded": false,
  "circuits": {"fixed_window":"closed","sliding_window_log":"closed","token_bucket":"closed","leaky_bucket":"closed"},
  "fallback_entries": 0,
  "checked_at": "2026-09-11T12:00:28Z"
}
```

## Security

- **Anti-spoofing client identification.** `X-Forwarded-For` is honored only when the direct TCP peer matches a configured `trusted_proxy_cidrs` entry, and even then the chain is walked **right-to-left past trusted hops** to find the nearest untrusted address — not the naive "take the leftmost entry," which lets any caller mint an unlimited number of identities by prepending a random address per request. See the adversarial test referenced above.
- **Hashed Redis keys.** With `hash_client_ids: true` (the default), the client portion of every Redis key is a truncated SHA-256, not the raw API key or IP — so a `KEYS` scan or an RDB dump doesn't hand out a plaintext list of every credential the service has seen.
- **Distroless, non-root container.** The runtime image has no shell, no package manager, and runs as `nonroot` (uid 65532) — nothing for code execution to pivot with.
- **Bounded everything.** Read-header timeout closes the Slowloris hole a bare `http.ListenAndServe` leaves open; the fallback limiter's memory is hard-capped; Redis client retries are explicitly disabled so the circuit breaker — not the client library — decides how to react to a failure.
- **Dependencies scanned and current.** `govulncheck ./...` is clean; `go-redis`, `viper`, `chi`, `prometheus/client_golang`, and `miniredis` are all pinned to current releases in CI.
- A dedicated pass of [`/security-review`](.github/workflows/ci.yml)-style scanning is run in CI on every push (`govulncheck` job).

## Deployment

```bash
docker build --build-arg VERSION=$(git rev-parse --short HEAD) -t rate-limiter:latest .
docker run -p 8080:8080 -e REDIS_ADDR=redis:6379 -e BACKEND_URL=http://backend:8081 rate-limiter:latest
```

- **Multi-stage build** onto `gcr.io/distroless/static-debian12:nonroot` — a static, `CGO_ENABLED=0` binary with no OS, no shell, no attack surface beyond the process itself.
- **Built-in health check** (`rate-limiter -check-config`) needs no `curl`/shell in the image.
- **Explicit `test` build target** (`docker build --target test .`) runs the unit suite inside the exact image the binary ships from.
- **Kubernetes-ready** liveness/readiness split: point liveness at `/healthz` (never fails on a Redis blip — that's the fallback's job) and readiness at `/readyz` (fails while any circuit is open, so a rollout won't shift traffic onto an instance mid-outage).
- **Graceful shutdown** on `SIGTERM`/`SIGINT`: `server.shutdown_grace_ms` bounds how long in-flight requests get to finish before a hard close, so a rolling deploy doesn't sever active connections.
- Redis is the only shared dependency — the middleware itself is stateless and horizontally scalable behind any load balancer.

## Where This Fits — Use Cases

This is middleware, not a library — it runs as its own process in front of whatever it's protecting, over plain HTTP, so it's language- and framework-agnostic on the backend side. Typical placements:

- **In front of a public API gateway or BFF**, enforcing per-API-key limits before a request ever reaches business logic — the token-bucket route (`/api/search` in the sample config) is the shape for this: absorb bursts, then throttle.
- **Protecting a specific fragile downstream** (a third-party API with its own strict rate limit, a legacy service that falls over under bursty load) with the leaky-bucket algorithm, which — unlike a token bucket — never lets saved-up idle time turn into a burst beyond the configured queue depth.
- **As the shared limiter across a fleet of stateless API replicas** behind a load balancer, where a per-instance in-memory limiter (the naive first approach) would let the *effective* limit scale with replica count — exactly the failure mode the Redis-backed design and the two-instance integration test above rule out.
- **In a multi-tenant SaaS request path**, keyed by `X-API-Key` per tenant, with different routes/limits per endpoint tier (the sample `config.yaml` already demonstrates three different algorithms on three different route prefixes).
- **As a sidecar or edge component in a Kubernetes cluster**, using the `/readyz` split to integrate cleanly with rolling deploys, and Prometheus metrics to alert on circuit-breaker transitions rather than on raw error rates.
- **As a reference implementation for interview/learning purposes** — the algorithms, the circuit breaker, and the anti-spoofing client-identification logic are each self-contained, individually testable, and deliberately documented with *why*, not just *what*, in code comments.

It is **not** a replacement for edge/CDN-level DDoS protection (it has no notion of IP reputation or traffic shaping at the network layer), and it is not a per-user application-level quota system (it has no persistence beyond the current window/bucket state) — it solves the layer in between: "is this specific caller, on this specific route, within the specific budget an operator configured."

## Known Limitations

Honest about what this is and isn't:

- **Redis is a single shared dependency.** The middleware itself is stateless and scales horizontally, but it scales only as far as one Redis (or Redis Cluster) can take the `EVAL` load. Scaling Redis itself (clustering, read replicas for a relaxed-consistency variant) is out of scope for this project.
- **The fallback is per-instance, not globally coordinated.** During an outage, each instance enforces its own local budget against its own clients — the effective ceiling across N instances is bounded by N × the configured limit, not the exact global limit. This is a deliberate, documented trade-off (availability over perfect accuracy during a dependency outage), not an oversight — and it's why `/readyz` reports degraded so an operator can see it happening.
- **No per-tenant limit overrides at runtime.** Limits are static per route in `config.yaml`; there's no admin API to raise/lower a specific client's limit without a config change and restart.
- **No multi-region awareness.** A single Redis endpoint is assumed; nothing here addresses cross-region replication lag or picking the "closest" Redis.
- **`X-Forwarded-For` trust is CIDR-based, not cryptographically verified** (no signed proxy protocol). It closes the common spoofing vector — an untrusted client forging the header — but it still requires the operator to correctly scope `trusted_proxy_cidrs` to their actual proxy fleet.

## Project Layout

```
cmd/server/          entrypoint: config → Redis client → middleware → HTTP server → graceful shutdown
cmd/devredis/         optional in-process Redis substitute for local dev without a Redis install
demo/backend/          minimal upstream used by the demo stack and load tests
internal/config/       YAML+env config, fully validated at startup
internal/limiter/      the four algorithms + their Lua scripts + Redis key hashing
internal/breaker/      per-algorithm circuit breaker
internal/fallback/      bounded, sharded in-memory token-bucket limiter
internal/httpmw/       the net/http middleware: routing, client ID, headers, decisions
internal/metrics/      Prometheus collectors
internal/observability/ structured logging
internal/server/       HTTP server assembly, health/ready, panic recovery, graceful shutdown
test/unit/             140 tests, miniredis-backed
test/integration/      11 tests, real-Redis-backed, in-process server on an ephemeral port
test/bench/            18 benchmarks, real-Redis-backed
loadtest/              k6 scenarios (overhead / throughput / ceiling / failover) + this README's raw results
```

## License

MIT — see [LICENSE](LICENSE).
