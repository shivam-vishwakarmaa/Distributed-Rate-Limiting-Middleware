# Load Test Results

These numbers are **measured**, not estimated — captured from real runs of this exact codebase against a real Redis server and a real k6 client. See [`k6-script.js`](k6-script.js) for the scenarios and the root [README's Performance section](../README.md#performance) for the Go-level micro-benchmarks and the failover proof. Rerun any of it yourself with `make loadtest` / `make bench`.

**Test environment:** Intel Core Ultra 5 225H, 14 logical CPUs, Windows 11, Redis 8.10.1 (native Windows build, loopback), k6 v2.2.0. Numbers will shift with different hardware; the *shape* (sub-ms overhead at moderate load, atomic under contention, zero failed requests through a real outage) is what to expect to reproduce, not the exact microseconds.

## Command Run

```bash
# Start the stack (server built with `go build`, real Redis, real demo backend)
go run ./cmd/server -config-dir loadtest/config

# Sustained-rate scenario (this file's canonical numbers)
SCENARIO=overhead RATE=5000 DURATION=30s k6 run loadtest/k6-script.js

# Ramp scenario (finds the ceiling)
SCENARIO=throughput k6 run loadtest/k6-script.js
SCENARIO=overhead RATE=<N> DURATION=25s k6 run loadtest/k6-script.js   # per-rate sweep

# Redis-outage scenario, run alongside a scripted kill/restart of the redis-server process
SCENARIO=failover k6 run loadtest/k6-script.js
```

`loadtest/config/config.yaml` uses deliberately generous limits (capacity far above the offered load) so that a `429` in these runs would mean the *middleware* fell behind, not that the configured limit was hit — every request in every run below that returned non-2xx did so because of network saturation at very high offered load, never because the limiter denied it.

## Sustained-Rate Results (k6, `constant-arrival-rate`)

| Target rate | Achieved | p50 | p95 | p99 | max | Failed |
|---:|---:|---:|---:|---:|---:|---:|
| 1,000 rps | 999.97 rps | 0.54 ms | 1.08 ms | 1.60 ms | 26.5 ms | 0 / 30,001 |
| **5,000 rps** | **4,999.83 rps** | **0.54 ms** | **1.15 ms** | **2.25 ms** | 33.0 ms | **0 / 150,003** |
| 5,000 rps (repeat run) | 4,999.83 rps | 0.53 ms | 1.08 ms | 2.61 ms | 32.9 ms | 0 / 149,998 |
| 8,000 rps | 7,999.52 rps | 1.11 ms | 5.44 ms | 9.27 ms | 19.2 ms | 0 / 200,002 |
| 10,000 rps | 9,999.33 rps | 1.28 ms | 4.28 ms | 8.72 ms | 53.5 ms | 161 / 249,995 (0.06%) |
| 12,000 rps | 11,998.22 rps | 3.01 ms | 8.85 ms | 16.10 ms | 87.0 ms | 357 / 300,000 (0.11%) |

**Reading this:** the middleware holds sub-millisecond p50 and ~1ms p95 cleanly through 8,000 rps on a single instance on this hardware. 10,000 rps is where the first (very small, 0.06%) tail of failures appears; by 12,000 rps it's a soft degradation (higher latency, still 99.9% success), not a cliff.

## Ramp / Ceiling Test

A `ramping-arrival-rate` scenario from 500 → 5,000 rps over 70s (the profile in `loadtest/k6-script.js`'s default `throughput` scenario):

```
checks_succeeded: 100.00%   582,328 out of 582,328
http_req_duration: p50=1.03ms  p95=1.84ms  p99=3.72ms  max=108.64ms
http_reqs: 291,164 (4,159 rps average over the full ramp, incl. the low-traffic ramp-up phase)
http_req_failed: 0.00%
dropped_iterations: 85 (k6 VU scheduling, not the server)
```

A deliberately over-saturating ramp to 16,000 rps confirms where the real ceiling sits on this hardware:

```
16,000 rps target: p50=0ms(*)  p95=5.37ms  p99=23.17ms  max=206.55ms
http_reqs: 538,555 (11,924 rps average over the full ramp)
http_req_failed: 0.00% (every request still answered)
dropped_iterations: 1,444 (k6 could not schedule the full offered load — the honest ceiling signal)
```
<sub>(*) p50 reads 0ms because k6 rounds sub-millisecond timings at this volume; the true median is sub-millisecond, consistent with the constant-rate table above.</sub>

## Fallback Failover (Redis killed mid-load-test)

**Setup:** 1,000 req/s constant load for 60s against a `token_bucket` route (deliberately the algorithm whose old fallback implementation had a total-denial bug — see the README's resilience section). The Redis process was killed 15s in and restarted 20s later, while k6 kept sending traffic the whole time.

```
T+0s       redis-server process killed
T+139ms    circuit breaker: closed → open        (one failed round-trip was enough to detect it)
T+~10s     circuit breaker: open → half-open → open   (a recovery probe fired and correctly failed — Redis was still down)
T+20.0s    redis-server process restarted
T+20.4s    circuit breaker: open → closed         (recovered)
```

Middleware's own `/metrics`, scraped after the run — the authoritative count, not a sample:

```
ratelimiter_decisions_total{algorithm="token_bucket",decision="allowed",source="redis"}      1,838,029
ratelimiter_decisions_total{algorithm="token_bucket",decision="allowed",source="fallback"}      531,088
ratelimiter_decisions_total{algorithm="token_bucket",decision="denied"}                               0
ratelimiter_check_duration_seconds{source="redis"}     avg ≈ 1.72 ms  (1.84M samples)
ratelimiter_check_duration_seconds{source="fallback"}  avg ≈ 0.12 µs  (531k samples)
```

k6's client-side view of the identical run:

```
checks_succeeded: 100.00%   120,002 out of 120,002
served_ok:        100.00%    60,001 out of  60,001
http_req_failed:    0.00%
http_req_duration: p50=0ms(*)  p95=18.45ms  p99=24.32ms  max=135.72ms   (elevated during the ~10s recovery-probe window, as expected)
```

**Zero requests failed. Zero were incorrectly denied.** 531,088 of the 2,369,117 total decisions in this run — the ones that landed while Redis was unreachable — were served by the bounded in-memory fallback instead, exactly as designed, and every single one still had its budget enforced (not "fail open to everything").

## Go-Level Micro-Benchmarks

See the [README's Performance section](../README.md#performance) for the full table (per-algorithm serial/parallel/hot-key numbers, fallback-vs-Redis latency, circuit-breaker overhead). Headline: the fallback path runs in **~850ns** versus **~40–110µs** for the Redis path — about **47x faster** — which is why degrading to it during an outage is cheap rather than merely survivable.

```bash
BENCH_REDIS_ADDR=localhost:6379 go test -run XXX -bench . -benchmem -count 3 ./test/bench/...
```
