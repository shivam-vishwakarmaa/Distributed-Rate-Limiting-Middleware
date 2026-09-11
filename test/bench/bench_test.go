// Package bench measures the cost of a rate limit decision.
//
// By default the benchmarks run against an in-process miniredis, which
// measures the middleware's own overhead with a near-zero-latency backend.
// Set BENCH_REDIS_ADDR to benchmark against a real Redis server, which is
// what the numbers published in the README are taken from:
//
//	BENCH_REDIS_ADDR=localhost:6379 go test -bench=. -benchmem ./test/bench/...
package bench

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"testing"
	"time"

	"rate-limiter/internal/breaker"
	"rate-limiter/internal/config"
	"rate-limiter/internal/fallback"
	"rate-limiter/internal/httpmw"
	"rate-limiter/internal/limiter"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
)

// backend reports whether these numbers came from a real Redis or miniredis.
func backendName() string {
	if os.Getenv("BENCH_REDIS_ADDR") != "" {
		return "real-redis"
	}
	return "miniredis"
}

func benchRedis(b *testing.B) *redis.Client {
	b.Helper()
	if addr := os.Getenv("BENCH_REDIS_ADDR"); addr != "" {
		c := redis.NewClient(&redis.Options{
			Addr:     addr,
			PoolSize: 256, // enough not to bottleneck the parallel benchmarks
		})
		if err := c.Ping(context.Background()).Err(); err != nil {
			b.Fatalf("BENCH_REDIS_ADDR=%s unreachable: %v", addr, err)
		}
		// Start from a clean keyspace so earlier runs cannot skew results.
		c.FlushDB(context.Background())
		b.Cleanup(func() { _ = c.Close() })
		return c
	}
	mr := miniredis.RunT(b)
	c := redis.NewClient(&redis.Options{Addr: mr.Addr(), PoolSize: 256})
	b.Cleanup(func() { _ = c.Close() })
	return c
}

func keys() limiter.KeyBuilder { return limiter.NewKeyBuilder("bench", true) }

// A high limit keeps every iteration on the "allowed" path, so the benchmark
// measures the full read-modify-write rather than an early rejection.
func windowedReq(client string) limiter.CheckRequest {
	return limiter.CheckRequest{
		RouteID: "/bench", ClientID: client,
		Limit: 1_000_000_000, WindowSeconds: 3600,
	}
}

func bucketReq(client string) limiter.CheckRequest {
	return limiter.CheckRequest{
		RouteID: "/bench", ClientID: client,
		Capacity: 1_000_000_000, RefillPerSecond: 1_000_000,
	}
}

func benchLimiter(b *testing.B, l limiter.Limiter, req limiter.CheckRequest) {
	b.ReportAllocs()
	b.ResetTimer()
	ctx := context.Background()
	for i := 0; i < b.N; i++ {
		if _, err := l.Allow(ctx, req); err != nil {
			b.Fatal(err)
		}
	}
}

// benchLimiterParallel measures throughput with many concurrent callers, which
// is the shape real traffic takes.
func benchLimiterParallel(b *testing.B, l limiter.Limiter, mk func(string) limiter.CheckRequest) {
	b.ReportAllocs()
	b.ResetTimer()
	var n int
	b.RunParallel(func(pb *testing.PB) {
		n++
		req := mk(fmt.Sprintf("client-%d", n))
		ctx := context.Background()
		for pb.Next() {
			if _, err := l.Allow(ctx, req); err != nil {
				b.Fatal(err)
			}
		}
	})
}

// --- per-algorithm, serial ----------------------------------------------

func BenchmarkFixedWindow(b *testing.B) {
	b.Logf("backend=%s", backendName())
	benchLimiter(b, limiter.NewFixedWindowLimiter(benchRedis(b), keys()), windowedReq("c1"))
}

func BenchmarkSlidingWindowLog(b *testing.B) {
	// A bounded limit keeps the sorted set from growing to b.N members, which
	// would measure Redis memory growth rather than the algorithm.
	req := windowedReq("c1")
	req.Limit = 10000
	req.WindowSeconds = 1
	benchLimiter(b, limiter.NewSlidingWindowLogLimiter(benchRedis(b), keys()), req)
}

func BenchmarkTokenBucket(b *testing.B) {
	benchLimiter(b, limiter.NewTokenBucketLimiter(benchRedis(b), keys()), bucketReq("c1"))
}

func BenchmarkLeakyBucket(b *testing.B) {
	benchLimiter(b, limiter.NewLeakyBucketLimiter(benchRedis(b), keys()), bucketReq("c1"))
}

// --- per-algorithm, parallel --------------------------------------------

func BenchmarkFixedWindowParallel(b *testing.B) {
	benchLimiterParallel(b, limiter.NewFixedWindowLimiter(benchRedis(b), keys()), windowedReq)
}

func BenchmarkSlidingWindowLogParallel(b *testing.B) {
	benchLimiterParallel(b, limiter.NewSlidingWindowLogLimiter(benchRedis(b), keys()), func(c string) limiter.CheckRequest {
		r := windowedReq(c)
		r.Limit = 10000
		r.WindowSeconds = 1
		return r
	})
}

func BenchmarkTokenBucketParallel(b *testing.B) {
	benchLimiterParallel(b, limiter.NewTokenBucketLimiter(benchRedis(b), keys()), bucketReq)
}

func BenchmarkLeakyBucketParallel(b *testing.B) {
	benchLimiterParallel(b, limiter.NewLeakyBucketLimiter(benchRedis(b), keys()), bucketReq)
}

// --- contention: many callers on one key --------------------------------

// The worst case for a distributed limiter: every instance hammering the same
// client's key, so Redis serialises all of it.
func BenchmarkFixedWindowSingleHotKey(b *testing.B) {
	l := limiter.NewFixedWindowLimiter(benchRedis(b), keys())
	req := windowedReq("hot-key")
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		ctx := context.Background()
		for pb.Next() {
			if _, err := l.Allow(ctx, req); err != nil {
				b.Fatal(err)
			}
		}
	})
}

// --- fallback (no network at all) ---------------------------------------

func BenchmarkFallbackLocalBucket(b *testing.B) {
	l := fallback.NewLocalLimiter()
	defer func() { _ = l.Close() }()
	benchLimiter(b, l, bucketReq("c1"))
}

func BenchmarkFallbackLocalBucketParallel(b *testing.B) {
	l := fallback.NewLocalLimiter()
	defer func() { _ = l.Close() }()
	benchLimiterParallel(b, l, bucketReq)
}

// Contention on one shard, the fallback's worst case.
func BenchmarkFallbackSingleHotKey(b *testing.B) {
	l := fallback.NewLocalLimiter()
	defer func() { _ = l.Close() }()
	req := bucketReq("hot-key")
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		ctx := context.Background()
		for pb.Next() {
			if _, err := l.Allow(ctx, req); err != nil {
				b.Fatal(err)
			}
		}
	})
}

// --- circuit breaker overhead -------------------------------------------

type noopLimiter struct{}

func (noopLimiter) Name() string { return "noop" }
func (noopLimiter) Allow(context.Context, limiter.CheckRequest) (*limiter.Result, error) {
	return &limiter.Result{Allowed: true, Source: limiter.SourceRedis}, nil
}

// What the breaker itself costs on the happy path, isolated from Redis.
func BenchmarkCircuitBreakerClosedOverhead(b *testing.B) {
	cb := breaker.New("bench", noopLimiter{}, noopLimiter{}, 5, 10)
	benchLimiter(b, cb, windowedReq("c1"))
}

func BenchmarkCircuitBreakerClosedParallel(b *testing.B) {
	cb := breaker.New("bench", noopLimiter{}, noopLimiter{}, 5, 10)
	benchLimiterParallel(b, cb, windowedReq)
}

// --- end-to-end through the HTTP middleware -----------------------------

func benchConfig(algo config.Algorithm) *config.Config {
	route := config.RouteConfig{PathPrefix: "/", Algorithm: algo}
	if algo.IsWindowed() {
		route.Limit, route.WindowSeconds = 1_000_000_000, 3600
	} else {
		route.Capacity, route.RefillPerSecond = 1_000_000_000, 1_000_000
	}
	return &config.Config{
		Server:         config.ServerConfig{Addr: ":8080", BackendURL: "http://127.0.0.1:1"},
		Redis:          config.RedisConfig{Addr: "x", KeyPrefix: "bench", DialTimeoutMs: 50, CommandTimeoutMs: 50},
		CircuitBreaker: config.CircuitBreakerConfig{FailureThreshold: 5, SuccessThreshold: 1, OpenDurationSeconds: 10},
		Fallback:       config.FallbackConfig{MaxEntries: 100000},
		Limiter:        config.LimiterConfig{FailOpen: true, HashClientIDs: true},
		Observability:  config.ObservabilityConfig{LogLevel: "error", LogFormat: "text"},
		Routes:         []config.RouteConfig{route},
	}
}

func silentLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, &slog.HandlerOptions{Level: slog.LevelError}))
}

// The number that matters operationally: added latency per request through
// the whole middleware, with a no-op downstream so the measurement is the
// limiter's overhead and nothing else.
func BenchmarkMiddlewareEndToEnd(b *testing.B) {
	b.Logf("backend=%s", backendName())
	cfg := benchConfig(config.AlgoFixedWindow)
	mw := httpmw.New(cfg, benchRedis(b), httpmw.Options{Logger: silentLogger()})
	defer func() { _ = mw.Close() }()

	h := mw.Handler(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))

	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		req := httptest.NewRequest(http.MethodGet, "/bench", nil)
		req.Header.Set("X-API-Key", "bench-client")
		for pb.Next() {
			w := httptest.NewRecorder()
			h.ServeHTTP(w, req)
			if w.Code != http.StatusOK {
				b.Fatalf("unexpected status %d", w.Code)
			}
		}
	})
}

// The same path while Redis is down, i.e. the cost of degraded operation.
func BenchmarkMiddlewareDegraded(b *testing.B) {
	cfg := benchConfig(config.AlgoTokenBucket)
	// A client pointed at a closed port: every call fails, the breaker opens,
	// and the in-memory fallback carries the load.
	// MaxRetries -1 genuinely disables retries; 0 would mean "use the default
	// of 3" and make each failing check three dials slower.
	dead := redis.NewClient(&redis.Options{
		Addr: "127.0.0.1:1", DialTimeout: time.Millisecond, MaxRetries: -1,
	})
	defer func() { _ = dead.Close() }()

	mw := httpmw.New(cfg, dead, httpmw.Options{Logger: silentLogger()})
	defer func() { _ = mw.Close() }()

	h := mw.Handler(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))

	// Warm up past the failure threshold so the circuit is already open.
	for i := 0; i < 20; i++ {
		w := httptest.NewRecorder()
		r := httptest.NewRequest(http.MethodGet, "/bench", nil)
		r.Header.Set("X-API-Key", "warm")
		h.ServeHTTP(w, r)
	}

	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		req := httptest.NewRequest(http.MethodGet, "/bench", nil)
		req.Header.Set("X-API-Key", "bench-client")
		for pb.Next() {
			w := httptest.NewRecorder()
			h.ServeHTTP(w, req)
		}
	})
}

// --- key construction ---------------------------------------------------

func BenchmarkKeyBuilderHashed(b *testing.B) {
	k := limiter.NewKeyBuilder("ratelimit", true)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_ = k.Build("fixed_window", "/api/orders", "key:sk_live_abcdefghijklmnop")
	}
}

func BenchmarkKeyBuilderPlain(b *testing.B) {
	k := limiter.NewKeyBuilder("ratelimit", false)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_ = k.Build("fixed_window", "/api/orders", "key:sk_live_abcdefghijklmnop")
	}
}

// TestMain silences go-redis's package-level logger: the degraded benchmark
// deliberately points at a dead address, and its dial failures would
// otherwise bury the benchmark output in retry noise.
func TestMain(m *testing.M) {
	redis.SetLogger(discardLogger{})
	os.Exit(m.Run())
}

type discardLogger struct{}

func (discardLogger) Printf(context.Context, string, ...any) {}
