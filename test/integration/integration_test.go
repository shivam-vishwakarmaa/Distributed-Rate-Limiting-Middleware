//go:build integration

// Package integration exercises the full stack against a real Redis server.
//
//	REDIS_ADDR=localhost:6379 go test -tags=integration ./test/integration/...
//
// The suite starts the middleware in-process on an ephemeral port and points
// it at a real upstream, so there is no external process to orchestrate and
// no fixed port to collide with. Earlier versions of this suite assumed a
// server was already listening on :8080, which made it fail or hang in CI
// depending on start-up ordering.
package integration

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"rate-limiter/internal/config"
	"rate-limiter/internal/httpmw"
	"rate-limiter/internal/server"

	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func redisAddr() string {
	if a := os.Getenv("REDIS_ADDR"); a != "" {
		return a
	}
	return "localhost:6379"
}

func quietLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, &slog.HandlerOptions{Level: slog.LevelError}))
}

// realRedis connects to the Redis under test and fails loudly if it is
// missing: an integration test that silently skips proves nothing.
func realRedis(t *testing.T) *redis.Client {
	t.Helper()
	c := redis.NewClient(&redis.Options{Addr: redisAddr(), PoolSize: 128})
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	require.NoError(t, c.Ping(ctx).Err(), "integration tests require a real Redis at %s", redisAddr())
	t.Cleanup(func() { _ = c.Close() })
	return c
}

// uniquePrefix isolates each test's keyspace so tests can run in parallel and
// repeated runs never inherit a previous run's counters.
func uniquePrefix(t *testing.T) string {
	return fmt.Sprintf("itest:%s:%d", t.Name(), time.Now().UnixNano())
}

type stack struct {
	url      string
	client   *http.Client
	redis    *redis.Client
	upstream int32 // requests that reached the backend
	mw       *httpmw.Middleware
}

func newStack(t *testing.T, routes ...config.RouteConfig) *stack {
	t.Helper()

	s := &stack{}
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		atomic.AddInt32(&s.upstream, 1)
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"status":"ok"}`))
	}))
	t.Cleanup(backend.Close)

	if len(routes) == 0 {
		routes = []config.RouteConfig{
			{PathPrefix: "/", Algorithm: config.AlgoFixedWindow, Limit: 100, WindowSeconds: 60},
		}
	}

	cfg := &config.Config{
		Server: config.ServerConfig{
			Addr: "127.0.0.1:0", BackendURL: backend.URL,
			ReadHeaderTimeoutMs: 5000, ShutdownGraceMs: 5000, UpstreamMaxIdleConns: 512,
		},
		Redis: config.RedisConfig{
			Addr: redisAddr(), DialTimeoutMs: 200, CommandTimeoutMs: 500,
			PoolSize: 128, KeyPrefix: uniquePrefix(t),
		},
		CircuitBreaker: config.CircuitBreakerConfig{FailureThreshold: 5, SuccessThreshold: 1, OpenDurationSeconds: 2},
		Fallback:       config.FallbackConfig{MaxEntries: 10000, SweepIntervalMs: 0},
		Limiter:        config.LimiterConfig{FailOpen: true, HashClientIDs: true},
		Observability:  config.ObservabilityConfig{LogLevel: "error", LogFormat: "text", MetricsEnabled: true},
		Routes:         routes,
	}
	require.NoError(t, cfg.Validate(), "the integration config must itself be valid")

	s.redis = realRedis(t)
	s.mw = httpmw.New(cfg, s.redis, httpmw.Options{Logger: quietLogger()})
	t.Cleanup(func() { _ = s.mw.Close() })

	srv, err := server.New(cfg, s.mw, s.redis, server.Options{Logger: quietLogger(), Version: "itest"})
	require.NoError(t, err)

	front := httptest.NewServer(srv.Handler())
	t.Cleanup(front.Close)

	s.url = front.URL
	s.client = &http.Client{Timeout: 10 * time.Second}
	return s
}

func (s *stack) get(t *testing.T, path, apiKey string) *http.Response {
	t.Helper()
	req, err := http.NewRequest(http.MethodGet, s.url+path, nil)
	require.NoError(t, err)
	if apiKey != "" {
		req.Header.Set("X-API-Key", apiKey)
	}
	resp, err := s.client.Do(req)
	require.NoError(t, err)
	_, _ = io.Copy(io.Discard, resp.Body)
	_ = resp.Body.Close()
	return resp
}

// --- core behaviour against real Redis -----------------------------------

func TestIntegration_EnforcesLimitExactly(t *testing.T) {
	s := newStack(t, config.RouteConfig{
		PathPrefix: "/", Algorithm: config.AlgoFixedWindow, Limit: 100, WindowSeconds: 60,
	})
	key := "user-exact"

	var allowed, denied int
	for i := 0; i < 150; i++ {
		switch s.get(t, "/api/thing", key).StatusCode {
		case http.StatusOK:
			allowed++
		case http.StatusTooManyRequests:
			denied++
		}
	}

	assert.Equal(t, 100, allowed, "exactly the configured limit must be admitted")
	assert.Equal(t, 50, denied)
	assert.Equal(t, int32(100), atomic.LoadInt32(&s.upstream),
		"the backend must see only the admitted requests")
}

// The property that makes this a *distributed* limiter: two independent
// middleware instances sharing one Redis must enforce one shared budget, not
// one budget each.
func TestIntegration_TwoInstancesShareOneBudget(t *testing.T) {
	prefix := uniquePrefix(t)
	rdb := realRedis(t)

	newInstance := func() (*httptest.Server, *int32) {
		var hits int32
		backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			atomic.AddInt32(&hits, 1)
		}))
		t.Cleanup(backend.Close)

		cfg := &config.Config{
			Server:         config.ServerConfig{Addr: "127.0.0.1:0", BackendURL: backend.URL, ReadHeaderTimeoutMs: 5000, ShutdownGraceMs: 1000},
			Redis:          config.RedisConfig{Addr: redisAddr(), DialTimeoutMs: 200, CommandTimeoutMs: 500, PoolSize: 64, KeyPrefix: prefix},
			CircuitBreaker: config.CircuitBreakerConfig{FailureThreshold: 5, SuccessThreshold: 1, OpenDurationSeconds: 2},
			Fallback:       config.FallbackConfig{MaxEntries: 1000},
			Limiter:        config.LimiterConfig{FailOpen: true, HashClientIDs: true},
			Observability:  config.ObservabilityConfig{LogLevel: "error", LogFormat: "text"},
			Routes: []config.RouteConfig{
				{PathPrefix: "/", Algorithm: config.AlgoSlidingWindowLog, Limit: 60, WindowSeconds: 60},
			},
		}
		mw := httpmw.New(cfg, rdb, httpmw.Options{Logger: quietLogger()})
		t.Cleanup(func() { _ = mw.Close() })
		srv, err := server.New(cfg, mw, rdb, server.Options{Logger: quietLogger()})
		require.NoError(t, err)
		front := httptest.NewServer(srv.Handler())
		t.Cleanup(front.Close)
		return front, &hits
	}

	a, hitsA := newInstance()
	b, hitsB := newInstance()

	client := &http.Client{Timeout: 10 * time.Second}
	send := func(base string) int {
		req, _ := http.NewRequest(http.MethodGet, base+"/api/shared", nil)
		req.Header.Set("X-API-Key", "shared-client")
		resp, err := client.Do(req)
		require.NoError(t, err)
		_, _ = io.Copy(io.Discard, resp.Body)
		_ = resp.Body.Close()
		return resp.StatusCode
	}

	// Alternate between the two instances, 100 requests against a limit of 60.
	allowed := 0
	for i := 0; i < 100; i++ {
		base := a.URL
		if i%2 == 1 {
			base = b.URL
		}
		if send(base) == http.StatusOK {
			allowed++
		}
	}

	assert.Equal(t, 60, allowed,
		"the shared limit is 60 in total, not 60 per instance")
	total := atomic.LoadInt32(hitsA) + atomic.LoadInt32(hitsB)
	assert.Equal(t, int32(60), total)
	assert.Positive(t, atomic.LoadInt32(hitsA), "both instances should have served part of the budget")
	assert.Positive(t, atomic.LoadInt32(hitsB))
}

// Concurrency against a real Redis: the Lua scripts must not over-admit even
// when hundreds of requests race on one key.
func TestIntegration_ConcurrentRequestsNeverExceedTheLimit(t *testing.T) {
	const limit = 200
	const attempts = 1000

	// A bounded pool rather than `attempts` simultaneous dials: opening a
	// thousand sockets at once overruns the listener's accept backlog and
	// exhausts ephemeral ports, which fails the test for reasons that have
	// nothing to do with the limiter. 64 in-flight requests still contend
	// hard on the single Redis key, which is what this test is about.
	const workers = 64

	s := newStack(t, config.RouteConfig{
		PathPrefix: "/", Algorithm: config.AlgoFixedWindow, Limit: limit, WindowSeconds: 60,
	})
	s.client.Transport = &http.Transport{
		MaxIdleConns:        workers,
		MaxIdleConnsPerHost: workers,
		MaxConnsPerHost:     workers,
		IdleConnTimeout:     30 * time.Second,
	}

	var allowed, denied int32
	var wg sync.WaitGroup
	jobs := make(chan struct{}, attempts)
	for i := 0; i < attempts; i++ {
		jobs <- struct{}{}
	}
	close(jobs)

	wg.Add(workers)
	for w := 0; w < workers; w++ {
		go func() {
			defer wg.Done()
			for range jobs {
				switch s.get(t, "/api/race", "race-client").StatusCode {
				case http.StatusOK:
					atomic.AddInt32(&allowed, 1)
				case http.StatusTooManyRequests:
					atomic.AddInt32(&denied, 1)
				}
			}
		}()
	}
	wg.Wait()

	assert.Equal(t, int32(limit), atomic.LoadInt32(&allowed),
		"atomic Lua execution must admit exactly the limit under concurrency")
	assert.Equal(t, int32(attempts-limit), atomic.LoadInt32(&denied))
}

func TestIntegration_AllFourAlgorithmsEnforceTheirLimit(t *testing.T) {
	cases := []struct {
		name  string
		route config.RouteConfig
		want  int
	}{
		{"fixed_window", config.RouteConfig{PathPrefix: "/fw", Algorithm: config.AlgoFixedWindow, Limit: 25, WindowSeconds: 60}, 25},
		{"sliding_window_log", config.RouteConfig{PathPrefix: "/swl", Algorithm: config.AlgoSlidingWindowLog, Limit: 25, WindowSeconds: 60}, 25},
		{"token_bucket", config.RouteConfig{PathPrefix: "/tb", Algorithm: config.AlgoTokenBucket, Capacity: 25, RefillPerSecond: 0.01}, 25},
		{"leaky_bucket", config.RouteConfig{PathPrefix: "/lb", Algorithm: config.AlgoLeakyBucket, Capacity: 25, RefillPerSecond: 0.01}, 25},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			s := newStack(t, tc.route,
				config.RouteConfig{PathPrefix: "/", Algorithm: config.AlgoFixedWindow, Limit: 10000, WindowSeconds: 60})

			allowed := 0
			for i := 0; i < tc.want+15; i++ {
				if s.get(t, tc.route.PathPrefix+"/x", "algo-client").StatusCode == http.StatusOK {
					allowed++
				}
			}
			assert.Equal(t, tc.want, allowed)
		})
	}
}

func TestIntegration_TokenBucketRefillsAgainstRealClock(t *testing.T) {
	// The refill rate has to be slow relative to an HTTP round trip, or the
	// drain loop below refills the bucket faster than it can empty it and the
	// test becomes a race against its own latency.
	const refillPerSecond = 2 // one token every 500ms
	s := newStack(t,
		config.RouteConfig{PathPrefix: "/tb", Algorithm: config.AlgoTokenBucket, Capacity: 5, RefillPerSecond: refillPerSecond},
		config.RouteConfig{PathPrefix: "/", Algorithm: config.AlgoFixedWindow, Limit: 10000, WindowSeconds: 60})

	// Drain the bucket, then keep asking until it is genuinely empty.
	for i := 0; i < 5; i++ {
		require.Equal(t, http.StatusOK, s.get(t, "/tb/x", "refill-client").StatusCode)
	}
	require.Eventually(t, func() bool {
		return s.get(t, "/tb/x", "refill-client").StatusCode == http.StatusTooManyRequests
	}, 2*time.Second, 10*time.Millisecond, "the bucket should empty once its capacity is spent")

	// 2 tokens/sec over 1.2s accrues ~2.4 tokens.
	time.Sleep(1200 * time.Millisecond)

	allowed := 0
	for i := 0; i < 4; i++ {
		if s.get(t, "/tb/x", "refill-client").StatusCode == http.StatusOK {
			allowed++
		}
	}
	assert.GreaterOrEqual(t, allowed, 2, "tokens must accrue against the real clock")
	assert.LessOrEqual(t, allowed, 3, "and must not accrue faster than the configured rate")
}

func TestIntegration_HeadersAreAccurate(t *testing.T) {
	s := newStack(t, config.RouteConfig{
		PathPrefix: "/", Algorithm: config.AlgoFixedWindow, Limit: 5, WindowSeconds: 60,
	})

	resp := s.get(t, "/api/h", "hdr-client")
	require.Equal(t, http.StatusOK, resp.StatusCode)
	assert.Equal(t, "5", resp.Header.Get("X-RateLimit-Limit"))
	assert.Equal(t, "4", resp.Header.Get("X-RateLimit-Remaining"))

	reset, err := strconv.Atoi(resp.Header.Get("X-RateLimit-Reset"))
	require.NoError(t, err)
	assert.Greater(t, reset, 0)
	assert.LessOrEqual(t, reset, 60, "reset must reflect the real TTL, never exceed the window")

	for i := 0; i < 4; i++ {
		s.get(t, "/api/h", "hdr-client")
	}
	denied := s.get(t, "/api/h", "hdr-client")
	require.Equal(t, http.StatusTooManyRequests, denied.StatusCode)

	retry, err := strconv.Atoi(denied.Header.Get("Retry-After"))
	require.NoError(t, err)
	assert.Greater(t, retry, 0)
	assert.LessOrEqual(t, retry, 60)
	assert.Equal(t, "0", denied.Header.Get("X-RateLimit-Remaining"))
}

func TestIntegration_KeysCarryTTLSoRedisCannotGrowForever(t *testing.T) {
	prefix := uniquePrefix(t)
	rdb := realRedis(t)

	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {}))
	t.Cleanup(backend.Close)

	cfg := &config.Config{
		Server:         config.ServerConfig{Addr: "127.0.0.1:0", BackendURL: backend.URL, ReadHeaderTimeoutMs: 5000, ShutdownGraceMs: 1000},
		Redis:          config.RedisConfig{Addr: redisAddr(), DialTimeoutMs: 200, CommandTimeoutMs: 500, PoolSize: 32, KeyPrefix: prefix},
		CircuitBreaker: config.CircuitBreakerConfig{FailureThreshold: 5, SuccessThreshold: 1, OpenDurationSeconds: 2},
		Fallback:       config.FallbackConfig{MaxEntries: 1000},
		Limiter:        config.LimiterConfig{FailOpen: true, HashClientIDs: true},
		Observability:  config.ObservabilityConfig{LogLevel: "error", LogFormat: "text"},
		Routes: []config.RouteConfig{
			{PathPrefix: "/fw", Algorithm: config.AlgoFixedWindow, Limit: 10, WindowSeconds: 60},
			{PathPrefix: "/swl", Algorithm: config.AlgoSlidingWindowLog, Limit: 10, WindowSeconds: 60},
			{PathPrefix: "/tb", Algorithm: config.AlgoTokenBucket, Capacity: 10, RefillPerSecond: 1},
			{PathPrefix: "/lb", Algorithm: config.AlgoLeakyBucket, Capacity: 10, RefillPerSecond: 1},
			{PathPrefix: "/", Algorithm: config.AlgoFixedWindow, Limit: 100, WindowSeconds: 60},
		},
	}
	mw := httpmw.New(cfg, rdb, httpmw.Options{Logger: quietLogger()})
	t.Cleanup(func() { _ = mw.Close() })
	srv, err := server.New(cfg, mw, rdb, server.Options{Logger: quietLogger()})
	require.NoError(t, err)
	front := httptest.NewServer(srv.Handler())
	t.Cleanup(front.Close)

	client := &http.Client{Timeout: 5 * time.Second}
	for _, p := range []string{"/fw/a", "/swl/a", "/tb/a", "/lb/a"} {
		req, _ := http.NewRequest(http.MethodGet, front.URL+p, nil)
		req.Header.Set("X-API-Key", "ttl-client")
		resp, err := client.Do(req)
		require.NoError(t, err)
		_ = resp.Body.Close()
	}

	ctx := context.Background()
	keys, err := rdb.Keys(ctx, prefix+":*").Result()
	require.NoError(t, err)
	require.NotEmpty(t, keys, "the run should have created keys")
	t.Cleanup(func() { rdb.Del(context.Background(), keys...) })

	for _, k := range keys {
		ttl, err := rdb.TTL(ctx, k).Result()
		require.NoError(t, err)
		assert.Positive(t, ttl, "key %s has no TTL and would leak forever", k)
	}
}

// Raw API keys must never appear in the Redis keyspace.
func TestIntegration_ApiKeysAreNotStoredInPlaintext(t *testing.T) {
	prefix := uniquePrefix(t)
	rdb := realRedis(t)
	secret := "sk_live_super_secret_do_not_log"

	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {}))
	t.Cleanup(backend.Close)

	cfg := &config.Config{
		Server:         config.ServerConfig{Addr: "127.0.0.1:0", BackendURL: backend.URL, ReadHeaderTimeoutMs: 5000, ShutdownGraceMs: 1000},
		Redis:          config.RedisConfig{Addr: redisAddr(), DialTimeoutMs: 200, CommandTimeoutMs: 500, PoolSize: 32, KeyPrefix: prefix},
		CircuitBreaker: config.CircuitBreakerConfig{FailureThreshold: 5, SuccessThreshold: 1, OpenDurationSeconds: 2},
		Fallback:       config.FallbackConfig{MaxEntries: 1000},
		Limiter:        config.LimiterConfig{FailOpen: true, HashClientIDs: true},
		Observability:  config.ObservabilityConfig{LogLevel: "error", LogFormat: "text"},
		Routes:         []config.RouteConfig{{PathPrefix: "/", Algorithm: config.AlgoFixedWindow, Limit: 10, WindowSeconds: 60}},
	}
	mw := httpmw.New(cfg, rdb, httpmw.Options{Logger: quietLogger()})
	t.Cleanup(func() { _ = mw.Close() })
	srv, err := server.New(cfg, mw, rdb, server.Options{Logger: quietLogger()})
	require.NoError(t, err)
	front := httptest.NewServer(srv.Handler())
	t.Cleanup(front.Close)

	req, _ := http.NewRequest(http.MethodGet, front.URL+"/api/secret", nil)
	req.Header.Set("X-API-Key", secret)
	resp, err := (&http.Client{Timeout: 5 * time.Second}).Do(req)
	require.NoError(t, err)
	_ = resp.Body.Close()

	keys, err := rdb.Keys(context.Background(), prefix+":*").Result()
	require.NoError(t, err)
	require.NotEmpty(t, keys)
	t.Cleanup(func() { rdb.Del(context.Background(), keys...) })

	for _, k := range keys {
		assert.NotContains(t, k, secret, "the raw API key leaked into the Redis keyspace")
	}
}

// --- degradation against a real outage -----------------------------------

// The headline resiliency property, proven against a real Redis connection
// being severed: traffic keeps flowing, and it flows through the fallback.
func TestIntegration_SurvivesRedisOutage(t *testing.T) {
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {}))
	t.Cleanup(backend.Close)

	// A dedicated client so the test can sever exactly this connection pool
	// without disturbing other parallel tests.
	rdb := redis.NewClient(&redis.Options{
		Addr: redisAddr(), DialTimeout: 100 * time.Millisecond,
		ReadTimeout: 100 * time.Millisecond, WriteTimeout: 100 * time.Millisecond,
	})
	require.NoError(t, rdb.Ping(context.Background()).Err())

	cfg := &config.Config{
		Server:         config.ServerConfig{Addr: "127.0.0.1:0", BackendURL: backend.URL, ReadHeaderTimeoutMs: 5000, ShutdownGraceMs: 1000},
		Redis:          config.RedisConfig{Addr: redisAddr(), DialTimeoutMs: 100, CommandTimeoutMs: 100, KeyPrefix: uniquePrefix(t)},
		CircuitBreaker: config.CircuitBreakerConfig{FailureThreshold: 3, SuccessThreshold: 1, OpenDurationSeconds: 1},
		Fallback:       config.FallbackConfig{MaxEntries: 1000},
		Limiter:        config.LimiterConfig{FailOpen: true, HashClientIDs: true},
		Observability:  config.ObservabilityConfig{LogLevel: "error", LogFormat: "text"},
		// A bucket route: this is the combination that used to deny 100% of
		// traffic during an outage, because the fallback only understood
		// limit/window and these routes carry capacity/refill.
		Routes: []config.RouteConfig{
			{PathPrefix: "/", Algorithm: config.AlgoTokenBucket, Capacity: 1000, RefillPerSecond: 1000},
		},
	}
	mw := httpmw.New(cfg, rdb, httpmw.Options{Logger: quietLogger()})
	t.Cleanup(func() { _ = mw.Close() })
	srv, err := server.New(cfg, mw, rdb, server.Options{Logger: quietLogger()})
	require.NoError(t, err)
	front := httptest.NewServer(srv.Handler())
	t.Cleanup(front.Close)

	client := &http.Client{Timeout: 5 * time.Second}
	call := func() int {
		req, _ := http.NewRequest(http.MethodGet, front.URL+"/api/outage", nil)
		req.Header.Set("X-API-Key", "outage-client")
		resp, err := client.Do(req)
		if err != nil {
			return 0
		}
		_, _ = io.Copy(io.Discard, resp.Body)
		_ = resp.Body.Close()
		return resp.StatusCode
	}

	require.Equal(t, http.StatusOK, call(), "healthy baseline")

	// Sever Redis by closing the client the limiters hold.
	require.NoError(t, rdb.Close())

	served, failed := 0, 0
	for i := 0; i < 100; i++ {
		switch call() {
		case http.StatusOK:
			served++
		default:
			failed++
		}
	}

	assert.Equal(t, 100, served,
		"every request must still be served from the in-memory fallback during an outage")
	assert.Zero(t, failed)
	assert.True(t, mw.Degraded(), "the breaker should report the degraded state")

	// And the degradation is visible to operators.
	resp, err := client.Get(front.URL + "/readyz")
	require.NoError(t, err)
	defer resp.Body.Close()
	assert.Equal(t, http.StatusServiceUnavailable, resp.StatusCode,
		"readiness must fail so a rollout does not send traffic here")
}

// --- operational endpoints ------------------------------------------------

func TestIntegration_HealthAndMetricsAgainstRealRedis(t *testing.T) {
	s := newStack(t)

	resp := s.get(t, "/healthz", "")
	require.Equal(t, http.StatusOK, resp.StatusCode)

	resp = s.get(t, "/readyz", "")
	assert.Equal(t, http.StatusOK, resp.StatusCode, "a healthy stack must be ready")

	req, _ := http.NewRequest(http.MethodGet, s.url+"/metrics", nil)
	mResp, err := s.client.Do(req)
	require.NoError(t, err)
	defer mResp.Body.Close()
	body, _ := io.ReadAll(mResp.Body)
	assert.Contains(t, string(body), "ratelimiter_decisions_total")
}

func TestIntegration_HealthReportsCircuitDetail(t *testing.T) {
	s := newStack(t)

	resp, err := s.client.Get(s.url + "/healthz")
	require.NoError(t, err)
	defer resp.Body.Close()

	var body struct {
		Status   string            `json:"status"`
		Redis    string            `json:"redis"`
		Circuits map[string]string `json:"circuits"`
	}
	require.NoError(t, json.NewDecoder(resp.Body).Decode(&body))
	assert.Equal(t, "ok", body.Status)
	assert.Equal(t, "up", body.Redis)
	assert.Len(t, body.Circuits, 4)
}
