package unit

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"rate-limiter/internal/breaker"
	"rate-limiter/internal/config"
	"rate-limiter/internal/httpmw"
	"rate-limiter/internal/limiter"
	"rate-limiter/internal/observability"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// --- observability -------------------------------------------------------

func TestLogger_EmitsStructuredJSON(t *testing.T) {
	t.Parallel()
	var buf bytes.Buffer
	log := observability.NewLoggerTo(&buf, "info", "json")
	log.Info("hello", "route", "/api/orders")

	var entry map[string]any
	require.NoError(t, json.Unmarshal(buf.Bytes(), &entry),
		"log output must be machine-parseable JSON")
	assert.Equal(t, "hello", entry["msg"])
	assert.Equal(t, "/api/orders", entry["route"])
	assert.Equal(t, "INFO", entry["level"])
}

func TestLogger_TextFormat(t *testing.T) {
	t.Parallel()
	var buf bytes.Buffer
	observability.NewLoggerTo(&buf, "info", "text").Info("hello", "k", "v")
	assert.Contains(t, buf.String(), "msg=hello")
	assert.Contains(t, buf.String(), "k=v")
}

func TestLogger_RespectsLevel(t *testing.T) {
	t.Parallel()
	var buf bytes.Buffer
	log := observability.NewLoggerTo(&buf, "warn", "json")

	log.Debug("debug msg")
	log.Info("info msg")
	assert.Empty(t, buf.String(), "entries below the configured level are dropped")

	log.Warn("warn msg")
	assert.Contains(t, buf.String(), "warn msg")
}

func TestLogger_UnknownLevelAndFormatFallBack(t *testing.T) {
	t.Parallel()
	var buf bytes.Buffer
	// A logger must exist before configuration problems can be reported, so
	// unknown values fall back rather than failing.
	log := observability.NewLoggerTo(&buf, "nonsense", "nonsense")
	log.Info("still logs")
	assert.Contains(t, buf.String(), "still logs")
	assert.True(t, strings.HasPrefix(strings.TrimSpace(buf.String()), "{"),
		"an unknown format falls back to JSON")
}

func TestLogger_DefaultSinkConstructor(t *testing.T) {
	t.Parallel()
	assert.NotNil(t, observability.NewLogger("info", "json"))
}

// --- compatibility constructors -----------------------------------------

// These wrappers keep older call sites compiling; they must still build a
// working object rather than a half-initialised one.
func TestCompat_NewCircuitBreaker(t *testing.T) {
	t.Parallel()
	cb := breaker.NewCircuitBreaker("compat", newScriptedLimiter(), &allowAllLimiter{}, 3, 5)
	require.NotNil(t, cb)
	assert.Equal(t, breaker.StateClosed, cb.State())

	res, err := cb.Allow(context.Background(), limiter.CheckRequest{})
	require.NoError(t, err)
	assert.True(t, res.Allowed)
}

func TestCompat_NewMiddlewareAndBreakers(t *testing.T) {
	t.Parallel()
	_, client := newRedis(t)
	mw := httpmw.NewMiddleware(testConfig(), client)
	t.Cleanup(func() { _ = mw.Close() })

	assert.Len(t, mw.Breakers(), 4, "one breaker per algorithm")
	for algo, cb := range mw.Breakers() {
		assert.Equal(t, string(algo), cb.Name())
	}
}

func TestCompat_LoadConfigReadsWorkingDirectory(t *testing.T) {
	// Not parallel: it changes the process working directory.
	wd, err := os.Getwd()
	require.NoError(t, err)
	t.Cleanup(func() { _ = os.Chdir(wd) })

	require.NoError(t, os.Chdir(filepath.Join("..", "..")))
	cfg, err := config.LoadConfig()
	require.NoError(t, err)
	assert.NotEmpty(t, cfg.Routes)
}

// --- breaker state rendering --------------------------------------------

func TestBreakerState_NumericMapping(t *testing.T) {
	t.Parallel()
	assert.Equal(t, 0.0, breaker.StateClosed.Numeric())
	assert.Equal(t, 1.0, breaker.StateHalfOpen.Numeric())
	assert.Equal(t, 2.0, breaker.StateOpen.Numeric())
	assert.Equal(t, 0.0, breaker.State("garbage").Numeric(), "an unknown state reads as closed")
}

func TestBreaker_ConstructorClampsInvalidThresholds(t *testing.T) {
	t.Parallel()
	// Zero and negative values would otherwise mean "trip immediately" or
	// "never leave open".
	cb := breaker.New("clamped", newScriptedLimiter(), &allowAllLimiter{}, 0, 0)
	assert.Equal(t, breaker.StateClosed, cb.State())

	res, err := cb.Allow(context.Background(), limiter.CheckRequest{})
	require.NoError(t, err)
	assert.True(t, res.Allowed)
}

// --- config edge cases ---------------------------------------------------

func TestConfig_EffectiveWindowHandlesZeroRefill(t *testing.T) {
	t.Parallel()
	// Validation rejects this, but EffectiveWindow must not divide by zero if
	// it is ever reached through another path.
	r := config.RouteConfig{Algorithm: config.AlgoTokenBucket, Capacity: 10, RefillPerSecond: 0}
	assert.Equal(t, time.Second, r.EffectiveWindow())
}

func TestConfig_BlankPathPrefixBecomesCatchAll(t *testing.T) {
	dir := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(dir, "config.yaml"), []byte(`
routes:
  - path_prefix: ""
    algorithm: "fixed_window"
    limit: 10
    window_seconds: 60
`), 0o600))

	cfg, err := config.Load(dir)
	require.NoError(t, err)
	assert.Equal(t, "/", cfg.Routes[0].PathPrefix)
}

func TestConfig_RejectsMalformedYAML(t *testing.T) {
	dir := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(dir, "config.yaml"),
		[]byte("routes: [ unclosed\n  bad: : :"), 0o600))

	_, err := config.Load(dir)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "read config")
}

// --- middleware internals ------------------------------------------------

// The route prefix is published on the request context so downstream
// handlers and logs can attribute a request to its limit.
func TestMiddleware_PublishesRouteOnContext(t *testing.T) {
	t.Parallel()
	cfg := testConfig(
		config.RouteConfig{PathPrefix: "/", Algorithm: config.AlgoFixedWindow, Limit: 100, WindowSeconds: 60},
		config.RouteConfig{PathPrefix: "/api/orders", Algorithm: config.AlgoFixedWindow, Limit: 100, WindowSeconds: 60},
	)
	_, client := newRedis(t)
	mw := httpmw.New(cfg, client, httpmw.Options{Logger: quietLogger()})
	t.Cleanup(func() { _ = mw.Close() })

	var seen string
	h := mw.Handler(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		seen = httpmw.RouteFromContext(r.Context())
	}))

	doReq(h, "/api/orders/42", nil)
	assert.Equal(t, "/api/orders", seen)
}

func TestMiddleware_RouteFromContextIsEmptyWhenAbsent(t *testing.T) {
	t.Parallel()
	assert.Empty(t, httpmw.RouteFromContext(context.Background()))
}

// Streaming responses must keep working through the middleware's response
// wrapper, which means Flush has to reach the real writer.
func TestMiddleware_ResponseWriterSupportsFlush(t *testing.T) {
	t.Parallel()
	_, client := newRedis(t)
	mw := httpmw.New(testConfig(), client, httpmw.Options{Logger: quietLogger()})
	t.Cleanup(func() { _ = mw.Close() })

	h := mw.Handler(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte("chunk-1"))
		require.NoError(t, http.NewResponseController(w).Flush(),
			"the wrapper must not hide the underlying Flusher")
		_, _ = w.Write([]byte("chunk-2"))
	}))

	w := doReq(h, "/stream", nil)
	assert.Equal(t, http.StatusOK, w.Code)
	assert.Equal(t, "chunk-1chunk-2", w.Body.String())
}

// A handler that writes a body without calling WriteHeader still has to be
// recorded as a 200 rather than a zero status.
func TestMiddleware_ImplicitOKIsRecorded(t *testing.T) {
	t.Parallel()
	_, client := newRedis(t)
	mw := httpmw.New(testConfig(), client, httpmw.Options{Logger: quietLogger()})
	t.Cleanup(func() { _ = mw.Close() })

	h := mw.Handler(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte("implicit"))
	}))

	w := doReq(h, "/implicit", nil)
	assert.Equal(t, http.StatusOK, w.Code)
}

// With fail_open false, a request that cannot be evaluated is rejected
// rather than admitted.
func TestMiddleware_FailClosedRejectsUnroutableRequests(t *testing.T) {
	t.Parallel()
	cfg := testConfig(config.RouteConfig{
		PathPrefix: "/only-this", Algorithm: config.AlgoFixedWindow, Limit: 5, WindowSeconds: 60,
	})
	cfg.Limiter.FailOpen = false

	_, client := newRedis(t)
	mw := httpmw.New(cfg, client, httpmw.Options{Logger: quietLogger()})
	t.Cleanup(func() { _ = mw.Close() })

	var reached bool
	h := mw.Handler(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { reached = true }))

	w := doReq(h, "/somewhere-else", nil)
	assert.Equal(t, http.StatusTooManyRequests, w.Code)
	assert.False(t, reached, "fail-closed must not admit an unmatched request")
}

// With fail_open true (the default) the same request is admitted.
func TestMiddleware_FailOpenAdmitsUnroutableRequests(t *testing.T) {
	t.Parallel()
	cfg := testConfig(config.RouteConfig{
		PathPrefix: "/only-this", Algorithm: config.AlgoFixedWindow, Limit: 5, WindowSeconds: 60,
	})
	cfg.Limiter.FailOpen = true

	_, client := newRedis(t)
	mw := httpmw.New(cfg, client, httpmw.Options{Logger: quietLogger()})
	t.Cleanup(func() { _ = mw.Close() })

	var reached bool
	h := mw.Handler(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { reached = true }))

	assert.Nil(t, mw.Match("/somewhere-else"))
	doReq(h, "/somewhere-else", nil)
	assert.True(t, reached)
}

// An unknown algorithm cannot reach the middleware through a validated
// config, but the guard must still hold if one is injected directly.
func TestMiddleware_UnknownAlgorithmHonoursFailClosed(t *testing.T) {
	t.Parallel()
	cfg := testConfig(config.RouteConfig{
		PathPrefix: "/", Algorithm: config.Algorithm("invented"), Limit: 5, WindowSeconds: 60,
	})
	cfg.Limiter.FailOpen = false

	_, client := newRedis(t)
	mw := httpmw.New(cfg, client, httpmw.Options{Logger: quietLogger()})
	t.Cleanup(func() { _ = mw.Close() })

	h := mw.Handler(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {}))
	assert.Equal(t, http.StatusTooManyRequests, doReq(h, "/x", nil).Code)
}

// A sub-second retry interval must still round up to at least one second:
// Retry-After is expressed in whole seconds and a 0 invites instant retries.
func TestMiddleware_SubSecondRetryRoundsUpToOne(t *testing.T) {
	t.Parallel()
	cfg := testConfig(config.RouteConfig{
		PathPrefix: "/", Algorithm: config.AlgoTokenBucket, Capacity: 1, RefillPerSecond: 100,
	})
	_, client := newRedis(t)
	mw := httpmw.New(cfg, client, httpmw.Options{Logger: quietLogger()})
	t.Cleanup(func() { _ = mw.Close() })

	h := mw.Handler(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {}))
	doReq(h, "/x", nil)

	w := doReq(h, "/x", nil)
	require.Equal(t, http.StatusTooManyRequests, w.Code)
	assert.Equal(t, "1", w.Header().Get("Retry-After"))
}

func TestMiddleware_IPv6PeerIsIdentifiedCorrectly(t *testing.T) {
	t.Parallel()
	mw, _, _ := newMW(t, testConfig())

	r := httptest.NewRequest(http.MethodGet, "/", nil)
	r.RemoteAddr = "[2001:db8::1]:4321"
	assert.Equal(t, "ip:2001:db8::1", mw.ClientID(r))
}

func TestMiddleware_RemoteAddrWithoutPortIsTolerated(t *testing.T) {
	t.Parallel()
	mw, _, _ := newMW(t, testConfig())

	r := httptest.NewRequest(http.MethodGet, "/", nil)
	r.RemoteAddr = "198.51.100.7" // no port, as some test harnesses produce
	assert.Equal(t, "ip:198.51.100.7", mw.ClientID(r))
}

func TestMiddleware_BlankAPIKeyFallsBackToIP(t *testing.T) {
	t.Parallel()
	mw, _, _ := newMW(t, testConfig())

	r := httptest.NewRequest(http.MethodGet, "/", nil)
	r.RemoteAddr = "198.51.100.7:1000"
	r.Header.Set("X-API-Key", "   ")
	assert.Equal(t, "ip:198.51.100.7", mw.ClientID(r),
		"a whitespace-only key must not become a shared identity for every caller that sends one")
}

func TestMiddleware_FallbackEntriesReported(t *testing.T) {
	t.Parallel()
	mw, _, _ := newMW(t, testConfig())
	assert.Zero(t, mw.FallbackEntries(), "nothing is tracked locally while Redis is healthy")
}
