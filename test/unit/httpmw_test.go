package unit

import (
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"

	"rate-limiter/internal/config"
	"rate-limiter/internal/httpmw"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func quietLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, &slog.HandlerOptions{Level: slog.LevelError}))
}

func testConfig(routes ...config.RouteConfig) *config.Config {
	if len(routes) == 0 {
		routes = []config.RouteConfig{
			{PathPrefix: "/", Algorithm: config.AlgoFixedWindow, Limit: 5, WindowSeconds: 60},
		}
	}
	return &config.Config{
		Server:         config.ServerConfig{Addr: ":8080", BackendURL: "http://localhost:8081"},
		Redis:          config.RedisConfig{Addr: "localhost:6379", KeyPrefix: "test", DialTimeoutMs: 50, CommandTimeoutMs: 30},
		CircuitBreaker: config.CircuitBreakerConfig{FailureThreshold: 5, SuccessThreshold: 1, OpenDurationSeconds: 10},
		Fallback:       config.FallbackConfig{MaxEntries: 1000, SweepIntervalMs: 0},
		Limiter:        config.LimiterConfig{FailOpen: true, HashClientIDs: false},
		Observability:  config.ObservabilityConfig{LogLevel: "error", LogFormat: "text", MetricsEnabled: true},
		Routes:         routes,
	}
}

// newMW wires a middleware against an isolated miniredis and returns it with
// a handler that counts admitted requests.
func newMW(t *testing.T, cfg *config.Config) (*httpmw.Middleware, http.Handler, *int32) {
	t.Helper()
	_, client := newRedis(t)

	mw := httpmw.New(cfg, client, httpmw.Options{Logger: quietLogger()})
	t.Cleanup(func() { _ = mw.Close() })

	var admitted int32
	next := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		atomic.AddInt32(&admitted, 1)
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"ok":true}`))
	})
	return mw, mw.Handler(next), &admitted
}

func doReq(h http.Handler, path string, mutate func(*http.Request)) *httptest.ResponseRecorder {
	r := httptest.NewRequest(http.MethodGet, path, nil)
	r.RemoteAddr = "203.0.113.9:5000"
	if mutate != nil {
		mutate(r)
	}
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)
	return w
}

func TestMiddleware_AdmitsUpToLimitThenReturns429(t *testing.T) {
	t.Parallel()
	_, h, admitted := newMW(t, testConfig())

	for i := 0; i < 5; i++ {
		w := doReq(h, "/anything", nil)
		require.Equal(t, http.StatusOK, w.Code, "request %d", i+1)
	}

	w := doReq(h, "/anything", nil)
	assert.Equal(t, http.StatusTooManyRequests, w.Code)
	assert.Equal(t, int32(5), atomic.LoadInt32(admitted),
		"a denied request must never reach the upstream handler")
}

func TestMiddleware_SetsRateLimitHeadersOnSuccess(t *testing.T) {
	t.Parallel()
	_, h, _ := newMW(t, testConfig())

	w := doReq(h, "/x", nil)
	assert.Equal(t, "5", w.Header().Get("X-RateLimit-Limit"))
	assert.Equal(t, "4", w.Header().Get("X-RateLimit-Remaining"))
	assert.NotEmpty(t, w.Header().Get("X-RateLimit-Reset"))

	// The IETF draft names ship alongside the de-facto X- ones.
	assert.Equal(t, "5", w.Header().Get("RateLimit-Limit"))
	assert.Equal(t, "4", w.Header().Get("RateLimit-Remaining"))
}

func TestMiddleware_DeniedResponseIsActionable(t *testing.T) {
	t.Parallel()
	_, h, _ := newMW(t, testConfig())
	for i := 0; i < 5; i++ {
		doReq(h, "/x", nil)
	}

	w := doReq(h, "/x", nil)
	require.Equal(t, http.StatusTooManyRequests, w.Code)
	assert.Contains(t, w.Header().Get("Content-Type"), "application/json")

	retry, err := strconv.Atoi(w.Header().Get("Retry-After"))
	require.NoError(t, err, "Retry-After must be an integer number of seconds")
	assert.GreaterOrEqual(t, retry, 1, "a Retry-After of 0 invites an immediate retry storm")

	var body map[string]any
	require.NoError(t, json.Unmarshal(w.Body.Bytes(), &body))
	assert.Equal(t, "rate_limit_exceeded", body["error"])
	assert.Equal(t, float64(5), body["limit"])
	assert.Equal(t, float64(0), body["remaining"])
	assert.Equal(t, "fixed_window", body["algorithm"])
}

func TestMiddleware_SeparateClientsHaveSeparateBudgets(t *testing.T) {
	t.Parallel()
	_, h, _ := newMW(t, testConfig())

	for i := 0; i < 5; i++ {
		doReq(h, "/x", func(r *http.Request) { r.Header.Set("X-API-Key", "alice") })
	}
	w := doReq(h, "/x", func(r *http.Request) { r.Header.Set("X-API-Key", "alice") })
	require.Equal(t, http.StatusTooManyRequests, w.Code)

	w = doReq(h, "/x", func(r *http.Request) { r.Header.Set("X-API-Key", "bob") })
	assert.Equal(t, http.StatusOK, w.Code, "bob must not inherit alice's exhausted budget")
}

func TestMiddleware_LongestPrefixWins(t *testing.T) {
	t.Parallel()
	cfg := testConfig(
		config.RouteConfig{PathPrefix: "/", Algorithm: config.AlgoFixedWindow, Limit: 100, WindowSeconds: 60},
		config.RouteConfig{PathPrefix: "/api", Algorithm: config.AlgoFixedWindow, Limit: 50, WindowSeconds: 60},
		config.RouteConfig{PathPrefix: "/api/orders", Algorithm: config.AlgoTokenBucket, Capacity: 3, RefillPerSecond: 1},
	)
	mw, h, _ := newMW(t, cfg)

	assert.Equal(t, "/api/orders", mw.Match("/api/orders/123").PathPrefix)
	assert.Equal(t, "/api", mw.Match("/api/other").PathPrefix)
	assert.Equal(t, "/", mw.Match("/health").PathPrefix)

	// The most specific route's own limit must be the one enforced.
	for i := 0; i < 3; i++ {
		require.Equal(t, http.StatusOK, doReq(h, "/api/orders/1", nil).Code)
	}
	w := doReq(h, "/api/orders/1", nil)
	assert.Equal(t, http.StatusTooManyRequests, w.Code)
	assert.Equal(t, "3", w.Header().Get("X-RateLimit-Limit"))
}

func TestMiddleware_RoutesHaveIndependentBudgets(t *testing.T) {
	t.Parallel()
	cfg := testConfig(
		config.RouteConfig{PathPrefix: "/", Algorithm: config.AlgoFixedWindow, Limit: 100, WindowSeconds: 60},
		config.RouteConfig{PathPrefix: "/api/orders", Algorithm: config.AlgoFixedWindow, Limit: 2, WindowSeconds: 60},
	)
	_, h, _ := newMW(t, cfg)

	doReq(h, "/api/orders", nil)
	doReq(h, "/api/orders", nil)
	require.Equal(t, http.StatusTooManyRequests, doReq(h, "/api/orders", nil).Code)

	assert.Equal(t, http.StatusOK, doReq(h, "/other", nil).Code,
		"exhausting one route must not affect another")
}

// --- client identity and spoofing ---------------------------------------

func TestMiddleware_APIKeyTakesPrecedenceOverIP(t *testing.T) {
	t.Parallel()
	mw, _, _ := newMW(t, testConfig())

	r := httptest.NewRequest(http.MethodGet, "/", nil)
	r.RemoteAddr = "198.51.100.4:1234"
	r.Header.Set("X-API-Key", "secret-key")

	assert.Equal(t, "key:secret-key", mw.ClientID(r))
}

func TestMiddleware_UntrustedPeerIsIdentifiedByItsOwnIP(t *testing.T) {
	t.Parallel()
	mw, _, _ := newMW(t, testConfig())

	r := httptest.NewRequest(http.MethodGet, "/", nil)
	r.RemoteAddr = "198.51.100.4:1234"
	r.Header.Set("X-Forwarded-For", "1.2.3.4")

	assert.Equal(t, "ip:198.51.100.4", mw.ClientID(r),
		"X-Forwarded-For from an untrusted peer must be ignored entirely")
}

// The security property: a client behind a trusted proxy cannot mint a new
// identity per request by prepending addresses to X-Forwarded-For. Taking the
// leftmost entry — the common implementation — would hand out an unlimited
// budget to anyone who sets the header.
func TestMiddleware_SpoofedForwardedForCannotBypassTheLimit(t *testing.T) {
	t.Parallel()
	cfg := testConfig()
	cfg.Server.TrustedProxyCIDRs = "10.0.0.0/8"
	_, h, admitted := newMW(t, cfg)

	// The real client is 203.0.113.7, arriving via trusted proxy 10.0.0.1.
	// It prepends a different fake address on every request.
	for i := 0; i < 20; i++ {
		doReq(h, "/x", func(r *http.Request) {
			r.RemoteAddr = "10.0.0.1:9999"
			r.Header.Set("X-Forwarded-For", fmt.Sprintf("9.9.9.%d, 203.0.113.7", i))
		})
	}

	assert.Equal(t, int32(5), atomic.LoadInt32(admitted),
		"all 20 requests share one identity, so only the limit may pass")
}

func TestMiddleware_TrustedProxyChainResolvesTheRealClient(t *testing.T) {
	t.Parallel()
	cfg := testConfig()
	cfg.Server.TrustedProxyCIDRs = "10.0.0.0/8,192.168.0.0/16"
	mw, _, _ := newMW(t, cfg)

	r := httptest.NewRequest(http.MethodGet, "/", nil)
	r.RemoteAddr = "10.0.0.1:1234"
	// client -> edge proxy (192.168.1.1) -> internal proxy (10.0.0.1)
	r.Header.Set("X-Forwarded-For", "203.0.113.7, 192.168.1.1")

	assert.Equal(t, "ip:203.0.113.7", mw.ClientID(r),
		"walking right-to-left past trusted hops finds the real client")
}

func TestMiddleware_MultipleForwardedForHeadersAreFlattened(t *testing.T) {
	t.Parallel()
	cfg := testConfig()
	cfg.Server.TrustedProxyCIDRs = "10.0.0.0/8"
	mw, _, _ := newMW(t, cfg)

	r := httptest.NewRequest(http.MethodGet, "/", nil)
	r.RemoteAddr = "10.0.0.1:1234"
	r.Header.Add("X-Forwarded-For", "203.0.113.7")
	r.Header.Add("X-Forwarded-For", "10.0.0.5")

	assert.Equal(t, "ip:203.0.113.7", mw.ClientID(r))
}

func TestMiddleware_GarbageForwardedForFallsBackToPeer(t *testing.T) {
	t.Parallel()
	cfg := testConfig()
	cfg.Server.TrustedProxyCIDRs = "10.0.0.0/8"
	mw, _, _ := newMW(t, cfg)

	r := httptest.NewRequest(http.MethodGet, "/", nil)
	r.RemoteAddr = "10.0.0.1:1234"
	r.Header.Set("X-Forwarded-For", "not-an-ip")

	assert.Equal(t, "ip:10.0.0.1", mw.ClientID(r),
		"an unparseable chain must not become a free identity")
}

func TestParseTrustedCIDRs(t *testing.T) {
	t.Parallel()
	got := httpmw.ParseTrustedCIDRs(" 10.0.0.0/8 , 192.168.1.5 , garbage, , ::1 ")
	require.Len(t, got, 3, "valid CIDRs and bare IPs are kept, junk is dropped")
	assert.True(t, got[0].Contains(net.ParseIP("10.1.2.3")))
	assert.True(t, got[1].Contains(net.ParseIP("192.168.1.5")))
	assert.False(t, got[1].Contains(net.ParseIP("192.168.1.6")), "a bare IP is a single host")
}

func TestParseTrustedCIDRs_Empty(t *testing.T) {
	t.Parallel()
	assert.Empty(t, httpmw.ParseTrustedCIDRs(""))
}

// --- degradation --------------------------------------------------------

// With Redis gone the middleware must keep serving from the in-memory
// limiter, and must say so, rather than failing the request.
func TestMiddleware_ServesFromFallbackWhenRedisIsDown(t *testing.T) {
	t.Parallel()
	mr, client := newRedis(t)
	// A refill rate slow enough that the test cannot outrun it: the point
	// here is the fallback budget, not the clock, and a Redis outage makes
	// each failing check slow enough to refill a faster bucket mid-test.
	cfg := testConfig(config.RouteConfig{
		PathPrefix: "/", Algorithm: config.AlgoTokenBucket, Capacity: 5, RefillPerSecond: 0.001,
	})
	mw := httpmw.New(cfg, client, httpmw.Options{Logger: quietLogger()})
	t.Cleanup(func() { _ = mw.Close() })

	var admitted int32
	h := mw.Handler(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		atomic.AddInt32(&admitted, 1)
		w.WriteHeader(http.StatusOK)
	}))

	mr.Close() // Redis dies

	w := doReq(h, "/x", nil)
	assert.Equal(t, http.StatusOK, w.Code,
		"a bucket route must keep serving during an outage (regression: it used to deny 100%)")
	assert.Equal(t, "degraded-local", w.Header().Get("X-RateLimit-Mode"))

	// The fallback still enforces the limit rather than letting everything through.
	for i := 0; i < 10; i++ {
		doReq(h, "/x", nil)
	}
	assert.Equal(t, int32(5), atomic.LoadInt32(&admitted),
		"degraded does not mean unlimited")
	assert.True(t, mw.Degraded())
}

func TestMiddleware_ReportsCircuitStates(t *testing.T) {
	t.Parallel()
	mw, _, _ := newMW(t, testConfig())

	states := mw.CircuitStates()
	assert.Len(t, states, 4, "one breaker per algorithm")
	for algo, s := range states {
		assert.Equal(t, "closed", s, "%s starts closed", algo)
	}
	assert.False(t, mw.Degraded())
}

// --- concurrency --------------------------------------------------------

func TestMiddleware_ConcurrentRequestsRespectTheLimit(t *testing.T) {
	t.Parallel()
	cfg := testConfig(config.RouteConfig{
		PathPrefix: "/", Algorithm: config.AlgoFixedWindow, Limit: 100, WindowSeconds: 60,
	})
	_, h, admitted := newMW(t, cfg)

	var wg sync.WaitGroup
	var denied int32
	const total = 500
	wg.Add(total)
	start := make(chan struct{})
	for i := 0; i < total; i++ {
		go func() {
			defer wg.Done()
			<-start
			if doReq(h, "/x", nil).Code == http.StatusTooManyRequests {
				atomic.AddInt32(&denied, 1)
			}
		}()
	}
	close(start)
	wg.Wait()

	assert.Equal(t, int32(100), atomic.LoadInt32(admitted))
	assert.Equal(t, int32(400), atomic.LoadInt32(&denied))
}
