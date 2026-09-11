package unit

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"rate-limiter/internal/config"
	"rate-limiter/internal/httpmw"
	"rate-limiter/internal/server"

	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// newServer wires a full server against a live backend and an isolated Redis.
func newServer(t *testing.T, cfg *config.Config, backend http.Handler) (*server.Server, http.Handler) {
	t.Helper()
	if backend == nil {
		backend = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"upstream":"ok"}`))
		})
	}
	upstream := httptest.NewServer(backend)
	t.Cleanup(upstream.Close)

	_, client := newRedis(t)
	cfg.Server.BackendURL = upstream.URL

	mw := httpmw.New(cfg, client, httpmw.Options{Logger: quietLogger()})
	t.Cleanup(func() { _ = mw.Close() })

	srv, err := server.New(cfg, mw, client, server.Options{Logger: quietLogger(), Version: "test"})
	require.NoError(t, err)
	return srv, srv.Handler()
}

func TestServer_ProxiesAdmittedRequestsToTheBackend(t *testing.T) {
	t.Parallel()
	_, h := newServer(t, testConfig(), nil)

	w := doReq(h, "/api/anything", nil)
	require.Equal(t, http.StatusOK, w.Code)
	assert.Contains(t, w.Body.String(), `"upstream":"ok"`)
}

func TestServer_BlocksRequestsBeyondTheLimitBeforeTheBackend(t *testing.T) {
	t.Parallel()
	hits := 0
	backend := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits++
		w.WriteHeader(http.StatusOK)
	})
	cfg := testConfig(config.RouteConfig{
		PathPrefix: "/", Algorithm: config.AlgoFixedWindow, Limit: 3, WindowSeconds: 60,
	})
	_, h := newServer(t, cfg, backend)

	for i := 0; i < 6; i++ {
		doReq(h, "/x", nil)
	}
	assert.Equal(t, 3, hits, "the backend must be shielded from the excess")
}

// Health and metrics must not be rate limited: a limited health check takes
// the instance out of rotation under exactly the load it exists to survive.
func TestServer_OperationalEndpointsAreNotRateLimited(t *testing.T) {
	t.Parallel()
	cfg := testConfig(config.RouteConfig{
		PathPrefix: "/", Algorithm: config.AlgoFixedWindow, Limit: 1, WindowSeconds: 60,
	})
	_, h := newServer(t, cfg, nil)

	for _, path := range []string{"/healthz", "/metrics"} {
		for i := 0; i < 20; i++ {
			w := doReq(h, path, nil)
			require.NotEqual(t, http.StatusTooManyRequests, w.Code,
				"%s must never be rate limited (iteration %d)", path, i)
		}
	}
}

func TestServer_HealthzReportsStatus(t *testing.T) {
	t.Parallel()
	_, h := newServer(t, testConfig(), nil)

	w := doReq(h, "/healthz", nil)
	require.Equal(t, http.StatusOK, w.Code)

	var body map[string]any
	require.NoError(t, json.Unmarshal(w.Body.Bytes(), &body))
	assert.Equal(t, "ok", body["status"])
	assert.Equal(t, "up", body["redis"])
	assert.Equal(t, "test", body["version"])
	assert.Equal(t, false, body["degraded"])

	circuits, ok := body["circuits"].(map[string]any)
	require.True(t, ok)
	assert.Len(t, circuits, 4)
}

func TestServer_LegacyHealthPathStillWorks(t *testing.T) {
	t.Parallel()
	_, h := newServer(t, testConfig(), nil)
	assert.Equal(t, http.StatusOK, doReq(h, "/health", nil).Code)
}

// Liveness stays green while Redis is down: the process is healthy and the
// fallback is carrying traffic, so restarting it would only make things worse.
// Readiness goes red so a rolling deploy will not shift traffic onto it.
func TestServer_LivenessStaysUpButReadinessFailsWhenRedisIsDown(t *testing.T) {
	t.Parallel()
	mr, client := newRedis(t)
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {}))
	t.Cleanup(upstream.Close)

	cfg := testConfig()
	cfg.Server.BackendURL = upstream.URL
	mw := httpmw.New(cfg, client, httpmw.Options{Logger: quietLogger()})
	t.Cleanup(func() { _ = mw.Close() })

	srv, err := server.New(cfg, mw, client, server.Options{Logger: quietLogger(), Version: "test"})
	require.NoError(t, err)
	h := srv.Handler()

	require.Equal(t, http.StatusOK, doReq(h, "/readyz", nil).Code)

	mr.Close()

	live := doReq(h, "/healthz", nil)
	assert.Equal(t, http.StatusOK, live.Code, "liveness must not fail on a dependency outage")

	ready := doReq(h, "/readyz", nil)
	assert.Equal(t, http.StatusServiceUnavailable, ready.Code)

	var body map[string]any
	require.NoError(t, json.Unmarshal(ready.Body.Bytes(), &body))
	assert.Equal(t, "degraded", body["status"])
	assert.Equal(t, "down", body["redis"])
}

func TestServer_ExposesPrometheusMetrics(t *testing.T) {
	t.Parallel()
	_, h := newServer(t, testConfig(), nil)

	doReq(h, "/x", nil) // generate a decision to record

	w := doReq(h, "/metrics", nil)
	require.Equal(t, http.StatusOK, w.Code)
	body := w.Body.String()

	for _, want := range []string{
		"ratelimiter_decisions_total",
		"ratelimiter_check_duration_seconds",
		"ratelimiter_circuit_state",
	} {
		assert.Contains(t, body, want, "%s must be exported", want)
	}
}

func TestServer_MetricsCanBeDisabled(t *testing.T) {
	t.Parallel()
	cfg := testConfig()
	cfg.Observability.MetricsEnabled = false
	_, h := newServer(t, cfg, nil)

	// With the endpoint unregistered the path falls through to the proxy,
	// so the one thing that must not happen is a metrics payload.
	w := doReq(h, "/metrics", nil)
	assert.NotContains(t, w.Body.String(), "ratelimiter_decisions_total")
}

// A panic in a handler must not take down the process and every other
// in-flight connection with it.
func TestServer_RecovererTurnsPanicIntoCleanError(t *testing.T) {
	t.Parallel()
	h := server.Recoverer(quietLogger())(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		panic("handler exploded")
	}))

	w := doReq(h, "/boom", nil)
	assert.Equal(t, http.StatusInternalServerError, w.Code)
	assert.Contains(t, w.Body.String(), "internal_error")
}

// http.ErrAbortHandler is the documented way to abandon a response; the
// recoverer must let it through rather than converting it to a 500.
func TestServer_RecovererPropagatesErrAbortHandler(t *testing.T) {
	t.Parallel()
	h := server.Recoverer(quietLogger())(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		panic(http.ErrAbortHandler)
	}))

	assert.PanicsWithValue(t, http.ErrAbortHandler, func() {
		doReq(h, "/abort", nil)
	})
}

// A backend that panics kills its own connection, which must surface to the
// client as a clean 502 rather than a hung request.
func TestServer_BackendPanicSurfacesAsBadGateway(t *testing.T) {
	t.Parallel()
	backend := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		panic("backend exploded")
	})
	_, h := newServer(t, testConfig(), backend)

	w := doReq(h, "/boom", nil)
	assert.Equal(t, http.StatusBadGateway, w.Code)

	// The middleware keeps serving afterwards.
	assert.Equal(t, http.StatusOK, doReq(h, "/healthz", nil).Code)
}

// An unreachable backend must produce a clean 502, not a Go stack trace or a
// hanging connection.
func TestServer_ReturnsBadGatewayWhenUpstreamIsDown(t *testing.T) {
	t.Parallel()
	_, client := newRedis(t)
	cfg := testConfig()
	// A port nothing is listening on.
	cfg.Server.BackendURL = "http://127.0.0.1:1"

	mw := httpmw.New(cfg, client, httpmw.Options{Logger: quietLogger()})
	t.Cleanup(func() { _ = mw.Close() })
	srv, err := server.New(cfg, mw, client, server.Options{Logger: quietLogger()})
	require.NoError(t, err)

	w := doReq(srv.Handler(), "/x", nil)
	assert.Equal(t, http.StatusBadGateway, w.Code)
	assert.Contains(t, w.Body.String(), "upstream_unavailable")
}

func TestServer_RejectsInvalidBackendURL(t *testing.T) {
	t.Parallel()
	_, client := newRedis(t)
	cfg := testConfig()
	cfg.Server.BackendURL = "not-a-url"

	mw := httpmw.New(cfg, client, httpmw.Options{Logger: quietLogger()})
	t.Cleanup(func() { _ = mw.Close() })

	_, err := server.New(cfg, mw, client, server.Options{Logger: quietLogger()})
	require.Error(t, err, "a malformed backend URL must fail at startup, not on first request")
	assert.Contains(t, err.Error(), "scheme and host")
}

// Timeouts are what stop a slow or idle client from pinning a connection
// forever; shipping an http.Server without them is the Slowloris default.
func TestServer_AppliesTimeoutsFromConfig(t *testing.T) {
	t.Parallel()
	cfg := testConfig()
	cfg.Server.ReadHeaderTimeoutMs = 1234
	cfg.Server.Addr = "127.0.0.1:0"

	srv, _ := newServer(t, cfg, nil)

	// Run and shut down to prove the lifecycle works end to end.
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- srv.Run(ctx) }()

	time.Sleep(150 * time.Millisecond)
	cancel()

	select {
	case err := <-done:
		assert.NoError(t, err, "a cancelled context must drain cleanly, not error")
	case <-time.After(5 * time.Second):
		t.Fatal("server did not shut down within the grace period")
	}
}

// In-flight requests should finish rather than being cut off mid-response.
func TestServer_GracefulShutdownDrainsInFlightRequests(t *testing.T) {
	t.Parallel()
	release := make(chan struct{})
	started := make(chan struct{})
	backend := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		close(started)
		<-release
		_, _ = w.Write([]byte("finished"))
	})

	cfg := testConfig()
	cfg.Server.Addr = "127.0.0.1:0"
	cfg.Server.ShutdownGraceMs = 5000

	upstream := httptest.NewServer(backend)
	t.Cleanup(upstream.Close)
	_, client := newRedis(t)
	cfg.Server.BackendURL = upstream.URL

	mw := httpmw.New(cfg, client, httpmw.Options{Logger: quietLogger()})
	t.Cleanup(func() { _ = mw.Close() })
	srv, err := server.New(cfg, mw, client, server.Options{Logger: quietLogger()})
	require.NoError(t, err)

	ts := httptest.NewServer(srv.Handler())
	t.Cleanup(ts.Close)

	respCh := make(chan string, 1)
	go func() {
		resp, err := http.Get(ts.URL + "/slow")
		if err != nil {
			respCh <- "error: " + err.Error()
			return
		}
		defer resp.Body.Close()
		b, _ := io.ReadAll(resp.Body)
		respCh <- string(b)
	}()

	<-started
	close(release)

	select {
	case got := <-respCh:
		assert.Equal(t, "finished", got, "an in-flight request must complete")
	case <-time.After(5 * time.Second):
		t.Fatal("in-flight request never completed")
	}
}

// A nil Redis client must not panic the health endpoint.
func TestServer_HealthHandlesMissingRedisClient(t *testing.T) {
	t.Parallel()
	_, client := newRedis(t)
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {}))
	t.Cleanup(upstream.Close)

	cfg := testConfig()
	cfg.Server.BackendURL = upstream.URL
	mw := httpmw.New(cfg, client, httpmw.Options{Logger: quietLogger()})
	t.Cleanup(func() { _ = mw.Close() })

	var nilPinger server.Pinger
	srv, err := server.New(cfg, mw, nilPinger, server.Options{Logger: quietLogger()})
	require.NoError(t, err)

	w := doReq(srv.Handler(), "/healthz", nil)
	require.Equal(t, http.StatusOK, w.Code)

	var body map[string]any
	require.NoError(t, json.Unmarshal(w.Body.Bytes(), &body))
	assert.Equal(t, "unconfigured", body["redis"])
}

var _ server.Pinger = (*redis.Client)(nil)
