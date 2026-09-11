// Package httpmw adapts the limiters to net/http.
package httpmw

import (
	"context"
	"encoding/json"
	"log/slog"
	"math"
	"net"
	"net/http"
	"sort"
	"strconv"
	"strings"
	"time"

	"rate-limiter/internal/breaker"
	"rate-limiter/internal/config"
	"rate-limiter/internal/fallback"
	"rate-limiter/internal/limiter"
	"rate-limiter/internal/metrics"

	"github.com/redis/go-redis/v9"
)

// Middleware enforces per-route, per-client rate limits.
type Middleware struct {
	cfg      *config.Config
	routes   []config.RouteConfig // sorted longest-prefix first
	breakers map[config.Algorithm]*breaker.CircuitBreaker
	local    *fallback.LocalLimiter
	trusted  []*net.IPNet
	logger   *slog.Logger
	failOpen bool
}

// Options configures a Middleware.
type Options struct {
	Logger *slog.Logger
	// Scripter is the Redis client the limiters run against. When nil, one is
	// built from the config.
	Scripter redis.Scripter
}

// New builds the middleware: one limiter per algorithm, each behind its own
// circuit breaker, all sharing a single in-memory fallback.
func New(cfg *config.Config, rdb redis.Scripter, opts Options) *Middleware {
	logger := opts.Logger
	if logger == nil {
		logger = slog.Default()
	}

	local := fallback.NewLocalLimiter(
		fallback.WithMaxEntries(cfg.Fallback.MaxEntries),
		fallback.WithSweepInterval(time.Duration(cfg.Fallback.SweepIntervalMs)*time.Millisecond),
	)

	keys := limiter.NewKeyBuilder(cfg.Redis.KeyPrefix, cfg.Limiter.HashClientIDs)

	primaries := map[config.Algorithm]limiter.Limiter{
		config.AlgoFixedWindow:      limiter.NewFixedWindowLimiter(rdb, keys),
		config.AlgoSlidingWindowLog: limiter.NewSlidingWindowLogLimiter(rdb, keys),
		config.AlgoTokenBucket:      limiter.NewTokenBucketLimiter(rdb, keys),
		config.AlgoLeakyBucket:      limiter.NewLeakyBucketLimiter(rdb, keys),
	}

	breakers := make(map[config.Algorithm]*breaker.CircuitBreaker, len(primaries))
	for algo, primary := range primaries {
		name := string(algo)
		metrics.CircuitState.WithLabelValues(name).Set(breaker.StateClosed.Numeric())
		breakers[algo] = breaker.New(
			name, primary, local,
			cfg.CircuitBreaker.FailureThreshold,
			cfg.CircuitBreaker.OpenDurationSeconds,
			breaker.WithSuccessThreshold(cfg.CircuitBreaker.SuccessThreshold),
			breaker.WithTransitionHook(func(n string, from, to breaker.State) {
				metrics.CircuitState.WithLabelValues(n).Set(to.Numeric())
				metrics.CircuitTransitions.WithLabelValues(n, string(from), string(to)).Inc()
				logger.Warn("circuit breaker transition",
					slog.String("algorithm", n),
					slog.String("from", string(from)),
					slog.String("to", string(to)),
				)
			}),
		)
	}

	// Sort once so matching is a linear scan that stops at the first (and
	// therefore longest) match, instead of scanning every route per request.
	routes := make([]config.RouteConfig, len(cfg.Routes))
	copy(routes, cfg.Routes)
	sort.SliceStable(routes, func(i, j int) bool {
		return len(routes[i].PathPrefix) > len(routes[j].PathPrefix)
	})

	return &Middleware{
		cfg:      cfg,
		routes:   routes,
		breakers: breakers,
		local:    local,
		trusted:  ParseTrustedCIDRs(cfg.Server.TrustedProxyCIDRs),
		logger:   logger,
		failOpen: cfg.Limiter.FailOpen,
	}
}

// NewMiddleware preserves the constructor used by earlier versions.
func NewMiddleware(cfg *config.Config, rdb *redis.Client) *Middleware {
	return New(cfg, rdb, Options{})
}

// Close releases the middleware's background resources.
func (m *Middleware) Close() error { return m.local.Close() }

// Breakers exposes the per-algorithm circuit breakers for health reporting.
func (m *Middleware) Breakers() map[config.Algorithm]*breaker.CircuitBreaker { return m.breakers }

// Degraded reports whether any circuit is not fully closed.
func (m *Middleware) Degraded() bool {
	for _, cb := range m.breakers {
		if cb.State() != breaker.StateClosed {
			return true
		}
	}
	return false
}

// CircuitStates snapshots every breaker, for the health endpoint.
func (m *Middleware) CircuitStates() map[string]string {
	out := make(map[string]string, len(m.breakers))
	for algo, cb := range m.breakers {
		out[string(algo)] = string(cb.State())
	}
	return out
}

// FallbackEntries reports how many buckets the in-memory limiter holds.
func (m *Middleware) FallbackEntries() int { return m.local.Len() }

// ParseTrustedCIDRs parses a comma-separated CIDR list. Bare IPs are accepted
// and treated as single-host networks.
func ParseTrustedCIDRs(s string) []*net.IPNet {
	var out []*net.IPNet
	for _, part := range strings.Split(s, ",") {
		part = strings.TrimSpace(part)
		if part == "" {
			continue
		}
		if _, network, err := net.ParseCIDR(part); err == nil {
			out = append(out, network)
			continue
		}
		if ip := net.ParseIP(part); ip != nil {
			bits := 32
			if ip.To4() == nil {
				bits = 128
			}
			out = append(out, &net.IPNet{IP: ip, Mask: net.CIDRMask(bits, bits)})
		}
	}
	return out
}

func (m *Middleware) isTrusted(ip net.IP) bool {
	if ip == nil {
		return false
	}
	for _, n := range m.trusted {
		if n.Contains(ip) {
			return true
		}
	}
	return false
}

// ClientID resolves the identity a request is limited against.
//
// X-Forwarded-For is client-controlled, so it is only consulted when the
// immediate peer is a trusted proxy, and then it is walked from the right,
// skipping trusted hops, to find the closest untrusted address. Taking the
// leftmost entry instead — the common mistake — lets any caller prepend a
// random address per request and bypass the limit entirely.
func (m *Middleware) ClientID(r *http.Request) string {
	if key := strings.TrimSpace(r.Header.Get("X-API-Key")); key != "" {
		return "key:" + key
	}

	host, _, err := net.SplitHostPort(r.RemoteAddr)
	if err != nil {
		host = r.RemoteAddr
	}
	peer := net.ParseIP(strings.TrimSpace(host))

	if !m.isTrusted(peer) {
		return "ip:" + host
	}

	// Flatten every X-Forwarded-For header into one ordered hop list.
	var hops []string
	for _, header := range r.Header.Values("X-Forwarded-For") {
		for _, h := range strings.Split(header, ",") {
			if h = strings.TrimSpace(h); h != "" {
				hops = append(hops, h)
			}
		}
	}
	for i := len(hops) - 1; i >= 0; i-- {
		ip := net.ParseIP(hops[i])
		if ip == nil {
			// Unparseable entry: the chain is not trustworthy past this point.
			break
		}
		if !m.isTrusted(ip) {
			return "ip:" + ip.String()
		}
	}
	return "ip:" + host
}

// Match returns the route governing a path: the longest matching prefix, or
// the catch-all. Config validation guarantees a "/" route exists, so this
// never returns nil for a well-formed config.
func (m *Middleware) Match(path string) *config.RouteConfig {
	for i := range m.routes {
		if strings.HasPrefix(path, m.routes[i].PathPrefix) {
			return &m.routes[i]
		}
	}
	return nil
}

type statusRecorder struct {
	http.ResponseWriter
	status int
}

func (w *statusRecorder) WriteHeader(code int) {
	if w.status == 0 {
		w.status = code
	}
	w.ResponseWriter.WriteHeader(code)
}

func (w *statusRecorder) Write(b []byte) (int, error) {
	if w.status == 0 {
		w.status = http.StatusOK
	}
	return w.ResponseWriter.Write(b)
}

// Unwrap lets http.ResponseController reach the underlying writer, keeping
// flushing and hijacking (websockets, SSE) working through the middleware.
func (w *statusRecorder) Unwrap() http.ResponseWriter { return w.ResponseWriter }

type ctxKey int

const ctxKeyRoute ctxKey = iota

// RouteFromContext returns the route prefix that governed a request.
func RouteFromContext(ctx context.Context) string {
	s, _ := ctx.Value(ctxKeyRoute).(string)
	return s
}

// Handler wraps next with rate limiting.
func (m *Middleware) Handler(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		route := m.Match(r.URL.Path)
		if route == nil {
			// No route at all means the config has no catch-all, which
			// Validate rejects at startup. Honour the configured posture
			// rather than silently admitting.
			if m.failOpen {
				next.ServeHTTP(w, r)
				return
			}
			m.writeDenied(w, nil, 0, 0)
			return
		}

		cb, ok := m.breakers[route.Algorithm]
		if !ok {
			// Also unreachable after validation, kept as a guard.
			m.logger.Error("no limiter for algorithm", slog.String("algorithm", string(route.Algorithm)))
			if m.failOpen {
				next.ServeHTTP(w, r)
				return
			}
			m.writeDenied(w, route, 0, 0)
			return
		}

		req := limiter.CheckRequest{
			RouteID:         route.PathPrefix,
			ClientID:        m.ClientID(r),
			Limit:           route.Limit,
			WindowSeconds:   route.WindowSeconds,
			Capacity:        route.Capacity,
			RefillPerSecond: route.RefillPerSecond,
		}

		start := time.Now()
		res, err := cb.Allow(r.Context(), req)
		elapsed := time.Since(start)

		source := string(limiter.SourceRedis)
		if res != nil {
			source = string(res.Source)
		}
		metrics.CheckDuration.WithLabelValues(string(route.Algorithm), source).Observe(elapsed.Seconds())

		if err != nil || res == nil {
			// Both Redis and the fallback failed: an unusual state that means
			// the process itself is unhealthy.
			metrics.RedisErrors.WithLabelValues(string(route.Algorithm)).Inc()
			m.logger.Error("rate limit check failed",
				slog.String("route", route.PathPrefix),
				slog.String("algorithm", string(route.Algorithm)),
				slog.Any("error", err),
			)
			if m.failOpen {
				metrics.Decisions.WithLabelValues(route.PathPrefix, string(route.Algorithm), "allowed", "error").Inc()
				next.ServeHTTP(w, r)
				return
			}
			m.writeDenied(w, route, route.EffectiveLimit(), route.EffectiveWindow())
			return
		}

		limit := res.Limit
		if limit <= 0 {
			limit = route.EffectiveLimit()
		}
		setRateLimitHeaders(w, limit, res.Remaining, res.ResetAfter)
		if res.Source == limiter.SourceFallback {
			// Tell clients (and our own dashboards) that the number they are
			// seeing is per-instance, not the global budget.
			w.Header().Set("X-RateLimit-Mode", "degraded-local")
		}

		decision := "allowed"
		if !res.Allowed {
			decision = "denied"
		}
		metrics.Decisions.WithLabelValues(route.PathPrefix, string(route.Algorithm), decision, source).Inc()

		if !res.Allowed {
			retry := res.RetryAfter
			if retry <= 0 {
				retry = route.EffectiveWindow()
			}
			m.writeDenied(w, route, limit, retry)
			return
		}

		ctx := context.WithValue(r.Context(), ctxKeyRoute, route.PathPrefix)
		rec := &statusRecorder{ResponseWriter: w}
		next.ServeHTTP(rec, r.WithContext(ctx))

		status := rec.status
		if status == 0 {
			status = http.StatusOK
		}
		metrics.RequestDuration.
			WithLabelValues(route.PathPrefix, strconv.Itoa(status)).
			Observe(time.Since(start).Seconds())
	})
}

// setRateLimitHeaders emits both the widely deployed X- prefixed headers and
// the IETF draft names, so existing clients and newer ones both work.
func setRateLimitHeaders(w http.ResponseWriter, limit, remaining int, reset time.Duration) {
	resetSecs := ceilSeconds(reset)
	h := w.Header()
	limitStr := strconv.Itoa(limit)
	remainingStr := strconv.Itoa(remaining)
	resetStr := strconv.Itoa(resetSecs)

	h.Set("X-RateLimit-Limit", limitStr)
	h.Set("X-RateLimit-Remaining", remainingStr)
	h.Set("X-RateLimit-Reset", resetStr)
	h.Set("RateLimit-Limit", limitStr)
	h.Set("RateLimit-Remaining", remainingStr)
	h.Set("RateLimit-Reset", resetStr)
}

// ceilSeconds rounds a duration up to whole seconds, never below 1 for a
// non-zero duration: a Retry-After of 0 invites an immediate retry storm.
func ceilSeconds(d time.Duration) int {
	if d <= 0 {
		return 0
	}
	return int(math.Ceil(d.Seconds()))
}

func (m *Middleware) writeDenied(w http.ResponseWriter, route *config.RouteConfig, limit int, retry time.Duration) {
	retrySecs := ceilSeconds(retry)
	if retrySecs < 1 {
		retrySecs = 1
	}
	prefix, algo := "", ""
	if route != nil {
		prefix, algo = route.PathPrefix, string(route.Algorithm)
	}

	h := w.Header()
	h.Set("Retry-After", strconv.Itoa(retrySecs))
	h.Set("Content-Type", "application/json; charset=utf-8")
	setRateLimitHeaders(w, limit, 0, retry)
	w.WriteHeader(http.StatusTooManyRequests)

	_ = json.NewEncoder(w).Encode(map[string]any{
		"error":         "rate_limit_exceeded",
		"message":       "Too many requests. Retry after the interval in the Retry-After header.",
		"limit":         limit,
		"remaining":     0,
		"reset_seconds": retrySecs,
		"route":         prefix,
		"algorithm":     algo,
	})

}
