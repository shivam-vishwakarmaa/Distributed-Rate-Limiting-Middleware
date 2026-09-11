// Package metrics defines the Prometheus instrumentation exposed on /metrics.
package metrics

import (
	"net/http"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

// Registry holds every collector this service exports. Using a private
// registry instead of the global default keeps test binaries from panicking on
// duplicate registration and keeps the scrape output limited to what we mean
// to publish.
var Registry = prometheus.NewRegistry()

var (
	// Decisions counts rate limit outcomes. `decision` is allowed|denied and
	// `source` is redis|fallback, so a dashboard can show both the rejection
	// ratio and how much of it was served while degraded.
	Decisions = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Name: "ratelimiter_decisions_total",
			Help: "Rate limit decisions by route, algorithm, decision and serving source.",
		},
		[]string{"route", "algorithm", "decision", "source"},
	)

	// CheckDuration measures the limiter check alone, excluding upstream time.
	// The default Prometheus buckets start at 5ms, which puts every healthy
	// check in the first bucket and makes p50/p95 unrecoverable; these buckets
	// straddle the sub-millisecond range where the check actually lives.
	CheckDuration = prometheus.NewHistogramVec(
		prometheus.HistogramOpts{
			Name: "ratelimiter_check_duration_seconds",
			Help: "Latency of a single rate limit check.",
			Buckets: []float64{
				0.000025, 0.00005, 0.0001, 0.00025, 0.0005,
				0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 1,
			},
		},
		[]string{"algorithm", "source"},
	)

	// CircuitState is 0=closed, 1=half-open, 2=open.
	CircuitState = prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Name: "ratelimiter_circuit_state",
			Help: "Circuit breaker state (0=closed, 1=half-open, 2=open).",
		},
		[]string{"algorithm"},
	)

	// CircuitTransitions counts state changes, which is what alerts fire on:
	// a gauge scraped every 15s can miss a short outage entirely.
	CircuitTransitions = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Name: "ratelimiter_circuit_transitions_total",
			Help: "Circuit breaker state transitions.",
		},
		[]string{"algorithm", "from", "to"},
	)

	// RedisErrors counts failed limiter calls against Redis.
	RedisErrors = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Name: "ratelimiter_redis_errors_total",
			Help: "Errors returned by the Redis-backed limiters.",
		},
		[]string{"algorithm"},
	)

	// FallbackEntries tracks in-memory limiter occupancy, so the bounded
	// eviction behaviour is visible during an outage.
	FallbackEntries = prometheus.NewGauge(
		prometheus.GaugeOpts{
			Name: "ratelimiter_fallback_entries",
			Help: "Number of client buckets held by the in-memory fallback limiter.",
		},
	)

	// UpstreamErrors counts reverse-proxy failures reaching the backend.
	UpstreamErrors = prometheus.NewCounter(
		prometheus.CounterOpts{
			Name: "ratelimiter_upstream_errors_total",
			Help: "Failures proxying an admitted request to the upstream backend.",
		},
	)

	// RequestDuration measures end-to-end handling, including the upstream.
	RequestDuration = prometheus.NewHistogramVec(
		prometheus.HistogramOpts{
			Name:    "ratelimiter_http_request_duration_seconds",
			Help:    "End-to-end HTTP request latency through the middleware.",
			Buckets: []float64{0.0005, 0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5},
		},
		[]string{"route", "status"},
	)
)

func init() {
	Registry.MustRegister(
		Decisions,
		CheckDuration,
		CircuitState,
		CircuitTransitions,
		RedisErrors,
		FallbackEntries,
		UpstreamErrors,
		RequestDuration,
		collectors.NewGoCollector(),
		collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}),
	)
}

// Handler serves the Prometheus scrape endpoint.
func Handler() http.Handler {
	return promhttp.HandlerFor(Registry, promhttp.HandlerOpts{
		Registry:          Registry,
		EnableOpenMetrics: true,
	})
}
