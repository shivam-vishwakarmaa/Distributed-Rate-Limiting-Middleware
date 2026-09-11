// Package server assembles the middleware, the reverse proxy and the
// operational endpoints into one http.Handler, and runs it with graceful
// shutdown.
package server

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httputil"
	"net/url"
	"runtime/debug"
	"time"

	"rate-limiter/internal/config"
	"rate-limiter/internal/httpmw"
	"rate-limiter/internal/metrics"

	"github.com/go-chi/chi/v5"
	"github.com/redis/go-redis/v9"
)

// Pinger is the subset of the Redis client the health endpoints need.
type Pinger interface {
	Ping(ctx context.Context) *redis.StatusCmd
}

// Server owns the HTTP listener and its dependencies.
type Server struct {
	cfg    *config.Config
	mw     *httpmw.Middleware
	redis  Pinger
	logger *slog.Logger
	http   *http.Server
	// BuildInfo is reported by /healthz.
	version string
}

// Options configures a Server.
type Options struct {
	Logger  *slog.Logger
	Version string
}

// New builds a Server. The caller retains ownership of rdb and mw.
func New(cfg *config.Config, mw *httpmw.Middleware, rdb Pinger, opts Options) (*Server, error) {
	logger := opts.Logger
	if logger == nil {
		logger = slog.Default()
	}
	version := opts.Version
	if version == "" {
		version = "dev"
	}

	s := &Server{cfg: cfg, mw: mw, redis: rdb, logger: logger, version: version}

	handler, err := s.buildHandler()
	if err != nil {
		return nil, err
	}

	s.http = &http.Server{
		Addr:    cfg.Server.Addr,
		Handler: handler,
		// Without these a single idle or slow client can pin a connection
		// indefinitely; ReadHeaderTimeout in particular is what closes the
		// Slowloris hole that http.ListenAndServe leaves open by default.
		ReadHeaderTimeout: msDur(cfg.Server.ReadHeaderTimeoutMs),
		ReadTimeout:       msDur(cfg.Server.ReadTimeoutMs),
		WriteTimeout:      msDur(cfg.Server.WriteTimeoutMs),
		IdleTimeout:       msDur(cfg.Server.IdleTimeoutMs),
		MaxHeaderBytes:    cfg.Server.MaxHeaderBytes,
		ErrorLog:          slog.NewLogLogger(logger.Handler(), slog.LevelWarn),
	}
	return s, nil
}

func msDur(ms int) time.Duration { return time.Duration(ms) * time.Millisecond }

// Handler exposes the fully wired handler, for tests.
func (s *Server) Handler() http.Handler { return s.http.Handler }

func (s *Server) buildHandler() (http.Handler, error) {
	backendURL, err := url.Parse(s.cfg.Server.BackendURL)
	if err != nil {
		return nil, fmt.Errorf("parse backend_url %q: %w", s.cfg.Server.BackendURL, err)
	}
	if backendURL.Scheme == "" || backendURL.Host == "" {
		return nil, fmt.Errorf("backend_url %q must include a scheme and host", s.cfg.Server.BackendURL)
	}

	proxy := httputil.NewSingleHostReverseProxy(backendURL)
	proxy.Transport = &http.Transport{
		Proxy:                 http.ProxyFromEnvironment,
		MaxIdleConns:          s.cfg.Server.UpstreamMaxIdleConns,
		MaxIdleConnsPerHost:   s.cfg.Server.UpstreamMaxIdleConns,
		IdleConnTimeout:       90 * time.Second,
		TLSHandshakeTimeout:   10 * time.Second,
		ExpectContinueTimeout: 1 * time.Second,
		ForceAttemptHTTP2:     true,
	}
	proxy.ErrorHandler = func(w http.ResponseWriter, r *http.Request, err error) {
		metrics.UpstreamErrors.Inc()
		// A cancelled client request is not an upstream failure; logging it at
		// error level would make dashboards noisy during normal load shedding.
		if errors.Is(err, context.Canceled) {
			return
		}
		s.logger.Error("upstream proxy error",
			slog.String("path", r.URL.Path),
			slog.Any("error", err),
		)
		w.Header().Set("Content-Type", "application/json; charset=utf-8")
		w.WriteHeader(http.StatusBadGateway)
		_ = json.NewEncoder(w).Encode(map[string]string{
			"error":   "upstream_unavailable",
			"message": "The upstream service did not respond.",
		})
	}

	r := chi.NewRouter()
	r.Use(Recoverer(s.logger))

	// Operational endpoints sit outside the limiter: a rate-limited health
	// check would take the service out of rotation under exactly the load it
	// is meant to survive.
	r.Get("/healthz", s.handleHealth)
	r.Get("/readyz", s.handleReady)
	r.Get("/health", s.handleHealth) // retained for compatibility
	if s.cfg.Observability.MetricsEnabled {
		r.Method(http.MethodGet, "/metrics", metrics.Handler())
	}

	r.Group(func(r chi.Router) {
		r.Use(s.mw.Handler)
		r.Handle("/*", proxy)
	})

	return r, nil
}

// Recoverer converts a panic in any downstream handler into a 500 rather
// than tearing down the whole process and every in-flight connection with it.
func Recoverer(logger *slog.Logger) func(http.Handler) http.Handler {
	if logger == nil {
		logger = slog.Default()
	}
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			defer func() {
				rec := recover()
				if rec == nil {
					return
				}
				// http.ErrAbortHandler is the documented way to abort a
				// response; it is not a bug and must propagate.
				if rec == http.ErrAbortHandler {
					panic(rec)
				}
				logger.Error("panic recovered",
					slog.Any("panic", rec),
					slog.String("path", r.URL.Path),
					slog.String("stack", string(debug.Stack())),
				)
				w.Header().Set("Content-Type", "application/json; charset=utf-8")
				w.WriteHeader(http.StatusInternalServerError)
				_ = json.NewEncoder(w).Encode(map[string]string{"error": "internal_error"})
			}()
			next.ServeHTTP(w, r)
		})
	}
}

type healthResponse struct {
	Status    string            `json:"status"`
	Version   string            `json:"version"`
	Redis     string            `json:"redis"`
	Degraded  bool              `json:"degraded"`
	Circuits  map[string]string `json:"circuits"`
	Fallback  int               `json:"fallback_entries"`
	CheckedAt string            `json:"checked_at"`
}

func (s *Server) health(ctx context.Context) healthResponse {
	redisStatus := "unconfigured"
	if s.redis != nil {
		pingCtx, cancel := context.WithTimeout(ctx, 1*time.Second)
		defer cancel()
		if err := s.redis.Ping(pingCtx).Err(); err != nil {
			redisStatus = "down"
		} else {
			redisStatus = "up"
		}
	}
	degraded := s.mw.Degraded() || redisStatus == "down"
	status := "ok"
	if degraded {
		status = "degraded"
	}
	return healthResponse{
		Status:    status,
		Version:   s.version,
		Redis:     redisStatus,
		Degraded:  degraded,
		Circuits:  s.mw.CircuitStates(),
		Fallback:  s.mw.FallbackEntries(),
		CheckedAt: time.Now().UTC().Format(time.RFC3339),
	}
}

// handleHealth is a liveness probe. It reports degradation in the body but
// still returns 200: the process is alive and serving, and an orchestrator
// must not restart it merely because Redis is down — that is precisely the
// case the fallback exists to handle.
func (s *Server) handleHealth(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, s.health(r.Context()))
}

// handleReady is a readiness probe. It fails while degraded so a rolling
// deploy will not shift traffic onto an instance that cannot reach shared
// state yet.
func (s *Server) handleReady(w http.ResponseWriter, r *http.Request) {
	h := s.health(r.Context())
	code := http.StatusOK
	if h.Degraded {
		code = http.StatusServiceUnavailable
	}
	writeJSON(w, code, h)
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}

// Run serves until ctx is cancelled, then drains in-flight requests within the
// configured grace period.
func (s *Server) Run(ctx context.Context) error {
	errCh := make(chan error, 1)
	go func() {
		s.logger.Info("listening",
			slog.String("addr", s.cfg.Server.Addr),
			slog.String("backend", s.cfg.Server.BackendURL),
			slog.String("redis", s.cfg.Redis.Addr),
			slog.Int("routes", len(s.cfg.Routes)),
		)
		if err := s.http.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			errCh <- err
			return
		}
		errCh <- nil
	}()

	select {
	case err := <-errCh:
		return err
	case <-ctx.Done():
	}

	s.logger.Info("shutdown signal received, draining",
		slog.Duration("grace", msDur(s.cfg.Server.ShutdownGraceMs)))

	shutdownCtx, cancel := context.WithTimeout(context.Background(), msDur(s.cfg.Server.ShutdownGraceMs))
	defer cancel()

	if err := s.http.Shutdown(shutdownCtx); err != nil {
		// Grace expired with requests still in flight: close hard so the
		// process can exit instead of hanging a deployment.
		s.logger.Error("graceful shutdown timed out, closing", slog.Any("error", err))
		_ = s.http.Close()
		return err
	}
	s.logger.Info("shutdown complete")
	return <-errCh
}
