// Command server runs the distributed rate limiting middleware: a reverse
// proxy that enforces per-route, per-client limits against shared Redis state
// before forwarding to an upstream backend.
package main

import (
	"context"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"runtime/debug"
	"syscall"
	"time"

	"rate-limiter/internal/config"
	"rate-limiter/internal/httpmw"
	"rate-limiter/internal/observability"
	"rate-limiter/internal/server"

	"github.com/redis/go-redis/v9"
)

// version is overridden at build time with -ldflags "-X main.version=...".
var version = ""

func main() {
	if err := run(); err != nil {
		// The logger may not exist yet if configuration failed, so report to
		// stderr directly and exit non-zero.
		fmt.Fprintf(os.Stderr, "fatal: %v\n", err)
		os.Exit(1)
	}
}

func run() error {
	var (
		configDir   = flag.String("config-dir", ".", "directory containing config.yaml")
		checkConfig = flag.Bool("check-config", false, "validate the configuration and exit")
		showVersion = flag.Bool("version", false, "print version and exit")
	)
	flag.Parse()

	if *showVersion {
		fmt.Println(buildVersion())
		return nil
	}

	cfg, err := config.Load(*configDir)
	if err != nil {
		return err
	}
	if *checkConfig {
		fmt.Printf("configuration valid: %d route(s)\n", len(cfg.Routes))
		return nil
	}

	logger := observability.NewLogger(cfg.Observability.LogLevel, cfg.Observability.LogFormat)
	slog.SetDefault(logger)

	// go-redis reads MaxRetries==0 as "use the default of 3", so a config of
	// 0 would silently trip three dial attempts per check and triple the
	// latency a caller waits before the breaker ever sees a failure. -1 is
	// the value that actually means "do not retry"; let the breaker decide.
	maxRetries := cfg.Redis.MaxRetries
	if maxRetries <= 0 {
		maxRetries = -1
	}

	rdb := redis.NewClient(&redis.Options{
		Addr:         cfg.Redis.Addr,
		Password:     cfg.Redis.Password,
		DB:           cfg.Redis.DB,
		DialTimeout:  time.Duration(cfg.Redis.DialTimeoutMs) * time.Millisecond,
		ReadTimeout:  time.Duration(cfg.Redis.CommandTimeoutMs) * time.Millisecond,
		WriteTimeout: time.Duration(cfg.Redis.CommandTimeoutMs) * time.Millisecond,
		PoolSize:     cfg.Redis.PoolSize,
		MinIdleConns: cfg.Redis.MinIdleConns,
		MaxRetries:   maxRetries,
	})
	defer func() { _ = rdb.Close() }()

	// A failed ping is not fatal: the circuit breaker opens and the in-memory
	// fallback carries traffic until Redis returns. Refusing to boot here
	// would turn a degraded dependency into a total outage.
	pingCtx, cancelPing := context.WithTimeout(context.Background(), 2*time.Second)
	if err := rdb.Ping(pingCtx).Err(); err != nil {
		logger.Warn("redis unreachable at startup, serving in degraded mode",
			slog.String("addr", cfg.Redis.Addr), slog.Any("error", err))
	} else {
		logger.Info("redis connected", slog.String("addr", cfg.Redis.Addr))
	}
	cancelPing()

	mw := httpmw.New(cfg, rdb, httpmw.Options{Logger: logger})
	defer func() { _ = mw.Close() }()

	srv, err := server.New(cfg, mw, rdb, server.Options{
		Logger:  logger,
		Version: buildVersion(),
	})
	if err != nil {
		return err
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	return srv.Run(ctx)
}

// buildVersion prefers the -ldflags value, falling back to the VCS revision
// the Go toolchain stamps into the binary.
func buildVersion() string {
	if version != "" {
		return version
	}
	info, ok := debug.ReadBuildInfo()
	if !ok {
		return "dev"
	}
	for _, s := range info.Settings {
		if s.Key == "vcs.revision" {
			if len(s.Value) > 12 {
				return s.Value[:12]
			}
			return s.Value
		}
	}
	return "dev"
}
