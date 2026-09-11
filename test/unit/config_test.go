package unit

import (
	"os"
	"path/filepath"
	"testing"
	"time"

	"rate-limiter/internal/config"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// writeConfig drops a config.yaml into a temp dir and returns the dir.
func writeConfig(t *testing.T, body string) string {
	t.Helper()
	dir := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(dir, "config.yaml"), []byte(body), 0o600))
	return dir
}

const validConfig = `
routes:
  - path_prefix: "/api/orders"
    algorithm: "sliding_window_log"
    limit: 100
    window_seconds: 60
  - path_prefix: "/"
    algorithm: "fixed_window"
    limit: 1000
    window_seconds: 60
`

func TestConfig_LoadsAndAppliesDefaults(t *testing.T) {
	dir := writeConfig(t, validConfig)

	cfg, err := config.Load(dir)
	require.NoError(t, err)

	assert.Equal(t, ":8080", cfg.Server.Addr)
	assert.Equal(t, "localhost:6379", cfg.Redis.Addr)
	assert.Equal(t, 5, cfg.CircuitBreaker.FailureThreshold)
	assert.Equal(t, "json", cfg.Observability.LogFormat)
	assert.True(t, cfg.Limiter.HashClientIDs)
	assert.Positive(t, cfg.Server.ReadHeaderTimeoutMs,
		"an unset read-header timeout is the Slowloris default we must not ship")
	assert.Len(t, cfg.Routes, 2)
}

// docker-compose passes REDIS_ADDR and BACKEND_URL; if those were ignored the
// container would silently talk to localhost and every check would fail.
func TestConfig_EnvironmentOverridesFile(t *testing.T) {
	dir := writeConfig(t, validConfig+"\nredis:\n  addr: \"from-file:6379\"\n")

	t.Setenv("REDIS_ADDR", "redis-prod:6379")
	t.Setenv("BACKEND_URL", "http://backend:9000")
	t.Setenv("LOG_LEVEL", "debug")

	cfg, err := config.Load(dir)
	require.NoError(t, err)

	assert.Equal(t, "redis-prod:6379", cfg.Redis.Addr)
	assert.Equal(t, "http://backend:9000", cfg.Server.BackendURL)
	assert.Equal(t, "debug", cfg.Observability.LogLevel)
}

func TestConfig_LoadsWithoutAFileFromEnvironmentAlone(t *testing.T) {
	// An empty dir: defaults plus env must still produce a usable config,
	// except that routes have no default and validation should say so.
	_, err := config.Load(t.TempDir())
	require.Error(t, err)
	assert.Contains(t, err.Error(), "at least one route")
}

func TestConfig_RejectsUnknownAlgorithm(t *testing.T) {
	dir := writeConfig(t, `
routes:
  - path_prefix: "/"
    algorithm: "sliding_widow_log"
    limit: 10
    window_seconds: 60
`)
	_, err := config.Load(dir)
	require.Error(t, err, "a typo in an algorithm name must fail at startup, not silently bypass the limiter")
	assert.Contains(t, err.Error(), "unknown algorithm")
}

// A windowed route with no limit would have produced a zero budget at
// runtime; a bucket route with no capacity likewise.
func TestConfig_RejectsIncompleteRoutes(t *testing.T) {
	cases := map[string]struct{ body, want string }{
		"windowed route without limit": {`
routes:
  - path_prefix: "/"
    algorithm: "fixed_window"
    window_seconds: 60
`, "requires limit > 0"},
		"windowed route without window": {`
routes:
  - path_prefix: "/"
    algorithm: "fixed_window"
    limit: 10
`, "requires window_seconds > 0"},
		"bucket route without capacity": {`
routes:
  - path_prefix: "/"
    algorithm: "token_bucket"
    refill_per_second: 5
`, "requires capacity > 0"},
		"bucket route without refill": {`
routes:
  - path_prefix: "/"
    algorithm: "token_bucket"
    capacity: 20
`, "requires refill_per_second > 0"},
	}

	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			_, err := config.Load(writeConfig(t, tc.body))
			require.Error(t, err)
			assert.Contains(t, err.Error(), tc.want)
		})
	}
}

// Without a catch-all, any unmatched path would slip past the limiter.
func TestConfig_RequiresCatchAllRoute(t *testing.T) {
	dir := writeConfig(t, `
routes:
  - path_prefix: "/api"
    algorithm: "fixed_window"
    limit: 10
    window_seconds: 60
`)
	_, err := config.Load(dir)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "catch-all")
}

func TestConfig_RejectsDuplicatePrefixes(t *testing.T) {
	dir := writeConfig(t, `
routes:
  - path_prefix: "/"
    algorithm: "fixed_window"
    limit: 10
    window_seconds: 60
  - path_prefix: "/"
    algorithm: "token_bucket"
    capacity: 5
    refill_per_second: 1
`)
	_, err := config.Load(dir)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "duplicate path_prefix")
}

func TestConfig_RejectsBadLogSettings(t *testing.T) {
	dir := writeConfig(t, validConfig+"\nobservability:\n  log_level: \"verbose\"\n  log_format: \"xml\"\n")
	_, err := config.Load(dir)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "log_level")
	assert.Contains(t, err.Error(), "log_format")
}

// Validation reports every problem at once, so a misconfigured deploy is
// fixed in one pass rather than one restart per typo.
func TestConfig_ReportsAllErrorsTogether(t *testing.T) {
	dir := writeConfig(t, `
circuit_breaker:
  failure_threshold: 0
routes:
  - path_prefix: "/"
    algorithm: "nope"
    limit: 0
`)
	_, err := config.Load(dir)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "failure_threshold")
	assert.Contains(t, err.Error(), "unknown algorithm")
}

func TestConfig_NormalisesRoutePrefixesAndAlgorithmCase(t *testing.T) {
	dir := writeConfig(t, `
routes:
  - path_prefix: "api/orders"
    algorithm: "  Sliding_Window_Log "
    limit: 10
    window_seconds: 60
  - path_prefix: "/"
    algorithm: "FIXED_WINDOW"
    limit: 10
    window_seconds: 60
`)
	cfg, err := config.Load(dir)
	require.NoError(t, err)
	assert.Equal(t, "/api/orders", cfg.Routes[0].PathPrefix, "a missing leading slash is repaired")
	assert.Equal(t, config.AlgoSlidingWindowLog, cfg.Routes[0].Algorithm)
	assert.Equal(t, config.AlgoFixedWindow, cfg.Routes[1].Algorithm)
}

func TestConfig_AlgorithmClassification(t *testing.T) {
	assert.True(t, config.AlgoFixedWindow.IsWindowed())
	assert.True(t, config.AlgoSlidingWindowLog.IsWindowed())
	assert.False(t, config.AlgoTokenBucket.IsWindowed())
	assert.False(t, config.AlgoLeakyBucket.IsWindowed())
}

func TestConfig_EffectiveLimitAndWindow(t *testing.T) {
	windowed := config.RouteConfig{Algorithm: config.AlgoFixedWindow, Limit: 100, WindowSeconds: 60}
	assert.Equal(t, 100, windowed.EffectiveLimit())
	assert.Equal(t, 60*time.Second, windowed.EffectiveWindow())

	bucket := config.RouteConfig{Algorithm: config.AlgoTokenBucket, Capacity: 20, RefillPerSecond: 5}
	assert.Equal(t, 20, bucket.EffectiveLimit())
	assert.Equal(t, 4*time.Second, bucket.EffectiveWindow(),
		"a 20-token bucket refilling at 5/s takes 4s to recover")
}

// The real shipped config must itself be valid, so a bad edit fails CI rather
// than production.
func TestConfig_RepositoryConfigIsValid(t *testing.T) {
	cfg, err := config.Load("../..")
	require.NoError(t, err, "the committed config.yaml must pass validation")
	assert.NotEmpty(t, cfg.Routes)
}
