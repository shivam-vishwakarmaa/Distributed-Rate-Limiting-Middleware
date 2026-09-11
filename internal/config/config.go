// Package config loads, validates and normalises the middleware configuration.
//
// Configuration is resolved from three sources, in increasing order of
// precedence: built-in defaults, the YAML config file, and environment
// variables. Every override is explicitly bound to an environment variable so
// that container deployments can change any setting without a new image.
package config

import (
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/spf13/viper"
)

// Algorithm identifies a rate limiting strategy.
type Algorithm string

const (
	AlgoFixedWindow      Algorithm = "fixed_window"
	AlgoSlidingWindowLog Algorithm = "sliding_window_log"
	AlgoTokenBucket      Algorithm = "token_bucket"
	AlgoLeakyBucket      Algorithm = "leaky_bucket"
)

// SupportedAlgorithms lists every algorithm the middleware can route to.
var SupportedAlgorithms = []Algorithm{
	AlgoFixedWindow, AlgoSlidingWindowLog, AlgoTokenBucket, AlgoLeakyBucket,
}

// IsWindowed reports whether the algorithm is parameterised by limit+window
// rather than by capacity+rate.
func (a Algorithm) IsWindowed() bool {
	return a == AlgoFixedWindow || a == AlgoSlidingWindowLog
}

func (a Algorithm) valid() bool {
	for _, s := range SupportedAlgorithms {
		if a == s {
			return true
		}
	}
	return false
}

// Config is the fully validated runtime configuration.
type Config struct {
	Server         ServerConfig         `mapstructure:"server"`
	Redis          RedisConfig          `mapstructure:"redis"`
	CircuitBreaker CircuitBreakerConfig `mapstructure:"circuit_breaker"`
	Fallback       FallbackConfig       `mapstructure:"fallback"`
	Limiter        LimiterConfig        `mapstructure:"limiter"`
	Observability  ObservabilityConfig  `mapstructure:"observability"`
	Routes         []RouteConfig        `mapstructure:"routes"`
}

// ServerConfig controls the HTTP listener and the upstream reverse proxy.
type ServerConfig struct {
	Addr                 string `mapstructure:"addr"`
	BackendURL           string `mapstructure:"backend_url"`
	ReadHeaderTimeoutMs  int    `mapstructure:"read_header_timeout_ms"`
	ReadTimeoutMs        int    `mapstructure:"read_timeout_ms"`
	WriteTimeoutMs       int    `mapstructure:"write_timeout_ms"`
	IdleTimeoutMs        int    `mapstructure:"idle_timeout_ms"`
	ShutdownGraceMs      int    `mapstructure:"shutdown_grace_ms"`
	MaxHeaderBytes       int    `mapstructure:"max_header_bytes"`
	UpstreamTimeoutMs    int    `mapstructure:"upstream_timeout_ms"`
	UpstreamMaxIdleConns int    `mapstructure:"upstream_max_idle_conns"`
	TrustedProxyCIDRs    string `mapstructure:"trusted_proxy_cidrs"`
}

// RedisConfig controls the shared state backend.
type RedisConfig struct {
	Addr             string `mapstructure:"addr"`
	Password         string `mapstructure:"password"`
	DB               int    `mapstructure:"db"`
	DialTimeoutMs    int    `mapstructure:"dial_timeout_ms"`
	CommandTimeoutMs int    `mapstructure:"command_timeout_ms"`
	PoolSize         int    `mapstructure:"pool_size"`
	MinIdleConns     int    `mapstructure:"min_idle_conns"`
	MaxRetries       int    `mapstructure:"max_retries"`
	KeyPrefix        string `mapstructure:"key_prefix"`
}

// CircuitBreakerConfig controls how aggressively the middleware sheds Redis.
type CircuitBreakerConfig struct {
	FailureThreshold    int `mapstructure:"failure_threshold"`
	SuccessThreshold    int `mapstructure:"success_threshold"`
	OpenDurationSeconds int `mapstructure:"open_duration_seconds"`
}

// FallbackConfig bounds the in-memory limiter used while Redis is unavailable.
type FallbackConfig struct {
	MaxEntries      int `mapstructure:"max_entries"`
	SweepIntervalMs int `mapstructure:"sweep_interval_ms"`
}

// LimiterConfig holds behaviour shared by every algorithm.
type LimiterConfig struct {
	// FailOpen decides what happens when both Redis and the fallback fail:
	// true admits the request (availability first), false rejects it with 429
	// (protection first).
	FailOpen bool `mapstructure:"fail_open"`
	// HashClientIDs stores a truncated SHA-256 of the client identity in Redis
	// instead of the raw value, bounding key size and keeping raw API keys out
	// of the keyspace.
	HashClientIDs bool `mapstructure:"hash_client_ids"`
}

// ObservabilityConfig controls logging and metrics exposure.
type ObservabilityConfig struct {
	LogLevel       string `mapstructure:"log_level"`
	LogFormat      string `mapstructure:"log_format"`
	MetricsEnabled bool   `mapstructure:"metrics_enabled"`
}

// RouteConfig binds a path prefix to an algorithm and its parameters.
type RouteConfig struct {
	PathPrefix      string    `mapstructure:"path_prefix"`
	Algorithm       Algorithm `mapstructure:"algorithm"`
	Limit           int       `mapstructure:"limit"`
	WindowSeconds   int       `mapstructure:"window_seconds"`
	Capacity        int       `mapstructure:"capacity"`
	RefillPerSecond float64   `mapstructure:"refill_per_second"`
}

// EffectiveLimit is the number a client should see in the RateLimit-Limit
// header: the window limit for windowed algorithms, the bucket capacity
// otherwise.
func (r RouteConfig) EffectiveLimit() int {
	if r.Algorithm.IsWindowed() {
		return r.Limit
	}
	return r.Capacity
}

// EffectiveWindow is how long a fully consumed budget takes to recover. It
// backs both Retry-After and the fallback limiter's refill rate.
func (r RouteConfig) EffectiveWindow() time.Duration {
	if r.Algorithm.IsWindowed() {
		return time.Duration(r.WindowSeconds) * time.Second
	}
	if r.RefillPerSecond <= 0 {
		return time.Second
	}
	return time.Duration(float64(r.Capacity) / r.RefillPerSecond * float64(time.Second))
}

func setDefaults(v *viper.Viper) {
	v.SetDefault("server.addr", ":8080")
	v.SetDefault("server.backend_url", "http://localhost:8081")
	v.SetDefault("server.read_header_timeout_ms", 5000)
	v.SetDefault("server.read_timeout_ms", 15000)
	v.SetDefault("server.write_timeout_ms", 15000)
	v.SetDefault("server.idle_timeout_ms", 60000)
	v.SetDefault("server.shutdown_grace_ms", 15000)
	v.SetDefault("server.max_header_bytes", 1<<20)
	v.SetDefault("server.upstream_timeout_ms", 30000)
	v.SetDefault("server.upstream_max_idle_conns", 512)
	v.SetDefault("server.trusted_proxy_cidrs", "")

	v.SetDefault("redis.addr", "localhost:6379")
	v.SetDefault("redis.password", "")
	v.SetDefault("redis.db", 0)
	v.SetDefault("redis.dial_timeout_ms", 50)
	v.SetDefault("redis.command_timeout_ms", 30)
	v.SetDefault("redis.pool_size", 0) // 0 => go-redis default of 10*GOMAXPROCS
	v.SetDefault("redis.min_idle_conns", 8)
	v.SetDefault("redis.max_retries", 0) // retries add latency; the breaker handles failure
	v.SetDefault("redis.key_prefix", "ratelimit")

	v.SetDefault("circuit_breaker.failure_threshold", 5)
	v.SetDefault("circuit_breaker.success_threshold", 2)
	v.SetDefault("circuit_breaker.open_duration_seconds", 10)

	v.SetDefault("fallback.max_entries", 100000)
	v.SetDefault("fallback.sweep_interval_ms", 30000)

	v.SetDefault("limiter.fail_open", true)
	v.SetDefault("limiter.hash_client_ids", true)

	v.SetDefault("observability.log_level", "info")
	v.SetDefault("observability.log_format", "json")
	v.SetDefault("observability.metrics_enabled", true)
}

// envAliases maps ergonomic environment variables onto config keys so that
// REDIS_ADDR and BACKEND_URL work alongside the generated names.
var envAliases = map[string]string{
	"redis.addr":                 "REDIS_ADDR",
	"redis.password":             "REDIS_PASSWORD",
	"server.addr":                "SERVER_ADDR",
	"server.backend_url":         "BACKEND_URL",
	"server.trusted_proxy_cidrs": "TRUSTED_PROXY_CIDRS",
	"observability.log_level":    "LOG_LEVEL",
	"observability.log_format":   "LOG_FORMAT",
	"limiter.fail_open":          "LIMITER_FAIL_OPEN",
}

// Load reads configuration from the given directories (defaulting to the
// working directory) and returns a validated Config. A missing config file is
// not an error: defaults plus environment variables still produce a usable
// configuration.
func Load(paths ...string) (*Config, error) {
	v := viper.New()
	v.SetConfigName("config")
	v.SetConfigType("yaml")
	if len(paths) == 0 {
		paths = []string{"."}
	}
	for _, p := range paths {
		v.AddConfigPath(p)
	}

	setDefaults(v)
	v.SetEnvKeyReplacer(strings.NewReplacer(".", "_"))
	v.AutomaticEnv()

	// AutomaticEnv alone does not reach every key that Unmarshal resolves
	// through the struct, so bind the aliases explicitly.
	for key, env := range envAliases {
		if err := v.BindEnv(key, env); err != nil {
			return nil, fmt.Errorf("bind env %s: %w", env, err)
		}
	}

	if err := v.ReadInConfig(); err != nil {
		var notFound viper.ConfigFileNotFoundError
		if !errors.As(err, &notFound) {
			return nil, fmt.Errorf("read config: %w", err)
		}
	}

	var cfg Config
	if err := v.Unmarshal(&cfg); err != nil {
		return nil, fmt.Errorf("unmarshal config: %w", err)
	}

	cfg.normalise()
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	return &cfg, nil
}

// LoadConfig preserves the entry point used by earlier versions.
func LoadConfig() (*Config, error) { return Load(".") }

func (c *Config) normalise() {
	c.Observability.LogLevel = strings.ToLower(strings.TrimSpace(c.Observability.LogLevel))
	c.Observability.LogFormat = strings.ToLower(strings.TrimSpace(c.Observability.LogFormat))
	for i := range c.Routes {
		r := &c.Routes[i]
		r.PathPrefix = strings.TrimSpace(r.PathPrefix)
		if r.PathPrefix == "" {
			r.PathPrefix = "/"
		}
		if !strings.HasPrefix(r.PathPrefix, "/") {
			r.PathPrefix = "/" + r.PathPrefix
		}
		r.Algorithm = Algorithm(strings.ToLower(strings.TrimSpace(string(r.Algorithm))))
	}
}

// Validate rejects configurations that would silently misbehave at runtime.
// An unroutable or under-specified route is a startup error rather than a
// request that quietly bypasses the limiter.
func (c *Config) Validate() error {
	var errs []string

	if c.Server.Addr == "" {
		errs = append(errs, "server.addr must not be empty")
	}
	if c.Redis.Addr == "" {
		errs = append(errs, "redis.addr must not be empty")
	}
	if c.Redis.DialTimeoutMs <= 0 {
		errs = append(errs, "redis.dial_timeout_ms must be > 0")
	}
	if c.Redis.CommandTimeoutMs <= 0 {
		errs = append(errs, "redis.command_timeout_ms must be > 0")
	}
	if c.CircuitBreaker.FailureThreshold <= 0 {
		errs = append(errs, "circuit_breaker.failure_threshold must be > 0")
	}
	if c.CircuitBreaker.SuccessThreshold <= 0 {
		errs = append(errs, "circuit_breaker.success_threshold must be > 0")
	}
	if c.CircuitBreaker.OpenDurationSeconds <= 0 {
		errs = append(errs, "circuit_breaker.open_duration_seconds must be > 0")
	}
	if c.Fallback.MaxEntries <= 0 {
		errs = append(errs, "fallback.max_entries must be > 0")
	}
	switch c.Observability.LogLevel {
	case "debug", "info", "warn", "error":
	default:
		errs = append(errs, fmt.Sprintf("observability.log_level %q must be one of debug|info|warn|error", c.Observability.LogLevel))
	}
	switch c.Observability.LogFormat {
	case "json", "text":
	default:
		errs = append(errs, fmt.Sprintf("observability.log_format %q must be json or text", c.Observability.LogFormat))
	}

	if len(c.Routes) == 0 {
		errs = append(errs, "at least one route must be configured")
	}

	seen := make(map[string]struct{}, len(c.Routes))
	hasCatchAll := false
	for i, r := range c.Routes {
		where := fmt.Sprintf("routes[%d] (%s)", i, r.PathPrefix)
		if _, dup := seen[r.PathPrefix]; dup {
			errs = append(errs, where+": duplicate path_prefix")
		}
		seen[r.PathPrefix] = struct{}{}
		if r.PathPrefix == "/" {
			hasCatchAll = true
		}
		if !r.Algorithm.valid() {
			errs = append(errs, fmt.Sprintf("%s: unknown algorithm %q (supported: %s)", where, r.Algorithm, joinAlgos()))
			continue
		}
		if r.Algorithm.IsWindowed() {
			if r.Limit <= 0 {
				errs = append(errs, fmt.Sprintf("%s: %s requires limit > 0", where, r.Algorithm))
			}
			if r.WindowSeconds <= 0 {
				errs = append(errs, fmt.Sprintf("%s: %s requires window_seconds > 0", where, r.Algorithm))
			}
		} else {
			if r.Capacity <= 0 {
				errs = append(errs, fmt.Sprintf("%s: %s requires capacity > 0", where, r.Algorithm))
			}
			if r.RefillPerSecond <= 0 {
				errs = append(errs, fmt.Sprintf("%s: %s requires refill_per_second > 0", where, r.Algorithm))
			}
		}
	}
	if len(c.Routes) > 0 && !hasCatchAll {
		errs = append(errs, `a catch-all route with path_prefix "/" is required so no request escapes the limiter`)
	}

	if len(errs) > 0 {
		return fmt.Errorf("invalid configuration:\n  - %s", strings.Join(errs, "\n  - "))
	}
	return nil
}

func joinAlgos() string {
	parts := make([]string, len(SupportedAlgorithms))
	for i, a := range SupportedAlgorithms {
		parts[i] = string(a)
	}
	return strings.Join(parts, ", ")
}
