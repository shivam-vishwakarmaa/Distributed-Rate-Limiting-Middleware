package limiter

import (
	"context"
	_ "embed"
	"time"

	"github.com/redis/go-redis/v9"
)

//go:embed scripts/fixed_window.lua
var fixedWindowScript string

// FixedWindowLimiter counts requests per discrete window. It is the cheapest
// algorithm (one counter per client) but admits up to 2x the limit across a
// window boundary.
type FixedWindowLimiter struct {
	client redis.Scripter
	script *redis.Script
	keys   KeyBuilder
}

// NewFixedWindowLimiter builds a fixed window limiter over the given client.
func NewFixedWindowLimiter(client redis.Scripter, keys KeyBuilder) *FixedWindowLimiter {
	return &FixedWindowLimiter{
		client: client,
		script: redis.NewScript(fixedWindowScript),
		keys:   keys,
	}
}

// Name implements Limiter.
func (l *FixedWindowLimiter) Name() string { return string(nameFixedWindow) }

const nameFixedWindow = "fixed_window"

// Allow implements Limiter.
func (l *FixedWindowLimiter) Allow(ctx context.Context, req CheckRequest) (*Result, error) {
	key := l.keys.Build(nameFixedWindow, req.RouteID, req.ClientID)

	raw, err := l.script.Run(ctx, l.client, []string{key}, req.Limit, req.WindowSeconds).Result()
	if err != nil {
		return nil, err
	}
	allowed, count, resetMs, err := parseTriple(raw)
	if err != nil {
		return nil, err
	}

	reset := time.Duration(resetMs) * time.Millisecond
	res := &Result{
		Allowed:    allowed == 1,
		Remaining:  clampNonNegative(req.Limit - int(count)),
		Limit:      req.Limit,
		ResetAfter: reset,
		Source:     SourceRedis,
	}
	if !res.Allowed {
		res.RetryAfter = reset
	}
	return res, nil
}
