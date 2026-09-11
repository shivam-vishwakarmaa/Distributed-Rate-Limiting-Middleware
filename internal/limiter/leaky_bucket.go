package limiter

import (
	"context"
	_ "embed"
	"time"

	"github.com/redis/go-redis/v9"
)

//go:embed scripts/leaky_bucket.lua
var leakyBucketScript string

const nameLeakyBucket = "leaky_bucket"

// LeakyBucketLimiter drains a request queue at a constant rate, enforcing a
// smooth outflow. Unlike a token bucket, idle time does not accumulate into
// burst credit beyond the queue depth, which suits fragile downstreams.
type LeakyBucketLimiter struct {
	client  redis.Scripter
	script  *redis.Script
	keys    KeyBuilder
	nowFunc func() time.Time
}

// NewLeakyBucketLimiter builds a leaky bucket limiter.
func NewLeakyBucketLimiter(client redis.Scripter, keys KeyBuilder) *LeakyBucketLimiter {
	return &LeakyBucketLimiter{
		client:  client,
		script:  redis.NewScript(leakyBucketScript),
		keys:    keys,
		nowFunc: time.Now,
	}
}

// SetNowFunc overrides the clock. Tests use it to advance time deterministically.
func (l *LeakyBucketLimiter) SetNowFunc(f func() time.Time) { l.nowFunc = f }

// Name implements Limiter.
func (l *LeakyBucketLimiter) Name() string { return nameLeakyBucket }

// Allow implements Limiter.
func (l *LeakyBucketLimiter) Allow(ctx context.Context, req CheckRequest) (*Result, error) {
	key := l.keys.Build(nameLeakyBucket, req.RouteID, req.ClientID)
	nowMs := l.nowFunc().UnixMilli()

	raw, err := l.script.Run(ctx, l.client, []string{key},
		nowMs, req.Capacity, req.RefillPerSecond).Result()
	if err != nil {
		return nil, err
	}
	allowed, slots, resetMs, err := parseTriple(raw)
	if err != nil {
		return nil, err
	}

	res := &Result{
		Allowed:    allowed == 1,
		Remaining:  clampNonNegative(int(slots)),
		Limit:      req.Capacity,
		ResetAfter: time.Duration(resetMs) * time.Millisecond,
		Source:     SourceRedis,
	}
	if !res.Allowed {
		res.RetryAfter = time.Duration(resetMs) * time.Millisecond
	}
	return res, nil
}
