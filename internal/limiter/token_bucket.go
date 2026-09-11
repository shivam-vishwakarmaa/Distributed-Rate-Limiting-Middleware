package limiter

import (
	"context"
	_ "embed"
	"time"

	"github.com/redis/go-redis/v9"
)

//go:embed scripts/token_bucket.lua
var tokenBucketScript string

const nameTokenBucket = "token_bucket"

// TokenBucketLimiter accrues tokens at a fixed rate up to a capacity, letting
// a client spend saved-up budget as a burst. It is the usual choice for public
// APIs where occasional bursts are legitimate.
type TokenBucketLimiter struct {
	client  redis.Scripter
	script  *redis.Script
	keys    KeyBuilder
	nowFunc func() time.Time
}

// NewTokenBucketLimiter builds a token bucket limiter.
func NewTokenBucketLimiter(client redis.Scripter, keys KeyBuilder) *TokenBucketLimiter {
	return &TokenBucketLimiter{
		client:  client,
		script:  redis.NewScript(tokenBucketScript),
		keys:    keys,
		nowFunc: time.Now,
	}
}

// SetNowFunc overrides the clock. Tests use it to advance time deterministically.
func (l *TokenBucketLimiter) SetNowFunc(f func() time.Time) { l.nowFunc = f }

// Name implements Limiter.
func (l *TokenBucketLimiter) Name() string { return nameTokenBucket }

// Allow implements Limiter.
func (l *TokenBucketLimiter) Allow(ctx context.Context, req CheckRequest) (*Result, error) {
	key := l.keys.Build(nameTokenBucket, req.RouteID, req.ClientID)
	nowMs := l.nowFunc().UnixMilli()

	raw, err := l.script.Run(ctx, l.client, []string{key},
		nowMs, req.Capacity, req.RefillPerSecond).Result()
	if err != nil {
		return nil, err
	}
	allowed, tokens, resetMs, err := parseTriple(raw)
	if err != nil {
		return nil, err
	}

	res := &Result{
		Allowed:   allowed == 1,
		Remaining: clampNonNegative(int(tokens)),
		Limit:     req.Capacity,
		Source:    SourceRedis,
	}
	// ResetAfter for a bucket is the time to refill completely, which is what
	// a client needs in order to plan a full-size burst.
	if req.RefillPerSecond > 0 {
		missing := float64(req.Capacity - int(tokens))
		if missing < 0 {
			missing = 0
		}
		res.ResetAfter = time.Duration(missing / req.RefillPerSecond * float64(time.Second))
	}
	if !res.Allowed {
		res.RetryAfter = time.Duration(resetMs) * time.Millisecond
	}
	return res, nil
}
