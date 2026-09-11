package unit

import (
	"context"
	"testing"
	"time"

	"rate-limiter/internal/limiter"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func tokenReq() limiter.CheckRequest {
	return limiter.CheckRequest{
		RouteID:         "/api/search",
		ClientID:        "user-1",
		Capacity:        10,
		RefillPerSecond: 5,
	}
}

// A fresh bucket starts full, so a new client may spend its whole capacity
// immediately. That burst tolerance is the reason to pick a token bucket.
func TestTokenBucket_NewClientCanBurstToCapacity(t *testing.T) {
	t.Parallel()
	_, client := newRedis(t)
	l := limiter.NewTokenBucketLimiter(client, testKeys())
	clk := newClock()
	l.SetNowFunc(clk.Now)

	allowed, denied := drain(t, l, tokenReq(), 15)
	assert.Equal(t, 10, allowed, "a full bucket admits exactly its capacity")
	assert.Equal(t, 5, denied)
}

func TestTokenBucket_RefillsAtConfiguredRate(t *testing.T) {
	t.Parallel()
	_, client := newRedis(t)
	l := limiter.NewTokenBucketLimiter(client, testKeys())
	clk := newClock()
	l.SetNowFunc(clk.Now)

	req := tokenReq() // capacity 10, 5 tokens/sec
	drain(t, l, req, 10)

	// One second buys exactly five tokens.
	clk.Advance(1 * time.Second)
	allowed, denied := drain(t, l, req, 8)
	assert.Equal(t, 5, allowed)
	assert.Equal(t, 3, denied)
}

func TestTokenBucket_RefillIsProportionalToElapsedTime(t *testing.T) {
	t.Parallel()
	_, client := newRedis(t)
	l := limiter.NewTokenBucketLimiter(client, testKeys())
	clk := newClock()
	l.SetNowFunc(clk.Now)

	req := tokenReq()
	drain(t, l, req, 10)

	// 400ms at 5/sec is 2 tokens.
	clk.Advance(400 * time.Millisecond)
	allowed, _ := drain(t, l, req, 5)
	assert.Equal(t, 2, allowed, "partial seconds must accrue partial tokens")
}

func TestTokenBucket_NeverAccumulatesBeyondCapacity(t *testing.T) {
	t.Parallel()
	_, client := newRedis(t)
	l := limiter.NewTokenBucketLimiter(client, testKeys())
	clk := newClock()
	l.SetNowFunc(clk.Now)

	req := tokenReq()
	drain(t, l, req, 10)

	// An hour of idling must not buy an hour's worth of burst.
	clk.Advance(1 * time.Hour)
	allowed, denied := drain(t, l, req, 15)
	assert.Equal(t, 10, allowed, "capacity is a hard ceiling on accumulated credit")
	assert.Equal(t, 5, denied)
}

func TestTokenBucket_ReportsRetryAfterForOneToken(t *testing.T) {
	t.Parallel()
	_, client := newRedis(t)
	l := limiter.NewTokenBucketLimiter(client, testKeys())
	clk := newClock()
	l.SetNowFunc(clk.Now)

	req := tokenReq() // 5 tokens/sec => one token every 200ms
	drain(t, l, req, 10)

	res, err := l.Allow(context.Background(), req)
	require.NoError(t, err)
	require.False(t, res.Allowed)
	assert.InDelta(t, 200*time.Millisecond, res.RetryAfter, float64(60*time.Millisecond))
}

func TestTokenBucket_RemainingCountsDown(t *testing.T) {
	t.Parallel()
	_, client := newRedis(t)
	l := limiter.NewTokenBucketLimiter(client, testKeys())
	clk := newClock()
	l.SetNowFunc(clk.Now)

	req := tokenReq()
	ctx := context.Background()
	for want := 9; want >= 0; want-- {
		res, err := l.Allow(ctx, req)
		require.NoError(t, err)
		require.True(t, res.Allowed)
		assert.Equal(t, want, res.Remaining)
		assert.Equal(t, 10, res.Limit)
	}
}

func TestTokenBucket_AtomicUnderConcurrency(t *testing.T) {
	t.Parallel()
	_, client := newRedis(t)
	l := limiter.NewTokenBucketLimiter(client, testKeys())
	clk := newClock() // frozen, so no refill can mask an over-admission
	l.SetNowFunc(clk.Now)

	req := tokenReq()
	req.Capacity = 30
	req.ClientID = "race"

	allowed := hammer(t, l, req, 300)
	assert.Equal(t, int32(30), allowed)
}

func TestTokenBucket_KeyExpires(t *testing.T) {
	t.Parallel()
	mr, client := newRedis(t)
	l := limiter.NewTokenBucketLimiter(client, testKeys())

	_, err := l.Allow(context.Background(), tokenReq())
	require.NoError(t, err)

	keys := mr.Keys()
	require.Len(t, keys, 1)
	assert.Positive(t, mr.TTL(keys[0]), "idle buckets must not linger in Redis forever")
}

func TestTokenBucket_PropagatesRedisFailure(t *testing.T) {
	t.Parallel()
	mr, client := newRedis(t)
	l := limiter.NewTokenBucketLimiter(client, testKeys())
	mr.Close()

	_, err := l.Allow(context.Background(), tokenReq())
	require.Error(t, err)
}

func TestTokenBucket_Name(t *testing.T) {
	t.Parallel()
	_, client := newRedis(t)
	assert.Equal(t, "token_bucket", limiter.NewTokenBucketLimiter(client, testKeys()).Name())
}
