package unit

import (
	"context"
	"testing"
	"time"

	"rate-limiter/internal/limiter"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func leakyReq() limiter.CheckRequest {
	return limiter.CheckRequest{
		RouteID:         "/api/exports",
		ClientID:        "user-1",
		Capacity:        10,
		RefillPerSecond: 5, // drain rate
	}
}

func TestLeakyBucket_QueueDepthCapsInstantaneousBurst(t *testing.T) {
	t.Parallel()
	_, client := newRedis(t)
	l := limiter.NewLeakyBucketLimiter(client, testKeys())
	clk := newClock()
	l.SetNowFunc(clk.Now)

	allowed, denied := drain(t, l, leakyReq(), 15)
	assert.Equal(t, 10, allowed, "the queue holds at most `capacity` requests")
	assert.Equal(t, 5, denied)
}

func TestLeakyBucket_DrainsAtConstantRate(t *testing.T) {
	t.Parallel()
	_, client := newRedis(t)
	l := limiter.NewLeakyBucketLimiter(client, testKeys())
	clk := newClock()
	l.SetNowFunc(clk.Now)

	req := leakyReq() // capacity 10, leak 5/sec
	drain(t, l, req, 10)

	clk.Advance(1 * time.Second)
	allowed, denied := drain(t, l, req, 8)
	assert.Equal(t, 5, allowed, "one second drains exactly five slots")
	assert.Equal(t, 3, denied)
}

// This is what separates a leaky bucket from a token bucket: an idle client
// cannot bank credit beyond the queue depth, so the outflow stays smooth.
func TestLeakyBucket_IdleTimeDoesNotBankExtraCredit(t *testing.T) {
	t.Parallel()
	_, client := newRedis(t)
	l := limiter.NewLeakyBucketLimiter(client, testKeys())
	clk := newClock()
	l.SetNowFunc(clk.Now)

	req := leakyReq()
	drain(t, l, req, 10)

	clk.Advance(1 * time.Hour)
	allowed, denied := drain(t, l, req, 20)
	assert.Equal(t, 10, allowed, "an empty queue admits capacity, never more")
	assert.Equal(t, 10, denied)
}

// Over a long horizon the admitted rate must converge on the configured leak
// rate, regardless of how bursty the arrivals are.
func TestLeakyBucket_SustainedRateConvergesOnLeakRate(t *testing.T) {
	t.Parallel()
	_, client := newRedis(t)
	l := limiter.NewLeakyBucketLimiter(client, testKeys())
	clk := newClock()
	l.SetNowFunc(clk.Now)

	req := leakyReq() // 5/sec
	req.ClientID = "steady"

	// Fill the queue first so the initial capacity is not counted as throughput.
	drain(t, l, req, 10)

	// Then offer 20 requests per second for 10 seconds and count admissions.
	admitted := 0
	for sec := 0; sec < 10; sec++ {
		clk.Advance(1 * time.Second)
		a, _ := drain(t, l, req, 20)
		admitted += a
	}
	// 10 seconds at 5/sec is 50 admissions.
	assert.InDelta(t, 50, admitted, 2, "long-run throughput must match the leak rate")
}

func TestLeakyBucket_ReportsRetryAfterWhenFull(t *testing.T) {
	t.Parallel()
	_, client := newRedis(t)
	l := limiter.NewLeakyBucketLimiter(client, testKeys())
	clk := newClock()
	l.SetNowFunc(clk.Now)

	req := leakyReq() // 5/sec => a slot frees every 200ms
	drain(t, l, req, 10)

	res, err := l.Allow(context.Background(), req)
	require.NoError(t, err)
	require.False(t, res.Allowed)
	assert.GreaterOrEqual(t, res.RetryAfter, time.Duration(0))
	assert.LessOrEqual(t, res.RetryAfter, 400*time.Millisecond)
}

func TestLeakyBucket_AtomicUnderConcurrency(t *testing.T) {
	t.Parallel()
	_, client := newRedis(t)
	l := limiter.NewLeakyBucketLimiter(client, testKeys())
	clk := newClock()
	l.SetNowFunc(clk.Now)

	req := leakyReq()
	req.Capacity = 25
	req.ClientID = "race"

	allowed := hammer(t, l, req, 250)
	assert.Equal(t, int32(25), allowed)
}

func TestLeakyBucket_KeyExpires(t *testing.T) {
	t.Parallel()
	mr, client := newRedis(t)
	l := limiter.NewLeakyBucketLimiter(client, testKeys())

	_, err := l.Allow(context.Background(), leakyReq())
	require.NoError(t, err)

	keys := mr.Keys()
	require.Len(t, keys, 1)
	assert.Positive(t, mr.TTL(keys[0]))
}

func TestLeakyBucket_PropagatesRedisFailure(t *testing.T) {
	t.Parallel()
	mr, client := newRedis(t)
	l := limiter.NewLeakyBucketLimiter(client, testKeys())
	mr.Close()

	_, err := l.Allow(context.Background(), leakyReq())
	require.Error(t, err)
}

func TestLeakyBucket_Name(t *testing.T) {
	t.Parallel()
	_, client := newRedis(t)
	assert.Equal(t, "leaky_bucket", limiter.NewLeakyBucketLimiter(client, testKeys()).Name())
}
