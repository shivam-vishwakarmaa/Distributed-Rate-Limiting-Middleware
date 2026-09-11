package unit

import (
	"context"
	"testing"
	"time"

	"rate-limiter/internal/limiter"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func slidingReq() limiter.CheckRequest {
	return limiter.CheckRequest{
		RouteID:       "/api/orders",
		ClientID:      "user-1",
		Limit:         5,
		WindowSeconds: 10,
	}
}

func TestSlidingWindowLog_AdmitsUpToLimitThenDenies(t *testing.T) {
	t.Parallel()
	_, client := newRedis(t)
	l := limiter.NewSlidingWindowLogLimiter(client, testKeys())

	allowed, denied := drain(t, l, slidingReq(), 8)
	assert.Equal(t, 5, allowed)
	assert.Equal(t, 3, denied)
}

// The defining property of a sliding window: unlike a fixed window, a client
// cannot spend a full budget at the end of one window and another at the
// start of the next, doubling the effective rate across the boundary.
func TestSlidingWindowLog_NoBoundaryBurst(t *testing.T) {
	t.Parallel()
	_, client := newRedis(t)
	l := limiter.NewSlidingWindowLogLimiter(client, testKeys())
	clk := newClock()
	l.SetNowFunc(clk.Now)

	req := slidingReq() // limit 5 per 10s

	// Spend the whole budget at the tail end of the first window.
	clk.Advance(9 * time.Second)
	allowed, _ := drain(t, l, req, 5)
	require.Equal(t, 5, allowed)

	// Step just past the fixed-window boundary. A fixed window would hand out
	// 5 more here; a sliding window must not.
	clk.Advance(2 * time.Second)
	allowed, denied := drain(t, l, req, 5)
	assert.Equal(t, 0, allowed, "the earlier requests are still inside the sliding window")
	assert.Equal(t, 5, denied)

	// Once the original timestamps age out, the budget returns.
	clk.Advance(9 * time.Second)
	allowed, _ = drain(t, l, req, 5)
	assert.Equal(t, 5, allowed)
}

func TestSlidingWindowLog_BudgetRecoversGradually(t *testing.T) {
	t.Parallel()
	_, client := newRedis(t)
	l := limiter.NewSlidingWindowLogLimiter(client, testKeys())
	clk := newClock()
	l.SetNowFunc(clk.Now)

	req := slidingReq()

	// Two requests now, three a second later.
	allowed, _ := drain(t, l, req, 2)
	require.Equal(t, 2, allowed)
	clk.Advance(1 * time.Second)
	allowed, _ = drain(t, l, req, 3)
	require.Equal(t, 3, allowed)

	// At t+10.5s the first two have aged out but the last three have not:
	// exactly two slots should be available.
	clk.Advance(9*time.Second + 500*time.Millisecond)
	allowed, denied := drain(t, l, req, 5)
	assert.Equal(t, 2, allowed, "only the aged-out entries free up budget")
	assert.Equal(t, 3, denied)
}

func TestSlidingWindowLog_DeniedRequestReportsWhenBudgetFrees(t *testing.T) {
	t.Parallel()
	_, client := newRedis(t)
	l := limiter.NewSlidingWindowLogLimiter(client, testKeys())
	clk := newClock()
	l.SetNowFunc(clk.Now)

	req := slidingReq()
	drain(t, l, req, 5)

	clk.Advance(4 * time.Second)
	res, err := l.Allow(context.Background(), req)
	require.NoError(t, err)
	require.False(t, res.Allowed)
	// The oldest entry was at t=0 and leaves the window at t=10, so ~6s away.
	assert.InDelta(t, 6*time.Second, res.RetryAfter, float64(1500*time.Millisecond))
}

// Requests landing on the same millisecond must each occupy their own slot.
// If members collided, the sorted set would hold fewer entries than admitted
// requests and the effective limit would silently rise.
func TestSlidingWindowLog_SameMillisecondRequestsDoNotCollide(t *testing.T) {
	t.Parallel()
	_, client := newRedis(t)
	l := limiter.NewSlidingWindowLogLimiter(client, testKeys())
	clk := newClock() // frozen: every request shares one timestamp
	l.SetNowFunc(clk.Now)

	req := slidingReq()
	req.Limit = 100

	allowed, _ := drain(t, l, req, 100)
	assert.Equal(t, 100, allowed)

	res, err := l.Allow(context.Background(), req)
	require.NoError(t, err)
	assert.False(t, res.Allowed, "the 101st request on the same millisecond must be denied")
}

func TestSlidingWindowLog_AtomicUnderConcurrency(t *testing.T) {
	t.Parallel()
	_, client := newRedis(t)
	l := limiter.NewSlidingWindowLogLimiter(client, testKeys())

	req := slidingReq()
	req.Limit = 40
	req.ClientID = "race"

	allowed := hammer(t, l, req, 400)
	assert.Equal(t, int32(40), allowed)
}

func TestSlidingWindowLog_KeyExpires(t *testing.T) {
	t.Parallel()
	mr, client := newRedis(t)
	l := limiter.NewSlidingWindowLogLimiter(client, testKeys())

	_, err := l.Allow(context.Background(), slidingReq())
	require.NoError(t, err)

	keys := mr.Keys()
	require.Len(t, keys, 1)
	assert.Positive(t, mr.TTL(keys[0]))
}

func TestSlidingWindowLog_PropagatesRedisFailure(t *testing.T) {
	t.Parallel()
	mr, client := newRedis(t)
	l := limiter.NewSlidingWindowLogLimiter(client, testKeys())
	mr.Close()

	_, err := l.Allow(context.Background(), slidingReq())
	require.Error(t, err)
}

func TestSlidingWindowLog_Name(t *testing.T) {
	t.Parallel()
	_, client := newRedis(t)
	assert.Equal(t, "sliding_window_log", limiter.NewSlidingWindowLogLimiter(client, testKeys()).Name())
}
