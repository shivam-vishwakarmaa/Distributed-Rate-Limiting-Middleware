package unit

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	"rate-limiter/internal/fallback"
	"rate-limiter/internal/limiter"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func newFallback(t *testing.T, opts ...fallback.Option) *fallback.LocalLimiter {
	t.Helper()
	l := fallback.NewLocalLimiter(opts...)
	t.Cleanup(func() { _ = l.Close() })
	return l
}

// Regression test for the defect this suite was written to catch.
//
// The original fallback read only req.Limit, which is zero for token_bucket
// and leaky_bucket routes (they are configured with capacity + refill). The
// first request therefore satisfied `count > 0` and every subsequent one did
// too, so a Redis outage turned those routes into a 100% denial — the exact
// opposite of what a fallback is for.
func TestFallback_BucketRouteIsNotDeniedOutright(t *testing.T) {
	t.Parallel()
	l := newFallback(t)

	req := limiter.CheckRequest{
		RouteID:         "/api/search",
		ClientID:        "user-1",
		Capacity:        20,
		RefillPerSecond: 5,
		// Limit and WindowSeconds are zero, exactly as a bucket route yields.
	}

	allowed, denied := drain(t, l, req, 20)
	assert.Equal(t, 20, allowed, "a bucket route must keep serving during an outage")
	assert.Equal(t, 0, denied)

	res, err := l.Allow(context.Background(), req)
	require.NoError(t, err)
	assert.False(t, res.Allowed, "but the limit is still enforced past capacity")
}

func TestFallback_WindowedRouteUsesLimitAndWindow(t *testing.T) {
	t.Parallel()
	clk := newClock()
	l := newFallback(t, fallback.WithNowFunc(clk.Now))

	req := limiter.CheckRequest{
		RouteID:       "/api/orders",
		ClientID:      "user-1",
		Limit:         10,
		WindowSeconds: 60,
	}

	allowed, denied := drain(t, l, req, 15)
	assert.Equal(t, 10, allowed)
	assert.Equal(t, 5, denied)

	// A windowed route is modelled as a bucket refilling over one window, so
	// six seconds of a sixty-second window returns one tenth of the budget.
	clk.Advance(6 * time.Second)
	allowed, _ = drain(t, l, req, 5)
	assert.Equal(t, 1, allowed)
}

func TestFallback_RefillsOverTime(t *testing.T) {
	t.Parallel()
	clk := newClock()
	l := newFallback(t, fallback.WithNowFunc(clk.Now))

	req := limiter.CheckRequest{
		RouteID: "/x", ClientID: "u", Capacity: 10, RefillPerSecond: 5,
	}
	drain(t, l, req, 10)

	clk.Advance(time.Second)
	allowed, _ := drain(t, l, req, 10)
	assert.Equal(t, 5, allowed)
}

func TestFallback_NeverExceedsCapacity(t *testing.T) {
	t.Parallel()
	clk := newClock()
	l := newFallback(t, fallback.WithNowFunc(clk.Now))

	req := limiter.CheckRequest{
		RouteID: "/x", ClientID: "u", Capacity: 10, RefillPerSecond: 5,
	}
	drain(t, l, req, 10)

	clk.Advance(24 * time.Hour)
	allowed, _ := drain(t, l, req, 50)
	assert.Equal(t, 10, allowed)
}

func TestFallback_IsolatesClients(t *testing.T) {
	t.Parallel()
	l := newFallback(t)
	base := limiter.CheckRequest{RouteID: "/x", Capacity: 3, RefillPerSecond: 1}

	for _, id := range []string{"a", "b", "c"} {
		req := base
		req.ClientID = id
		allowed, _ := drain(t, l, req, 5)
		assert.Equal(t, 3, allowed, "client %s gets its own bucket", id)
	}
}

func TestFallback_IsolatesRoutes(t *testing.T) {
	t.Parallel()
	l := newFallback(t)

	a := limiter.CheckRequest{RouteID: "/a", ClientID: "u", Capacity: 2, RefillPerSecond: 1}
	b := limiter.CheckRequest{RouteID: "/b", ClientID: "u", Capacity: 2, RefillPerSecond: 1}

	allowedA, _ := drain(t, l, a, 4)
	allowedB, _ := drain(t, l, b, 4)
	assert.Equal(t, 2, allowedA)
	assert.Equal(t, 2, allowedB)
}

// Config validation should prevent this, but the fallback is the last line of
// defence: with nothing to limit on it must admit rather than deny, since
// denying everything is the worse failure.
func TestFallback_AdmitsWhenRouteHasNoUsableLimits(t *testing.T) {
	t.Parallel()
	l := newFallback(t)

	req := limiter.CheckRequest{RouteID: "/x", ClientID: "u"}
	allowed, denied := drain(t, l, req, 10)
	assert.Equal(t, 10, allowed)
	assert.Equal(t, 0, denied)
}

func TestFallback_ReportsItselfAsTheSource(t *testing.T) {
	t.Parallel()
	l := newFallback(t)

	res, err := l.Allow(context.Background(), limiter.CheckRequest{
		RouteID: "/x", ClientID: "u", Capacity: 5, RefillPerSecond: 1,
	})
	require.NoError(t, err)
	assert.Equal(t, limiter.SourceFallback, res.Source,
		"the middleware relies on this to mark degraded responses")
	assert.Equal(t, 5, res.Limit)
	assert.Equal(t, 4, res.Remaining)
}

func TestFallback_ReportsRetryAfterWhenExhausted(t *testing.T) {
	t.Parallel()
	clk := newClock()
	l := newFallback(t, fallback.WithNowFunc(clk.Now))

	req := limiter.CheckRequest{RouteID: "/x", ClientID: "u", Capacity: 4, RefillPerSecond: 2}
	drain(t, l, req, 4)

	res, err := l.Allow(context.Background(), req)
	require.NoError(t, err)
	require.False(t, res.Allowed)
	assert.InDelta(t, 500*time.Millisecond, res.RetryAfter, float64(100*time.Millisecond))
}

// An outage plus a spray of unique client IDs must not exhaust memory.
func TestFallback_EvictsToStayWithinMaxEntries(t *testing.T) {
	t.Parallel()
	const maxEntries = 640 // 64 shards x 10 per shard
	l := newFallback(t, fallback.WithMaxEntries(maxEntries), fallback.WithSweepInterval(0))

	for i := 0; i < 20000; i++ {
		_, err := l.Allow(context.Background(), limiter.CheckRequest{
			RouteID:         "/x",
			ClientID:        fmt.Sprintf("client-%d", i),
			Capacity:        5,
			RefillPerSecond: 1,
		})
		require.NoError(t, err)
	}

	assert.LessOrEqual(t, l.Len(), maxEntries,
		"a unique-key spray must not grow the map without bound")
	assert.Positive(t, l.Len())
}

// A bucket that has refilled to capacity is indistinguishable from one that
// was never seen, so the sweeper can forget it and reclaim the memory.
func TestFallback_SweepsRefilledBuckets(t *testing.T) {
	t.Parallel()
	clk := newClock()
	l := fallback.NewLocalLimiter(
		fallback.WithNowFunc(clk.Now),
		fallback.WithSweepInterval(20*time.Millisecond),
	)
	defer func() { _ = l.Close() }()

	for i := 0; i < 100; i++ {
		_, err := l.Allow(context.Background(), limiter.CheckRequest{
			RouteID: "/x", ClientID: fmt.Sprintf("c-%d", i),
			Capacity: 5, RefillPerSecond: 1,
		})
		require.NoError(t, err)
	}
	require.Equal(t, 100, l.Len())

	clk.Advance(time.Hour) // every bucket is now full again

	require.Eventually(t, func() bool { return l.Len() == 0 },
		2*time.Second, 20*time.Millisecond,
		"the sweeper should reclaim buckets that have refilled")
}

func TestFallback_CloseStopsSweeperAndIsIdempotent(t *testing.T) {
	t.Parallel()
	l := fallback.NewLocalLimiter(fallback.WithSweepInterval(10 * time.Millisecond))
	require.NoError(t, l.Close())
	require.NoError(t, l.Close(), "Close must be safe to call twice")
}

func TestFallback_ConcurrentAccessIsRaceFree(t *testing.T) {
	t.Parallel()
	l := newFallback(t)
	ctx := context.Background()

	var wg sync.WaitGroup
	for g := 0; g < 32; g++ {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			for i := 0; i < 200; i++ {
				l.Allow(ctx, limiter.CheckRequest{
					RouteID:         "/x",
					ClientID:        fmt.Sprintf("c-%d", i%50),
					Capacity:        100,
					RefillPerSecond: 10,
				})
			}
		}(g)
	}
	wg.Wait()
	assert.Positive(t, l.Len())
}

// Concurrency must not let more than capacity through for one client.
func TestFallback_AtomicUnderConcurrency(t *testing.T) {
	t.Parallel()
	clk := newClock()
	l := newFallback(t, fallback.WithNowFunc(clk.Now))

	req := limiter.CheckRequest{
		RouteID: "/x", ClientID: "race", Capacity: 100, RefillPerSecond: 1,
	}
	allowed := hammer(t, l, req, 1000)
	assert.Equal(t, int32(100), allowed)
}

func TestFallback_Name(t *testing.T) {
	t.Parallel()
	assert.Equal(t, "local_token_bucket", newFallback(t).Name())
}
