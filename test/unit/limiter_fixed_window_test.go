package unit

import (
	"context"
	"testing"
	"time"

	"rate-limiter/internal/limiter"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func fixedWindowReq() limiter.CheckRequest {
	return limiter.CheckRequest{
		RouteID:       "/api/test",
		ClientID:      "user-1",
		Limit:         3,
		WindowSeconds: 60,
	}
}

func TestFixedWindow_AdmitsUpToLimitThenDenies(t *testing.T) {
	t.Parallel()
	_, client := newRedis(t)
	l := limiter.NewFixedWindowLimiter(client, testKeys())
	req := fixedWindowReq()
	ctx := context.Background()

	for i, wantRemaining := range []int{2, 1, 0} {
		res, err := l.Allow(ctx, req)
		require.NoError(t, err)
		assert.True(t, res.Allowed, "request %d should be allowed", i+1)
		assert.Equal(t, wantRemaining, res.Remaining)
		assert.Equal(t, 3, res.Limit)
		assert.Equal(t, limiter.SourceRedis, res.Source)
	}

	res, err := l.Allow(ctx, req)
	require.NoError(t, err)
	assert.False(t, res.Allowed)
	assert.Equal(t, 0, res.Remaining)
	assert.Positive(t, res.RetryAfter, "a denied request must tell the client when to retry")
}

func TestFixedWindow_ReportsRemainingTTLNotFullWindow(t *testing.T) {
	t.Parallel()
	mr, client := newRedis(t)
	l := limiter.NewFixedWindowLimiter(client, testKeys())
	req := fixedWindowReq()
	ctx := context.Background()

	_, err := l.Allow(ctx, req)
	require.NoError(t, err)

	// Halfway through the window, a client should be told ~30s, not a fresh 60s.
	mr.FastForward(30 * time.Second)

	res, err := l.Allow(ctx, req)
	require.NoError(t, err)
	assert.InDelta(t, 30*time.Second, res.ResetAfter, float64(2*time.Second),
		"reset must track the real key TTL")
}

func TestFixedWindow_BudgetResetsAfterWindow(t *testing.T) {
	t.Parallel()
	mr, client := newRedis(t)
	l := limiter.NewFixedWindowLimiter(client, testKeys())
	req := fixedWindowReq()

	allowed, denied := drain(t, l, req, 5)
	assert.Equal(t, 3, allowed)
	assert.Equal(t, 2, denied)

	mr.FastForward(61 * time.Second)

	allowed, denied = drain(t, l, req, 3)
	assert.Equal(t, 3, allowed, "a new window restores the full budget")
	assert.Equal(t, 0, denied)
}

func TestFixedWindow_IsolatesClientsAndRoutes(t *testing.T) {
	t.Parallel()
	_, client := newRedis(t)
	l := limiter.NewFixedWindowLimiter(client, testKeys())

	a := fixedWindowReq()
	b := fixedWindowReq()
	b.ClientID = "user-2"
	c := fixedWindowReq()
	c.RouteID = "/api/other"

	allowed, _ := drain(t, l, a, 4)
	assert.Equal(t, 3, allowed)

	allowed, _ = drain(t, l, b, 3)
	assert.Equal(t, 3, allowed, "a second client has its own budget")

	allowed, _ = drain(t, l, c, 3)
	assert.Equal(t, 3, allowed, "a second route has its own budget")
}

// The whole point of running the counter as a Lua script is that the
// read-modify-write cannot interleave. If it could, this test would admit
// more than the limit.
func TestFixedWindow_AtomicUnderConcurrency(t *testing.T) {
	t.Parallel()
	_, client := newRedis(t)
	l := limiter.NewFixedWindowLimiter(client, testKeys())

	req := fixedWindowReq()
	req.Limit = 50
	req.ClientID = "race"

	allowed := hammer(t, l, req, 500)
	assert.Equal(t, int32(50), allowed, "exactly the limit must be admitted, never more")
}

func TestFixedWindow_SetsKeyTTLSoStateCannotLeak(t *testing.T) {
	t.Parallel()
	mr, client := newRedis(t)
	l := limiter.NewFixedWindowLimiter(client, testKeys())

	_, err := l.Allow(context.Background(), fixedWindowReq())
	require.NoError(t, err)

	keys := mr.Keys()
	require.Len(t, keys, 1)
	assert.Positive(t, mr.TTL(keys[0]), "every limiter key must expire, or Redis grows without bound")
}

func TestFixedWindow_PropagatesRedisFailure(t *testing.T) {
	t.Parallel()
	mr, client := newRedis(t)
	l := limiter.NewFixedWindowLimiter(client, testKeys())
	mr.Close() // simulate an unreachable Redis

	res, err := l.Allow(context.Background(), fixedWindowReq())
	require.Error(t, err, "an unreachable Redis must surface as an error, not a silent allow")
	assert.Nil(t, res)
}

func TestFixedWindow_RespectsContextCancellation(t *testing.T) {
	t.Parallel()
	_, client := newRedis(t)
	l := limiter.NewFixedWindowLimiter(client, testKeys())

	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	_, err := l.Allow(ctx, fixedWindowReq())
	require.Error(t, err)
}

func TestFixedWindow_Name(t *testing.T) {
	t.Parallel()
	_, client := newRedis(t)
	assert.Equal(t, "fixed_window", limiter.NewFixedWindowLimiter(client, testKeys()).Name())
}
