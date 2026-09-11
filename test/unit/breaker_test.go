package unit

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"rate-limiter/internal/breaker"
	"rate-limiter/internal/limiter"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestBreaker_StartsClosedAndUsesPrimary(t *testing.T) {
	t.Parallel()
	primary := newScriptedLimiter()
	fb := &allowAllLimiter{}
	cb := breaker.New("test", primary, fb, 3, 10)

	assert.Equal(t, breaker.StateClosed, cb.State())

	res, err := cb.Allow(context.Background(), limiter.CheckRequest{})
	require.NoError(t, err)
	assert.Equal(t, limiter.SourceRedis, res.Source)
	assert.Equal(t, 1, primary.Calls())
	assert.Equal(t, 0, fb.Calls(), "a healthy primary must never reach the fallback")
}

func TestBreaker_OpensAfterThresholdConsecutiveFailures(t *testing.T) {
	t.Parallel()
	primary := newErrLimiter()
	fb := &allowAllLimiter{}
	cb := breaker.New("test", primary, fb, 3, 10)
	ctx := context.Background()

	for i := 0; i < 2; i++ {
		res, err := cb.Allow(ctx, limiter.CheckRequest{})
		require.NoError(t, err, "a failing primary must still yield a decision via the fallback")
		assert.Equal(t, limiter.SourceFallback, res.Source)
		assert.Equal(t, breaker.StateClosed, cb.State(), "below threshold the circuit stays closed")
	}

	_, err := cb.Allow(ctx, limiter.CheckRequest{})
	require.NoError(t, err)
	assert.Equal(t, breaker.StateOpen, cb.State(), "the third consecutive failure trips the circuit")
}

// Once open, the whole point is that Redis is not touched at all: otherwise
// every request still pays a dial timeout and the outage becomes a latency
// outage for the entire service.
func TestBreaker_OpenCircuitStopsCallingPrimary(t *testing.T) {
	t.Parallel()
	primary := newErrLimiter()
	fb := &allowAllLimiter{}
	cb := breaker.New("test", primary, fb, 2, 10)
	ctx := context.Background()

	cb.Allow(ctx, limiter.CheckRequest{})
	cb.Allow(ctx, limiter.CheckRequest{})
	require.Equal(t, breaker.StateOpen, cb.State())

	callsWhenOpened := primary.Calls()
	for i := 0; i < 50; i++ {
		res, err := cb.Allow(ctx, limiter.CheckRequest{})
		require.NoError(t, err)
		assert.Equal(t, limiter.SourceFallback, res.Source)
	}
	assert.Equal(t, callsWhenOpened, primary.Calls(),
		"an open circuit must not issue a single call to the failing primary")
}

// A success clears the tally, so an occasional unrelated error never
// accumulates over hours into a spurious trip.
func TestBreaker_SuccessResetsFailureTally(t *testing.T) {
	t.Parallel()
	primary := newScriptedLimiter()
	cb := breaker.New("test", primary, &allowAllLimiter{}, 3, 10)
	ctx := context.Background()

	primary.SetFailing(true)
	cb.Allow(ctx, limiter.CheckRequest{})
	cb.Allow(ctx, limiter.CheckRequest{})
	require.Equal(t, breaker.StateClosed, cb.State())

	primary.SetFailing(false)
	cb.Allow(ctx, limiter.CheckRequest{})

	primary.SetFailing(true)
	cb.Allow(ctx, limiter.CheckRequest{})
	cb.Allow(ctx, limiter.CheckRequest{})
	assert.Equal(t, breaker.StateClosed, cb.State(),
		"the tally counts consecutive failures, so two after a success must not trip a threshold of three")
}

func TestBreaker_HalfOpensAfterCooldown(t *testing.T) {
	t.Parallel()
	clk := newClock()
	primary := newErrLimiter()
	cb := breaker.New("test", primary, &allowAllLimiter{}, 1, 10, breaker.WithNowFunc(clk.Now))

	cb.Allow(context.Background(), limiter.CheckRequest{})
	require.Equal(t, breaker.StateOpen, cb.State())

	clk.Advance(9 * time.Second)
	assert.Equal(t, breaker.StateOpen, cb.State(), "the circuit stays open for the full cooldown")

	clk.Advance(2 * time.Second)
	assert.Equal(t, breaker.StateHalfOpen, cb.State())
}

func TestBreaker_ClosesAfterSuccessThresholdProbes(t *testing.T) {
	t.Parallel()
	clk := newClock()
	primary := newScriptedLimiter()
	cb := breaker.New("test", primary, &allowAllLimiter{}, 1, 10,
		breaker.WithNowFunc(clk.Now), breaker.WithSuccessThreshold(2))
	ctx := context.Background()

	primary.SetFailing(true)
	cb.Allow(ctx, limiter.CheckRequest{})
	require.Equal(t, breaker.StateOpen, cb.State())

	clk.Advance(11 * time.Second)
	primary.SetFailing(false)

	_, err := cb.Allow(ctx, limiter.CheckRequest{})
	require.NoError(t, err)
	assert.Equal(t, breaker.StateHalfOpen, cb.State(), "one good probe is not yet enough")

	_, err = cb.Allow(ctx, limiter.CheckRequest{})
	require.NoError(t, err)
	assert.Equal(t, breaker.StateClosed, cb.State(), "the second good probe closes the circuit")
}

func TestBreaker_ReopensImmediatelyWhenProbeFails(t *testing.T) {
	t.Parallel()
	clk := newClock()
	primary := newErrLimiter()
	cb := breaker.New("test", primary, &allowAllLimiter{}, 1, 10, breaker.WithNowFunc(clk.Now))
	ctx := context.Background()

	cb.Allow(ctx, limiter.CheckRequest{})
	require.Equal(t, breaker.StateOpen, cb.State())

	clk.Advance(11 * time.Second)
	require.Equal(t, breaker.StateHalfOpen, cb.State())

	cb.Allow(ctx, limiter.CheckRequest{})
	assert.Equal(t, breaker.StateOpen, cb.State(),
		"a failed probe must reopen at once rather than waiting for the threshold again")
}

// A recovering Redis must not be stampeded: when the cooldown expires, only
// one request may probe it while everyone else keeps using the fallback.
func TestBreaker_HalfOpenAdmitsExactlyOneProbe(t *testing.T) {
	t.Parallel()
	clk := newClock()
	primary := newScriptedLimiter()
	cb := breaker.New("test", primary, &allowAllLimiter{}, 1, 10, breaker.WithNowFunc(clk.Now))
	ctx := context.Background()

	primary.SetFailing(true)
	cb.Allow(ctx, limiter.CheckRequest{})
	require.Equal(t, breaker.StateOpen, cb.State())
	callsBefore := primary.Calls()

	clk.Advance(11 * time.Second)
	primary.SetFailing(false)
	primary.Block() // hold the probe in flight

	var wg sync.WaitGroup
	var fallbackServed int32
	const concurrent = 100
	wg.Add(concurrent)
	for i := 0; i < concurrent; i++ {
		go func() {
			defer wg.Done()
			res, err := cb.Allow(ctx, limiter.CheckRequest{})
			if err == nil && res.Source == limiter.SourceFallback {
				atomic.AddInt32(&fallbackServed, 1)
			}
		}()
	}

	// Give the goroutines time to pile up behind the blocked probe.
	time.Sleep(100 * time.Millisecond)
	primary.Release()
	wg.Wait()

	assert.Equal(t, callsBefore+1, primary.Calls(),
		"exactly one probe may reach the recovering primary")
	assert.Equal(t, int32(concurrent-1), fallbackServed,
		"every other concurrent request must be served by the fallback")
}

func TestBreaker_ReportsTransitions(t *testing.T) {
	t.Parallel()
	clk := newClock()
	primary := newScriptedLimiter()

	var mu sync.Mutex
	var seen []string
	hook := func(name string, from, to breaker.State) {
		mu.Lock()
		defer mu.Unlock()
		seen = append(seen, string(from)+"->"+string(to))
	}

	cb := breaker.New("test", primary, &allowAllLimiter{}, 1, 10,
		breaker.WithNowFunc(clk.Now), breaker.WithTransitionHook(hook))
	ctx := context.Background()

	primary.SetFailing(true)
	cb.Allow(ctx, limiter.CheckRequest{})
	clk.Advance(11 * time.Second)
	primary.SetFailing(false)
	cb.Allow(ctx, limiter.CheckRequest{})

	mu.Lock()
	defer mu.Unlock()
	assert.Equal(t, []string{"closed->open", "open->half_open", "half_open->closed"}, seen)
}

func TestBreaker_StatsSnapshot(t *testing.T) {
	t.Parallel()
	primary := newErrLimiter()
	cb := breaker.New("test", primary, &allowAllLimiter{}, 5, 10)

	cb.Allow(context.Background(), limiter.CheckRequest{})
	st := cb.Stats()
	assert.Equal(t, breaker.StateClosed, st.State)
	assert.Equal(t, 1, st.Failures)
	assert.Equal(t, "test", cb.Name())
}

// Run with -race: the breaker is shared by every in-flight request, so any
// unsynchronised state would show up here.
func TestBreaker_ConcurrentAccessIsRaceFree(t *testing.T) {
	t.Parallel()
	primary := newScriptedLimiter()
	cb := breaker.New("test", primary, &allowAllLimiter{}, 5, 1)
	ctx := context.Background()

	var wg sync.WaitGroup
	stop := make(chan struct{})

	for i := 0; i < 16; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-stop:
					return
				default:
					cb.Allow(ctx, limiter.CheckRequest{})
					cb.State()
					cb.Stats()
				}
			}
		}()
	}
	// Flip health underneath the callers to force state churn.
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; ; i++ {
			select {
			case <-stop:
				return
			default:
				primary.SetFailing(i%2 == 0)
				time.Sleep(time.Millisecond)
			}
		}
	}()

	time.Sleep(300 * time.Millisecond)
	close(stop)
	wg.Wait()
}
