package unit

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"rate-limiter/internal/limiter"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/require"
)

// newRedis starts an isolated in-process Redis for one test. Using miniredis
// keeps the unit suite hermetic and parallel-safe; the integration suite
// covers the same algorithms against a real Redis server.
func newRedis(t *testing.T) (*miniredis.Miniredis, *redis.Client) {
	t.Helper()
	mr := miniredis.RunT(t)
	client := redis.NewClient(&redis.Options{
		Addr: mr.Addr(),
		// MaxRetries -1 disables client-side retries: 0 would mean "use the
		// default of 3", making every simulated outage three dials slower.
		MaxRetries: -1,
		// go-redis defaults PoolSize to 10*GOMAXPROCS per client with no
		// explicit value. With ~140 parallel tests each owning their own
		// client, that default fans out to thousands of concurrent sockets
		// and reliably exhausts Windows' ephemeral port range under `-race`
		// (which slows everything down and stretches connection lifetimes).
		// One test never needs more than a handful of connections.
		PoolSize:     4,
		MinIdleConns: 0,
	})
	t.Cleanup(func() { _ = client.Close() })
	return mr, client
}

// testKeys is the key builder used across the unit suite. Hashing is off so
// assertions can address keys by their readable form.
func testKeys() limiter.KeyBuilder { return limiter.NewKeyBuilder("test", false) }

// clock is a manually advanced clock for deterministic time-based tests.
type clock struct {
	mu sync.Mutex
	t  time.Time
}

func newClock() *clock {
	return &clock{t: time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)}
}

func (c *clock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.t
}

func (c *clock) Advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.t = c.t.Add(d)
}

// drain calls Allow n times and reports how many were admitted.
func drain(t *testing.T, l limiter.Limiter, req limiter.CheckRequest, n int) (allowed, denied int) {
	t.Helper()
	ctx := context.Background()
	for i := 0; i < n; i++ {
		res, err := l.Allow(ctx, req)
		require.NoError(t, err)
		if res.Allowed {
			allowed++
		} else {
			denied++
		}
	}
	return allowed, denied
}

// hammer runs Allow from n goroutines released simultaneously and reports how
// many were admitted. This is the check that the Lua scripts are genuinely
// atomic: a non-atomic read-modify-write overshoots the limit here.
func hammer(t *testing.T, l limiter.Limiter, req limiter.CheckRequest, n int) int32 {
	t.Helper()
	var allowed int32
	var mu sync.Mutex
	var wg sync.WaitGroup
	start := make(chan struct{})
	errs := make([]error, 0)

	wg.Add(n)
	for i := 0; i < n; i++ {
		go func() {
			defer wg.Done()
			<-start
			res, err := l.Allow(context.Background(), req)
			mu.Lock()
			defer mu.Unlock()
			if err != nil {
				errs = append(errs, err)
				return
			}
			if res.Allowed {
				allowed++
			}
		}()
	}
	close(start)
	wg.Wait()
	require.Empty(t, errs, "no Allow call should fail")
	return allowed
}

// errLimiter is a Limiter that always fails, standing in for an unreachable
// Redis.
type errLimiter struct {
	mu    sync.Mutex
	calls int
	err   error
}

func newErrLimiter() *errLimiter { return &errLimiter{err: errors.New("redis unreachable")} }

func (e *errLimiter) Name() string { return "err" }

func (e *errLimiter) Calls() int {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.calls
}

func (e *errLimiter) Allow(context.Context, limiter.CheckRequest) (*limiter.Result, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.calls++
	return nil, e.err
}

// scriptedLimiter returns a preset sequence of outcomes, so a test can drive a
// circuit breaker through an exact failure pattern.
type scriptedLimiter struct {
	mu      sync.Mutex
	fail    bool
	calls   int
	blockCh chan struct{}
}

func newScriptedLimiter() *scriptedLimiter { return &scriptedLimiter{} }

func (s *scriptedLimiter) SetFailing(v bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.fail = v
}

// Block makes every subsequent call wait until Release is called, so a test
// can hold a probe in flight and observe concurrent behaviour.
func (s *scriptedLimiter) Block() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.blockCh = make(chan struct{})
}

func (s *scriptedLimiter) Release() {
	s.mu.Lock()
	ch := s.blockCh
	s.blockCh = nil
	s.mu.Unlock()
	if ch != nil {
		close(ch)
	}
}

func (s *scriptedLimiter) Calls() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.calls
}

func (s *scriptedLimiter) Name() string { return "scripted" }

func (s *scriptedLimiter) Allow(context.Context, limiter.CheckRequest) (*limiter.Result, error) {
	s.mu.Lock()
	s.calls++
	fail := s.fail
	ch := s.blockCh
	s.mu.Unlock()

	if ch != nil {
		<-ch
	}
	if fail {
		return nil, errors.New("scripted failure")
	}
	return &limiter.Result{Allowed: true, Remaining: 1, Limit: 1, Source: limiter.SourceRedis}, nil
}

// allowAllLimiter stands in for a healthy fallback.
type allowAllLimiter struct {
	mu    sync.Mutex
	calls int
}

func (a *allowAllLimiter) Name() string { return "allow_all" }

func (a *allowAllLimiter) Calls() int {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.calls
}

func (a *allowAllLimiter) Allow(context.Context, limiter.CheckRequest) (*limiter.Result, error) {
	a.mu.Lock()
	a.calls++
	a.mu.Unlock()
	return &limiter.Result{Allowed: true, Remaining: 99, Limit: 100, Source: limiter.SourceFallback}, nil
}
