// Package fallback provides the in-memory limiter that takes over when Redis
// is unreachable.
//
// The fallback is deliberately per-instance: it trades the global accuracy of
// the shared Redis state for availability. With N instances behind a load
// balancer the effective ceiling during an outage is up to N times the
// configured limit, which is a bounded, documented degradation rather than an
// outright outage or a total block.
package fallback

import (
	"context"
	"math"
	"sync"
	"time"

	"rate-limiter/internal/limiter"
)

// bucket is one client's token bucket. Tokens accrue lazily from elapsed time,
// so there is no background refill work proportional to the number of clients.
type bucket struct {
	tokens   float64
	last     time.Time
	capacity float64
	rate     float64 // tokens per second
}

// LocalLimiter is a bounded, sharded, in-memory token bucket limiter.
//
// Sharding spreads lock contention across CPUs: a single mutex in front of one
// map serialises every request in the process, which is exactly the wrong
// behaviour during an outage when throughput matters most.
type LocalLimiter struct {
	shards        []*shard
	mask          uint64
	maxEntries    int
	nowFunc       func() time.Time
	sweepInterval time.Duration

	stopOnce sync.Once
	stopCh   chan struct{}
	wg       sync.WaitGroup
}

type shard struct {
	mu      sync.Mutex
	entries map[string]*bucket
}

// Option customises a LocalLimiter.
type Option func(*LocalLimiter)

// WithMaxEntries bounds total tracked clients. Once the bound is reached a
// shard evicts its stalest entries, so a spray of unique client IDs during an
// outage cannot exhaust memory.
func WithMaxEntries(n int) Option {
	return func(l *LocalLimiter) {
		if n > 0 {
			l.maxEntries = n
		}
	}
}

// WithNowFunc overrides the clock, for deterministic tests.
func WithNowFunc(f func() time.Time) Option {
	return func(l *LocalLimiter) {
		if f != nil {
			l.nowFunc = f
		}
	}
}

// WithSweepInterval sets how often expired buckets are reclaimed. A
// non-positive value disables the sweeper.
func WithSweepInterval(d time.Duration) Option {
	return func(l *LocalLimiter) { l.sweepInterval = d }
}

// NewLocalLimiter builds an in-memory limiter. Call Close to stop its sweeper.
func NewLocalLimiter(opts ...Option) *LocalLimiter {
	const shardCount = 64 // power of two, so the mask below is valid
	l := &LocalLimiter{
		shards:        make([]*shard, shardCount),
		mask:          shardCount - 1,
		maxEntries:    100_000,
		nowFunc:       time.Now,
		sweepInterval: 30 * time.Second,
		stopCh:        make(chan struct{}),
	}
	for _, o := range opts {
		o(l)
	}
	for i := range l.shards {
		l.shards[i] = &shard{entries: make(map[string]*bucket)}
	}
	if l.sweepInterval > 0 {
		l.wg.Add(1)
		go l.sweepLoop()
	}
	return l
}

// Name implements limiter.Limiter.
func (l *LocalLimiter) Name() string { return "local_token_bucket" }

// Close stops the sweeper goroutine. It is safe to call more than once.
func (l *LocalLimiter) Close() error {
	l.stopOnce.Do(func() { close(l.stopCh) })
	l.wg.Wait()
	return nil
}

func (l *LocalLimiter) sweepLoop() {
	defer l.wg.Done()
	t := time.NewTicker(l.sweepInterval)
	defer t.Stop()
	for {
		select {
		case <-l.stopCh:
			return
		case <-t.C:
			l.sweep()
		}
	}
}

// sweep drops buckets that have refilled to capacity: a full bucket is
// indistinguishable from one that has never been seen, so forgetting it is
// free.
func (l *LocalLimiter) sweep() {
	now := l.nowFunc()
	for _, s := range l.shards {
		s.mu.Lock()
		for k, b := range s.entries {
			if b.refill(now) >= b.capacity {
				delete(s.entries, k)
			}
		}
		s.mu.Unlock()
	}
}

// Len reports the number of tracked buckets. Exposed for tests and metrics.
func (l *LocalLimiter) Len() int {
	n := 0
	for _, s := range l.shards {
		s.mu.Lock()
		n += len(s.entries)
		s.mu.Unlock()
	}
	return n
}

// refill advances the bucket to now and returns the token count. The caller
// must hold the shard lock.
func (b *bucket) refill(now time.Time) float64 {
	elapsed := now.Sub(b.last).Seconds()
	if elapsed > 0 {
		b.tokens = math.Min(b.capacity, b.tokens+elapsed*b.rate)
		b.last = now
	}
	return b.tokens
}

// params derives a capacity and refill rate from whichever fields the route
// populated.
//
// This is the fix for the original defect: the previous implementation read
// only req.Limit, which is zero for token_bucket and leaky_bucket routes, so
// during a Redis outage those routes denied 100% of traffic.
func params(req limiter.CheckRequest) (capacity, rate float64, ok bool) {
	switch {
	case req.Capacity > 0 && req.RefillPerSecond > 0:
		// Bucket-shaped route: mirror its own parameters.
		return float64(req.Capacity), req.RefillPerSecond, true
	case req.Limit > 0 && req.WindowSeconds > 0:
		// Windowed route: a bucket of `limit` tokens refilling over one full
		// window has the same long-run rate as the window it stands in for,
		// and it degrades more smoothly at the boundary.
		return float64(req.Limit), float64(req.Limit) / float64(req.WindowSeconds), true
	case req.Limit > 0:
		return float64(req.Limit), float64(req.Limit), true
	default:
		// Nothing usable to limit on. Admit rather than deny: the fallback
		// exists to keep traffic flowing, and config validation is what
		// catches genuinely broken routes.
		return 0, 0, false
	}
}

func (l *LocalLimiter) shardFor(key string) *shard {
	// FNV-1a, inlined to avoid allocating a hash object per request.
	var h uint64 = 14695981039346656037
	for i := 0; i < len(key); i++ {
		h ^= uint64(key[i])
		h *= 1099511628211
	}
	return l.shards[h&l.mask]
}

// Allow implements limiter.Limiter. It never returns an error: the fallback is
// the last line of defence and must always produce a decision.
func (l *LocalLimiter) Allow(_ context.Context, req limiter.CheckRequest) (*limiter.Result, error) {
	capacity, rate, ok := params(req)
	if !ok {
		return &limiter.Result{
			Allowed: true, Remaining: 0, Limit: 0, Source: limiter.SourceFallback,
		}, nil
	}

	key := req.RouteID + "\x00" + req.ClientID
	now := l.nowFunc()
	s := l.shardFor(key)

	s.mu.Lock()
	b, exists := s.entries[key]
	if !exists {
		// A brand-new client starts full, matching the Redis-backed buckets.
		if len(s.entries) >= l.perShardCap() {
			s.evictLocked(now)
		}
		b = &bucket{tokens: capacity, last: now, capacity: capacity, rate: rate}
		s.entries[key] = b
	} else if b.capacity != capacity || b.rate != rate {
		// Config reloaded under us: rescale rather than reset, so a reload
		// cannot hand every client a fresh full bucket.
		b.refill(now)
		b.tokens = math.Min(b.tokens, capacity)
		b.capacity, b.rate = capacity, rate
	}

	tokens := b.refill(now)
	allowed := tokens >= 1
	if allowed {
		b.tokens = tokens - 1
		tokens = b.tokens
	}
	remaining := int(tokens)
	s.mu.Unlock()

	res := &limiter.Result{
		Allowed:   allowed,
		Remaining: remaining,
		Limit:     int(capacity),
		Source:    limiter.SourceFallback,
	}
	if rate > 0 {
		res.ResetAfter = time.Duration((capacity - tokens) / rate * float64(time.Second))
		if !allowed {
			res.RetryAfter = time.Duration((1 - tokens) / rate * float64(time.Second))
		}
	}
	return res, nil
}

func (l *LocalLimiter) perShardCap() int {
	n := l.maxEntries / len(l.shards)
	if n < 1 {
		n = 1
	}
	return n
}

// evictLocked reclaims space in a full shard. It first drops buckets that have
// already refilled (free to forget), and only if that frees nothing does it
// drop the single stalest entry. The caller must hold the shard lock.
func (s *shard) evictLocked(now time.Time) {
	freed := 0
	for k, b := range s.entries {
		if b.refill(now) >= b.capacity {
			delete(s.entries, k)
			freed++
		}
	}
	if freed > 0 {
		return
	}
	var oldestKey string
	var oldest time.Time
	first := true
	for k, b := range s.entries {
		if first || b.last.Before(oldest) {
			oldestKey, oldest, first = k, b.last, false
		}
	}
	if !first {
		delete(s.entries, oldestKey)
	}
}
