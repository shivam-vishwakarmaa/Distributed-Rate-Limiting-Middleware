package limiter

import (
	"context"
	crand "crypto/rand"
	_ "embed"
	"encoding/binary"
	"encoding/hex"
	"math/rand"
	"sync"
	"time"

	"github.com/redis/go-redis/v9"
)

//go:embed scripts/sliding_window_log.lua
var slidingWindowLogScript string

const nameSlidingWindowLog = "sliding_window_log"

// SlidingWindowLogLimiter records a timestamp per admitted request, giving an
// exact sliding window with no boundary burst. Memory scales with the number
// of requests in the window, so it suits low-limit, high-value routes.
type SlidingWindowLogLimiter struct {
	client  redis.Scripter
	script  *redis.Script
	keys    KeyBuilder
	nowFunc func() time.Time

	// Sorted-set members must be unique or concurrent requests landing on the
	// same millisecond would collapse into one entry and silently raise the
	// effective limit. A per-limiter PRNG avoids a syscall per request.
	randMu sync.Mutex
	rand   *rand.Rand
}

// NewSlidingWindowLogLimiter builds a sliding window log limiter.
func NewSlidingWindowLogLimiter(client redis.Scripter, keys KeyBuilder) *SlidingWindowLogLimiter {
	var seed [8]byte
	if _, err := crand.Read(seed[:]); err != nil {
		binary.LittleEndian.PutUint64(seed[:], uint64(time.Now().UnixNano()))
	}
	return &SlidingWindowLogLimiter{
		client:  client,
		script:  redis.NewScript(slidingWindowLogScript),
		keys:    keys,
		nowFunc: time.Now,
		rand:    rand.New(rand.NewSource(int64(binary.LittleEndian.Uint64(seed[:])))),
	}
}

// SetNowFunc overrides the clock. Tests use it to advance time deterministically.
func (l *SlidingWindowLogLimiter) SetNowFunc(f func() time.Time) { l.nowFunc = f }

// Name implements Limiter.
func (l *SlidingWindowLogLimiter) Name() string { return nameSlidingWindowLog }

func (l *SlidingWindowLogLimiter) uniqueSuffix() string {
	var b [8]byte
	l.randMu.Lock()
	v := l.rand.Uint64()
	l.randMu.Unlock()
	binary.LittleEndian.PutUint64(b[:], v)
	return hex.EncodeToString(b[:])
}

// Allow implements Limiter.
func (l *SlidingWindowLogLimiter) Allow(ctx context.Context, req CheckRequest) (*Result, error) {
	key := l.keys.Build(nameSlidingWindowLog, req.RouteID, req.ClientID)
	nowMs := l.nowFunc().UnixMilli()
	windowMs := int64(req.WindowSeconds) * 1000

	raw, err := l.script.Run(ctx, l.client, []string{key},
		nowMs, windowMs, req.Limit, l.uniqueSuffix()).Result()
	if err != nil {
		return nil, err
	}
	allowed, count, resetMs, err := parseTriple(raw)
	if err != nil {
		return nil, err
	}

	reset := time.Duration(resetMs) * time.Millisecond
	res := &Result{
		Allowed:    allowed == 1,
		Remaining:  clampNonNegative(req.Limit - int(count)),
		Limit:      req.Limit,
		ResetAfter: reset,
		Source:     SourceRedis,
	}
	if !res.Allowed {
		res.RetryAfter = reset
	}
	return res, nil
}
