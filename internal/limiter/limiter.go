// Package limiter implements the rate limiting algorithms. Every Redis-backed
// algorithm runs as a single atomic Lua script so that the read-modify-write
// cycle cannot interleave across instances.
package limiter

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"strings"
	"time"
)

// Source records which limiter produced a decision, so the middleware can
// report degraded (fallback) operation to clients and metrics.
type Source string

const (
	SourceRedis    Source = "redis"
	SourceFallback Source = "fallback"
)

// Result is the outcome of a single rate limit check.
type Result struct {
	// Allowed reports whether the request may proceed.
	Allowed bool
	// Remaining is the budget left after this request, floored at zero.
	Remaining int
	// Limit is the total budget the decision was made against.
	Limit int
	// RetryAfter is how long the caller should wait before retrying. It is
	// meaningful only when Allowed is false.
	RetryAfter time.Duration
	// ResetAfter is how long until the budget is fully replenished.
	ResetAfter time.Duration
	// Source records which limiter answered.
	Source Source
}

// CheckRequest carries every parameter the algorithms may need. Windowed
// algorithms read Limit and WindowSeconds; bucket algorithms read Capacity and
// RefillPerSecond.
type CheckRequest struct {
	RouteID         string
	ClientID        string
	Limit           int
	WindowSeconds   int
	Capacity        int
	RefillPerSecond float64
}

// Limiter decides whether a single request may proceed.
type Limiter interface {
	// Allow consumes one unit of budget and reports the decision. It returns a
	// non-nil error only when the decision could not be made at all (for
	// example Redis is unreachable); callers treat that as a signal to fall
	// back, never as a denial.
	Allow(ctx context.Context, req CheckRequest) (*Result, error)
	// Name identifies the algorithm for metrics and logs.
	Name() string
}

// KeyBuilder renders Redis keys for a limiter. Hashing bounds key length and
// keeps raw API keys out of the Redis keyspace, where they would otherwise be
// visible to anyone running KEYS or reading a memory dump.
type KeyBuilder struct {
	prefix string
	hash   bool
}

// NewKeyBuilder returns a KeyBuilder. An empty prefix defaults to "ratelimit".
func NewKeyBuilder(prefix string, hashClientIDs bool) KeyBuilder {
	if prefix == "" {
		prefix = "ratelimit"
	}
	return KeyBuilder{prefix: prefix, hash: hashClientIDs}
}

// Build renders the Redis key for one algorithm/route/client triple.
func (k KeyBuilder) Build(algorithm, routeID, clientID string) string {
	var sb strings.Builder
	sb.Grow(len(k.prefix) + len(algorithm) + len(routeID) + 64)
	sb.WriteString(k.prefix)
	sb.WriteByte(':')
	sb.WriteString(algorithm)
	sb.WriteByte(':')
	sb.WriteString(routeID)
	sb.WriteByte(':')
	sb.WriteString(k.Identity(clientID))
	return sb.String()
}

// Identity renders the client portion of a key, hashed when configured.
func (k KeyBuilder) Identity(clientID string) string {
	if !k.hash {
		return clientID
	}
	sum := sha256.Sum256([]byte(clientID))
	// 128 bits is far beyond collision risk for a rate limit keyspace and
	// halves the bytes Redis stores per key.
	return hex.EncodeToString(sum[:16])
}

// parseTriple converts a three-element reply (decision, budget, reset-ms).
func parseTriple(res any) (int64, int64, int64, error) {
	slice, ok := res.([]any)
	if !ok || len(slice) < 3 {
		return 0, 0, 0, fmt.Errorf("limiter: unexpected script result %T (%v)", res, res)
	}
	a, ok1 := slice[0].(int64)
	b, ok2 := slice[1].(int64)
	c, ok3 := slice[2].(int64)
	if !ok1 || !ok2 || !ok3 {
		return 0, 0, 0, fmt.Errorf("limiter: non-integer script result %v", slice)
	}
	return a, b, c, nil
}

func clampNonNegative(v int) int {
	if v < 0 {
		return 0
	}
	return v
}
