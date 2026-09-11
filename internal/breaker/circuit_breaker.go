// Package breaker wraps a primary limiter in a circuit breaker that sheds a
// failing Redis and degrades to an in-memory fallback.
//
// State machine:
//
//	closed --(failures >= failureThreshold)--> open
//	open   --(openDuration elapsed)---------> half-open
//	half-open --(successThreshold probes ok)-> closed
//	half-open --(any probe fails)-----------> open
//
// While open, no request touches Redis at all: that is the point. A dead
// Redis would otherwise cost every request a dial timeout, turning a
// dependency outage into a latency outage for the whole service.
package breaker

import (
	"context"
	"sync"
	"time"

	"rate-limiter/internal/limiter"
)

// State is a circuit breaker state.
type State string

const (
	StateClosed   State = "closed"
	StateOpen     State = "open"
	StateHalfOpen State = "half_open"
)

// Numeric renders the state for a Prometheus gauge.
func (s State) Numeric() float64 {
	switch s {
	case StateHalfOpen:
		return 1
	case StateOpen:
		return 2
	default:
		return 0
	}
}

// TransitionFunc is notified on every state change. It is called without the
// breaker lock held, so it may safely log or emit metrics.
type TransitionFunc func(name string, from, to State)

// Stats is a point-in-time snapshot, for health endpoints and tests.
type Stats struct {
	State      State
	Failures   int
	Successes  int
	LastChange time.Time
}

// CircuitBreaker routes rate limit checks to a primary limiter, falling back
// to a secondary one while the primary is judged unhealthy.
type CircuitBreaker struct {
	name             string
	primary          limiter.Limiter
	fallback         limiter.Limiter
	failureThreshold int
	successThreshold int
	openDuration     time.Duration
	onTransition     TransitionFunc
	nowFunc          func() time.Time

	mu         sync.Mutex
	state      State
	failures   int
	successes  int
	openedAt   time.Time
	lastChange time.Time
	// probing is true while a half-open trial request is in flight. It limits
	// the breaker to one probe at a time, so a recovering Redis is not
	// stampeded by every concurrent request the moment the timer expires.
	probing bool
	// pending holds transitions recorded under the lock, to be reported once
	// the caller has released it.
	pending []transition
}

// Option customises a CircuitBreaker.
type Option func(*CircuitBreaker)

// WithTransitionHook installs a state-change callback.
func WithTransitionHook(f TransitionFunc) Option {
	return func(cb *CircuitBreaker) { cb.onTransition = f }
}

// WithNowFunc overrides the clock, for deterministic tests.
func WithNowFunc(f func() time.Time) Option {
	return func(cb *CircuitBreaker) {
		if f != nil {
			cb.nowFunc = f
		}
	}
}

// WithSuccessThreshold sets how many consecutive half-open probes must succeed
// before the circuit closes.
func WithSuccessThreshold(n int) Option {
	return func(cb *CircuitBreaker) {
		if n > 0 {
			cb.successThreshold = n
		}
	}
}

// New builds a circuit breaker around primary, degrading to fallback.
func New(name string, primary, fallback limiter.Limiter, failureThreshold, openDurationSec int, opts ...Option) *CircuitBreaker {
	if failureThreshold <= 0 {
		failureThreshold = 5
	}
	if openDurationSec <= 0 {
		openDurationSec = 10
	}
	cb := &CircuitBreaker{
		name:             name,
		primary:          primary,
		fallback:         fallback,
		failureThreshold: failureThreshold,
		successThreshold: 1,
		openDuration:     time.Duration(openDurationSec) * time.Second,
		nowFunc:          time.Now,
		state:            StateClosed,
	}
	for _, o := range opts {
		o(cb)
	}
	cb.lastChange = cb.nowFunc()
	return cb
}

// NewCircuitBreaker preserves the constructor signature used by earlier versions.
func NewCircuitBreaker(name string, primary, fallback limiter.Limiter, failureThreshold, openDurationSec int) *CircuitBreaker {
	return New(name, primary, fallback, failureThreshold, openDurationSec)
}

// Name returns the breaker's identifier (the algorithm it guards).
func (cb *CircuitBreaker) Name() string { return cb.name }

// State reports the current state, accounting for an elapsed open timer.
func (cb *CircuitBreaker) State() State {
	cb.mu.Lock()
	defer cb.mu.Unlock()
	return cb.currentLocked()
}

// Stats returns a snapshot of the breaker's internals.
func (cb *CircuitBreaker) Stats() Stats {
	cb.mu.Lock()
	defer cb.mu.Unlock()
	return Stats{
		State:      cb.currentLocked(),
		Failures:   cb.failures,
		Successes:  cb.successes,
		LastChange: cb.lastChange,
	}
}

// currentLocked promotes open to half-open once the cooldown has elapsed. The
// promotion is a real state write, not a computed view, so that exactly one
// transition is observed and reported.
func (cb *CircuitBreaker) currentLocked() State {
	if cb.state == StateOpen && cb.nowFunc().Sub(cb.openedAt) >= cb.openDuration {
		cb.transitionLocked(StateHalfOpen)
	}
	return cb.state
}

// pendingTransitions is drained by the caller after unlocking, so hooks never
// run under the breaker lock.
func (cb *CircuitBreaker) transitionLocked(to State) {
	if cb.state == to {
		return
	}
	from := cb.state
	cb.state = to
	cb.lastChange = cb.nowFunc()
	switch to {
	case StateOpen:
		cb.openedAt = cb.nowFunc()
		cb.successes = 0
		cb.probing = false
	case StateHalfOpen:
		cb.successes = 0
		cb.probing = false
	case StateClosed:
		cb.failures = 0
		cb.successes = 0
		cb.probing = false
	}
	cb.pending = append(cb.pending, transition{from: from, to: to})
}

type transition struct{ from, to State }

// flush runs queued hooks outside the lock.
func (cb *CircuitBreaker) flush(pending []transition) {
	if cb.onTransition == nil {
		return
	}
	for _, t := range pending {
		cb.onTransition(cb.name, t.from, t.to)
	}
}

// takePendingLocked removes and returns queued transitions.
func (cb *CircuitBreaker) takePendingLocked() []transition {
	if len(cb.pending) == 0 {
		return nil
	}
	out := cb.pending
	cb.pending = nil
	return out
}

// Allow runs the check through the primary limiter when the circuit permits,
// and through the fallback otherwise. It returns an error only if the fallback
// itself fails.
func (cb *CircuitBreaker) Allow(ctx context.Context, req limiter.CheckRequest) (*limiter.Result, error) {
	usePrimary, pending := cb.beforeCall()
	cb.flush(pending)

	if !usePrimary {
		return cb.fallback.Allow(ctx, req)
	}

	res, err := cb.primary.Allow(ctx, req)

	pending = cb.afterCall(err == nil)
	cb.flush(pending)

	if err != nil {
		return cb.fallback.Allow(ctx, req)
	}
	return res, nil
}

// beforeCall decides whether this request may touch the primary limiter.
func (cb *CircuitBreaker) beforeCall() (usePrimary bool, pending []transition) {
	cb.mu.Lock()
	defer cb.mu.Unlock()

	switch cb.currentLocked() {
	case StateClosed:
		usePrimary = true
	case StateOpen:
		usePrimary = false
	case StateHalfOpen:
		// Exactly one probe in flight at a time; everyone else keeps using the
		// fallback until the probe reports back.
		if !cb.probing {
			cb.probing = true
			usePrimary = true
		}
	}
	return usePrimary, cb.takePendingLocked()
}

// afterCall records the outcome of a primary call and advances the state
// machine.
func (cb *CircuitBreaker) afterCall(success bool) []transition {
	cb.mu.Lock()
	defer cb.mu.Unlock()

	wasProbe := cb.state == StateHalfOpen && cb.probing
	if wasProbe {
		cb.probing = false
	}

	if success {
		switch cb.state {
		case StateHalfOpen:
			cb.successes++
			if cb.successes >= cb.successThreshold {
				cb.transitionLocked(StateClosed)
			}
		case StateClosed:
			// Consecutive-failure semantics: one success clears the tally, so
			// a slow trickle of unrelated errors never accumulates into a trip.
			cb.failures = 0
		}
	} else {
		cb.failures++
		switch cb.state {
		case StateClosed:
			if cb.failures >= cb.failureThreshold {
				cb.transitionLocked(StateOpen)
			}
		case StateHalfOpen:
			cb.transitionLocked(StateOpen)
		}
	}
	return cb.takePendingLocked()
}
