// Package resilience holds the small primitives used around every remote call:
// a circuit breaker, a bulkhead, a token-bucket rate limiter and full-jitter
// backoff.
// They are hand-written (not a library) so the behaviour is easy to read and test.
package resilience

import (
	"errors"
	"sync"
	"time"
)

// ErrOpen is returned when the breaker rejects a call without attempting it.
var ErrOpen = errors.New("circuit breaker open")

type State int

const (
	Closed State = iota
	Open
	HalfOpen
)

func (s State) String() string {
	switch s {
	case Closed:
		return "closed"
	case Open:
		return "open"
	default:
		return "half-open"
	}
}

// BreakerConfig controls when the breaker trips.
type BreakerConfig struct {
	WindowSize   int           // judge the last N calls
	MinRequests  int           // don't trip on tiny samples
	FailureRatio float64       // trip when failures / calls in the window >= this
	OpenFor      time.Duration // how long to reject before probing
	HalfOpenMax  int           // concurrent probe calls allowed while half-open
}

// Breaker is a circuit breaker over a count-based sliding window: it judges
// the outcomes of the last N calls, not of a time window.
//
// A time window reacts slowest exactly when traffic is highest: if 2,500
// successes landed in the current 10 s window before the dependency failed,
// failures can't reach 50% until the window resets. Load-testing on a fast
// machine showed that (the breaker took ~10 s to open). Over the last N calls,
// the breaker trips after at most N*FailureRatio failures, at any traffic level.
//
// Callers use Allow() before the call and Done(success) after it. A call that
// never reached the dependency (rejected by a bulkhead, rate limiter, ...) must
// not be reported: it says nothing about the dependency's health.
type Breaker struct {
	cfg BreakerConfig
	now func() time.Time

	mu       sync.Mutex
	state    State
	ring     []bool // true = failure; the last WindowSize outcomes
	next     int    // ring index for the next outcome
	count    int    // outcomes in the ring (<= WindowSize)
	failures int    // failures in the ring
	openedAt time.Time
	probes   int // in-flight probes while half-open
	onChange func(State)
	pending  []State // transitions to report after mu is released

	notifyMu sync.Mutex // keeps callbacks in transition order
}

func NewBreaker(cfg BreakerConfig) *Breaker {
	if cfg.WindowSize <= 0 {
		cfg.WindowSize = 100
	}
	if cfg.MinRequests <= 0 {
		cfg.MinRequests = 20
	}
	if cfg.FailureRatio <= 0 {
		cfg.FailureRatio = 0.5
	}
	if cfg.OpenFor <= 0 {
		cfg.OpenFor = 5 * time.Second
	}
	if cfg.HalfOpenMax <= 0 {
		cfg.HalfOpenMax = 3
	}
	if cfg.MinRequests > cfg.WindowSize {
		cfg.MinRequests = cfg.WindowSize
	}
	return &Breaker{cfg: cfg, now: time.Now, ring: make([]bool, cfg.WindowSize)}
}

// OnStateChange registers a callback (used for metrics).
func (b *Breaker) OnStateChange(f func(State)) {
	b.mu.Lock()
	b.onChange = f
	b.mu.Unlock()
}

func (b *Breaker) State() State {
	b.mu.Lock()
	b.advance()
	s := b.state
	b.unlockAndNotify()
	return s
}

// unlockAndNotify releases mu, then reports state changes in order.
func (b *Breaker) unlockAndNotify() {
	changes, f := b.pending, b.onChange
	b.pending = nil
	b.notifyMu.Lock()
	b.mu.Unlock()
	defer b.notifyMu.Unlock()
	if f != nil {
		for _, s := range changes {
			f(s)
		}
	}
}

// Allow reports whether a call may proceed. If it returns nil, the caller MUST
// call Done exactly once.
func (b *Breaker) Allow() error {
	b.mu.Lock()
	defer b.unlockAndNotify()
	b.advance()
	switch b.state {
	case Open:
		return ErrOpen
	case HalfOpen:
		if b.probes >= b.cfg.HalfOpenMax {
			return ErrOpen
		}
		b.probes++
	}
	return nil
}

// Done records the outcome of a call that Allow() let through.
func (b *Breaker) Done(success bool) {
	b.mu.Lock()
	defer b.unlockAndNotify()
	b.advance()
	switch b.state {
	case HalfOpen:
		b.probes--
		if success {
			b.setState(Closed)
		} else {
			b.setState(Open)
		}
	case Closed:
		b.record(!success)
		if b.count >= b.cfg.MinRequests &&
			float64(b.failures)/float64(b.count) >= b.cfg.FailureRatio {
			b.setState(Open)
		}
	case Open:
		// A slow call that started before we tripped; ignore.
	}
}

// record adds one outcome to the sliding window. Caller holds mu.
func (b *Breaker) record(failed bool) {
	if b.count == len(b.ring) {
		if b.ring[b.next] {
			b.failures--
		}
	} else {
		b.count++
	}
	b.ring[b.next] = failed
	if failed {
		b.failures++
	}
	b.next = (b.next + 1) % len(b.ring)
}

func (b *Breaker) resetWindow() {
	for i := range b.ring {
		b.ring[i] = false
	}
	b.next, b.count, b.failures = 0, 0, 0
}

// advance moves time-based transitions forward. Caller holds mu.
func (b *Breaker) advance() {
	if b.state == Open && b.now().Sub(b.openedAt) >= b.cfg.OpenFor {
		b.setState(HalfOpen)
	}
}

func (b *Breaker) setState(s State) {
	if b.state == s {
		return
	}
	b.state = s
	now := b.now()
	switch s {
	case Open:
		b.openedAt = now
	case Closed:
		b.resetWindow()
	case HalfOpen:
		b.probes = 0
	}
	b.pending = append(b.pending, s)
}
