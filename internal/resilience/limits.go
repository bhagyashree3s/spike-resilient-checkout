package resilience

import (
	"context"
	"errors"
	"math/rand/v2"
	"sync"
	"time"
)

// ErrBulkheadFull is returned when no slot is free. We fail fast instead of
// queueing: a queue in front of a slow dependency is how a 300 ms p99 became 25 s.
var ErrBulkheadFull = errors.New("bulkhead full")

// Bulkhead caps concurrent calls to one dependency so it can't take every
// goroutine, connection and file descriptor in the process with it.
type Bulkhead struct{ slots chan struct{} }

func NewBulkhead(max int) *Bulkhead { return &Bulkhead{slots: make(chan struct{}, max)} }

// TryAcquire takes a slot if one is free right now.
func (b *Bulkhead) TryAcquire() bool {
	select {
	case b.slots <- struct{}{}:
		return true
	default:
		return false
	}
}

func (b *Bulkhead) Release()      { <-b.slots }
func (b *Bulkhead) InUse() int    { return len(b.slots) }
func (b *Bulkhead) Capacity() int { return cap(b.slots) }

// ErrRateLimited is returned when the token bucket is empty.
var ErrRateLimited = errors.New("rate limited")

// TokenBucket keeps our call rate under a dependency's quota (e.g. the PSP's
// requests/sec limit), so we shed locally instead of collecting 429s.
type TokenBucket struct {
	mu     sync.Mutex
	rate   float64 // tokens per second
	burst  float64
	tokens float64
	last   time.Time
}

func NewTokenBucket(ratePerSec float64, burst int) *TokenBucket {
	return &TokenBucket{rate: ratePerSec, burst: float64(burst), tokens: float64(burst), last: time.Now()}
}

func (t *TokenBucket) Allow() bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	now := time.Now()
	t.tokens += now.Sub(t.last).Seconds() * t.rate
	if t.tokens > t.burst {
		t.tokens = t.burst
	}
	t.last = now
	if t.tokens < 1 {
		return false
	}
	t.tokens--
	return true
}

// Backoff returns the delay before retry number attempt (0-based) using
// "full jitter": uniform in [0, min(cap, base*2^attempt)]. Full jitter spreads
// retries out so a burst of failures doesn't come back as a synchronized wave.
func Backoff(attempt int, base, max time.Duration) time.Duration {
	if attempt > 30 {
		attempt = 30
	}
	ceiling := base << attempt
	if ceiling <= 0 || ceiling > max {
		ceiling = max
	}
	return time.Duration(rand.Int64N(int64(ceiling) + 1))
}

// Sleep waits for d or until ctx is done.
func Sleep(ctx context.Context, d time.Duration) error {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-t.C:
		return nil
	}
}
