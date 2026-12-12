package resilience

import (
	"testing"
	"time"
)

type fakeClock struct{ t time.Time }

func (c *fakeClock) now() time.Time      { return c.t }
func (c *fakeClock) add(d time.Duration) { c.t = c.t.Add(d) }

func newTestBreaker() (*Breaker, *fakeClock) {
	clk := &fakeClock{t: time.Unix(0, 0)}
	b := NewBreaker(BreakerConfig{WindowSize: 20, MinRequests: 10, FailureRatio: 0.5, OpenFor: 5 * time.Second, HalfOpenMax: 1})
	b.now = clk.now
	return b, clk
}

func TestBreakerTripsOnFailureRatio(t *testing.T) {
	b, _ := newTestBreaker()
	for i := 0; i < 10; i++ {
		if err := b.Allow(); err != nil {
			t.Fatalf("call %d rejected while closed", i)
		}
		b.Done(i%2 == 0) // 50% failures
	}
	if b.State() != Open {
		t.Fatalf("want open, got %s", b.State())
	}
	if err := b.Allow(); err != ErrOpen {
		t.Fatalf("want ErrOpen, got %v", err)
	}
}

func TestBreakerDoesNotTripOnSmallSample(t *testing.T) {
	b, _ := newTestBreaker()
	for i := 0; i < 5; i++ {
		_ = b.Allow()
		b.Done(false)
	}
	if b.State() != Closed {
		t.Fatalf("tripped on %d requests, want min 10", 5)
	}
}

func TestBreakerHalfOpenProbe(t *testing.T) {
	b, clk := newTestBreaker()
	for i := 0; i < 10; i++ {
		_ = b.Allow()
		b.Done(false)
	}
	clk.add(6 * time.Second)
	if b.State() != HalfOpen {
		t.Fatalf("want half-open after OpenFor, got %s", b.State())
	}
	if err := b.Allow(); err != nil {
		t.Fatal("first probe should be allowed")
	}
	if err := b.Allow(); err != ErrOpen {
		t.Fatal("second concurrent probe should be rejected (HalfOpenMax=1)")
	}
	b.Done(true)
	if b.State() != Closed {
		t.Fatalf("successful probe should close, got %s", b.State())
	}
}

func TestBreakerFailedProbeReopens(t *testing.T) {
	b, clk := newTestBreaker()
	for i := 0; i < 10; i++ {
		_ = b.Allow()
		b.Done(false)
	}
	clk.add(6 * time.Second)
	_ = b.Allow()
	b.Done(false)
	if b.State() != Open {
		t.Fatalf("failed probe should reopen, got %s", b.State())
	}
}

// Regression test for a load-test finding: with a time window, a long run of
// successes before an outage kept the breaker closed for ~10 s. Over the last
// N calls it must trip within N*FailureRatio failures, however busy it was.
func TestBreakerTripsFastAfterManySuccesses(t *testing.T) {
	b := NewBreaker(BreakerConfig{WindowSize: 100, MinRequests: 20, FailureRatio: 0.5, OpenFor: time.Minute})
	for i := 0; i < 10000; i++ {
		_ = b.Allow()
		b.Done(true)
	}
	failures := 0
	for b.State() == Closed {
		if err := b.Allow(); err != nil {
			t.Fatal(err)
		}
		b.Done(false)
		failures++
		if failures > 100 {
			t.Fatal("breaker still closed after 100 consecutive failures")
		}
	}
	if failures > 50 {
		t.Fatalf("tripped after %d failures, want <= 50 (WindowSize 100 x ratio 0.5)", failures)
	}
}

func TestBreakerWindowForgetsOldFailures(t *testing.T) {
	b := NewBreaker(BreakerConfig{WindowSize: 10, MinRequests: 10, FailureRatio: 0.5, OpenFor: time.Minute})
	for i := 0; i < 4; i++ { // 4 failures...
		_ = b.Allow()
		b.Done(false)
	}
	for i := 0; i < 100; i++ { // ...pushed out of the window by successes
		_ = b.Allow()
		b.Done(true)
	}
	for i := 0; i < 4; i++ { // 4 new failures in a window of 10: 40% < 50%
		_ = b.Allow()
		b.Done(false)
	}
	if b.State() != Closed {
		t.Fatalf("old failures should have left the window; got %s", b.State())
	}
}

func TestBulkheadFailsFast(t *testing.T) {
	bh := NewBulkhead(2)
	if !bh.TryAcquire() || !bh.TryAcquire() {
		t.Fatal("first two acquires should succeed")
	}
	if bh.TryAcquire() {
		t.Fatal("third acquire should fail fast")
	}
	bh.Release()
	if !bh.TryAcquire() {
		t.Fatal("acquire after release should succeed")
	}
}

func TestBackoffIsBounded(t *testing.T) {
	for attempt := 0; attempt < 40; attempt++ {
		d := Backoff(attempt, 100*time.Millisecond, 2*time.Second)
		if d < 0 || d > 2*time.Second {
			t.Fatalf("attempt %d: backoff %v out of [0, 2s]", attempt, d)
		}
	}
}
