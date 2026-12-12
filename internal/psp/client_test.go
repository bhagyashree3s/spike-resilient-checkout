package psp

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"flashsale/internal/resilience"
)

func newClient(url string) *Client {
	return New(Config{
		BaseURL: url, Timeout: 200 * time.Millisecond, MaxInFlight: 10, RatePerSec: 1000,
		Breaker: resilience.BreakerConfig{MinRequests: 5, FailureRatio: 0.5, OpenFor: time.Minute},
	})
}

func TestOutcomeClassification(t *testing.T) {
	cases := []struct {
		name    string
		handler http.HandlerFunc
		want    Outcome
	}{
		{"success", func(w http.ResponseWriter, _ *http.Request) {
			w.Write([]byte(`{"id":"ch_1","status":"succeeded"}`))
		}, Succeeded},
		{"declined", func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(402)
			w.Write([]byte(`{"id":"ch_2","status":"declined","decline_code":"insufficient_funds"}`))
		}, Declined},
		{"rate limited is safe to treat as not charged", func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(429)
		}, NotAttempted},
		{"5xx is unknown, never failed", func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(500)
		}, Unknown},
		{"timeout is unknown, never failed", func(w http.ResponseWriter, _ *http.Request) {
			time.Sleep(400 * time.Millisecond)
		}, Unknown},
		{"in-progress duplicate is unknown", func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(409)
		}, Unknown},
		{"non-final status (pending / requires_action) is unknown, never declined", func(w http.ResponseWriter, _ *http.Request) {
			w.Write([]byte(`{"id":"ch_3","status":"pending"}`))
		}, Unknown},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			srv := httptest.NewServer(tc.handler)
			defer srv.Close()
			got := newClient(srv.URL).Charge(context.Background(), ChargeRequest{IdempotencyKey: "k", AmountMinor: 100, Currency: "INR"})
			if got.Outcome != tc.want {
				t.Fatalf("want %s, got %s (%s)", tc.want, got.Outcome, got.Reason)
			}
		})
	}
}

// net/http may transparently retry a request carrying an Idempotency-Key, so a
// connection error can follow an attempt that reached the PSP: Unknown.
func TestConnectionErrorIsUnknown(t *testing.T) {
	srv := httptest.NewServer(http.NotFoundHandler())
	url := srv.URL
	srv.Close() // nothing listening now
	got := newClient(url).Charge(context.Background(), ChargeRequest{IdempotencyKey: "k"})
	if got.Outcome != Unknown {
		t.Fatalf("want unknown, got %s (%s)", got.Outcome, got.Reason)
	}
}

func TestBreakerOpensAndStopsCalling(t *testing.T) {
	calls := 0
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		calls++
		w.WriteHeader(503)
	}))
	defer srv.Close()
	c := newClient(srv.URL)
	for i := 0; i < 20; i++ {
		c.Charge(context.Background(), ChargeRequest{IdempotencyKey: "k"})
	}
	if calls != 5 {
		t.Fatalf("breaker should open after 5 failed calls, PSP saw %d", calls)
	}
	got := c.Charge(context.Background(), ChargeRequest{IdempotencyKey: "k"})
	if got.Outcome != NotAttempted || got.Reason != "breaker_open" {
		t.Fatalf("want not_attempted/breaker_open, got %s/%s", got.Outcome, got.Reason)
	}
}

func TestDeclinesDoNotTripBreaker(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(402)
		w.Write([]byte(`{"id":"ch","status":"declined"}`))
	}))
	defer srv.Close()
	c := newClient(srv.URL)
	for i := 0; i < 20; i++ {
		c.Charge(context.Background(), ChargeRequest{IdempotencyKey: "k"})
	}
	if c.Breaker.State() != resilience.Closed {
		t.Fatalf("declines are a healthy PSP; breaker should stay closed, got %s", c.Breaker.State())
	}
}
