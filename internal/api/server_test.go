package api

import (
	"context"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

// Requests with a missing or malformed Idempotency-Key are rejected before
// they reach the reservation service (which is nil here on purpose).
func TestReserveRejectsBadIdempotencyKeys(t *testing.T) {
	srv := New(nil, nil, nil, Limits{Checkout: 1, Reserve: 1, Read: 1},
		func(context.Context) error { return nil }, "", slog.New(slog.NewTextHandler(io.Discard, nil))).Handler()

	cases := []struct {
		name, user, key string
	}{
		{"no user", "", "k1"},
		{"no key", "alice", ""},
		{"key too long", "alice", strings.Repeat("k", 129)},
		{"key with a space", "alice", "my key"},
		{"key with a control character", "alice", "k\x01"},
		{"non-ASCII key", "alice", "clé"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodPost, "/v1/events/drop-1/reservations", nil)
			if c.user != "" {
				req.Header.Set("X-User-ID", c.user)
			}
			if c.key != "" {
				req.Header.Set("Idempotency-Key", c.key)
			}
			rec := httptest.NewRecorder()
			srv.ServeHTTP(rec, req)
			if rec.Code != http.StatusBadRequest {
				t.Fatalf("got %d, want 400: %s", rec.Code, rec.Body.String())
			}
		})
	}
}

func TestValidKey(t *testing.T) {
	for _, k := range []string{"k", "3f2b8c1e-6d4a-4f7e-9a51-2c0d8e7b6a90", strings.Repeat("a", 128), "order:42/attempt-1"} {
		if !validKey(k) {
			t.Errorf("%q should be accepted", k)
		}
	}
	for _, k := range []string{"", strings.Repeat("a", 129), "a b", "tab\tkey", "ключ"} {
		if validKey(k) {
			t.Errorf("%q should be rejected", k)
		}
	}
}
