// Package api is the HTTP surface of the reservation service.
//
// Every route belongs to a priority class with its own concurrency limit
// (bulkhead). When a class is full we answer 503 + Retry-After immediately
// instead of queueing. Classes are sized so that cheap reads can never starve
// checkout: people who already hold a unit and are paying come first.
package api

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"math/rand/v2"
	"net/http"
	"strconv"
	"sync/atomic"
	"time"

	"flashsale/internal/metrics"
	"flashsale/internal/payment"
	"flashsale/internal/reservation"
	"flashsale/internal/resilience"
	"flashsale/internal/store"
)

type Limits struct {
	Checkout int // highest priority
	Reserve  int
	Read     int // lowest: availability, status polls
}

type Server struct {
	res        *reservation.Service
	pay        *payment.Service
	store      *store.Store
	log        *slog.Logger
	bulkheads  map[string]*resilience.Bulkhead
	ready      func(context.Context) error
	adminToken string

	salePaused atomic.Bool // kill switch: stop new reservations, keep checkouts going
}

func New(res *reservation.Service, pay *payment.Service, st *store.Store, lim Limits, ready func(context.Context) error, adminToken string, log *slog.Logger) *Server {
	return &Server{
		res: res, pay: pay, store: st, log: log, ready: ready, adminToken: adminToken,
		bulkheads: map[string]*resilience.Bulkhead{
			"checkout": resilience.NewBulkhead(lim.Checkout),
			"reserve":  resilience.NewBulkhead(lim.Reserve),
			"read":     resilience.NewBulkhead(lim.Read),
		},
	}
}

func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	// Deadlines: reservation path has a 500 ms p99 SLO, so the server gives up
	// at 400 ms. Checkout includes the PSP call (3 s timeout) plus margin.
	mux.Handle("POST /v1/events/{event}/reservations", s.wrap("reserve", "reserve", 400*time.Millisecond, s.reserve))
	mux.Handle("GET /v1/events/{event}/availability", s.wrap("availability", "read", 200*time.Millisecond, s.availability))
	mux.Handle("POST /v1/reservations/{id}/checkout", s.wrap("checkout", "checkout", 8*time.Second, s.checkout))
	mux.Handle("GET /v1/reservations/{id}", s.wrap("get_reservation", "read", 300*time.Millisecond, s.getReservation))
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })
	mux.HandleFunc("GET /readyz", s.readyz)
	mux.Handle("GET /metrics", metrics.Handler())
	mux.HandleFunc("GET /admin/flags", s.admin(s.getFlags))
	mux.HandleFunc("PUT /admin/flags", s.admin(s.putFlags))
	return mux
}

type statusWriter struct {
	http.ResponseWriter
	code int
}

func (w *statusWriter) WriteHeader(c int) {
	w.code = c
	w.ResponseWriter.WriteHeader(c)
}

func (s *Server) wrap(route, class string, timeout time.Duration, h http.HandlerFunc) http.Handler {
	bh := s.bulkheads[class]
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		sw := &statusWriter{ResponseWriter: w, code: http.StatusOK}
		defer func() { metrics.HTTPDuration.Since(start, route, strconv.Itoa(sw.code)) }()

		if !bh.TryAcquire() {
			metrics.Shed.Inc(class)
			retryLater(sw, "overloaded", 1)
			return
		}
		defer bh.Release()
		ctx, cancel := context.WithTimeout(r.Context(), timeout)
		defer cancel()
		h(sw, r.WithContext(ctx))
	})
}

// retryLater answers 503 with a jittered Retry-After so clients that obey it
// don't all come back in the same second.
func retryLater(w http.ResponseWriter, reason string, baseSeconds int) {
	w.Header().Set("Retry-After", strconv.Itoa(baseSeconds+rand.IntN(baseSeconds+1)))
	writeJSON(w, http.StatusServiceUnavailable, map[string]string{"error": reason})
}

func (s *Server) reserve(w http.ResponseWriter, r *http.Request) {
	if s.salePaused.Load() {
		retryLater(w, "sale_paused", 15)
		return
	}
	user := r.Header.Get("X-User-ID") // in production: subject of the verified admission token
	key := r.Header.Get("Idempotency-Key")
	if user == "" || key == "" {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "X-User-ID and Idempotency-Key headers are required"})
		return
	}
	if !validKey(key) {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "Idempotency-Key must be 1-128 visible ASCII characters"})
		return
	}
	var body struct {
		UnitID int `json:"unit_id"`
	}
	if r.ContentLength != 0 {
		if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1024)).Decode(&body); err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "bad json"})
			return
		}
	}
	res, replay, err := s.res.Reserve(r.Context(), r.PathValue("event"), user, key, body.UnitID)
	switch {
	case err == nil && replay:
		writeJSON(w, http.StatusOK, res)
	case err == nil:
		writeJSON(w, http.StatusCreated, res)
	case errors.Is(err, reservation.ErrSoldOut):
		writeJSON(w, http.StatusConflict, map[string]string{"error": "sold_out"})
	case errors.Is(err, reservation.ErrUnitTaken):
		writeJSON(w, http.StatusConflict, map[string]string{"error": "unit_taken"})
	case errors.Is(err, reservation.ErrKeyReused):
		writeJSON(w, http.StatusUnprocessableEntity, map[string]string{"error": "idempotency_key_reused"})
	case errors.Is(err, reservation.ErrUnknownUnit):
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "unknown_unit"})
	case errors.Is(err, reservation.ErrUnknownEvent):
		writeJSON(w, http.StatusNotFound, map[string]string{"error": "unknown_event"})
	default:
		// Redis/Postgres trouble or deadline exceeded. Safe to retry with the
		// same Idempotency-Key.
		s.log.Warn("reserve failed", "err", err)
		retryLater(w, "temporarily_unavailable", 1)
	}
}

func (s *Server) checkout(w http.ResponseWriter, r *http.Request) {
	user := r.Header.Get("X-User-ID")
	if user == "" {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "X-User-ID header is required"})
		return
	}
	res, err := s.pay.Checkout(r.Context(), r.PathValue("id"), user)
	switch {
	case errors.Is(err, store.ErrNotFound):
		writeJSON(w, http.StatusNotFound, map[string]string{"error": "not_found"})
		return
	case errors.Is(err, store.ErrHoldExpired):
		writeJSON(w, http.StatusGone, map[string]string{"error": "hold_expired"})
		return
	case errors.Is(err, store.ErrTooManyAttempts):
		writeJSON(w, http.StatusConflict, map[string]string{"error": "too_many_payment_attempts"})
		return
	case err != nil:
		s.log.Warn("checkout failed", "err", err)
		retryLater(w, "temporarily_unavailable", 1)
		return
	}
	switch res.Status {
	case payment.Confirmed:
		writeJSON(w, http.StatusOK, res)
	case payment.Processing:
		writeJSON(w, http.StatusAccepted, res)
	case payment.Declined:
		writeJSON(w, http.StatusPaymentRequired, res)
	case payment.Unavailable:
		secs := int(res.RetryAfter.Seconds())
		if secs < 1 {
			secs = 1
		}
		w.Header().Set("Retry-After", strconv.Itoa(secs))
		writeJSON(w, http.StatusServiceUnavailable, res)
	}
}

func (s *Server) getReservation(w http.ResponseWriter, r *http.Request) {
	res, err := s.store.GetReservation(r.Context(), r.PathValue("id"))
	if errors.Is(err, store.ErrNotFound) || (err == nil && res.UserID != r.Header.Get("X-User-ID")) {
		writeJSON(w, http.StatusNotFound, map[string]string{"error": "not_found"})
		return
	}
	if err != nil {
		retryLater(w, "temporarily_unavailable", 1)
		return
	}
	writeJSON(w, http.StatusOK, res)
}

func (s *Server) availability(w http.ResponseWriter, r *http.Request) {
	event := r.PathValue("event")
	n, at, err := s.res.Available(r.Context(), event)
	if err != nil {
		retryLater(w, "temporarily_unavailable", 1)
		return
	}
	// Let the CDN absorb the read storm: one origin hit per POP per second.
	w.Header().Set("Cache-Control", "public, max-age=1, stale-while-revalidate=5, stale-if-error=60")
	writeJSON(w, http.StatusOK, map[string]any{"event_id": event, "available": n, "sold_out": n == 0, "as_of": at.UTC()})
}

func (s *Server) readyz(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), time.Second)
	defer cancel()
	if err := s.ready(ctx); err != nil {
		writeJSON(w, http.StatusServiceUnavailable, map[string]string{"error": err.Error()})
		return
	}
	w.WriteHeader(http.StatusOK)
}

// ---------------------------------------------------------------- admin

func (s *Server) admin(h http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if s.adminToken == "" || r.Header.Get("Authorization") != "Bearer "+s.adminToken {
			writeJSON(w, http.StatusUnauthorized, map[string]string{"error": "unauthorized"})
			return
		}
		h(w, r)
	}
}

type flags struct {
	SalePaused bool `json:"sale_paused"`
}

func (s *Server) getFlags(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, flags{SalePaused: s.salePaused.Load()})
}

func (s *Server) putFlags(w http.ResponseWriter, r *http.Request) {
	var f flags
	if err := json.NewDecoder(r.Body).Decode(&f); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "bad json"})
		return
	}
	s.salePaused.Store(f.SalePaused)
	s.log.Warn("flags changed", "sale_paused", f.SalePaused)
	writeJSON(w, http.StatusOK, f)
}

// validKey accepts 1-128 visible ASCII characters (a UUID, or any opaque
// token). The key's scope is (event, user, key); see reservation.Service.
func validKey(k string) bool {
	if len(k) == 0 || len(k) > 128 {
		return false
	}
	for i := 0; i < len(k); i++ {
		if k[i] < 0x21 || k[i] > 0x7e {
			return false
		}
	}
	return true
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}
