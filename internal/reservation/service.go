// Package reservation turns "I want a ticket" into a durable hold.
//
// The hot path is two calls: one Redis Lua script (pick a free unit) and one
// Postgres INSERT (own it). Sold-out requests never write to Postgres, so
// database writes scale with inventory (50K units), not with traffic. They do
// cost one indexed read, to recognise a retry whose first response was lost;
// the sold-out flag at the edge stops most of that traffic before it gets here.
package reservation

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"time"

	"flashsale/internal/inventory"
	"flashsale/internal/metrics"
	"flashsale/internal/store"
)

var (
	ErrSoldOut      = errors.New("sold out")
	ErrUnitTaken    = errors.New("unit taken")
	ErrUnknownUnit  = errors.New("no such unit")
	ErrUnknownEvent = errors.New("no such event")
	ErrContention   = errors.New("inventory contention, retry")
	// ErrKeyReused means the Idempotency-Key was already used by this user for
	// this event to ask for a different seat: a client bug, not a retry.
	ErrKeyReused = errors.New("idempotency key already used for a different request")
)

type Service struct {
	store *store.Store
	pool  *inventory.Pool
	log   *slog.Logger

	evMu   sync.Mutex
	events map[string]cachedEvent // local cache: event config is read on every request
}

type cachedEvent struct {
	ev      store.Event
	fetched time.Time
}

func New(st *store.Store, pool *inventory.Pool, log *slog.Logger) *Service {
	return &Service{store: st, pool: pool, log: log, events: map[string]cachedEvent{}}
}

func (s *Service) Event(ctx context.Context, id string) (store.Event, error) {
	s.evMu.Lock()
	c, ok := s.events[id]
	s.evMu.Unlock()
	if ok && time.Since(c.fetched) < 30*time.Second {
		return c.ev, nil
	}
	ev, err := s.store.GetEvent(ctx, id)
	if errors.Is(err, store.ErrNotFound) {
		return ev, ErrUnknownEvent
	}
	if err != nil {
		if ok { // serve stale config rather than fail the request
			return c.ev, nil
		}
		return ev, err
	}
	s.evMu.Lock()
	s.events[id] = cachedEvent{ev: ev, fetched: time.Now()}
	s.evMu.Unlock()
	return ev, nil
}

// Reserve holds one unit for userID. unitID > 0 asks for a specific seat.
// requestKey is the client's Idempotency-Key; a retry returns the same hold.
// replay=true means this request was already served before.
func (s *Service) Reserve(ctx context.Context, eventID, userID, requestKey string, unitID int) (r store.Reservation, replay bool, err error) {
	ev, err := s.Event(ctx, eventID)
	if err != nil {
		return r, false, err
	}
	if unitID < 0 || unitID > ev.TotalUnits {
		return r, false, ErrUnknownUnit
	}

	const maxDivergenceRetries = 3
	for attempt := 0; attempt <= maxDivergenceRetries; attempt++ {
		unit, got, err := s.allocate(ctx, eventID, unitID)
		if err != nil {
			metrics.Reservations.Inc("error")
			return r, false, err
		}
		if !got {
			// Nothing free, but this might be a retry of a request that already
			// succeeded (the response was lost). Check before saying sold out.
			// If the check itself fails we don't know the answer, so we say so
			// (503, retry with the same key) rather than claim sold out.
			prev, err := s.store.GetByRequestKey(ctx, eventID, userID, requestKey)
			if err == nil {
				return s.replay(prev, unitID)
			}
			if !errors.Is(err, store.ErrNotFound) {
				metrics.Reservations.Inc("error")
				return r, false, err
			}
			if unitID > 0 {
				metrics.Reservations.Inc("unit_taken")
				return r, false, ErrUnitTaken
			}
			metrics.Reservations.Inc("sold_out")
			return r, false, ErrSoldOut
		}

		r, err = s.store.InsertHold(ctx, eventID, unit, userID, requestKey, ev.HoldTTL)
		switch {
		case err == nil:
			_ = s.pool.Ack(context.WithoutCancel(ctx), eventID, unit) // best effort; marker expires anyway
			metrics.Reservations.Inc("held")
			return r, false, nil

		case errors.Is(err, store.ErrDuplicateRequest):
			// A retry (or a racing duplicate) of a request that already holds a
			// unit. Give this unit back and return the original.
			_ = s.pool.Release(context.WithoutCancel(ctx), eventID, unit)
			prev, err := s.store.GetByRequestKey(ctx, eventID, userID, requestKey)
			if err != nil {
				metrics.Reservations.Inc("error")
				return r, false, err
			}
			return s.replay(prev, unitID)

		case errors.Is(err, store.ErrUnitTaken):
			// Redis offered a unit Postgres says is already owned: Redis lost a
			// write (e.g. failover). Postgres wins. The unit is now out of the
			// Redis pool, which is correct, so just try another one.
			metrics.RedisDBDivergence.Inc()
			s.log.Warn("redis offered an already-owned unit", "event", eventID, "unit", unit)
			_ = s.pool.Ack(context.WithoutCancel(ctx), eventID, unit)
			if unitID > 0 {
				metrics.Reservations.Inc("unit_taken")
				return r, false, ErrUnitTaken
			}
			continue

		case errors.Is(err, store.ErrHoldNotWritten):
			// Certainly not committed (no connection, nothing sent, or the
			// server refused it): the unit goes straight back on sale.
			_ = s.pool.Release(context.WithoutCancel(ctx), eventID, unit)
			metrics.Reservations.Inc("error")
			return r, false, err

		default:
			// Outcome unknown: the INSERT may have committed after we gave up
			// (deadline hit, connection lost mid-call). Putting the unit back on
			// sale now could offer an owned unit to someone else, so it stays
			// quarantined: it keeps its in-flight marker, and once that expires
			// (30 s) conservation asks Postgres and returns the unit only if
			// nobody owns it. Postgres' statement_timeout (5 s) is far shorter,
			// so by then the INSERT has finished one way or the other. The
			// client retries with the same key and gets the original hold if
			// the INSERT did commit.
			metrics.Reservations.Inc("unknown_outcome")
			s.log.Warn("hold insert outcome unknown; unit quarantined until conservation checks it",
				"event", eventID, "unit", unit, "err", err)
			return r, false, err
		}
	}
	metrics.Reservations.Inc("error")
	return r, false, ErrContention
}

// replay returns the hold that an earlier request with the same key created.
// A key stands for one request, so asking for a different seat with it is
// refused. (Event and user are part of the key's scope. The requested seat
// isn't stored, so a retry that drops the seat gets the original hold back.)
func (s *Service) replay(prev store.Reservation, unitID int) (store.Reservation, bool, error) {
	if unitID > 0 && prev.UnitID != unitID {
		metrics.Reservations.Inc("key_reused")
		return store.Reservation{}, false, ErrKeyReused
	}
	metrics.Reservations.Inc("replay")
	return prev, true, nil
}

func (s *Service) allocate(ctx context.Context, eventID string, unitID int) (int, bool, error) {
	if unitID > 0 {
		ok, err := s.pool.AllocateUnit(ctx, eventID, unitID)
		return unitID, ok, err
	}
	return s.pool.AllocateAny(ctx, eventID)
}

// ----------------------------------------------------------- availability

// Availability is read ~50x more than reservations are written. It is served
// from a per-process snapshot refreshed at most once per second, with
// concurrent misses coalesced into one Redis call. The CDN caches the HTTP
// response for another second on top. Freshness degrades; correctness doesn't,
// because a stale "available" only means a reserve attempt may get sold_out.
type availability struct {
	mu       sync.Mutex
	value    int64
	at       time.Time
	inflight chan struct{}
}

var (
	availMu sync.Mutex
	avail   = map[string]*availability{}
)

func (s *Service) Available(ctx context.Context, eventID string) (int64, time.Time, error) {
	availMu.Lock()
	a, ok := avail[eventID]
	if !ok {
		a = &availability{}
		avail[eventID] = a
	}
	availMu.Unlock()

	a.mu.Lock()
	if time.Since(a.at) < time.Second {
		v, at := a.value, a.at
		a.mu.Unlock()
		return v, at, nil
	}
	if a.inflight != nil { // someone is already refreshing: wait for them
		ch := a.inflight
		a.mu.Unlock()
		select {
		case <-ch:
		case <-ctx.Done():
			return 0, time.Time{}, ctx.Err()
		}
		a.mu.Lock()
		v, at := a.value, a.at
		a.mu.Unlock()
		if at.IsZero() { // the refresh we waited for failed and we have nothing yet
			return 0, at, errors.New("availability not known yet")
		}
		return v, at, nil
	}
	ch := make(chan struct{})
	a.inflight = ch
	a.mu.Unlock()

	v, err := s.pool.Available(ctx, eventID)

	a.mu.Lock()
	if err == nil {
		a.value, a.at = v, time.Now()
	}
	a.inflight = nil
	v2, at := a.value, a.at
	a.mu.Unlock()
	close(ch)
	if err != nil && at.IsZero() {
		return 0, at, err
	}
	return v2, at, nil // on error, serve the last value (stale beats down)
}
