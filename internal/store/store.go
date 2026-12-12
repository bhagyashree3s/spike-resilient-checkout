// Package store is the Postgres system of record: reservations, payments,
// orders, the transactional outbox and the consumer dedupe table.
//
// Every state change is a conditional UPDATE (compare-and-set on status), so
// duplicate requests, redelivered messages and racing workers are no-ops
// rather than corruption.
package store

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
)

var (
	ErrNotFound         = errors.New("not found")
	ErrUnitTaken        = errors.New("unit already has an active reservation")
	ErrDuplicateRequest = errors.New("idempotency key already used")
	ErrHoldExpired      = errors.New("hold expired")
	ErrTooManyAttempts  = errors.New("too many payment attempts")
	ErrPSPUnavailable   = errors.New("payment provider unavailable; no attempt started")
	// ErrHoldNotWritten wraps an InsertHold failure where the row certainly
	// was not committed, so the unit can go straight back on sale. Any other
	// InsertHold error means the outcome is unknown (the INSERT may have
	// committed after the client gave up).
	ErrHoldNotWritten = errors.New("hold not written")
)

type Store struct{ DB *pgxpool.Pool }

// Open creates a bounded pool. The bound is the point: the last incident hit
// the database's connection limit. Pool size per pod x pods must stay under
// what PgBouncer/Postgres can serve; excess requests wait briefly or are shed.
func Open(ctx context.Context, url string, maxConns int32) (*Store, error) {
	cfg, err := pgxpool.ParseConfig(url)
	if err != nil {
		return nil, err
	}
	if maxConns > 0 {
		cfg.MaxConns = maxConns
	}
	cfg.MaxConnIdleTime = time.Minute
	cfg.ConnConfig.RuntimeParams["statement_timeout"] = "5000" // ms; nothing on the hot path may run longer
	cfg.ConnConfig.RuntimeParams["application_name"] = "flashsale"
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		return nil, err
	}
	if err := pool.Ping(ctx); err != nil {
		pool.Close()
		return nil, err
	}
	return &Store{DB: pool}, nil
}

func (s *Store) Close() { s.DB.Close() }

// Pools gives each workload its own bounded connection pool. The HTTP
// bulkheads limit how many requests of each class run at once, but on their
// own they don't stop a flood of reservations (or status polls) from taking
// every database connection while checkouts queue behind them.
type Pools struct {
	Reserve  *Store // reservation inserts and the replay lookup
	Checkout *Store // checkout transactions and finalization
	Read     *Store // status polls
	Workers  *Store // sweeper, reconciler, conservation, outbox relay, consumers
}

// OpenPools splits a per-process budget of total connections: 40% reserve,
// 30% checkout, 10% reads, 20% workers (at least 2 each). With the default
// DB_MAX_CONNS=40 that is 16 / 12 / 4 / 8.
func OpenPools(ctx context.Context, url string, total int32) (*Pools, error) {
	share := func(f float64) int32 { return max(int32(float64(total)*f), 2) }
	p := &Pools{}
	targets := []struct {
		dst   **Store
		conns int32
	}{{&p.Reserve, share(0.4)}, {&p.Checkout, share(0.3)}, {&p.Read, share(0.1)}, {&p.Workers, share(0.2)}}
	for _, t := range targets {
		st, err := Open(ctx, url, t.conns)
		if err != nil {
			p.Close()
			return nil, err
		}
		*t.dst = st
	}
	return p, nil
}

func (p *Pools) Close() {
	for _, st := range []*Store{p.Reserve, p.Checkout, p.Read, p.Workers} {
		if st != nil {
			st.Close()
		}
	}
}

// ---------------------------------------------------------------- events

type Event struct {
	ID         string
	Name       string
	TotalUnits int
	PriceMinor int64
	Currency   string
	HoldTTL    time.Duration
}

func (s *Store) UpsertEvent(ctx context.Context, e Event) error {
	_, err := s.DB.Exec(ctx, `
		INSERT INTO events (id, name, total_units, price_minor, currency, hold_ttl_seconds)
		VALUES ($1, $2, $3, $4, $5, $6)
		ON CONFLICT (id) DO UPDATE SET name = EXCLUDED.name, price_minor = EXCLUDED.price_minor,
			currency = EXCLUDED.currency, hold_ttl_seconds = EXCLUDED.hold_ttl_seconds`,
		e.ID, e.Name, e.TotalUnits, e.PriceMinor, e.Currency, int(e.HoldTTL.Seconds()))
	return err
}

func (s *Store) GetEvent(ctx context.Context, id string) (Event, error) {
	var e Event
	var ttl int
	err := s.DB.QueryRow(ctx, `SELECT id, name, total_units, price_minor, currency, hold_ttl_seconds FROM events WHERE id = $1`, id).
		Scan(&e.ID, &e.Name, &e.TotalUnits, &e.PriceMinor, &e.Currency, &ttl)
	if errors.Is(err, pgx.ErrNoRows) {
		return e, ErrNotFound
	}
	e.HoldTTL = time.Duration(ttl) * time.Second
	return e, err
}

func (s *Store) EventIDs(ctx context.Context) ([]string, error) {
	rows, err := s.DB.Query(ctx, `SELECT id FROM events ORDER BY id`)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, pgx.RowTo[string])
}

// ---------------------------------------------------------------- reservations

type Reservation struct {
	ID            string    `json:"id"`
	EventID       string    `json:"event_id"`
	UnitID        int       `json:"unit_id"`
	UserID        string    `json:"-"`
	Status        string    `json:"status"`
	ExpiresAt     time.Time `json:"expires_at"`
	OrderID       string    `json:"order_id,omitempty"`
	PaymentStatus string    `json:"payment_status,omitempty"`
}

// InsertHold records a hold. The partial unique index makes this the moment a
// unit is actually owned; Redis only proposed the unit.
//
// Errors fall into three groups, because the caller must treat them
// differently:
//   - ErrUnitTaken / ErrDuplicateRequest: Postgres refused the row.
//   - wrapping ErrHoldNotWritten: the row certainly wasn't committed (no
//     connection could be had, nothing was sent, or the server rejected it).
//   - anything else: unknown. The INSERT may have committed even though the
//     client timed out or lost the connection.
//
// The connection is checked out explicitly so that waiting for a free one (the
// common failure when the pool is saturated) is never mistaken for an
// ambiguous commit.
func (s *Store) InsertHold(ctx context.Context, eventID string, unitID int, userID, requestKey string, ttl time.Duration) (Reservation, error) {
	r := Reservation{EventID: eventID, UnitID: unitID, UserID: userID, Status: "HELD"}
	conn, err := s.DB.Acquire(ctx)
	if err != nil {
		return r, fmt.Errorf("%w: %w", ErrHoldNotWritten, err)
	}
	defer conn.Release()
	err = conn.QueryRow(ctx, `
		INSERT INTO reservations (event_id, unit_id, user_id, request_key, status, expires_at)
		VALUES ($1, $2, $3, $4, 'HELD', now() + make_interval(secs => $5))
		RETURNING id::text, expires_at`,
		eventID, unitID, userID, requestKey, ttl.Seconds()).Scan(&r.ID, &r.ExpiresAt)
	if err == nil {
		return r, nil
	}
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) {
		if pgErr.Code == "23505" {
			switch pgErr.ConstraintName {
			case "reservations_one_active_per_unit":
				return r, ErrUnitTaken
			case "reservations_request_idempotency":
				return r, ErrDuplicateRequest
			}
		}
		// The server answered with an error: a single-statement INSERT is
		// rolled back, so nothing was written.
		return r, fmt.Errorf("%w: %w", ErrHoldNotWritten, err)
	}
	if pgconn.SafeToRetry(err) { // failed before anything reached the server
		return r, fmt.Errorf("%w: %w", ErrHoldNotWritten, err)
	}
	return r, err
}

const reservationSelect = `
	SELECT r.id::text, r.event_id, r.unit_id, r.user_id, r.status, r.expires_at,
	       coalesce(o.id::text, ''), coalesce(p.status, '')
	FROM reservations r
	LEFT JOIN orders o ON o.reservation_id = r.id
	LEFT JOIN LATERAL (
		SELECT status FROM payments WHERE reservation_id = r.id ORDER BY attempt DESC LIMIT 1
	) p ON true`

func scanReservation(row pgx.Row) (Reservation, error) {
	var r Reservation
	err := row.Scan(&r.ID, &r.EventID, &r.UnitID, &r.UserID, &r.Status, &r.ExpiresAt, &r.OrderID, &r.PaymentStatus)
	if errors.Is(err, pgx.ErrNoRows) {
		return r, ErrNotFound
	}
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) && pgErr.Code == "22P02" { // not a uuid
		return r, ErrNotFound
	}
	return r, err
}

func (s *Store) GetReservation(ctx context.Context, id string) (Reservation, error) {
	if !validUUID(id) {
		return Reservation{}, ErrNotFound
	}
	return scanReservation(s.DB.QueryRow(ctx, reservationSelect+` WHERE r.id = $1`, id))
}

func (s *Store) GetByRequestKey(ctx context.Context, eventID, userID, key string) (Reservation, error) {
	return scanReservation(s.DB.QueryRow(ctx, reservationSelect+
		` WHERE r.event_id = $1 AND r.user_id = $2 AND r.request_key = $3`, eventID, userID, key))
}

type UnitRef struct {
	EventID string
	UnitID  int
}

// ExpireHolds moves overdue HELD reservations to EXPIRED and returns their
// units so the caller can put them back on sale. SKIP LOCKED lets several
// sweepers run without stepping on each other or on a checkout in progress.
// PAYING reservations are never expired here: a payment in flight keeps its unit.
func (s *Store) ExpireHolds(ctx context.Context, limit int) ([]UnitRef, error) {
	rows, err := s.DB.Query(ctx, `
		WITH c AS (
			SELECT id FROM reservations
			WHERE status = 'HELD' AND expires_at < now()
			ORDER BY expires_at
			LIMIT $1
			FOR UPDATE SKIP LOCKED
		)
		UPDATE reservations r SET status = 'EXPIRED', updated_at = now()
		FROM c WHERE r.id = c.id
		RETURNING r.event_id, r.unit_id`, limit)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, func(row pgx.CollectableRow) (UnitRef, error) {
		var u UnitRef
		return u, row.Scan(&u.EventID, &u.UnitID)
	})
}

// LastReservationAt is when the event's most recent hold was created (zero if
// none). Used to refuse destructive inventory operations while a sale is live.
func (s *Store) LastReservationAt(ctx context.Context, eventID string) (time.Time, error) {
	var secs float64
	err := s.DB.QueryRow(ctx, `
		SELECT coalesce(extract(epoch FROM max(created_at)), 0)::float8
		FROM reservations WHERE event_id = $1`, eventID).Scan(&secs)
	if err != nil || secs == 0 {
		return time.Time{}, err
	}
	return time.UnixMicro(int64(secs * 1e6)), nil
}

// ActiveUnits returns units held, being paid for or sold.
func (s *Store) ActiveUnits(ctx context.Context, eventID string) (map[int]bool, error) {
	rows, err := s.DB.Query(ctx, `
		SELECT unit_id FROM reservations
		WHERE event_id = $1 AND status IN ('HELD', 'PAYING', 'CONFIRMED')`, eventID)
	if err != nil {
		return nil, err
	}
	ids, err := pgx.CollectRows(rows, pgx.RowTo[int32])
	if err != nil {
		return nil, err
	}
	out := make(map[int]bool, len(ids))
	for _, id := range ids {
		out[int(id)] = true
	}
	return out, nil
}

// ---------------------------------------------------------------- payments

type Payment struct {
	ID             string
	ReservationID  string
	Attempt        int
	IdempotencyKey string
	AmountMinor    int64
	Currency       string
	Status         string
	EventID        string
	UnitID         int
	CreatedAt      time.Time
	PSPChargeID    string
}

// BeginCheckout moves a live hold to PAYING and creates a PENDING payment, in
// one short transaction that commits BEFORE the PSP is called (we never hold a
// database connection or row lock across a third-party call).
//
// Returns (nil payment, current reservation) when there is nothing to start:
// the reservation is already PAYING or CONFIRMED (a retried click).
func (s *Store) BeginCheckout(ctx context.Context, reservationID, userID string, maxAttempts int, canCharge bool) (*Payment, Reservation, error) {
	if !validUUID(reservationID) {
		return nil, Reservation{}, ErrNotFound
	}
	tx, err := s.DB.Begin(ctx)
	if err != nil {
		return nil, Reservation{}, err
	}
	defer tx.Rollback(ctx)

	var (
		r        Reservation
		expired  bool
		price    int64
		currency string
	)
	err = tx.QueryRow(ctx, `
		SELECT r.id::text, r.event_id, r.unit_id, r.user_id, r.status, r.expires_at, r.expires_at <= now(),
		       e.price_minor, e.currency
		FROM reservations r JOIN events e ON e.id = r.event_id
		WHERE r.id = $1
		FOR UPDATE OF r`, reservationID).
		Scan(&r.ID, &r.EventID, &r.UnitID, &r.UserID, &r.Status, &r.ExpiresAt, &expired, &price, &currency)
	if err != nil {
		var pgErr *pgconn.PgError
		if errors.Is(err, pgx.ErrNoRows) || (errors.As(err, &pgErr) && pgErr.Code == "22P02") {
			return nil, r, ErrNotFound
		}
		return nil, r, err
	}
	if r.UserID != userID {
		return nil, r, ErrNotFound // don't reveal other users' reservations
	}
	switch r.Status {
	case "PAYING", "CONFIRMED":
		_ = tx.Rollback(ctx)
		cur, err := s.GetReservation(ctx, reservationID)
		return nil, cur, err
	case "EXPIRED", "RELEASED":
		return nil, r, ErrHoldExpired
	}
	if expired {
		return nil, r, ErrHoldExpired
	}
	if !canCharge {
		return nil, r, ErrPSPUnavailable
	}

	// attempt numbers keep idempotency keys unique; only attempts that may
	// have reached the PSP count towards the limit.
	var attempt, real int
	if err := tx.QueryRow(ctx, `
		SELECT coalesce(max(attempt), 0) + 1,
		       count(*) FILTER (WHERE NOT (status = 'FAILED' AND last_error LIKE 'not_attempted:%'))
		FROM payments WHERE reservation_id = $1`, r.ID).Scan(&attempt, &real); err != nil {
		return nil, r, err
	}
	if real >= maxAttempts {
		return nil, r, ErrTooManyAttempts
	}
	p := &Payment{
		ReservationID: r.ID, Attempt: attempt, IdempotencyKey: fmt.Sprintf("%s:%d", r.ID, attempt),
		AmountMinor: price, Currency: currency, Status: "PENDING", EventID: r.EventID, UnitID: r.UnitID,
	}
	if err := tx.QueryRow(ctx, `
		INSERT INTO payments (reservation_id, attempt, idempotency_key, amount_minor, currency, status)
		VALUES ($1, $2, $3, $4, $5, 'PENDING') RETURNING id::text, created_at`,
		p.ReservationID, p.Attempt, p.IdempotencyKey, p.AmountMinor, p.Currency).Scan(&p.ID, &p.CreatedAt); err != nil {
		return nil, r, err
	}
	if _, err := tx.Exec(ctx, `UPDATE reservations SET status = 'PAYING', updated_at = now() WHERE id = $1`, r.ID); err != nil {
		return nil, r, err
	}
	if err := tx.Commit(ctx); err != nil {
		return nil, r, err
	}
	r.Status = "PAYING"
	return p, r, nil
}

// FinalizeSuccess records a successful charge: payment SUCCEEDED, reservation
// CONFIRMED, order row and outbox message, all in one transaction. Safe to call
// more than once (checkout handler and reconciler may race): the second call
// finds the payment already SUCCEEDED and returns the existing order.
//
// refund=true means money moved but no order can be created (should not happen
// while PAYING holds are never expired); the payment is parked as
// REFUND_PENDING and the reconciler refunds it.
func (s *Store) FinalizeSuccess(ctx context.Context, paymentID, chargeID string) (orderID string, refund bool, err error) {
	tx, err := s.DB.Begin(ctx)
	if err != nil {
		return "", false, err
	}
	defer tx.Rollback(ctx)

	var resID string
	var amount int64
	err = tx.QueryRow(ctx, `
		UPDATE payments SET status = 'SUCCEEDED', psp_charge_id = $2, last_error = NULL, updated_at = now()
		WHERE id = $1 AND status IN ('PENDING', 'UNKNOWN')
		RETURNING reservation_id::text, amount_minor`, paymentID, chargeID).Scan(&resID, &amount)
	if errors.Is(err, pgx.ErrNoRows) {
		var status string
		if err := tx.QueryRow(ctx, `SELECT status FROM payments WHERE id = $1`, paymentID).Scan(&status); err != nil {
			return "", false, err
		}
		switch status {
		case "SUCCEEDED":
			err := tx.QueryRow(ctx, `SELECT id::text FROM orders WHERE payment_id = $1`, paymentID).Scan(&orderID)
			return orderID, false, err
		case "REFUND_PENDING", "REFUNDED":
			return "", true, nil
		default: // FAILED, yet the PSP says charged: refund it
			if _, err := tx.Exec(ctx, `UPDATE payments SET status = 'REFUND_PENDING', psp_charge_id = $2, updated_at = now() WHERE id = $1`, paymentID, chargeID); err != nil {
				return "", false, err
			}
			return "", true, tx.Commit(ctx)
		}
	}
	if err != nil {
		return "", false, err
	}

	var eventID, userID string
	var unitID int
	err = tx.QueryRow(ctx, `
		UPDATE reservations SET status = 'CONFIRMED', updated_at = now()
		WHERE id = $1 AND status = 'PAYING'
		RETURNING event_id, unit_id, user_id`, resID).Scan(&eventID, &unitID, &userID)
	if errors.Is(err, pgx.ErrNoRows) {
		if _, err := tx.Exec(ctx, `UPDATE payments SET status = 'REFUND_PENDING', updated_at = now() WHERE id = $1`, paymentID); err != nil {
			return "", false, err
		}
		return "", true, tx.Commit(ctx)
	}
	if err != nil {
		return "", false, err
	}
	if err := tx.QueryRow(ctx, `
		INSERT INTO orders (reservation_id, payment_id, event_id, unit_id, user_id, amount_minor)
		VALUES ($1, $2, $3, $4, $5, $6) RETURNING id::text`,
		resID, paymentID, eventID, unitID, userID, amount).Scan(&orderID); err != nil {
		return "", false, err
	}
	if _, err := tx.Exec(ctx, `
		INSERT INTO outbox (topic, partition_key, payload)
		VALUES ('order.confirmed', $1, jsonb_build_object(
			'order_id', $2::text, 'reservation_id', $1::text, 'event_id', $3::text, 'unit_id', $4::int, 'user_id', $5::text))`,
		resID, orderID, eventID, unitID, userID); err != nil {
		return "", false, err
	}
	return orderID, false, tx.Commit(ctx)
}

// FinalizeFailure records a definite non-charge (decline, or the request never
// reached the PSP). The hold goes back to HELD with a short grace period so the
// user can retry with another card.
func (s *Store) FinalizeFailure(ctx context.Context, paymentID, reason string, grace time.Duration) error {
	tx, err := s.DB.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)
	var resID string
	err = tx.QueryRow(ctx, `
		UPDATE payments SET status = 'FAILED', last_error = $2, updated_at = now()
		WHERE id = $1 AND status IN ('PENDING', 'UNKNOWN')
		RETURNING reservation_id::text`, paymentID, reason).Scan(&resID)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil // already finalized
	}
	if err != nil {
		return err
	}
	if _, err := tx.Exec(ctx, `
		UPDATE reservations SET status = 'HELD', updated_at = now(),
			expires_at = greatest(expires_at, now() + make_interval(secs => $2))
		WHERE id = $1 AND status = 'PAYING'`, resID, grace.Seconds()); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

// MarkUnknown records that we don't know whether the PSP charged. The
// reservation stays PAYING (unit stays held) until the reconciler finds out.
func (s *Store) MarkUnknown(ctx context.Context, paymentID, reason string) error {
	_, err := s.DB.Exec(ctx, `
		UPDATE payments SET status = 'UNKNOWN', last_error = $2, updated_at = now()
		WHERE id = $1 AND status IN ('PENDING', 'UNKNOWN')`, paymentID, reason)
	return err
}

// ClaimUnresolved leases PENDING/UNKNOWN payments older than olderThan for the
// reconciler. Bumping updated_at is the lease: other reconcilers won't pick the
// same rows until it ages out again.
func (s *Store) ClaimUnresolved(ctx context.Context, olderThan time.Duration, limit int) ([]Payment, error) {
	rows, err := s.DB.Query(ctx, `
		WITH c AS (
			SELECT id FROM payments
			WHERE status IN ('PENDING', 'UNKNOWN') AND updated_at < now() - make_interval(secs => $1)
			  -- replay only inside the PSP's idempotency window (24 h); older
			  -- ones stay unresolved and page as stuck for a human to check
			  AND created_at > now() - interval '23 hours'
			ORDER BY updated_at
			LIMIT $2
			FOR UPDATE SKIP LOCKED
		)
		UPDATE payments p SET updated_at = now()
		FROM c, reservations r
		WHERE p.id = c.id AND r.id = p.reservation_id
		RETURNING p.id::text, p.reservation_id::text, p.attempt, p.idempotency_key, p.amount_minor, p.currency,
		          p.status, p.created_at, r.event_id, r.unit_id`, olderThan.Seconds(), limit)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, func(row pgx.CollectableRow) (Payment, error) {
		var p Payment
		return p, row.Scan(&p.ID, &p.ReservationID, &p.Attempt, &p.IdempotencyKey, &p.AmountMinor, &p.Currency,
			&p.Status, &p.CreatedAt, &p.EventID, &p.UnitID)
	})
}

func (s *Store) CountStuckPayments(ctx context.Context, olderThan time.Duration) (int, error) {
	var n int
	err := s.DB.QueryRow(ctx, `
		SELECT count(*) FROM payments
		WHERE status IN ('PENDING', 'UNKNOWN') AND created_at < now() - make_interval(secs => $1)`, olderThan.Seconds()).Scan(&n)
	return n, err
}

func (s *Store) PendingRefunds(ctx context.Context, limit int) ([]Payment, error) {
	rows, err := s.DB.Query(ctx, `
		SELECT id::text, psp_charge_id FROM payments
		WHERE status = 'REFUND_PENDING' AND psp_charge_id IS NOT NULL
		ORDER BY updated_at LIMIT $1`, limit)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, func(row pgx.CollectableRow) (Payment, error) {
		var p Payment
		return p, row.Scan(&p.ID, &p.PSPChargeID)
	})
}

func (s *Store) MarkRefunded(ctx context.Context, paymentID string) error {
	_, err := s.DB.Exec(ctx, `UPDATE payments SET status = 'REFUNDED', updated_at = now() WHERE id = $1 AND status = 'REFUND_PENDING'`, paymentID)
	return err
}

// ---------------------------------------------------------------- outbox

type OutboxMsg struct {
	ID           int64
	MessageID    string
	Topic        string
	PartitionKey string
	Payload      []byte
}

// RelayOutbox publishes a batch of unpublished messages and marks them sent in
// the same transaction that locked them. If publish succeeds but the commit
// fails, the batch is published again later: delivery is at-least-once and
// consumers dedupe on MessageID.
func (s *Store) RelayOutbox(ctx context.Context, limit int, publish func(context.Context, []OutboxMsg) error) (int, error) {
	tx, err := s.DB.Begin(ctx)
	if err != nil {
		return 0, err
	}
	defer tx.Rollback(ctx)
	rows, err := tx.Query(ctx, `
		SELECT id, message_id::text, topic, partition_key, payload::text FROM outbox
		WHERE published_at IS NULL ORDER BY id LIMIT $1 FOR UPDATE SKIP LOCKED`, limit)
	if err != nil {
		return 0, err
	}
	msgs, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (OutboxMsg, error) {
		var m OutboxMsg
		var payload string
		err := row.Scan(&m.ID, &m.MessageID, &m.Topic, &m.PartitionKey, &payload)
		m.Payload = []byte(payload)
		return m, err
	})
	if err != nil || len(msgs) == 0 {
		return 0, err
	}
	if err := publish(ctx, msgs); err != nil {
		return 0, err
	}
	ids := make([]int64, len(msgs))
	for i, m := range msgs {
		ids[i] = m.ID
	}
	if _, err := tx.Exec(ctx, `UPDATE outbox SET published_at = now() WHERE id = ANY($1)`, ids); err != nil {
		return 0, err
	}
	return len(msgs), tx.Commit(ctx)
}

func (s *Store) OutboxLag(ctx context.Context) (time.Duration, error) {
	var secs float64
	err := s.DB.QueryRow(ctx, `
		SELECT coalesce(extract(epoch FROM now() - min(created_at)), 0)::float8
		FROM outbox WHERE published_at IS NULL`).Scan(&secs)
	return time.Duration(secs * float64(time.Second)), err
}

// ---------------------------------------------------------------- consumers

// ProcessOnce runs fn at most once per (consumer, messageID): the dedupe row
// and the side effect commit together.
func (s *Store) ProcessOnce(ctx context.Context, consumer, messageID string, fn func(pgx.Tx) error) (bool, error) {
	tx, err := s.DB.Begin(ctx)
	if err != nil {
		return false, err
	}
	defer tx.Rollback(ctx)
	tag, err := tx.Exec(ctx, `
		INSERT INTO processed_messages (consumer, message_id) VALUES ($1, $2)
		ON CONFLICT DO NOTHING`, consumer, messageID)
	if err != nil {
		return false, err
	}
	if tag.RowsAffected() == 0 {
		return false, nil // seen before
	}
	if err := fn(tx); err != nil {
		return false, err
	}
	return true, tx.Commit(ctx)
}

func IssueTicket(ctx context.Context, tx pgx.Tx, orderID string) error {
	_, err := tx.Exec(ctx, `
		INSERT INTO tickets (order_id, code) VALUES ($1, upper(substr(md5(random()::text), 1, 10)))
		ON CONFLICT (order_id) DO NOTHING`, orderID)
	return err
}

// validUUID rejects malformed ids before they reach the database.
func validUUID(s string) bool {
	if len(s) != 36 {
		return false
	}
	for i, c := range s {
		switch {
		case i == 8 || i == 13 || i == 18 || i == 23:
			if c != '-' {
				return false
			}
		case (c >= '0' && c <= '9') || (c >= 'a' && c <= 'f') || (c >= 'A' && c <= 'F'):
		default:
			return false
		}
	}
	return true
}
