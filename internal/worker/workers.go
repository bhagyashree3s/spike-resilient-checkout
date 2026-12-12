// Package worker holds the background loops that make the system self-healing:
//
//	Sweeper     - expires overdue holds and puts their units back on sale.
//	Reconciler  - resolves UNKNOWN/PENDING payments by replaying the idempotency
//	              key, refunds charges that have no order, and repairs Redis
//	              from Postgres (inventory conservation).
//	OutboxRelay - publishes committed outbox rows to the partitioned log.
//	Tickets     - an idempotent consumer: issues exactly one ticket per order
//	              even when messages are redelivered.
//
// Every loop is safe to run in many replicas at once (SKIP LOCKED, conditional
// updates, set semantics) and safe to crash at any point.
package worker

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"hash/fnv"
	"log/slog"
	"math/rand/v2"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/redis/go-redis/v9"

	"flashsale/internal/inventory"
	"flashsale/internal/metrics"
	"flashsale/internal/payment"
	"flashsale/internal/store"
)

// every runs fn on a jittered interval until ctx ends. Jitter keeps replicas
// from hitting the database in lockstep.
func every(ctx context.Context, interval time.Duration, fn func(context.Context)) {
	for {
		jitter := time.Duration(rand.Int64N(int64(interval)/5 + 1))
		select {
		case <-ctx.Done():
			return
		case <-time.After(interval + jitter):
			fn(ctx)
		}
	}
}

// ------------------------------------------------------------------ sweeper

type Sweeper struct {
	Store    *store.Store
	Pool     *inventory.Pool
	Interval time.Duration
	Log      *slog.Logger
}

func (s *Sweeper) Run(ctx context.Context) {
	every(ctx, s.Interval, func(ctx context.Context) {
		for {
			units, err := s.Store.ExpireHolds(ctx, 1000)
			if err != nil {
				s.Log.Error("sweeper", "err", err)
				return
			}
			for _, u := range units {
				// If this Release is lost (crash, Redis blip) the unit is
				// "leaked"; the conservation check returns it.
				if err := s.Pool.Release(ctx, u.EventID, u.UnitID); err != nil {
					s.Log.Warn("release failed; conservation check will repair", "unit", u.UnitID, "err", err)
				}
			}
			metrics.HoldsExpired.Add(float64(len(units)))
			if len(units) < 1000 {
				return
			}
		}
	})
}

// --------------------------------------------------------------- reconciler

type Reconciler struct {
	Store         *store.Store
	Pool          *inventory.Pool
	Payments      *payment.Service
	Interval      time.Duration
	UnknownAfter  time.Duration // leave a payment alone this long (must exceed PSP timeout)
	StuckAfter    time.Duration // alert threshold
	Parallelism   int           // concurrent PSP replays (default 32)
	ConserveEvery time.Duration // inventory conservation cadence (default 5 s)
	Log           *slog.Logger
}

func (r *Reconciler) Run(ctx context.Context) {
	go every(ctx, r.Interval, r.resolvePayments)
	go every(ctx, r.Interval, r.refunds)
	conserve := r.ConserveEvery
	if conserve <= 0 {
		conserve = 5 * time.Second
	}
	every(ctx, conserve, r.conserveAll)
}

// resolvePayments replays the idempotency key of every payment whose outcome
// is unknown. It runs the PSP calls in parallel (bounded): a PSP brownout can
// leave thousands of payments UNKNOWN at once, and resolving them one by one
// (~150 ms each) would keep units locked and users on "processing" for minutes.
// The PSP client's own bulkhead, rate limiter and breaker still apply.
func (r *Reconciler) resolvePayments(ctx context.Context) {
	parallel := r.Parallelism
	if parallel <= 0 {
		parallel = 32
	}
	for {
		pays, err := r.Store.ClaimUnresolved(ctx, r.UnknownAfter, 500)
		if err != nil {
			r.Log.Error("claim unresolved payments", "err", err)
			return
		}
		sem := make(chan struct{}, parallel)
		var wg sync.WaitGroup
		for i := range pays {
			sem <- struct{}{}
			wg.Add(1)
			go func(p *store.Payment) {
				defer func() { <-sem; wg.Done() }()
				res, err := r.Payments.Resolve(ctx, p)
				if err != nil {
					r.Log.Error("resolve payment", "payment", p.ID, "err", err)
					metrics.ReconcilerPayments.Inc("error")
					return
				}
				metrics.ReconcilerPayments.Inc(strings.ToLower(string(res.Status)))
			}(&pays[i])
		}
		wg.Wait()
		if len(pays) < 500 || ctx.Err() != nil {
			break
		}
	}
	if n, err := r.Store.CountStuckPayments(ctx, r.StuckAfter); err == nil {
		metrics.StuckPayments.Set(float64(n))
		if n > 0 {
			r.Log.Warn("payments unresolved past stuck threshold", "count", n, "threshold", r.StuckAfter)
		}
	}
}

func (r *Reconciler) refunds(ctx context.Context) {
	pays, err := r.Store.PendingRefunds(ctx, 100)
	if err != nil {
		r.Log.Error("pending refunds", "err", err)
		return
	}
	for _, p := range pays {
		if err := r.Payments.Refund(ctx, p); err != nil {
			r.Log.Error("refund", "payment", p.ID, "err", err)
			continue
		}
		metrics.Refunds.Inc()
		r.Log.Info("refunded charge with no order", "payment", p.ID, "charge", p.PSPChargeID)
	}
}

func (r *Reconciler) conserveAll(ctx context.Context) {
	ids, err := r.Store.EventIDs(ctx)
	if err != nil {
		r.Log.Error("list events", "err", err)
		return
	}
	for _, id := range ids {
		ev, err := r.Store.GetEvent(ctx, id)
		if err != nil {
			continue
		}
		if err := Conserve(ctx, r.Store, r.Pool, ev, r.Log); err != nil {
			r.Log.Error("conservation", "event", id, "err", err)
		}
	}
}

// Conserve makes Redis agree with Postgres: every unit must be exactly one of
// free (Redis), in flight (Redis marker), or owned (Postgres).
//
//	free AND owned      -> Redis lost an SPOP (failover). Remove it from Redis.
//	neither, no marker  -> a release was lost (crash after expiring a hold). Put it back.
//
// Postgres is read twice, before and after Redis, so a unit that changes state
// while we look is skipped this round rather than "repaired" wrongly. Any
// mistake is still safe: the unique index refuses a double sale, and the next
// pass fixes what this one missed.
func Conserve(ctx context.Context, st *store.Store, pool *inventory.Pool, ev store.Event, log *slog.Logger) error {
	before, err := st.ActiveUnits(ctx, ev.ID)
	if err != nil {
		return err
	}
	free, inflight, err := pool.Snapshot(ctx, ev.ID)
	if err != nil {
		return err
	}
	after, err := st.ActiveUnits(ctx, ev.ID)
	if err != nil {
		return err
	}
	var doubleListed, leaked int
	for u := 1; u <= ev.TotalUnits; u++ {
		ownedBoth := before[u] && after[u]
		ownedEither := before[u] || after[u]
		switch {
		case free[u] && ownedBoth:
			if err := pool.Remove(ctx, ev.ID, u); err == nil {
				doubleListed++
			}
		case !free[u] && !ownedEither && !inflight[u]:
			if err := pool.Release(ctx, ev.ID, u); err == nil {
				leaked++
			}
		}
	}
	if doubleListed > 0 || leaked > 0 {
		metrics.InventoryRepairs.Add(float64(doubleListed), "double_listed")
		metrics.InventoryRepairs.Add(float64(leaked), "leaked")
		log.Warn("inventory repaired", "event", ev.ID, "removed_from_pool", doubleListed, "returned_to_pool", leaked)
	}
	return nil
}

// ErrSaleActive is returned when a destructive pool reset is refused because
// the event had reservations recently.
var ErrSaleActive = errors.New("event had reservations recently; refusing to reset its pool (repair it online with conservation instead)")

// ResetPool replaces the event's Redis pool with (all units) − (units owned in
// Postgres). It wipes in-flight markers, so a unit on its way into Postgres
// could be listed as free. Postgres' unique index would still refuse the
// double sale, but resetting a live event is never the right tool.
// It refuses if the event had a reservation within the last quiet (pass 0 only
// after pausing the sale and letting in-flight requests finish). For a live
// event, or to rebuild a Redis that lost its data, use Conserve: it only
// touches units whose state it has confirmed, so it is safe during a sale.
func ResetPool(ctx context.Context, st *store.Store, pool *inventory.Pool, ev store.Event, quiet time.Duration) (free, owned int, err error) {
	if quiet > 0 {
		last, err := st.LastReservationAt(ctx, ev.ID)
		if err != nil {
			return 0, 0, err
		}
		if !last.IsZero() && time.Since(last) < quiet {
			return 0, 0, fmt.Errorf("%w: last reservation %s ago", ErrSaleActive, time.Since(last).Round(time.Second))
		}
	}
	active, err := st.ActiveUnits(ctx, ev.ID)
	if err != nil {
		return 0, 0, err
	}
	units := make([]int, 0, ev.TotalUnits)
	for u := 1; u <= ev.TotalUnits; u++ {
		if !active[u] {
			units = append(units, u)
		}
	}
	if err := pool.Load(ctx, ev.ID, units); err != nil {
		return 0, 0, err
	}
	return len(units), len(active), nil
}

// -------------------------------------------------------------- outbox relay

// Partitions is the number of log partitions. Messages are keyed by
// reservation id, so one hot event spreads over every partition while each
// order's messages stay in order.
const Partitions = 8

func StreamName(topic string, partition int) string {
	return "log:" + topic + ":p" + strconv.Itoa(partition)
}

func PartitionOf(key string) int {
	h := fnv.New32a()
	_, _ = h.Write([]byte(key))
	return int(h.Sum32() % Partitions)
}

// OutboxRelay publishes to Redis Streams as a stand-in for Kafka (same
// properties we rely on: partitioned, ordered per partition, consumer groups,
// at-least-once). Run one relay per outbox shard to keep per-key order.
type OutboxRelay struct {
	Store    *store.Store
	RDB      redis.UniversalClient
	Interval time.Duration
	Log      *slog.Logger
}

func (o *OutboxRelay) Run(ctx context.Context) {
	every(ctx, o.Interval, func(ctx context.Context) {
		for {
			n, err := o.Store.RelayOutbox(ctx, 500, o.publish)
			if err != nil {
				o.Log.Error("outbox relay", "err", err)
				return
			}
			metrics.OutboxPublished.Add(float64(n))
			if n < 500 {
				break
			}
		}
		if lag, err := o.Store.OutboxLag(ctx); err == nil {
			metrics.OutboxLag.Set(lag.Seconds())
		}
	})
}

// PublishForTest exposes publish to integration tests.
func (o *OutboxRelay) PublishForTest(ctx context.Context, msgs []store.OutboxMsg) error {
	return o.publish(ctx, msgs)
}

func (o *OutboxRelay) publish(ctx context.Context, msgs []store.OutboxMsg) error {
	pipe := o.RDB.Pipeline()
	for _, m := range msgs {
		pipe.XAdd(ctx, &redis.XAddArgs{
			Stream: StreamName(m.Topic, PartitionOf(m.PartitionKey)),
			MaxLen: 1_000_000, Approx: true,
			Values: map[string]any{"message_id": m.MessageID, "key": m.PartitionKey, "payload": string(m.Payload)},
		})
	}
	_, err := pipe.Exec(ctx)
	return err
}

// ---------------------------------------------------------- ticket consumer

type Tickets struct {
	Store *store.Store
	RDB   redis.UniversalClient
	Name  string // consumer name within the group
	Log   *slog.Logger
	// ChaosSkipAck simulates a crash after processing but before acking, so
	// the message is redelivered. The dedupe table must absorb it.
	ChaosSkipAck float64
	// ClaimIdle: messages another consumer has held un-acked this long are
	// taken over (default 30 s).
	ClaimIdle time.Duration
}

const ticketGroup = "ticket-issuer"

func (t *Tickets) Run(ctx context.Context) {
	for p := 0; p < Partitions; p++ {
		go t.consume(ctx, StreamName("order.confirmed", p))
	}
	<-ctx.Done()
}

func (t *Tickets) consume(ctx context.Context, stream string) {
	err := t.RDB.XGroupCreateMkStream(ctx, stream, ticketGroup, "0").Err()
	if err != nil && !strings.Contains(err.Error(), "BUSYGROUP") {
		t.Log.Error("create group", "stream", stream, "err", err)
	}
	lastClaim := time.Time{}
	for ctx.Err() == nil {
		// Take over messages another consumer received but never acked
		// (it crashed, or its pod was rescheduled under a new name).
		idle := t.ClaimIdle
		if idle <= 0 {
			idle = 30 * time.Second
		}
		if time.Since(lastClaim) > idle/3 {
			lastClaim = time.Now()
			msgs, _, err := t.RDB.XAutoClaim(ctx, &redis.XAutoClaimArgs{
				Stream: stream, Group: ticketGroup, Consumer: t.Name,
				MinIdle: idle, Start: "0-0", Count: 100,
			}).Result()
			if err != nil && ctx.Err() == nil {
				t.Log.Error("xautoclaim", "stream", stream, "err", err)
			}
			for _, m := range msgs {
				t.handle(ctx, stream, m)
			}
		}
		// Then drain our own pending (delivered, never acked), then block for
		// new messages.
		for _, id := range []string{"0", ">"} {
			res, err := t.RDB.XReadGroup(ctx, &redis.XReadGroupArgs{
				Group: ticketGroup, Consumer: t.Name, Streams: []string{stream, id},
				Count: 100, Block: time.Second,
			}).Result()
			if err != nil {
				if !errors.Is(err, redis.Nil) && ctx.Err() == nil {
					t.Log.Error("xreadgroup", "stream", stream, "err", err)
					time.Sleep(time.Second)
				}
				continue
			}
			for _, s := range res {
				for _, m := range s.Messages {
					t.handle(ctx, stream, m)
				}
			}
		}
	}
}

func (t *Tickets) handle(ctx context.Context, stream string, m redis.XMessage) {
	msgID, _ := m.Values["message_id"].(string)
	payload, _ := m.Values["payload"].(string)
	var body struct {
		OrderID string `json:"order_id"`
	}
	if err := json.Unmarshal([]byte(payload), &body); err != nil || msgID == "" {
		t.Log.Error("poison message; acking to unblock (would go to a DLQ)", "id", m.ID)
		t.RDB.XAck(ctx, stream, ticketGroup, m.ID)
		return
	}
	processed, err := t.Store.ProcessOnce(ctx, ticketGroup, msgID, func(tx pgx.Tx) error {
		return store.IssueTicket(ctx, tx, body.OrderID)
	})
	if err != nil {
		t.Log.Error("issue ticket; will be redelivered", "order", body.OrderID, "err", err)
		return // no ack: stays pending, retried on the next "0" read
	}
	if processed {
		metrics.TicketsIssued.Inc()
	} else {
		metrics.DuplicateMessages.Inc()
	}
	if t.ChaosSkipAck > 0 && rand.Float64() < t.ChaosSkipAck {
		return // simulated crash before ack
	}
	t.RDB.XAck(ctx, stream, ticketGroup, m.ID)
}
