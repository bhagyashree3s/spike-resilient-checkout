// Integration tests against real Postgres and Redis. They are skipped unless
// DATABASE_URL and REDIS_ADDR are set:
//
//	DATABASE_URL=postgres://... REDIS_ADDR=localhost:6379 go test ./internal/integration/ -v
//
// Each test uses its own event id, so they can share one database.
package integration

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"

	"flashsale/internal/inventory"
	"flashsale/internal/metrics"
	"flashsale/internal/payment"
	"flashsale/internal/psp"
	"flashsale/internal/reservation"
	"flashsale/internal/resilience"
	"flashsale/internal/store"
	"flashsale/internal/worker"
	"flashsale/migrations"
)

var (
	st   *store.Store
	rdb  redis.UniversalClient
	pool *inventory.Pool
	log  = slog.New(slog.NewTextHandler(io.Discard, nil))
)

func TestMain(m *testing.M) {
	dbURL, redisAddr := os.Getenv("DATABASE_URL"), os.Getenv("REDIS_ADDR")
	if dbURL == "" || redisAddr == "" {
		fmt.Println("skipping integration tests: set DATABASE_URL and REDIS_ADDR")
		os.Exit(0)
	}
	ctx := context.Background()
	var err error
	st, err = store.Open(ctx, dbURL, 50)
	if err != nil {
		fmt.Println("postgres:", err)
		os.Exit(1)
	}
	sql, _ := migrations.FS.ReadFile("001_init.sql")
	if _, err := st.DB.Exec(ctx, string(sql)); err != nil {
		fmt.Println("migrate:", err)
		os.Exit(1)
	}
	rdb = redis.NewUniversalClient(&redis.UniversalOptions{Addrs: []string{redisAddr}, PoolSize: 200})
	pool = inventory.New(rdb, 16, 30*time.Second)
	os.Exit(m.Run())
}

func newEvent(t *testing.T, units int, ttl time.Duration) store.Event {
	t.Helper()
	ev := store.Event{ID: "t-" + randHex(6), Name: t.Name(), TotalUnits: units, PriceMinor: 99900, Currency: "INR", HoldTTL: ttl}
	if err := st.UpsertEvent(context.Background(), ev); err != nil {
		t.Fatal(err)
	}
	free := make([]int, units)
	for i := range free {
		free[i] = i + 1
	}
	if err := pool.Load(context.Background(), ev.ID, free); err != nil {
		t.Fatal(err)
	}
	return ev
}

func randHex(n int) string {
	b := make([]byte, n)
	_, _ = rand.Read(b)
	return hex.EncodeToString(b)
}

func countRows(t *testing.T, sql string, args ...any) int {
	t.Helper()
	var n int
	if err := st.DB.QueryRow(context.Background(), sql, args...).Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

// ------------------------------------------------------------ fake PSP

// fakePSP is an idempotent PSP whose behaviour per call can be scripted.
type fakePSP struct {
	mu       sync.Mutex
	charges  map[string]string // idempotency key -> charge id
	requests atomic.Int64
	charged  atomic.Int64
	refunds  atomic.Int64
	// behaviour for the next calls
	mode atomic.Value // "ok" | "decline" | "charge_then_hang" | "down"
}

func newFakePSP() (*fakePSP, *httptest.Server) {
	f := &fakePSP{charges: map[string]string{}}
	f.mode.Store("ok")
	mux := http.NewServeMux()
	mux.HandleFunc("POST /v1/charges", func(w http.ResponseWriter, r *http.Request) {
		f.requests.Add(1)
		key := r.Header.Get("Idempotency-Key")
		mode := f.mode.Load().(string)
		if mode == "down" {
			w.WriteHeader(503)
			return
		}
		if mode == "decline" {
			w.WriteHeader(402)
			w.Write([]byte(`{"id":"ch_declined","status":"declined","decline_code":"insufficient_funds"}`))
			return
		}
		f.mu.Lock()
		id, seen := f.charges[key]
		if !seen {
			id = "ch_" + randHex(6)
			f.charges[key] = id
			f.charged.Add(1)
		}
		f.mu.Unlock()
		if mode == "charge_then_hang" && !seen {
			time.Sleep(1500 * time.Millisecond) // longer than the client timeout
		}
		json.NewEncoder(w).Encode(map[string]string{"id": id, "status": "succeeded"})
	})
	mux.HandleFunc("POST /v1/charges/{id}/refunds", func(w http.ResponseWriter, r *http.Request) {
		f.refunds.Add(1)
		w.Write([]byte(`{}`))
	})
	return f, httptest.NewServer(mux)
}

func newPaymentService(url string, crashAfterCharge float64) *payment.Service {
	c := psp.New(psp.Config{BaseURL: url, Timeout: 500 * time.Millisecond, MaxInFlight: 100, RatePerSec: 10000,
		Breaker: resilience.BreakerConfig{MinRequests: 1000}})
	return payment.New(st, c, payment.Config{DeclineGrace: time.Minute, MaxAttempts: 5, ChaosCrashAfterCharge: crashAfterCharge}, log)
}

// resolveAll runs one reconciler pass over the test event's unresolved
// payments. It must not touch other events' payments: those belong to other
// tests (or earlier runs) and would be replayed against this test's fake PSP.
func resolveAll(t *testing.T, pay *payment.Service, eventID string) {
	t.Helper()
	ctx := context.Background()
	pays, err := st.ClaimUnresolved(ctx, 0, 1000)
	if err != nil {
		t.Fatal(err)
	}
	for i := range pays {
		if pays[i].EventID != eventID {
			continue
		}
		if _, err := pay.Resolve(ctx, &pays[i]); err != nil {
			t.Fatal(err)
		}
	}
}

// sweepAll does what the sweeper does: expire every overdue hold, in batches,
// and put each unit back on sale. Tests must never expire holds without
// releasing them: other events' leftovers (from other tests, or earlier runs
// with no sweeper running) would be stranded.
func sweepAll(t *testing.T) []store.UnitRef {
	t.Helper()
	ctx := context.Background()
	var all []store.UnitRef
	for {
		units, err := st.ExpireHolds(ctx, 1000)
		if err != nil {
			t.Fatal(err)
		}
		for _, u := range units {
			if err := pool.Release(ctx, u.EventID, u.UnitID); err != nil {
				t.Fatal(err)
			}
		}
		all = append(all, units...)
		if len(units) < 1000 {
			return all
		}
	}
}

// ------------------------------------------------------------ inventory

func TestNoOversellUnderConcurrency(t *testing.T) {
	ev := newEvent(t, 2000, time.Minute)
	svc := reservation.New(st, pool, log)
	var held, soldOut, other atomic.Int64
	var wg sync.WaitGroup
	for g := 0; g < 200; g++ {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			for i := 0; i < 30; i++ {
				_, _, err := svc.Reserve(context.Background(), ev.ID, fmt.Sprintf("u%d-%d", g, i), randHex(8), 0)
				switch {
				case err == nil:
					held.Add(1)
				case errors.Is(err, reservation.ErrSoldOut):
					soldOut.Add(1)
				default:
					other.Add(1)
					t.Log(err)
				}
			}
		}(g)
	}
	wg.Wait()
	if held.Load() != 2000 {
		t.Fatalf("held %d, want exactly 2000 (sold_out %d, errors %d)", held.Load(), soldOut.Load(), other.Load())
	}
	if n := countRows(t, `SELECT count(DISTINCT unit_id) FROM reservations WHERE event_id = $1 AND status = 'HELD'`, ev.ID); n != 2000 {
		t.Fatalf("distinct held units %d, want 2000", n)
	}
	if avail, _ := pool.Available(context.Background(), ev.ID); avail != 0 {
		t.Fatalf("redis still has %d free units", avail)
	}
}

func TestHotSeatHasExactlyOneWinner(t *testing.T) {
	ev := newEvent(t, 100, time.Minute)
	svc := reservation.New(st, pool, log)
	var wins, taken atomic.Int64
	var wg sync.WaitGroup
	for g := 0; g < 500; g++ {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			_, _, err := svc.Reserve(context.Background(), ev.ID, fmt.Sprintf("u%d", g), randHex(8), 7)
			if err == nil {
				wins.Add(1)
			} else if errors.Is(err, reservation.ErrUnitTaken) {
				taken.Add(1)
			}
		}(g)
	}
	wg.Wait()
	if wins.Load() != 1 || taken.Load() != 499 {
		t.Fatalf("seat 7: %d winners, %d told taken; want 1 and 499", wins.Load(), taken.Load())
	}
}

// Redis fails over and loses writes: units that are already held reappear as
// free. Postgres must refuse every double allocation and the conservation
// check must clean Redis up.
func TestRedisLostWritesCannotOversell(t *testing.T) {
	ctx := context.Background()
	ev := newEvent(t, 100, time.Minute)
	svc := reservation.New(st, pool, log)
	for i := 0; i < 50; i++ {
		if _, _, err := svc.Reserve(ctx, ev.ID, fmt.Sprintf("first-%d", i), randHex(8), 0); err != nil {
			t.Fatal(err)
		}
	}
	active, _ := st.ActiveUnits(ctx, ev.ID)
	for u := range active { // simulate lost SPOPs
		rdb.SAdd(ctx, inventory.FreeKey(ev.ID, u%pool.Buckets()), u)
	}
	before := metrics.RedisDBDivergence.Value()

	held := 0
	for i := 0; i < 120; i++ {
		_, _, err := svc.Reserve(ctx, ev.ID, fmt.Sprintf("second-%d", i), randHex(8), 0)
		if err == nil {
			held++
		}
	}
	if held != 50 {
		t.Fatalf("second wave held %d units, want exactly the 50 genuinely free", held)
	}
	if n := countRows(t, `SELECT count(*) FROM (SELECT unit_id FROM reservations WHERE event_id = $1 AND status IN ('HELD','PAYING','CONFIRMED') GROUP BY unit_id HAVING count(*) > 1) x`, ev.ID); n != 0 {
		t.Fatalf("%d units double-booked", n)
	}
	if metrics.RedisDBDivergence.Value() == before {
		t.Fatal("expected the divergence counter to record Redis offering owned units")
	}

	// Re-inject and let conservation repair Redis.
	for u := range active {
		rdb.SAdd(ctx, inventory.FreeKey(ev.ID, u%pool.Buckets()), u)
	}
	if err := worker.Conserve(ctx, st, pool, ev, log); err != nil {
		t.Fatal(err)
	}
	free, _, _ := pool.Snapshot(ctx, ev.ID)
	owned, _ := st.ActiveUnits(ctx, ev.ID)
	for u := range free {
		if owned[u] {
			t.Fatalf("unit %d still free in Redis and owned in Postgres after conservation", u)
		}
	}
}

func TestLeakedUnitIsReturned(t *testing.T) {
	ctx := context.Background()
	ev := newEvent(t, 10, time.Minute)
	// Simulate a crash after SPOP but before the INSERT and after the in-flight
	// marker expired: the unit is in neither Redis nor Postgres.
	rdb.SRem(ctx, inventory.FreeKey(ev.ID, 3%pool.Buckets()), 3)
	if err := worker.Conserve(ctx, st, pool, ev, log); err != nil {
		t.Fatal(err)
	}
	if n, _ := pool.Available(ctx, ev.ID); n != 10 {
		t.Fatalf("available %d after conservation, want 10", n)
	}
}

func TestReserveIsIdempotent(t *testing.T) {
	ctx := context.Background()
	ev := newEvent(t, 1, time.Minute)
	svc := reservation.New(st, pool, log)
	r1, replay1, err := svc.Reserve(ctx, ev.ID, "alice", "key-1", 0)
	if err != nil || replay1 {
		t.Fatalf("first: %v replay=%v", err, replay1)
	}
	// Sold out now, but a retry of the same request must get the same hold back.
	r2, replay2, err := svc.Reserve(ctx, ev.ID, "alice", "key-1", 0)
	if err != nil || !replay2 || r2.ID != r1.ID {
		t.Fatalf("retry: err=%v replay=%v id %s vs %s", err, replay2, r2.ID, r1.ID)
	}
	if _, _, err := svc.Reserve(ctx, ev.ID, "bob", "key-2", 0); !errors.Is(err, reservation.ErrSoldOut) {
		t.Fatalf("new request should be sold out, got %v", err)
	}
}

// ------------------------------------------------------------ payments

func hold(t *testing.T, ev store.Event, user string) store.Reservation {
	t.Helper()
	r, _, err := reservation.New(st, pool, log).Reserve(context.Background(), ev.ID, user, randHex(8), 0)
	if err != nil {
		t.Fatal(err)
	}
	return r
}

func TestHappyPathCreatesOrderAndOutbox(t *testing.T) {
	f, srv := newFakePSP()
	defer srv.Close()
	ev := newEvent(t, 5, time.Minute)
	r := hold(t, ev, "alice")
	res, err := newPaymentService(srv.URL, 0).Checkout(context.Background(), r.ID, "alice")
	if err != nil || res.Status != payment.Confirmed || res.OrderID == "" {
		t.Fatalf("checkout: %+v %v", res, err)
	}
	if f.charged.Load() != 1 {
		t.Fatalf("charged %d times", f.charged.Load())
	}
	if n := countRows(t, `SELECT count(*) FROM outbox WHERE partition_key = $1`, r.ID); n != 1 {
		t.Fatalf("outbox rows %d, want 1", n)
	}
}

func TestConcurrentCheckoutClicksChargeOnce(t *testing.T) {
	f, srv := newFakePSP()
	defer srv.Close()
	ev := newEvent(t, 5, time.Minute)
	r := hold(t, ev, "alice")
	pay := newPaymentService(srv.URL, 0)
	var wg sync.WaitGroup
	for i := 0; i < 20; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, _ = pay.Checkout(context.Background(), r.ID, "alice")
		}()
	}
	wg.Wait()
	if f.requests.Load() != 1 {
		t.Fatalf("PSP saw %d charge requests for one reservation, want 1", f.requests.Load())
	}
	if n := countRows(t, `SELECT count(*) FROM orders WHERE reservation_id = $1`, r.ID); n != 1 {
		t.Fatalf("orders %d", n)
	}
}

// "Charged but no order": the process dies after the PSP charged the card.
func TestCrashAfterChargeIsCompletedByReconciler(t *testing.T) {
	f, srv := newFakePSP()
	defer srv.Close()
	ev := newEvent(t, 5, time.Minute)
	r := hold(t, ev, "alice")
	if _, err := newPaymentService(srv.URL, 1.0).Checkout(context.Background(), r.ID, "alice"); err == nil {
		t.Fatal("expected simulated crash")
	}
	if n := countRows(t, `SELECT count(*) FROM orders WHERE reservation_id = $1`, r.ID); n != 0 {
		t.Fatal("order should not exist yet")
	}
	resolveAll(t, newPaymentService(srv.URL, 0), ev.ID)
	got, _ := st.GetReservation(context.Background(), r.ID)
	if got.Status != "CONFIRMED" || got.OrderID == "" {
		t.Fatalf("after reconcile: %+v", got)
	}
	if f.charged.Load() != 1 {
		t.Fatalf("customer charged %d times, want 1 (replay must reuse the idempotency key)", f.charged.Load())
	}
}

// PSP charges, then answers too late. The unit must stay held past its TTL
// while the outcome is unknown, and the reconciler must confirm the order.
func TestTimeoutKeepsUnitAndReconciles(t *testing.T) {
	f, srv := newFakePSP()
	defer srv.Close()
	ctx := context.Background()
	ev := newEvent(t, 5, 1*time.Second)
	r := hold(t, ev, "alice")
	f.mode.Store("charge_then_hang")
	res, err := newPaymentService(srv.URL, 0).Checkout(ctx, r.ID, "alice")
	if err != nil || res.Status != payment.Processing {
		t.Fatalf("want PROCESSING, got %+v %v", res, err)
	}
	time.Sleep(1500 * time.Millisecond) // hold TTL has passed
	for _, u := range sweepAll(t) {
		if u.EventID == ev.ID {
			t.Fatalf("sweeper expired unit %d while its payment was in flight", u.UnitID)
		}
	}
	f.mode.Store("ok")
	resolveAll(t, newPaymentService(srv.URL, 0), ev.ID)
	got, _ := st.GetReservation(ctx, r.ID)
	if got.Status != "CONFIRMED" {
		t.Fatalf("want CONFIRMED after reconcile, got %s", got.Status)
	}
	if f.charged.Load() != 1 {
		t.Fatalf("charged %d times", f.charged.Load())
	}
}

func TestDeclineKeepsHoldThenRetrySucceeds(t *testing.T) {
	f, srv := newFakePSP()
	defer srv.Close()
	ev := newEvent(t, 5, time.Minute)
	r := hold(t, ev, "alice")
	pay := newPaymentService(srv.URL, 0)
	f.mode.Store("decline")
	res, _ := pay.Checkout(context.Background(), r.ID, "alice")
	if res.Status != payment.Declined {
		t.Fatalf("want DECLINED, got %+v", res)
	}
	got, _ := st.GetReservation(context.Background(), r.ID)
	if got.Status != "HELD" {
		t.Fatalf("hold should survive a decline, got %s", got.Status)
	}
	f.mode.Store("ok")
	res, _ = pay.Checkout(context.Background(), r.ID, "alice")
	if res.Status != payment.Confirmed {
		t.Fatalf("retry: %+v", res)
	}
}

func TestPSPDownMeansNoChargeAndHoldKept(t *testing.T) {
	f, srv := newFakePSP()
	defer srv.Close()
	ev := newEvent(t, 5, time.Minute)
	r := hold(t, ev, "alice")
	f.mode.Store("down")
	pay := newPaymentService(srv.URL, 0)
	res, _ := pay.Checkout(context.Background(), r.ID, "alice")
	// 503 from the PSP is ambiguous (UNKNOWN): processing, unit kept.
	if res.Status != payment.Processing {
		t.Fatalf("want PROCESSING for a 503, got %+v", res)
	}
	f.mode.Store("ok")
	resolveAll(t, pay, ev.ID)
	got, _ := st.GetReservation(context.Background(), r.ID)
	if got.Status != "CONFIRMED" || f.charged.Load() != 1 {
		t.Fatalf("after PSP recovery: status %s, charges %d", got.Status, f.charged.Load())
	}
}

func TestExpiredHoldCannotBePaidAndUnitReturns(t *testing.T) {
	f, srv := newFakePSP()
	defer srv.Close()
	ctx := context.Background()
	ev := newEvent(t, 1, 1*time.Second)
	r := hold(t, ev, "alice")
	time.Sleep(1200 * time.Millisecond)
	if _, err := newPaymentService(srv.URL, 0).Checkout(ctx, r.ID, "alice"); !errors.Is(err, store.ErrHoldExpired) {
		t.Fatalf("want ErrHoldExpired, got %v", err)
	}
	if f.requests.Load() != 0 {
		t.Fatal("PSP must not be called for an expired hold")
	}
	sweepAll(t)
	if n, _ := pool.Available(ctx, ev.ID); n != 1 {
		t.Fatalf("unit not back on sale: available=%d", n)
	}
}

func TestOtherUsersCannotPayOrSeeAHold(t *testing.T) {
	_, srv := newFakePSP()
	defer srv.Close()
	ev := newEvent(t, 1, time.Minute)
	r := hold(t, ev, "alice")
	if _, err := newPaymentService(srv.URL, 0).Checkout(context.Background(), r.ID, "mallory"); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("want ErrNotFound for another user, got %v", err)
	}
}

// ------------------------------------------------------------ async pipeline

func TestTicketsExactlyOnceDespiteRedelivery(t *testing.T) {
	_, srv := newFakePSP()
	defer srv.Close()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	ev := newEvent(t, 30, time.Minute)
	pay := newPaymentService(srv.URL, 0)
	for i := 0; i < 30; i++ {
		r := hold(t, ev, fmt.Sprintf("u%d", i))
		if res, err := pay.Checkout(ctx, r.ID, fmt.Sprintf("u%d", i)); err != nil || res.Status != payment.Confirmed {
			t.Fatalf("checkout %d: %+v %v", i, res, err)
		}
	}
	relay := &worker.OutboxRelay{Store: st, RDB: rdb, Interval: 50 * time.Millisecond, Log: log}
	tickets := &worker.Tickets{Store: st, RDB: rdb, Name: "test-" + randHex(4), Log: log, ChaosSkipAck: 0.5}
	go relay.Run(ctx)
	go tickets.Run(ctx)

	deadline := time.Now().Add(15 * time.Second)
	for time.Now().Before(deadline) {
		if countRows(t, `SELECT count(*) FROM orders o LEFT JOIN tickets tk ON tk.order_id = o.id WHERE o.event_id = $1 AND tk.id IS NULL`, ev.ID) == 0 {
			break
		}
		time.Sleep(200 * time.Millisecond)
	}
	if n := countRows(t, `SELECT count(*) FROM orders o LEFT JOIN tickets tk ON tk.order_id = o.id WHERE o.event_id = $1 AND tk.id IS NULL`, ev.ID); n != 0 {
		t.Fatalf("%d orders without a ticket", n)
	}
	time.Sleep(2 * time.Second) // let redeliveries of un-acked messages happen
	if n := countRows(t, `SELECT count(*) FROM tickets tk JOIN orders o ON o.id = tk.order_id WHERE o.event_id = $1`, ev.ID); n != 30 {
		t.Fatalf("%d tickets for 30 orders", n)
	}
	if metrics.DuplicateMessages.Value() == 0 {
		t.Fatal("expected some redelivered messages to be deduplicated (ChaosSkipAck=0.5)")
	}
}

// ------------------------------------------------------------ review fixes

// Checkouts refused locally (rate limit, bulkhead) never reach the PSP, so
// they must not use up the hold's payment attempts.
func TestNotAttemptedChargesDoNotUseUpAttempts(t *testing.T) {
	f, srv := newFakePSP()
	defer srv.Close()
	ev := newEvent(t, 1, time.Minute)
	r := hold(t, ev, "alice")
	throttled := payment.New(st, psp.New(psp.Config{BaseURL: srv.URL, Timeout: 500 * time.Millisecond, RatePerSec: 0.0001}),
		payment.Config{MaxAttempts: 5, DeclineGrace: time.Minute}, log)
	for i := 0; i < 8; i++ {
		res, err := throttled.Checkout(context.Background(), r.ID, "alice")
		if err != nil || res.Status != payment.Unavailable {
			t.Fatalf("attempt %d: want UNAVAILABLE, got %+v %v", i, res, err)
		}
	}
	if f.requests.Load() != 0 {
		t.Fatal("PSP must not be called while locally rate-limited")
	}
	res, err := newPaymentService(srv.URL, 0).Checkout(context.Background(), r.ID, "alice")
	if err != nil || res.Status != payment.Confirmed {
		t.Fatalf("after 8 refused tries the user must still be able to pay: %+v %v", res, err)
	}
}

// While the breaker is open, checkout fails fast without creating a payment.
func TestOpenBreakerStartsNoAttempt(t *testing.T) {
	f, srv := newFakePSP()
	defer srv.Close()
	ev := newEvent(t, 2, time.Minute)
	first, second := hold(t, ev, "alice"), hold(t, ev, "bob")
	pay := payment.New(st, psp.New(psp.Config{BaseURL: srv.URL, Timeout: 500 * time.Millisecond, RatePerSec: 1000,
		Breaker: resilience.BreakerConfig{MinRequests: 1, FailureRatio: 0.5, OpenFor: time.Minute}}),
		payment.Config{MaxAttempts: 5}, log)
	f.mode.Store("down")
	if res, _ := pay.Checkout(context.Background(), first.ID, "alice"); res.Status != payment.Processing {
		t.Fatalf("first call should reach the PSP and be UNKNOWN, got %+v", res)
	}
	res, err := pay.Checkout(context.Background(), second.ID, "bob")
	if err != nil || res.Status != payment.Unavailable {
		t.Fatalf("breaker open: want UNAVAILABLE, got %+v %v", res, err)
	}
	if n := countRows(t, `SELECT count(*) FROM payments WHERE reservation_id = $1`, second.ID); n != 0 {
		t.Fatalf("no payment row should be created while the breaker is open, got %d", n)
	}
	// A retried click on the first (PAYING) reservation still reports its state.
	if res, _ := pay.Checkout(context.Background(), first.ID, "alice"); res.Status != payment.Processing {
		t.Fatalf("retried click should report PROCESSING, got %+v", res)
	}
	// Leave nothing unresolved for later tests or runs.
	f.mode.Store("ok")
	resolveAll(t, newPaymentService(srv.URL, 0), ev.ID)
}

// Messages delivered to a consumer that then died (never acked) are taken
// over by another consumer.
func TestCrashedConsumersMessagesAreReclaimed(t *testing.T) {
	_, srv := newFakePSP()
	defer srv.Close()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	ev := newEvent(t, 10, time.Minute)
	pay := newPaymentService(srv.URL, 0)
	for i := 0; i < 10; i++ {
		r := hold(t, ev, fmt.Sprintf("u%d", i))
		if _, err := pay.Checkout(ctx, r.ID, fmt.Sprintf("u%d", i)); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := st.RelayOutbox(ctx, 1000, (&worker.OutboxRelay{RDB: rdb}).PublishForTest); err != nil {
		t.Fatal(err)
	}
	// A consumer receives everything and dies before processing or acking.
	for p := 0; p < worker.Partitions; p++ {
		stream := worker.StreamName("order.confirmed", p)
		rdb.XGroupCreateMkStream(ctx, stream, "ticket-issuer", "0")
		rdb.XReadGroup(ctx, &redis.XReadGroupArgs{Group: "ticket-issuer", Consumer: "dead-pod", Streams: []string{stream, ">"}, Count: 1000, Block: -1})
	}
	time.Sleep(1500 * time.Millisecond)
	go (&worker.Tickets{Store: st, RDB: rdb, Name: "new-pod-" + randHex(3), Log: log, ClaimIdle: time.Second}).Run(ctx)

	deadline := time.Now().Add(10 * time.Second)
	missing := -1
	for time.Now().Before(deadline) {
		missing = countRows(t, `SELECT count(*) FROM orders o LEFT JOIN tickets tk ON tk.order_id = o.id WHERE o.event_id = $1 AND tk.id IS NULL`, ev.ID)
		if missing == 0 {
			break
		}
		time.Sleep(200 * time.Millisecond)
	}
	if missing != 0 {
		t.Fatalf("%d orders without a ticket: dead consumer's messages were not reclaimed", missing)
	}
}
