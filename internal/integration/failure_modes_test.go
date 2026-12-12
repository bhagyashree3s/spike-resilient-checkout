package integration

// Failure modes at the edges of the reservation and payment paths: database
// errors, INSERTs whose outcome is unknown, exhausted connection pools,
// reused idempotency keys, a broken Redis bucket, pool rebuilds during a sale
// and payments that outlive the PSP's idempotency window.

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"flashsale/internal/api"
	"flashsale/internal/inventory"
	"flashsale/internal/payment"
	"flashsale/internal/psp"
	"flashsale/internal/reservation"
	"flashsale/internal/resilience"
	"flashsale/internal/store"
	"flashsale/internal/worker"
)

func execSQL(t *testing.T, sql string, args ...any) {
	t.Helper()
	if _, err := st.DB.Exec(context.Background(), sql, args...); err != nil {
		t.Fatalf("%s: %v", sql, err)
	}
}

func newPaymentServiceOn(s *store.Store, url string) *payment.Service {
	c := psp.New(psp.Config{BaseURL: url, Timeout: 500 * time.Millisecond, MaxInFlight: 100, RatePerSec: 10000,
		Breaker: resilience.BreakerConfig{MinRequests: 1000}})
	return payment.New(s, c, payment.Config{DeclineGrace: time.Minute, MaxAttempts: 5}, log)
}

// assertConserved checks that every unit is in exactly one place: free in
// Redis, owned in Postgres, or (briefly) in flight. Never free and owned.
func assertConserved(t *testing.T, ev store.Event) {
	t.Helper()
	ctx := context.Background()
	free, inflight, err := pool.Snapshot(ctx, ev.ID)
	if err != nil {
		t.Fatal(err)
	}
	owned, err := st.ActiveUnits(ctx, ev.ID)
	if err != nil {
		t.Fatal(err)
	}
	for u := 1; u <= ev.TotalUnits; u++ {
		switch {
		case free[u] && owned[u]:
			t.Fatalf("unit %d is free in Redis and owned in Postgres", u)
		case !free[u] && !owned[u] && !inflight[u]:
			t.Fatalf("unit %d is nowhere (leaked)", u)
		}
	}
	if n := countRows(t, `SELECT count(*) FROM (SELECT unit_id FROM reservations WHERE event_id = $1
		AND status IN ('HELD','PAYING','CONFIRMED') GROUP BY unit_id HAVING count(*) > 1) x`, ev.ID); n != 0 {
		t.Fatalf("%d units have two live holds", n)
	}
}

// If Postgres can't be asked whether a request is a retry, the answer is
// "try again", never "sold out": the buyer may already hold a unit.
func TestDatabaseErrorIsNotReportedAsSoldOut(t *testing.T) {
	ctx := context.Background()
	ev := newEvent(t, 1, time.Minute)
	first, _, err := reservation.New(st, pool, log).Reserve(ctx, ev.ID, "alice", "k1", 0)
	if err != nil {
		t.Fatal(err)
	}

	// A service whose database has gone away, with the event config cached.
	broken, err := store.Open(ctx, os.Getenv("DATABASE_URL"), 2)
	if err != nil {
		t.Fatal(err)
	}
	svc := reservation.New(broken, pool, log)
	if _, err := svc.Event(ctx, ev.ID); err != nil {
		t.Fatal(err)
	}
	broken.Close()

	// Redis is empty, so the service has to ask Postgres, and can't.
	for _, who := range [][2]string{{"alice", "k1"}, {"bob", "k2"}} { // a retry, and a new buyer
		_, _, err := svc.Reserve(ctx, ev.ID, who[0], who[1], 0)
		if err == nil || errors.Is(err, reservation.ErrSoldOut) || errors.Is(err, reservation.ErrUnitTaken) {
			t.Fatalf("%s: want an infrastructure error, got %v", who[0], err)
		}
	}
	// Over HTTP that is a 503 with Retry-After, so the client retries with the same key.
	h := api.New(svc, nil, broken, api.Limits{Checkout: 1, Reserve: 1, Read: 1},
		func(context.Context) error { return nil }, "", log).Handler()
	req := httptest.NewRequest(http.MethodPost, "/v1/events/"+ev.ID+"/reservations", nil)
	req.Header.Set("X-User-ID", "alice")
	req.Header.Set("Idempotency-Key", "k1")
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusServiceUnavailable || rec.Header().Get("Retry-After") == "" {
		t.Fatalf("HTTP: got %d (Retry-After %q), want 503 with Retry-After", rec.Code, rec.Header().Get("Retry-After"))
	}

	// With the database back, the retry gets the original hold and bob is told sold out.
	good := reservation.New(st, pool, log)
	r, replay, err := good.Reserve(ctx, ev.ID, "alice", "k1", 0)
	if err != nil || !replay || r.ID != first.ID {
		t.Fatalf("retry after recovery: err=%v replay=%v", err, replay)
	}
	if _, _, err := good.Reserve(ctx, ev.ID, "bob", "k2", 0); !errors.Is(err, reservation.ErrSoldOut) {
		t.Fatalf("bob: want sold out, got %v", err)
	}
}

// The client gives up while Postgres is still running the INSERT, which may
// then commit. The unit must not go back on sale until conservation has seen
// what Postgres decided.
func TestUnknownInsertOutcomeKeepsUnitOffSale(t *testing.T) {
	ctx := context.Background()
	ev := newEvent(t, 1, time.Minute)
	fn := "slow_insert_" + strings.ReplaceAll(ev.ID, "-", "_")
	execSQL(t, `CREATE FUNCTION `+fn+`() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN PERFORM pg_sleep(0.5); RETURN NEW; END $$`)
	execSQL(t, `CREATE TRIGGER `+fn+` BEFORE INSERT ON reservations FOR EACH ROW WHEN (NEW.event_id = '`+ev.ID+`') EXECUTE FUNCTION `+fn+`()`)
	defer func() {
		execSQL(t, `DROP TRIGGER IF EXISTS `+fn+` ON reservations`)
		execSQL(t, `DROP FUNCTION IF EXISTS `+fn+`()`)
	}()

	// Short in-flight TTL so the test doesn't wait 30 s for conservation.
	qpool := inventory.New(rdb, 16, 2*time.Second)
	svc := reservation.New(st, qpool, log)
	if _, err := svc.Event(ctx, ev.ID); err != nil {
		t.Fatal(err)
	}
	short, cancel := context.WithTimeout(ctx, 150*time.Millisecond)
	_, _, err := svc.Reserve(short, ev.ID, "alice", "k1", 0)
	cancel()
	if err == nil {
		t.Fatal("expected the reservation to time out mid-INSERT")
	}
	if errors.Is(err, store.ErrHoldNotWritten) {
		t.Fatalf("a timeout after the INSERT was sent must count as unknown, got %v", err)
	}

	// While the outcome is unknown, nobody else can have the unit.
	if n, _ := qpool.Available(ctx, ev.ID); n != 0 {
		t.Fatalf("unit back on sale while its INSERT may still commit (%d free)", n)
	}
	if _, _, err := svc.Reserve(ctx, ev.ID, "bob", "k2", 0); !errors.Is(err, reservation.ErrSoldOut) {
		t.Fatalf("bob: want sold out while the unit is quarantined, got %v", err)
	}

	// Let the server finish, then let the in-flight marker expire and run conservation.
	time.Sleep(2500 * time.Millisecond)
	if err := worker.Conserve(ctx, st, qpool, ev, log); err != nil {
		t.Fatal(err)
	}
	owned, _ := st.ActiveUnits(ctx, ev.ID)
	free, _ := qpool.Available(ctx, ev.ID)
	if owned[1] {
		// The INSERT committed after the client gave up: alice owns the unit,
		// it stays off sale, and her retry gets the hold back.
		if free != 0 {
			t.Fatal("unit owned in Postgres and free in Redis")
		}
		r, replay, err := svc.Reserve(ctx, ev.ID, "alice", "k1", 0)
		if err != nil || !replay || r.UnitID != 1 {
			t.Fatalf("alice's retry: err=%v replay=%v unit=%d", err, replay, r.UnitID)
		}
	} else if free != 1 {
		// The INSERT was cancelled: conservation must return the unit.
		t.Fatalf("INSERT didn't commit but the unit wasn't returned (free=%d)", free)
	}
	assertConserved(t, ev)
	t.Logf("insert committed after the timeout: %v", owned[1])
}

// Reservations fill their own pool; checkout still has connections, and a
// reservation that can't get one fails fast, says so, and returns its unit
// to sale at once (nothing was sent, so nothing can have been written).
func TestCheckoutKeepsItsConnectionsWhenReservationsSaturate(t *testing.T) {
	ctx := context.Background()
	pools, err := store.OpenPools(ctx, os.Getenv("DATABASE_URL"), 10) // 4 reserve, 3 checkout, 2 read, 2 workers
	if err != nil {
		t.Fatal(err)
	}
	defer pools.Close()
	ev := newEvent(t, 5, time.Minute)
	resv := reservation.New(pools.Reserve, pool, log)
	r, _, err := resv.Reserve(ctx, ev.ID, "alice", randHex(8), 0)
	if err != nil {
		t.Fatal(err)
	}

	var held []*pgxpool.Conn
	defer func() {
		for _, c := range held {
			c.Release()
		}
	}()
	for i := 0; i < 4; i++ {
		c, err := pools.Reserve.DB.Acquire(ctx)
		if err != nil {
			t.Fatal(err)
		}
		held = append(held, c)
	}

	f, srv := newFakePSP()
	defer srv.Close()
	cctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	res, err := newPaymentServiceOn(pools.Checkout, srv.URL).Checkout(cctx, r.ID, "alice")
	cancel()
	if err != nil || res.Status != payment.Confirmed {
		t.Fatalf("checkout while the reservation pool is exhausted: %v %+v", err, res)
	}
	if f.charged.Load() != 1 {
		t.Fatalf("charged %d times", f.charged.Load())
	}

	before, _ := pool.Available(ctx, ev.ID)
	rctx, cancel := context.WithTimeout(ctx, 200*time.Millisecond)
	_, _, err = resv.Reserve(rctx, ev.ID, "bob", randHex(8), 0)
	cancel()
	if !errors.Is(err, store.ErrHoldNotWritten) {
		t.Fatalf("want a not-written error when no connection is free, got %v", err)
	}
	if after, _ := pool.Available(ctx, ev.ID); after != before {
		t.Fatalf("free units %d before, %d after: the unit should be back on sale immediately", before, after)
	}
}

// An Idempotency-Key stands for one request. Repeats get the same hold, even
// when they arrive at the same time; reusing the key for another seat is refused.
func TestIdempotencyKeyStandsForOneRequest(t *testing.T) {
	ctx := context.Background()
	ev := newEvent(t, 10, time.Minute)
	svc := reservation.New(st, pool, log)

	r1, _, err := svc.Reserve(ctx, ev.ID, "alice", "k1", 3)
	if err != nil {
		t.Fatal(err)
	}
	if r2, replay, err := svc.Reserve(ctx, ev.ID, "alice", "k1", 3); err != nil || !replay || r2.ID != r1.ID {
		t.Fatalf("same request: err=%v replay=%v", err, replay)
	}
	if _, _, err := svc.Reserve(ctx, ev.ID, "alice", "k1", 5); !errors.Is(err, reservation.ErrKeyReused) {
		t.Fatalf("same key, other seat: want ErrKeyReused, got %v", err)
	}
	if _, _, err := svc.Reserve(ctx, ev.ID, "bob", "k9", 5); err != nil { // seat 5 was not taken by the refused request
		t.Fatalf("seat 5 should still be free: %v", err)
	}
	if _, replay, err := svc.Reserve(ctx, ev.ID, "carol", "k1", 0); err != nil || replay { // keys are per user
		t.Fatalf("carol's k1 is a different request: err=%v replay=%v", err, replay)
	}

	// Ten copies of one request at once: one hold, and all ten see it.
	var wg sync.WaitGroup
	ids := make([]string, 10)
	errs := make([]error, 10)
	for i := range ids {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			r, _, err := svc.Reserve(ctx, ev.ID, "dave", "burst", 0)
			ids[i], errs[i] = r.ID, err
		}(i)
	}
	wg.Wait()
	for i := range ids {
		if errs[i] != nil || ids[i] != ids[0] {
			t.Fatalf("copy %d: id %q err %v (first id %q)", i, ids[i], errs[i], ids[0])
		}
	}
	if n := countRows(t, `SELECT count(*) FROM reservations WHERE event_id = $1 AND user_id = 'dave'`, ev.ID); n != 1 {
		t.Fatalf("dave has %d reservations, want 1", n)
	}
	assertConserved(t, ev)
}

// A bucket whose shard is failing is skipped. Once the healthy buckets are
// empty the answer is "try again", not "sold out": the failed bucket may
// still hold units.
func TestUnavailableBucketIsSkipped(t *testing.T) {
	ctx := context.Background()
	ev := newEvent(t, 32, time.Minute) // 2 units per bucket
	svc := reservation.New(st, pool, log)
	bad := inventory.FreeKey(ev.ID, 5)
	rdb.Del(ctx, bad)
	rdb.Set(ctx, bad, "not a set", 0) // every script on this bucket now errors
	defer rdb.Del(ctx, bad)

	for i := 0; i < 30; i++ {
		if _, _, err := svc.Reserve(ctx, ev.ID, fmt.Sprintf("u%d", i), randHex(8), 0); err != nil {
			t.Fatalf("reservation %d failed although 15 buckets are healthy: %v", i, err)
		}
	}
	_, _, err := svc.Reserve(ctx, ev.ID, "late", randHex(8), 0)
	if err == nil || errors.Is(err, reservation.ErrSoldOut) {
		t.Fatalf("with one bucket unreadable, want an error rather than sold out, got %v", err)
	}
}

// Wiping and reloading the pool is refused while the sale is live. Repairing
// online (conservation) is safe even with buyers reserving at the same time,
// including when Redis has lost everything.
func TestPoolRebuildDuringASale(t *testing.T) {
	ctx := context.Background()
	ev := newEvent(t, 40, time.Minute)
	svc := reservation.New(st, pool, log)
	for i := 0; i < 10; i++ {
		if _, _, err := svc.Reserve(ctx, ev.ID, fmt.Sprintf("early-%d", i), randHex(8), 0); err != nil {
			t.Fatal(err)
		}
	}
	if _, _, err := worker.ResetPool(ctx, st, pool, ev, time.Minute); !errors.Is(err, worker.ErrSaleActive) {
		t.Fatalf("reset during a sale: want ErrSaleActive, got %v", err)
	}

	// Redis loses this event's data. Buyers keep coming while we repair online.
	for b := 0; b < pool.Buckets(); b++ {
		rdb.Del(ctx, inventory.FreeKey(ev.ID, b), inventory.InflightKey(ev.ID, b))
	}
	stop := make(chan struct{})
	var wg sync.WaitGroup
	for g := 0; g < 4; g++ {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			for i := 0; ; i++ {
				select {
				case <-stop:
					return
				default:
				}
				_, _, _ = svc.Reserve(ctx, ev.ID, fmt.Sprintf("buyer-%d-%d", g, i), randHex(8), 0)
				time.Sleep(2 * time.Millisecond)
			}
		}(g)
	}
	for i := 0; i < 5; i++ {
		if err := worker.Conserve(ctx, st, pool, ev, log); err != nil {
			t.Fatal(err)
		}
		time.Sleep(20 * time.Millisecond)
	}
	close(stop)
	wg.Wait()
	if err := worker.Conserve(ctx, st, pool, ev, log); err != nil {
		t.Fatal(err)
	}
	assertConserved(t, ev)

	// Once the sale is quiet (quiet=0 stands in for "paused, and the quiet
	// period has passed") a reset rebuilds exactly free = all − owned.
	free, owned, err := worker.ResetPool(ctx, st, pool, ev, 0)
	if err != nil {
		t.Fatal(err)
	}
	active, _ := st.ActiveUnits(ctx, ev.ID)
	if owned != len(active) || free+owned != ev.TotalUnits {
		t.Fatalf("reset: %d free + %d owned, want %d total with %d owned", free, owned, ev.TotalUnits, len(active))
	}
	assertConserved(t, ev)
}

// The reconciler replays idempotency keys only while the PSP still remembers
// them (24 h). An older unresolved payment is left UNKNOWN, never failed
// automatically and never replayed, and it shows up as stuck for a person.
func TestNoReplayOutsidePSPIdempotencyWindow(t *testing.T) {
	ctx := context.Background()
	ev := newEvent(t, 1, time.Minute)
	r := hold(t, ev, "alice")
	p, _, err := st.BeginCheckout(ctx, r.ID, "alice", 5, true)
	if err != nil || p == nil {
		t.Fatalf("begin checkout: %v", err)
	}
	execSQL(t, `UPDATE payments SET status = 'UNKNOWN', created_at = now() - interval '24 hours',
		updated_at = now() - interval '1 hour' WHERE id = $1`, p.ID)
	defer func() { // don't leave a fake stuck payment behind for later runs
		if err := st.FinalizeFailure(ctx, p.ID, "test cleanup", 0); err != nil {
			t.Error(err)
		}
	}()

	claimed, err := st.ClaimUnresolved(ctx, 0, 1000)
	if err != nil {
		t.Fatal(err)
	}
	for _, c := range claimed {
		if c.ID == p.ID {
			t.Fatal("the reconciler would replay a key the PSP may have forgotten, which could charge twice")
		}
	}
	if n, err := st.CountStuckPayments(ctx, 5*time.Minute); err != nil || n < 1 {
		t.Fatalf("stuck payments: %d, %v; want this one counted (it pages)", n, err)
	}
	if n := countRows(t, `SELECT count(*) FROM payments p JOIN reservations r ON r.id = p.reservation_id
		WHERE p.id = $1 AND p.status = 'UNKNOWN' AND r.status = 'PAYING'`, p.ID); n != 1 {
		t.Fatal("payment must stay UNKNOWN and the unit stay held until someone resolves it")
	}
}
