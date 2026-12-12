package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"net/http"
	"time"

	"flashsale/internal/config"
	"flashsale/internal/inventory"
	"flashsale/internal/store"
)

// check verifies the guarantees that must never break, straight from the data
// (Postgres, Redis and the PSP's own ledger), without trusting the service.
// The same queries run as scheduled reconciliation jobs in production.
//
// With -wait it keeps re-checking until everything passes or time runs out, so
// it can run right after a load test while the reconciler is still settling.
func check(ctx context.Context, cfg config.Config, args []string) int {
	fs := flag.NewFlagSet("check", flag.ExitOnError)
	eventID := fs.String("event", "drop-1", "event id")
	pspURL := fs.String("psp-url", cfg.PSPBaseURL, "PSP base URL (for /admin/ledger)")
	wait := fs.Duration("wait", 0, "keep re-checking until all pass or this much time passes")
	_ = fs.Parse(args)

	st, err := store.Open(ctx, cfg.DatabaseURL, 4)
	if err != nil {
		fmt.Println("open db:", err)
		return 2
	}
	defer st.Close()
	rdb := openRedis(cfg)
	defer rdb.Close()
	pool := inventory.New(rdb, cfg.Buckets, 0)
	ev, err := st.GetEvent(ctx, *eventID)
	if err != nil {
		fmt.Println("event:", err)
		return 2
	}

	deadline := time.Now().Add(*wait)
	for {
		results, summary, err := runChecks(ctx, st, pool, ev, *pspURL)
		if err != nil {
			fmt.Println("check error:", err)
			return 2
		}
		failed := 0
		for _, r := range results {
			if !r.ok {
				failed++
			}
		}
		if failed == 0 || time.Now().After(deadline) {
			fmt.Printf("\nevent %s: %s\n\n", ev.ID, summary)
			for _, r := range results {
				mark := "PASS"
				if !r.ok {
					mark = "FAIL"
				}
				fmt.Printf("  [%s] %-52s %s\n", mark, r.name, r.detail)
			}
			fmt.Println()
			if failed > 0 {
				fmt.Printf("%d invariant(s) violated\n", failed)
				return 1
			}
			fmt.Println("all invariants hold")
			return 0
		}
		time.Sleep(3 * time.Second)
	}
}

type result struct {
	name   string
	ok     bool
	detail string
}

type ledgerCharge struct {
	ID       string            `json:"id"`
	Status   string            `json:"status"`
	Amount   int64             `json:"amount"`
	Metadata map[string]string `json:"metadata"`
}

func runChecks(ctx context.Context, st *store.Store, pool *inventory.Pool, ev store.Event, pspURL string) ([]result, string, error) {
	db := st.DB
	count := func(sql string, args ...any) int {
		var n int
		if err := db.QueryRow(ctx, sql, args...).Scan(&n); err != nil {
			return -1
		}
		return n
	}
	var out []result
	add := func(name string, ok bool, format string, a ...any) {
		out = append(out, result{name, ok, fmt.Sprintf(format, a...)})
	}

	// --- no double-sell
	dupOrders := count(`SELECT count(*) FROM (SELECT unit_id FROM orders WHERE event_id = $1 GROUP BY unit_id HAVING count(*) > 1) x`, ev.ID)
	add("no unit sold twice", dupOrders == 0, "%d units with >1 order", dupOrders)
	dupLive := count(`SELECT count(*) FROM (SELECT unit_id FROM reservations WHERE event_id = $1 AND status IN ('HELD','PAYING','CONFIRMED') GROUP BY unit_id HAVING count(*) > 1) x`, ev.ID)
	add("no unit with two live reservations", dupLive == 0, "%d units", dupLive)
	sold := count(`SELECT count(*) FROM orders WHERE event_id = $1`, ev.ID)
	add("orders <= inventory", sold >= 0 && sold <= ev.TotalUnits, "%d orders for %d units", sold, ev.TotalUnits)

	// --- order/payment consistency
	badConfirmed := count(`
		SELECT count(*) FROM reservations r WHERE r.event_id = $1 AND r.status = 'CONFIRMED' AND (
			(SELECT count(*) FROM orders o WHERE o.reservation_id = r.id) <> 1 OR
			(SELECT count(*) FROM payments p WHERE p.reservation_id = r.id AND p.status = 'SUCCEEDED') <> 1)`, ev.ID)
	add("each confirmed hold: 1 order + 1 paid payment", badConfirmed == 0, "%d violations", badConfirmed)
	orphanOrders := count(`SELECT count(*) FROM orders o JOIN reservations r ON r.id = o.reservation_id WHERE o.event_id = $1 AND r.status <> 'CONFIRMED'`, ev.ID)
	add("every order's reservation is CONFIRMED", orphanOrders == 0, "%d orphan orders", orphanOrders)

	// --- money, checked against the PSP's own ledger.
	// Read order matters: a charge always exists before its order. So orders
	// read BEFORE the ledger must all appear in it, and charges in the ledger
	// must all have an order in a read taken AFTER it. Anything else is a real
	// violation, not a snapshot race with work still in flight.
	ordersBefore, err := orderCharges(ctx, st, ev.ID)
	if err != nil {
		return nil, "", err
	}
	ledger, err := fetchLedger(ctx, pspURL)
	if err != nil {
		return nil, "", fmt.Errorf("psp ledger: %w", err)
	}
	ordersAfter, err := orderCharges(ctx, st, ev.ID)
	if err != nil {
		return nil, "", err
	}

	netCharges := map[string]int{} // reservation -> non-refunded successful charges
	var chargedNoOrder, succeeded, declined, refunded int
	ledgerOK := map[string]bool{}
	for _, c := range ledger {
		if c.Metadata["event_id"] != ev.ID {
			continue
		}
		switch c.Status {
		case "succeeded":
			succeeded++
			netCharges[c.Metadata["reservation_id"]]++
			ledgerOK[c.ID] = true
			if !ordersAfter[c.ID] {
				chargedNoOrder++
			}
		case "declined":
			declined++
		case "refunded":
			refunded++
		}
	}
	doubleCharged := 0
	for _, n := range netCharges {
		if n > 1 {
			doubleCharged++
		}
	}
	add("no customer charged twice (PSP ledger)", doubleCharged == 0, "%d reservations with >1 kept charge", doubleCharged)
	add("no charge without an order (PSP ledger)", chargedNoOrder == 0, "%d kept charges with no order", chargedNoOrder)
	unpaidOrders := 0
	for id := range ordersBefore {
		if !ledgerOK[id] {
			unpaidOrders++
		}
	}
	add("no order without a kept charge", unpaidOrders == 0, "%d orders", unpaidOrders)

	// --- inventory conservation: every unit is free XOR owned XOR in flight
	free, inflight, err := pool.Snapshot(ctx, ev.ID)
	if err != nil {
		return nil, "", err
	}
	active, err := st.ActiveUnits(ctx, ev.ID)
	if err != nil {
		return nil, "", err
	}
	both, missing := 0, 0
	for u := 1; u <= ev.TotalUnits; u++ {
		if free[u] && active[u] {
			both++
		}
		if !free[u] && !active[u] && !inflight[u] {
			missing++
		}
	}
	add("inventory conserved (Redis free vs Postgres owned)", both == 0 && missing == 0,
		"%d free, %d owned, %d in flight, %d double-listed, %d leaked", len(free), len(active), len(inflight), both, missing)

	// --- nothing stuck
	overdue := count(`SELECT count(*) FROM reservations WHERE event_id = $1 AND status = 'HELD' AND expires_at < now() - interval '10 seconds'`, ev.ID)
	add("no overdue holds (sweeper keeping up)", overdue == 0, "%d", overdue)
	unresolved := count(`SELECT count(*) FROM payments p JOIN reservations r ON r.id = p.reservation_id WHERE r.event_id = $1 AND p.status IN ('PENDING','UNKNOWN')`, ev.ID)
	add("no unresolved payments", unresolved == 0, "%d PENDING/UNKNOWN", unresolved)
	refundPending := count(`SELECT count(*) FROM payments p JOIN reservations r ON r.id = p.reservation_id WHERE r.event_id = $1 AND p.status = 'REFUND_PENDING'`, ev.ID)
	add("no refunds outstanding", refundPending == 0, "%d", refundPending)
	noTicket := count(`SELECT count(*) FROM orders o LEFT JOIN tickets t ON t.order_id = o.id WHERE o.event_id = $1 AND t.id IS NULL`, ev.ID)
	add("exactly one ticket per order", noTicket == 0, "%d orders without a ticket", noTicket)
	unpublished := count(`SELECT count(*) FROM outbox WHERE published_at IS NULL`)
	add("outbox drained", unpublished == 0, "%d unpublished", unpublished)

	held := count(`SELECT count(*) FROM reservations WHERE event_id = $1 AND status = 'HELD'`, ev.ID)
	paying := count(`SELECT count(*) FROM reservations WHERE event_id = $1 AND status = 'PAYING'`, ev.ID)
	summary := fmt.Sprintf("%d units: %d sold, %d held, %d paying, %d free | PSP ledger: %d kept charges, %d declined, %d refunded",
		ev.TotalUnits, sold, held, paying, len(free), succeeded, declined, refunded)
	return out, summary, nil
}

func fetchLedger(ctx context.Context, base string) ([]ledgerCharge, error) {
	req, _ := http.NewRequestWithContext(ctx, http.MethodGet, base+"/admin/ledger", nil)
	resp, err := (&http.Client{Timeout: 30 * time.Second}).Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	var out []ledgerCharge
	return out, json.NewDecoder(resp.Body).Decode(&out)
}

// orderCharges returns the PSP charge ids behind the event's orders.
func orderCharges(ctx context.Context, st *store.Store, eventID string) (map[string]bool, error) {
	rows, err := st.DB.Query(ctx, `SELECT p.psp_charge_id FROM payments p JOIN orders o ON o.payment_id = p.id WHERE o.event_id = $1`, eventID)
	if err != nil {
		return nil, err
	}
	out := map[string]bool{}
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			rows.Close()
			return nil, err
		}
		out[id] = true
	}
	rows.Close()
	return out, rows.Err()
}
