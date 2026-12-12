// flashsale is the reservation service. One binary, several subcommands:
//
//	flashsale migrate                      apply the schema
//	flashsale seed -event ID -units N ...  create an event and load its units into Redis
//	flashsale serve [-api] [-workers]      run the HTTP API and/or background workers
//	flashsale rebuild-pool -event ID       rebuild Redis from Postgres (after losing Redis)
//	flashsale check -event ID              verify the correctness invariants (exit 1 on failure)
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"sort"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/redis/go-redis/v9"

	"flashsale/internal/api"
	"flashsale/internal/config"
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

func main() {
	if len(os.Args) < 2 {
		fmt.Fprintln(os.Stderr, "usage: flashsale <migrate|seed|serve|rebuild-pool|check> [flags]")
		os.Exit(2)
	}
	log := slog.New(slog.NewJSONHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelInfo}))
	cfg := config.Load()
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	var err error
	cmd, args := os.Args[1], os.Args[2:]
	switch cmd {
	case "migrate":
		err = migrate(ctx, cfg)
	case "seed":
		err = seed(ctx, cfg, args, log)
	case "serve":
		err = serve(ctx, cfg, args, log)
	case "rebuild-pool":
		err = rebuildPool(ctx, cfg, args, log)
	case "check":
		os.Exit(check(ctx, cfg, args))
	default:
		err = fmt.Errorf("unknown command %q", cmd)
	}
	if err != nil {
		log.Error(cmd+" failed", "err", err)
		os.Exit(1)
	}
}

func openRedis(cfg config.Config) redis.UniversalClient {
	return redis.NewUniversalClient(&redis.UniversalOptions{
		Addrs:        []string{cfg.RedisAddr},
		Password:     cfg.RedisPass,
		PoolSize:     256,
		DialTimeout:  500 * time.Millisecond,
		ReadTimeout:  250 * time.Millisecond, // the reservation budget is 400 ms end to end
		WriteTimeout: 250 * time.Millisecond,
	})
}

func migrate(ctx context.Context, cfg config.Config) error {
	st, err := store.Open(ctx, cfg.DatabaseURL, 2)
	if err != nil {
		return err
	}
	defer st.Close()
	entries, err := migrations.FS.ReadDir(".")
	if err != nil {
		return err
	}
	names := []string{}
	for _, e := range entries {
		names = append(names, e.Name())
	}
	sort.Strings(names)
	for _, n := range names {
		if len(n) < 4 || n[len(n)-4:] != ".sql" {
			continue
		}
		sql, err := migrations.FS.ReadFile(n)
		if err != nil {
			return err
		}
		if _, err := st.DB.Exec(ctx, string(sql)); err != nil {
			return fmt.Errorf("%s: %w", n, err)
		}
		fmt.Println("applied", n)
	}
	return nil
}

func seed(ctx context.Context, cfg config.Config, args []string, log *slog.Logger) error {
	fs := flag.NewFlagSet("seed", flag.ExitOnError)
	id := fs.String("event", "drop-1", "event id")
	name := fs.String("name", "Flash drop", "event name")
	units := fs.Int("units", 50000, "number of sellable units")
	price := fs.Int64("price", 250000, "price in minor units (paise)")
	currency := fs.String("currency", "INR", "currency")
	ttl := fs.Duration("hold-ttl", 10*time.Minute, "how long a hold lasts before it expires")
	_ = fs.Parse(args)

	st, err := store.Open(ctx, cfg.DatabaseURL, 4)
	if err != nil {
		return err
	}
	defer st.Close()
	if existing, err := st.GetEvent(ctx, *id); err == nil && existing.TotalUnits != *units {
		return fmt.Errorf("event %s exists with %d units; use a new event id", *id, existing.TotalUnits)
	}
	ev := store.Event{ID: *id, Name: *name, TotalUnits: *units, PriceMinor: *price, Currency: *currency, HoldTTL: *ttl}
	if err := st.UpsertEvent(ctx, ev); err != nil {
		return err
	}
	rdb := openRedis(cfg)
	defer rdb.Close()
	if err := loadPool(ctx, st, inventory.New(rdb, cfg.Buckets, 0), ev, resetQuiet); err != nil {
		return err
	}
	log.Info("seeded", "event", *id, "units", *units, "hold_ttl", ttl.String())
	return nil
}

// resetQuiet is how long an event must have had no new reservations before
// its pool may be wiped and reloaded.
const resetQuiet = 2 * time.Minute

// rebuildPool makes Redis agree with Postgres. By default it repairs online
// (one conservation pass: safe during a live sale, and enough to refill a
// Redis that lost its data). -reset wipes and reloads the pool instead; it is
// refused if the event had reservations in the last 2 minutes, unless -force
// is given after pausing the sale.
func rebuildPool(ctx context.Context, cfg config.Config, args []string, log *slog.Logger) error {
	fs := flag.NewFlagSet("rebuild-pool", flag.ExitOnError)
	id := fs.String("event", "drop-1", "event id")
	reset := fs.Bool("reset", false, "wipe and reload the pool instead of repairing it online")
	force := fs.Bool("force", false, "with -reset: skip the recent-reservations check (pause the sale first)")
	_ = fs.Parse(args)
	st, err := store.Open(ctx, cfg.DatabaseURL, 4)
	if err != nil {
		return err
	}
	defer st.Close()
	ev, err := st.GetEvent(ctx, *id)
	if err != nil {
		return err
	}
	rdb := openRedis(cfg)
	defer rdb.Close()
	pool := inventory.New(rdb, cfg.Buckets, 0)
	if !*reset {
		if err := worker.Conserve(ctx, st, pool, ev, log); err != nil {
			return err
		}
		n, err := pool.Available(ctx, ev.ID)
		if err != nil {
			return err
		}
		fmt.Printf("pool for %s repaired online: %d free\n", ev.ID, n)
		return nil
	}
	quiet := resetQuiet
	if *force {
		quiet = 0
	}
	return loadPool(ctx, st, pool, ev, quiet)
}

// loadPool sets Redis' free units to (all units) - (units Postgres says are owned).
func loadPool(ctx context.Context, st *store.Store, pool *inventory.Pool, ev store.Event, quiet time.Duration) error {
	free, owned, err := worker.ResetPool(ctx, st, pool, ev, quiet)
	if err != nil {
		return err
	}
	fmt.Printf("pool for %s: %d free, %d owned in Postgres\n", ev.ID, free, owned)
	return nil
}

func serve(ctx context.Context, cfg config.Config, args []string, log *slog.Logger) error {
	fs := flag.NewFlagSet("serve", flag.ExitOnError)
	runAPI := fs.Bool("api", true, "serve the HTTP API")
	runWorkers := fs.Bool("workers", true, "run sweeper, reconciler, outbox relay and ticket consumer")
	_ = fs.Parse(args)

	// One connection pool per workload (store.OpenPools), so reservations or
	// reconciler replays can't take the connections checkouts need.
	pools, err := store.OpenPools(ctx, cfg.DatabaseURL, cfg.DBMaxConns)
	if err != nil {
		return err
	}
	defer pools.Close()
	rdb := openRedis(cfg)
	defer rdb.Close()

	pool := inventory.New(rdb, cfg.Buckets, 30*time.Second)
	pspClient := psp.New(psp.Config{
		BaseURL: cfg.PSPBaseURL, APIKey: cfg.PSPAPIKey, Timeout: cfg.PSPTimeout,
		MaxInFlight: cfg.PSPInFlight, RatePerSec: cfg.PSPRate,
		Breaker: resilience.BreakerConfig{WindowSize: 100, MinRequests: 20, FailureRatio: 0.5, OpenFor: 5 * time.Second, HalfOpenMax: 3},
	})
	pspClient.Breaker.OnStateChange(func(s resilience.State) {
		metrics.BreakerState.Set(float64(s))
		log.Warn("psp breaker state changed", "state", s.String())
	})
	payCfg := payment.Config{DeclineGrace: cfg.DeclineGrace, MaxAttempts: 5, ChaosCrashAfterCharge: cfg.ChaosCrashAfterCharge}
	resSvc := reservation.New(pools.Reserve, pool, log)
	paySvc := payment.New(pools.Checkout, pspClient, payCfg, log)

	if *runWorkers {
		// The reconciler's replays use the workers' pool; they share the PSP
		// client, so the breaker, bulkhead and rate limit still apply jointly.
		workerPay := payment.New(pools.Workers, pspClient, payCfg, log)
		wst := pools.Workers
		go (&worker.Sweeper{Store: wst, Pool: pool, Interval: cfg.SweepInterval, Log: log}).Run(ctx)
		go (&worker.Reconciler{Store: wst, Pool: pool, Payments: workerPay, Interval: cfg.ReconcileInterval,
			UnknownAfter: cfg.UnknownAfter, StuckAfter: cfg.StuckAfter, ConserveEvery: 5 * time.Second, Log: log}).Run(ctx)
		go (&worker.OutboxRelay{Store: wst, RDB: rdb, Interval: 200 * time.Millisecond, Log: log}).Run(ctx)
		go (&worker.Tickets{Store: wst, RDB: rdb, Name: cfg.WorkerName, Log: log, ChaosSkipAck: cfg.ChaosSkipAck}).Run(ctx)
		log.Info("workers started")
	}
	if !*runAPI {
		<-ctx.Done()
		return nil
	}

	var draining atomic.Bool
	ready := func(ctx context.Context) error {
		if draining.Load() {
			return errors.New("draining")
		}
		// Ready = can serve checkouts, which need Postgres only. If Redis is
		// down, reservations fail fast (503) but holders can still pay, so
		// the pod must stay in the load balancer.
		if err := pools.Checkout.DB.Ping(ctx); err != nil {
			return fmt.Errorf("postgres: %w", err)
		}
		return nil
	}
	srv := &http.Server{
		Addr: cfg.HTTPAddr,
		Handler: api.New(resSvc, paySvc, pools.Read, api.Limits{Checkout: cfg.ShedCheckout, Reserve: cfg.ShedReserve, Read: cfg.ShedRead},
			ready, cfg.AdminToken, log).Handler(),
		ReadHeaderTimeout: 2 * time.Second,
		IdleTimeout:       60 * time.Second,
	}
	errc := make(chan error, 1)
	go func() { errc <- srv.ListenAndServe() }()
	log.Info("api listening", "addr", cfg.HTTPAddr)

	select {
	case err := <-errc:
		return err
	case <-ctx.Done():
	}
	// Graceful shutdown for zero-downtime deploys: fail readiness first so the
	// load balancer stops sending new work, then finish in-flight requests.
	draining.Store(true)
	log.Info("draining")
	time.Sleep(3 * time.Second)
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	return srv.Shutdown(shutdownCtx)
}
