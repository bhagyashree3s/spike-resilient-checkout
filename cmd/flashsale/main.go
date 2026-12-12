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
		err = rebuildPool(ctx, cfg, args)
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
	if err := st.UpsertEvent(ctx, store.Event{ID: *id, Name: *name, TotalUnits: *units, PriceMinor: *price, Currency: *currency, HoldTTL: *ttl}); err != nil {
		return err
	}
	if err := loadPool(ctx, cfg, st, *id); err != nil {
		return err
	}
	log.Info("seeded", "event", *id, "units", *units, "hold_ttl", ttl.String())
	return nil
}

func rebuildPool(ctx context.Context, cfg config.Config, args []string) error {
	fs := flag.NewFlagSet("rebuild-pool", flag.ExitOnError)
	id := fs.String("event", "drop-1", "event id")
	_ = fs.Parse(args)
	st, err := store.Open(ctx, cfg.DatabaseURL, 4)
	if err != nil {
		return err
	}
	defer st.Close()
	return loadPool(ctx, cfg, st, *id)
}

// loadPool sets Redis' free units to (all units) - (units Postgres says are owned).
func loadPool(ctx context.Context, cfg config.Config, st *store.Store, eventID string) error {
	ev, err := st.GetEvent(ctx, eventID)
	if err != nil {
		return err
	}
	active, err := st.ActiveUnits(ctx, eventID)
	if err != nil {
		return err
	}
	free := make([]int, 0, ev.TotalUnits)
	for u := 1; u <= ev.TotalUnits; u++ {
		if !active[u] {
			free = append(free, u)
		}
	}
	rdb := openRedis(cfg)
	defer rdb.Close()
	if err := inventory.New(rdb, cfg.Buckets, 0).Load(ctx, eventID, free); err != nil {
		return err
	}
	fmt.Printf("pool for %s: %d free, %d owned in Postgres\n", eventID, len(free), len(active))
	return nil
}

func serve(ctx context.Context, cfg config.Config, args []string, log *slog.Logger) error {
	fs := flag.NewFlagSet("serve", flag.ExitOnError)
	runAPI := fs.Bool("api", true, "serve the HTTP API")
	runWorkers := fs.Bool("workers", true, "run sweeper, reconciler, outbox relay and ticket consumer")
	_ = fs.Parse(args)

	st, err := store.Open(ctx, cfg.DatabaseURL, cfg.DBMaxConns)
	if err != nil {
		return err
	}
	defer st.Close()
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
	resSvc := reservation.New(st, pool, log)
	paySvc := payment.New(st, pspClient, payment.Config{
		DeclineGrace: cfg.DeclineGrace, MaxAttempts: 5, ChaosCrashAfterCharge: cfg.ChaosCrashAfterCharge,
	}, log)

	if *runWorkers {
		go (&worker.Sweeper{Store: st, Pool: pool, Interval: cfg.SweepInterval, Log: log}).Run(ctx)
		go (&worker.Reconciler{Store: st, Pool: pool, Payments: paySvc, Interval: cfg.ReconcileInterval,
			UnknownAfter: cfg.UnknownAfter, StuckAfter: cfg.StuckAfter, ConserveEvery: 5 * time.Second, Log: log}).Run(ctx)
		go (&worker.OutboxRelay{Store: st, RDB: rdb, Interval: 200 * time.Millisecond, Log: log}).Run(ctx)
		go (&worker.Tickets{Store: st, RDB: rdb, Name: cfg.WorkerName, Log: log, ChaosSkipAck: cfg.ChaosSkipAck}).Run(ctx)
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
		if err := st.DB.Ping(ctx); err != nil {
			return fmt.Errorf("postgres: %w", err)
		}
		return nil
	}
	srv := &http.Server{
		Addr: cfg.HTTPAddr,
		Handler: api.New(resSvc, paySvc, st, api.Limits{Checkout: cfg.ShedCheckout, Reserve: cfg.ShedReserve, Read: cfg.ShedRead},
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
