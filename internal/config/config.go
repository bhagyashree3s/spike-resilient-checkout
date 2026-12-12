// Package config reads settings from the environment. Secrets (database
// password, PSP key) only ever come from the environment; see .env.example.
package config

import (
	"os"
	"strconv"
	"time"
)

type Config struct {
	HTTPAddr    string
	DatabaseURL string
	DBMaxConns  int32 // per-process total, split across workload pools (store.OpenPools)
	RedisAddr   string
	RedisPass   string
	Buckets     int

	PSPBaseURL  string
	PSPAPIKey   string
	PSPTimeout  time.Duration
	PSPInFlight int
	PSPRate     float64

	ShedCheckout int
	ShedReserve  int
	ShedRead     int

	SweepInterval     time.Duration
	ReconcileInterval time.Duration
	UnknownAfter      time.Duration
	StuckAfter        time.Duration
	DeclineGrace      time.Duration

	AdminToken string
	WorkerName string

	ChaosCrashAfterCharge float64
	ChaosSkipAck          float64
}

func Load() Config {
	host, _ := os.Hostname()
	return Config{
		HTTPAddr:    str("HTTP_ADDR", ":8080"),
		DatabaseURL: str("DATABASE_URL", "postgres://postgres@localhost:5432/flashsale?sslmode=disable"),
		DBMaxConns:  int32(num("DB_MAX_CONNS", 40)),
		RedisAddr:   str("REDIS_ADDR", "localhost:6379"),
		RedisPass:   str("REDIS_PASSWORD", ""),
		Buckets:     num("INVENTORY_BUCKETS", 16),

		PSPBaseURL:  str("PSP_BASE_URL", "http://localhost:8090"),
		PSPAPIKey:   str("PSP_API_KEY", ""),
		PSPTimeout:  dur("PSP_TIMEOUT", 3*time.Second),
		PSPInFlight: num("PSP_MAX_IN_FLIGHT", 200),
		PSPRate:     flt("PSP_RATE_PER_SEC", 800), // 80% of the assumed 1,000 TPS PSP quota

		ShedCheckout: num("SHED_CHECKOUT_INFLIGHT", 2000),
		ShedReserve:  num("SHED_RESERVE_INFLIGHT", 1000),
		ShedRead:     num("SHED_READ_INFLIGHT", 500),

		SweepInterval:     dur("SWEEP_INTERVAL", time.Second),
		ReconcileInterval: dur("RECONCILE_INTERVAL", 2*time.Second),
		UnknownAfter:      dur("PAYMENT_UNKNOWN_AFTER", 15*time.Second),
		StuckAfter:        dur("PAYMENT_STUCK_AFTER", 5*time.Minute),
		DeclineGrace:      dur("DECLINE_GRACE", 2*time.Minute),

		AdminToken: str("ADMIN_TOKEN", ""),
		WorkerName: str("WORKER_NAME", host),

		ChaosCrashAfterCharge: flt("CHAOS_CRASH_AFTER_CHARGE", 0),
		ChaosSkipAck:          flt("CHAOS_SKIP_ACK", 0),
	}
}

func str(k, def string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return def
}

func num(k string, def int) int {
	if v, err := strconv.Atoi(os.Getenv(k)); err == nil {
		return v
	}
	return def
}

func flt(k string, def float64) float64 {
	if v, err := strconv.ParseFloat(os.Getenv(k), 64); err == nil {
		return v
	}
	return def
}

func dur(k string, def time.Duration) time.Duration {
	if v, err := time.ParseDuration(os.Getenv(k)); err == nil {
		return v
	}
	return def
}
