// Package metrics is a tiny Prometheus text-format exporter (counters, gauges,
// histograms with labels). In production you'd use prometheus/client_golang;
// this keeps the prototype dependency-light while exposing the same /metrics.
package metrics

import (
	"fmt"
	"math"
	"net/http"
	"sort"
	"strings"
	"sync"
	"time"
)

type metric interface {
	write(sb *strings.Builder)
}

var (
	regMu    sync.Mutex
	registry []metric
)

func register(m metric) {
	regMu.Lock()
	registry = append(registry, m)
	regMu.Unlock()
}

// Handler serves every registered metric in Prometheus text format.
func Handler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		var sb strings.Builder
		regMu.Lock()
		ms := append([]metric(nil), registry...)
		regMu.Unlock()
		for _, m := range ms {
			m.write(&sb)
		}
		w.Header().Set("Content-Type", "text/plain; version=0.0.4")
		_, _ = w.Write([]byte(sb.String()))
	})
}

func labelString(names, values []string) string {
	if len(names) == 0 {
		return ""
	}
	parts := make([]string, len(names))
	for i, n := range names {
		v := ""
		if i < len(values) {
			v = values[i]
		}
		parts[i] = fmt.Sprintf("%s=%q", n, v)
	}
	return "{" + strings.Join(parts, ",") + "}"
}

// CounterVec is a monotonically increasing counter with labels.
type CounterVec struct {
	name, help string
	labels     []string
	mu         sync.Mutex
	vals       map[string]float64
	order      []string
	lv         map[string][]string
}

func NewCounter(name, help string, labels ...string) *CounterVec {
	c := &CounterVec{name: name, help: help, labels: labels, vals: map[string]float64{}, lv: map[string][]string{}}
	register(c)
	return c
}

func (c *CounterVec) Add(n float64, values ...string) {
	k := strings.Join(values, "\x00")
	c.mu.Lock()
	if _, ok := c.vals[k]; !ok {
		c.order = append(c.order, k)
		c.lv[k] = values
	}
	c.vals[k] += n
	c.mu.Unlock()
}

func (c *CounterVec) Inc(values ...string) { c.Add(1, values...) }

// Value returns the current value for one label set (used in tests).
func (c *CounterVec) Value(values ...string) float64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.vals[strings.Join(values, "\x00")]
}

func (c *CounterVec) write(sb *strings.Builder) {
	c.mu.Lock()
	defer c.mu.Unlock()
	fmt.Fprintf(sb, "# HELP %s %s\n# TYPE %s counter\n", c.name, c.help, c.name)
	keys := append([]string(nil), c.order...)
	sort.Strings(keys)
	for _, k := range keys {
		fmt.Fprintf(sb, "%s%s %g\n", c.name, labelString(c.labels, c.lv[k]), c.vals[k])
	}
}

// Gauge is a value that can go up and down, or be computed on scrape.
type Gauge struct {
	name, help string
	mu         sync.Mutex
	v          float64
	fn         func() float64
}

func NewGauge(name, help string) *Gauge {
	g := &Gauge{name: name, help: help}
	register(g)
	return g
}

func NewGaugeFunc(name, help string, fn func() float64) *Gauge {
	g := &Gauge{name: name, help: help, fn: fn}
	register(g)
	return g
}

func (g *Gauge) Set(v float64) {
	g.mu.Lock()
	g.v = v
	g.mu.Unlock()
}

func (g *Gauge) write(sb *strings.Builder) {
	g.mu.Lock()
	v := g.v
	fn := g.fn
	g.mu.Unlock()
	if fn != nil {
		v = fn()
	}
	fmt.Fprintf(sb, "# HELP %s %s\n# TYPE %s gauge\n%s %g\n", g.name, g.help, g.name, g.name, v)
}

// HistogramVec records latency distributions with labels.
type HistogramVec struct {
	name, help string
	labels     []string
	buckets    []float64
	mu         sync.Mutex
	series     map[string]*hseries
	lv         map[string][]string
}

type hseries struct {
	counts []uint64
	sum    float64
	count  uint64
}

// DefaultLatencyBuckets (seconds) are centred on the 500 ms reservation SLO.
var DefaultLatencyBuckets = []float64{.005, .01, .025, .05, .1, .25, .5, 1, 2.5, 5, 10}

func NewHistogram(name, help string, buckets []float64, labels ...string) *HistogramVec {
	h := &HistogramVec{name: name, help: help, labels: labels, buckets: buckets, series: map[string]*hseries{}, lv: map[string][]string{}}
	register(h)
	return h
}

func (h *HistogramVec) Observe(v float64, values ...string) {
	k := strings.Join(values, "\x00")
	h.mu.Lock()
	s, ok := h.series[k]
	if !ok {
		s = &hseries{counts: make([]uint64, len(h.buckets))}
		h.series[k] = s
		h.lv[k] = values
	}
	for i, b := range h.buckets {
		if v <= b {
			s.counts[i]++
		}
	}
	s.sum += v
	s.count++
	h.mu.Unlock()
}

func (h *HistogramVec) Since(t time.Time, values ...string) {
	h.Observe(time.Since(t).Seconds(), values...)
}

func (h *HistogramVec) write(sb *strings.Builder) {
	h.mu.Lock()
	defer h.mu.Unlock()
	fmt.Fprintf(sb, "# HELP %s %s\n# TYPE %s histogram\n", h.name, h.help, h.name)
	keys := make([]string, 0, len(h.series))
	for k := range h.series {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, k := range keys {
		s := h.series[k]
		names := append(append([]string(nil), h.labels...), "le")
		for i, b := range h.buckets {
			vals := append(append([]string(nil), h.lv[k]...), trimFloat(b))
			fmt.Fprintf(sb, "%s_bucket%s %d\n", h.name, labelString(names, vals), s.counts[i])
		}
		vals := append(append([]string(nil), h.lv[k]...), "+Inf")
		fmt.Fprintf(sb, "%s_bucket%s %d\n", h.name, labelString(names, vals), s.count)
		fmt.Fprintf(sb, "%s_sum%s %g\n", h.name, labelString(h.labels, h.lv[k]), s.sum)
		fmt.Fprintf(sb, "%s_count%s %d\n", h.name, labelString(h.labels, h.lv[k]), s.count)
	}
}

func trimFloat(f float64) string {
	if f == math.Trunc(f) {
		return fmt.Sprintf("%.0f", f)
	}
	return fmt.Sprintf("%g", f)
}

// The metrics the runbook and dashboards rely on. Names follow
// <namespace>_<what>_<unit> and are declared in one place on purpose.
var (
	HTTPDuration = NewHistogram("flashsale_http_request_duration_seconds",
		"Server-side latency by route and status code.", DefaultLatencyBuckets, "route", "code")
	Shed = NewCounter("flashsale_load_shed_total",
		"Requests rejected by load shedding, by priority class.", "class")
	Reservations = NewCounter("flashsale_reservations_total",
		"Reservation attempts by outcome (held, sold_out, unit_taken, replay, key_reused, error, unknown_outcome).", "outcome")
	RedisDBDivergence = NewCounter("flashsale_inventory_divergence_total",
		"Redis handed out a unit Postgres already had as active (e.g. writes lost in a Redis failover). Caught by the unique index; should be ~0.")
	Checkouts = NewCounter("flashsale_checkouts_total",
		"Checkout calls by result (confirmed, processing, declined, unavailable, expired).", "result")
	PSPCalls = NewCounter("flashsale_psp_calls_total",
		"PSP charge calls by outcome and caller.", "outcome", "caller")
	BreakerState = NewGauge("flashsale_psp_breaker_state",
		"PSP circuit breaker: 0 closed, 1 open, 2 half-open.")
	HoldsExpired = NewCounter("flashsale_holds_expired_total",
		"Holds that expired and returned their unit to sale.")
	ReconcilerPayments = NewCounter("flashsale_reconciler_payments_total",
		"Unresolved payments handled by the reconciler, by result.", "result")
	Refunds          = NewCounter("flashsale_refunds_total", "Automatic refunds issued.")
	InventoryRepairs = NewCounter("flashsale_inventory_repairs_total",
		"Units repaired by the conservation check (leaked = returned to pool, double_listed = removed from pool).", "kind")
	OutboxPublished   = NewCounter("flashsale_outbox_published_total", "Outbox messages relayed to the log.")
	OutboxLag         = NewGauge("flashsale_outbox_oldest_unpublished_seconds", "Age of the oldest unpublished outbox message.")
	TicketsIssued     = NewCounter("flashsale_tickets_issued_total", "Tickets issued by the consumer.")
	DuplicateMessages = NewCounter("flashsale_duplicate_messages_total", "Redelivered messages skipped by the idempotent consumer.")
	StuckPayments     = NewGauge("flashsale_stuck_payments", "Payments unresolved for longer than the stuck threshold. Page on > 0.")
)
