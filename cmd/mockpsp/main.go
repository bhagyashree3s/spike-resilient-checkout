// mockpsp is a stand-in payment service provider with fault injection.
//
// It behaves like a real PSP where it matters for correctness:
//   - charges are idempotent on the Idempotency-Key header (a replay returns the
//     original result; a concurrent duplicate gets 409),
//   - it has its own rate limit (429),
//   - and it fails in the nasty ways real PSPs do: it can charge the card and
//     then respond too slowly (client times out), charge and then return 500,
//     hang without charging, or 500 before charging.
//
// GET /admin/ledger exposes every charge so the checker can prove there are no
// duplicate charges and no charges without an order.
package main

import (
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"flag"
	"log"
	"math"
	mrand "math/rand/v2"
	"net/http"
	"os"
	"sync"
	"time"
)

type Faults struct {
	LatencyMinMs     int     `json:"latency_min_ms"`
	LatencyMaxMs     int     `json:"latency_max_ms"`
	DeclineRate      float64 `json:"decline_rate"`      // card declined
	ErrorBeforeRate  float64 `json:"error_before_rate"` // 500, nothing charged
	HangRate         float64 `json:"hang_rate"`         // never answers, nothing charged
	SlowAfterRate    float64 `json:"slow_after_rate"`   // CHARGED, then answers after HangFor (client times out)
	ErrorAfterRate   float64 `json:"error_after_rate"`  // CHARGED, then 500
	HangForMs        int     `json:"hang_for_ms"`
	RateLimitPerSec  float64 `json:"rate_limit_per_sec"` // 0 = unlimited
	OutageUntilEpoch int64   `json:"outage_until_epoch"` // all calls 503 until this unix time
}

type Charge struct {
	ID             string            `json:"id"`
	IdempotencyKey string            `json:"idempotency_key"`
	Amount         int64             `json:"amount"`
	Currency       string            `json:"currency"`
	Status         string            `json:"status"` // succeeded | declined | refunded
	DeclineCode    string            `json:"decline_code,omitempty"`
	Metadata       map[string]string `json:"metadata"`
	CreatedAt      time.Time         `json:"created_at"`
	RefundedAt     *time.Time        `json:"refunded_at,omitempty"`
}

type entry struct {
	done   chan struct{} // closed when the charge outcome is decided
	charge *Charge       // nil if the attempt failed without charging (key can be retried)
}

type psp struct {
	mu      sync.Mutex
	faults  Faults
	byKey   map[string]*entry
	byID    map[string]*Charge
	refunds map[string]string // refund idempotency key -> charge id

	tbMu     sync.Mutex
	tbTokens float64
	tbLast   time.Time

	apiKey string
	stats  map[string]int
}

func main() {
	addr := flag.String("addr", envOr("MOCKPSP_ADDR", ":8090"), "listen address")
	flag.Parse()

	p := &psp{
		faults:  Faults{LatencyMinMs: 50, LatencyMaxMs: 250, HangForMs: 10000},
		byKey:   map[string]*entry{},
		byID:    map[string]*Charge{},
		refunds: map[string]string{},
		apiKey:  os.Getenv("MOCKPSP_API_KEY"),
		stats:   map[string]int{},
		tbLast:  time.Now(),
	}
	if raw := os.Getenv("MOCKPSP_FAULTS"); raw != "" {
		if err := json.Unmarshal([]byte(raw), &p.faults); err != nil {
			log.Fatalf("MOCKPSP_FAULTS: %v", err)
		}
	}

	mux := http.NewServeMux()
	mux.HandleFunc("POST /v1/charges", p.auth(p.createCharge))
	mux.HandleFunc("GET /v1/charges/{id}", p.auth(p.getCharge))
	mux.HandleFunc("POST /v1/charges/{id}/refunds", p.auth(p.refund))
	mux.HandleFunc("GET /admin/ledger", p.ledger)
	mux.HandleFunc("GET /admin/faults", p.getFaults)
	mux.HandleFunc("PUT /admin/faults", p.putFaults)
	mux.HandleFunc("GET /admin/stats", p.getStats)
	mux.HandleFunc("POST /admin/reset", p.reset)

	log.Printf("mockpsp listening on %s faults=%+v", *addr, p.faults)
	log.Fatal(http.ListenAndServe(*addr, mux))
}

func (p *psp) auth(h http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if p.apiKey != "" && r.Header.Get("Authorization") != "Bearer "+p.apiKey {
			writeJSON(w, http.StatusUnauthorized, map[string]string{"error": "unauthorized"})
			return
		}
		h(w, r)
	}
}

func (p *psp) createCharge(w http.ResponseWriter, r *http.Request) {
	key := r.Header.Get("Idempotency-Key")
	if key == "" {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "Idempotency-Key required"})
		return
	}
	var body struct {
		Amount   int64             `json:"amount"`
		Currency string            `json:"currency"`
		Metadata map[string]string `json:"metadata"`
	}
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "bad json"})
		return
	}

	p.mu.Lock()
	f := p.faults
	p.mu.Unlock()

	if f.OutageUntilEpoch > time.Now().Unix() {
		p.count("outage_503")
		writeJSON(w, http.StatusServiceUnavailable, map[string]string{"error": "outage"})
		return
	}
	if !p.takeToken(f.RateLimitPerSec) {
		p.count("rate_limited_429")
		w.Header().Set("Retry-After", "1")
		writeJSON(w, http.StatusTooManyRequests, map[string]string{"error": "rate limited"})
		return
	}

	// Idempotency: replay a decided charge, reject a concurrent duplicate.
	p.mu.Lock()
	if e, ok := p.byKey[key]; ok {
		select {
		case <-e.done:
			if e.charge != nil {
				c := *e.charge
				p.mu.Unlock()
				p.count("idempotent_replay")
				writeCharge(w, &c)
				return
			}
			// previous attempt failed without charging: fall through and retry
		default:
			p.mu.Unlock()
			p.count("conflict_409")
			writeJSON(w, http.StatusConflict, map[string]string{"error": "request with this key in progress"})
			return
		}
	}
	e := &entry{done: make(chan struct{})}
	p.byKey[key] = e
	p.mu.Unlock()

	sleepMs(f.LatencyMinMs, f.LatencyMaxMs)

	roll := mrand.Float64()
	switch {
	case roll < f.HangRate:
		p.finish(e, nil)
		p.count("hang_no_charge")
		time.Sleep(time.Duration(f.HangForMs) * time.Millisecond)
		writeJSON(w, http.StatusGatewayTimeout, map[string]string{"error": "timeout"})
		return
	case roll < f.HangRate+f.ErrorBeforeRate:
		p.finish(e, nil)
		p.count("error_before_charge")
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "internal"})
		return
	}

	c := &Charge{
		ID: "ch_" + randHex(12), IdempotencyKey: key, Amount: body.Amount, Currency: body.Currency,
		Metadata: body.Metadata, CreatedAt: time.Now().UTC(), Status: "succeeded",
	}
	if mrand.Float64() < f.DeclineRate {
		c.Status, c.DeclineCode = "declined", "insufficient_funds"
	}
	p.mu.Lock()
	p.byID[c.ID] = c
	p.mu.Unlock()
	p.finish(e, c)

	if c.Status == "succeeded" {
		roll = mrand.Float64()
		switch {
		case roll < f.SlowAfterRate:
			p.count("charged_then_slow")
			time.Sleep(time.Duration(f.HangForMs) * time.Millisecond)
		case roll < f.SlowAfterRate+f.ErrorAfterRate:
			p.count("charged_then_500")
			writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "internal"})
			return
		}
	}
	p.count("charge_" + c.Status)
	writeCharge(w, c)
}

func (p *psp) finish(e *entry, c *Charge) {
	p.mu.Lock()
	e.charge = c
	close(e.done)
	p.mu.Unlock()
}

func (p *psp) getCharge(w http.ResponseWriter, r *http.Request) {
	p.mu.Lock()
	c, ok := p.byID[r.PathValue("id")]
	var cp Charge
	if ok {
		cp = *c
	}
	p.mu.Unlock()
	if !ok {
		writeJSON(w, http.StatusNotFound, map[string]string{"error": "not found"})
		return
	}
	writeJSON(w, http.StatusOK, cp)
}

func (p *psp) refund(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	key := r.Header.Get("Idempotency-Key")
	p.mu.Lock()
	defer p.mu.Unlock()
	c, ok := p.byID[id]
	if !ok {
		writeJSON(w, http.StatusNotFound, map[string]string{"error": "not found"})
		return
	}
	if prev, seen := p.refunds[key]; seen && key != "" && prev == id {
		writeJSON(w, http.StatusOK, c)
		return
	}
	if c.Status != "succeeded" && c.Status != "refunded" {
		writeJSON(w, http.StatusConflict, map[string]string{"error": "not refundable"})
		return
	}
	if c.Status == "succeeded" {
		now := time.Now().UTC()
		c.Status, c.RefundedAt = "refunded", &now
		p.stats["refunded"]++
	}
	if key != "" {
		p.refunds[key] = id
	}
	writeJSON(w, http.StatusOK, c)
}

func (p *psp) ledger(w http.ResponseWriter, _ *http.Request) {
	p.mu.Lock()
	out := make([]Charge, 0, len(p.byID))
	for _, c := range p.byID {
		out = append(out, *c)
	}
	p.mu.Unlock()
	writeJSON(w, http.StatusOK, out)
}

func (p *psp) getFaults(w http.ResponseWriter, _ *http.Request) {
	p.mu.Lock()
	defer p.mu.Unlock()
	writeJSON(w, http.StatusOK, p.faults)
}

func (p *psp) putFaults(w http.ResponseWriter, r *http.Request) {
	p.mu.Lock()
	defer p.mu.Unlock()
	f := p.faults
	if err := json.NewDecoder(r.Body).Decode(&f); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}
	p.faults = f
	log.Printf("faults updated: %+v", f)
	writeJSON(w, http.StatusOK, f)
}

func (p *psp) getStats(w http.ResponseWriter, _ *http.Request) {
	p.mu.Lock()
	defer p.mu.Unlock()
	writeJSON(w, http.StatusOK, p.stats)
}

func (p *psp) reset(w http.ResponseWriter, _ *http.Request) {
	p.mu.Lock()
	p.byKey, p.byID, p.refunds, p.stats = map[string]*entry{}, map[string]*Charge{}, map[string]string{}, map[string]int{}
	p.mu.Unlock()
	writeJSON(w, http.StatusOK, map[string]string{"status": "reset"})
}

func (p *psp) count(k string) {
	p.mu.Lock()
	p.stats[k]++
	p.mu.Unlock()
}

func (p *psp) takeToken(rate float64) bool {
	if rate <= 0 {
		return true
	}
	p.tbMu.Lock()
	defer p.tbMu.Unlock()
	now := time.Now()
	p.tbTokens = math.Min(rate, p.tbTokens+now.Sub(p.tbLast).Seconds()*rate)
	p.tbLast = now
	if p.tbTokens < 1 {
		return false
	}
	p.tbTokens--
	return true
}

func writeCharge(w http.ResponseWriter, c *Charge) {
	if c.Status == "declined" {
		writeJSON(w, http.StatusPaymentRequired, c)
		return
	}
	writeJSON(w, http.StatusOK, c)
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}

func sleepMs(min, max int) {
	if max <= min {
		time.Sleep(time.Duration(min) * time.Millisecond)
		return
	}
	time.Sleep(time.Duration(min+mrand.IntN(max-min)) * time.Millisecond)
}

func randHex(n int) string {
	b := make([]byte, n)
	_, _ = rand.Read(b)
	return hex.EncodeToString(b)
}

func envOr(k, def string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return def
}
