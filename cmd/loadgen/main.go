// loadgen drives a flash-sale spike against the reservation API.
//
// Users arrive on a ramp (0 -> peak arrivals/sec in -ramp), the way a drop
// opens. A semaphore of size -admit stands in for the waiting room: only that
// many users are "inside" at once, the rest queue. Each admitted user tries to
// reserve (some snipe the same few hot seats), most pay, some abandon so their
// holds expire. Clients retry with exponential backoff + full jitter, reuse
// their Idempotency-Key on every retry, and honour Retry-After.
//
// It only needs the standard library (plus this repo's resilience package).
package main

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	mrand "math/rand/v2"
	"net/http"
	"os"
	"sort"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"flashsale/internal/resilience"
)

type cfg struct {
	url         string
	event       string
	users       int
	peakRate    float64
	ramp        time.Duration
	admit       int
	checkout    float64
	thinkMax    time.Duration
	snipe       float64
	hotSeats    int
	maxRetries  int
	pollTimeout time.Duration
	reqTimeout  time.Duration
	out         string
	userPrefix  string
}

type recorder struct {
	mu        sync.Mutex
	latencies map[string][]time.Duration
	outcomes  map[string]int
	statuses  map[string]int
}

func newRecorder() *recorder {
	return &recorder{latencies: map[string][]time.Duration{}, outcomes: map[string]int{}, statuses: map[string]int{}}
}

func (r *recorder) lat(op string, d time.Duration, status int) {
	r.mu.Lock()
	r.latencies[op] = append(r.latencies[op], d)
	r.statuses[fmt.Sprintf("%s %d", op, status)]++
	r.mu.Unlock()
}

func (r *recorder) outcome(k string) {
	r.mu.Lock()
	r.outcomes[k]++
	r.mu.Unlock()
}

var (
	totalRequests atomic.Int64
	retries       atomic.Int64
)

func main() {
	var c cfg
	flag.StringVar(&c.url, "url", "http://localhost:8080", "reservation API base URL")
	flag.StringVar(&c.event, "event", "drop-1", "event id")
	flag.IntVar(&c.users, "users", 100000, "total users arriving")
	flag.Float64Var(&c.peakRate, "peak-rate", 5000, "peak arrivals per second")
	flag.DurationVar(&c.ramp, "ramp", 10*time.Second, "time to ramp from 0 to peak arrivals")
	flag.IntVar(&c.admit, "admit", 1500, "users inside at once (waiting-room admission cap)")
	flag.Float64Var(&c.checkout, "checkout", 0.8, "fraction of holders who pay (rest abandon)")
	flag.DurationVar(&c.thinkMax, "think-max", 2*time.Second, "max think time between hold and pay")
	flag.Float64Var(&c.snipe, "snipe", 0.1, "fraction of users who all want the same hot seats")
	flag.IntVar(&c.hotSeats, "hot-seats", 100, "number of hot seats (unit ids 1..N)")
	flag.IntVar(&c.maxRetries, "max-retries", 4, "client retries per call")
	flag.DurationVar(&c.pollTimeout, "poll-timeout", 60*time.Second, "how long to poll a PROCESSING payment")
	flag.DurationVar(&c.reqTimeout, "req-timeout", 3*time.Second, "client timeout per request")
	flag.StringVar(&c.out, "out", "", "write JSON summary here")
	flag.StringVar(&c.userPrefix, "user-prefix", "u", "user id prefix (use a new one per wave)")
	flag.Parse()

	client := &http.Client{
		Timeout: c.reqTimeout,
		Transport: &http.Transport{
			MaxIdleConns:        c.admit * 2,
			MaxIdleConnsPerHost: c.admit * 2,
			IdleConnTimeout:     30 * time.Second,
		},
	}
	rec := newRecorder()
	admission := make(chan struct{}, c.admit)
	var queueWait []time.Duration
	var qwMu sync.Mutex

	fmt.Printf("spike: %d users, 0 -> %.0f arrivals/s over %s, %d admitted at once\n", c.users, c.peakRate, c.ramp, c.admit)
	start := time.Now()
	var wg sync.WaitGroup
	launched := 0
	ticker := time.NewTicker(5 * time.Millisecond)
	for launched < c.users {
		<-ticker.C
		target := arrivedBy(time.Since(start), c.peakRate, c.ramp)
		for launched < c.users && launched < target {
			i := launched
			launched++
			wg.Add(1)
			go func() {
				defer wg.Done()
				arrived := time.Now()
				admission <- struct{}{} // wait in the "waiting room"
				qwMu.Lock()
				queueWait = append(queueWait, time.Since(arrived))
				qwMu.Unlock()
				defer func() { <-admission }()
				runUser(client, c, rec, fmt.Sprintf("%s-%d", c.userPrefix, i))
			}()
		}
	}
	ticker.Stop()
	arrivalsDone := time.Since(start)
	wg.Wait()
	elapsed := time.Since(start)

	summary := report(c, rec, queueWait, elapsed, arrivalsDone)
	if c.out != "" {
		b, _ := json.MarshalIndent(summary, "", "  ")
		if err := os.WriteFile(c.out, b, 0o644); err != nil {
			fmt.Fprintln(os.Stderr, "write summary:", err)
		}
	}
}

// arrivedBy: linear ramp of the arrival *rate*, so arrivals grow quadratically, then linearly.
func arrivedBy(t time.Duration, peak float64, ramp time.Duration) int {
	s, r := t.Seconds(), ramp.Seconds()
	if s < r {
		return int(peak * s * s / (2 * r))
	}
	return int(peak*r/2 + peak*(s-r))
}

type reservation struct {
	ID      string `json:"id"`
	Status  string `json:"status"`
	OrderID string `json:"order_id,omitempty"`
	Error   string `json:"error,omitempty"`
}

func runUser(client *http.Client, c cfg, rec *recorder, user string) {
	var body []byte
	if c.hotSeats > 0 && mrand.Float64() < c.snipe {
		body, _ = json.Marshal(map[string]int{"unit_id": 1 + mrand.IntN(c.hotSeats)})
	} else {
		body = []byte(`{}`)
	}
	key := randKey()
	var res reservation
	status, err := call(client, c, rec, "reserve", http.MethodPost, "/v1/events/"+c.event+"/reservations", user, key, body, &res)
	switch {
	case err != nil:
		rec.outcome("reserve_error")
		return
	case status == http.StatusConflict && res.Error == "unit_taken":
		rec.outcome("reserve_unit_taken")
		return
	case status == http.StatusConflict:
		rec.outcome("reserve_sold_out")
		return
	case status != http.StatusCreated && status != http.StatusOK:
		rec.outcome(fmt.Sprintf("reserve_http_%d", status))
		return
	}
	rec.outcome("reserve_held")

	if mrand.Float64() >= c.checkout {
		rec.outcome("abandoned_hold") // hold will expire and the unit goes back on sale
		return
	}
	if c.thinkMax > 0 {
		time.Sleep(time.Duration(mrand.Int64N(int64(c.thinkMax))))
	}

	declines := 0
	for {
		var co reservation
		status, err = call(client, c, rec, "checkout", http.MethodPost, "/v1/reservations/"+res.ID+"/checkout", user, randKey(), nil, &co)
		switch {
		case err != nil:
			rec.outcome("checkout_error")
			return
		case status == http.StatusOK && co.Status == "CONFIRMED":
			rec.outcome("confirmed")
			return
		case status == http.StatusAccepted:
			pollUntilSettled(client, c, rec, user, res.ID)
			return
		case status == http.StatusPaymentRequired:
			declines++
			if declines > 1 {
				rec.outcome("declined_gave_up")
				return
			}
			rec.outcome("declined_retrying_with_new_card")
			continue
		case status == http.StatusGone:
			rec.outcome("hold_expired_before_pay")
			return
		default:
			rec.outcome(fmt.Sprintf("checkout_http_%d", status))
			return
		}
	}
}

func pollUntilSettled(client *http.Client, c cfg, rec *recorder, user, id string) {
	deadline := time.Now().Add(c.pollTimeout)
	interval := 500 * time.Millisecond
	for time.Now().Before(deadline) {
		time.Sleep(interval/2 + time.Duration(mrand.Int64N(int64(interval)))) // jittered
		var r reservation
		status, err := call(client, c, rec, "status", http.MethodGet, "/v1/reservations/"+id, user, "", nil, &r)
		if err != nil || status != http.StatusOK {
			continue
		}
		switch r.Status {
		case "CONFIRMED":
			rec.outcome("confirmed_after_processing")
			return
		case "HELD", "EXPIRED", "RELEASED":
			rec.outcome("payment_failed_after_processing")
			return
		}
		if interval < 4*time.Second {
			interval *= 2
		}
	}
	rec.outcome("still_processing_at_poll_timeout")
}

// call does one logical request with retries. Network errors, 5xx and 503s are
// retried with full-jitter backoff using the SAME idempotency key.
func call(client *http.Client, c cfg, rec *recorder, op, method, path, user, key string, body []byte, out any) (int, error) {
	var lastErr error
	for attempt := 0; attempt <= c.maxRetries; attempt++ {
		if attempt > 0 {
			retries.Add(1)
		}
		req, _ := http.NewRequestWithContext(context.Background(), method, c.url+path, bytes.NewReader(body))
		req.Header.Set("X-User-ID", user)
		if key != "" {
			req.Header.Set("Idempotency-Key", key)
		}
		if body != nil {
			req.Header.Set("Content-Type", "application/json")
		}
		t0 := time.Now()
		resp, err := client.Do(req)
		totalRequests.Add(1)
		if err != nil {
			rec.lat(op, time.Since(t0), 0)
			lastErr = err
			time.Sleep(backoff(attempt, 0))
			continue
		}
		raw, _ := io.ReadAll(resp.Body)
		resp.Body.Close()
		rec.lat(op, time.Since(t0), resp.StatusCode)
		if resp.StatusCode == http.StatusServiceUnavailable || resp.StatusCode >= 500 {
			lastErr = fmt.Errorf("http %d", resp.StatusCode)
			ra, _ := strconv.Atoi(resp.Header.Get("Retry-After"))
			time.Sleep(backoff(attempt, time.Duration(ra)*time.Second))
			continue
		}
		if out != nil && len(raw) > 0 {
			_ = json.Unmarshal(raw, out)
		}
		return resp.StatusCode, nil
	}
	return 0, lastErr
}

// backoff: full jitter, base 100ms, cap 3s; never sooner than Retry-After.
func backoff(attempt int, retryAfter time.Duration) time.Duration {
	d := resilience.Backoff(attempt, 100*time.Millisecond, 3*time.Second)
	if d < retryAfter {
		d = retryAfter + time.Duration(mrand.Int64N(int64(retryAfter)/2+1))
	}
	return d
}

func randKey() string {
	b := make([]byte, 12)
	_, _ = rand.Read(b)
	return hex.EncodeToString(b)
}

type opStats struct {
	Count int     `json:"count"`
	P50   float64 `json:"p50_ms"`
	P95   float64 `json:"p95_ms"`
	P99   float64 `json:"p99_ms"`
	Max   float64 `json:"max_ms"`
}

func stats(ds []time.Duration) opStats {
	if len(ds) == 0 {
		return opStats{}
	}
	sort.Slice(ds, func(i, j int) bool { return ds[i] < ds[j] })
	p := func(q float64) float64 {
		i := int(q * float64(len(ds)-1))
		return float64(ds[i].Microseconds()) / 1000
	}
	return opStats{Count: len(ds), P50: p(0.50), P95: p(0.95), P99: p(0.99), Max: p(1)}
}

func report(c cfg, rec *recorder, queueWait []time.Duration, elapsed, arrivals time.Duration) map[string]any {
	rec.mu.Lock()
	defer rec.mu.Unlock()
	reqs := totalRequests.Load()
	fmt.Printf("\nfinished in %s (arrivals took %s); %d HTTP requests, %.0f req/s avg, %d client retries\n\n",
		elapsed.Round(time.Millisecond), arrivals.Round(time.Millisecond), reqs, float64(reqs)/elapsed.Seconds(), retries.Load())

	ops := map[string]opStats{}
	fmt.Printf("%-16s %8s %9s %9s %9s %9s\n", "latency (ms)", "count", "p50", "p95", "p99", "max")
	for _, op := range []string{"reserve", "checkout", "status"} {
		s := stats(rec.latencies[op])
		ops[op] = s
		fmt.Printf("%-16s %8d %9.1f %9.1f %9.1f %9.1f\n", op, s.Count, s.P50, s.P95, s.P99, s.Max)
	}
	qw := stats(queueWait)
	fmt.Printf("%-16s %8d %9.1f %9.1f %9.1f %9.1f\n\n", "waiting room", qw.Count, qw.P50, qw.P95, qw.P99, qw.Max)

	keys := make([]string, 0, len(rec.outcomes))
	for k := range rec.outcomes {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	fmt.Println("user outcomes:")
	for _, k := range keys {
		fmt.Printf("  %-34s %8d\n", k, rec.outcomes[k])
	}
	skeys := make([]string, 0, len(rec.statuses))
	for k := range rec.statuses {
		skeys = append(skeys, k)
	}
	sort.Strings(skeys)
	fmt.Println("\nHTTP status by endpoint (0 = client-side timeout or network error):")
	for _, k := range skeys {
		fmt.Printf("  %-34s %8d\n", k, rec.statuses[k])
	}

	return map[string]any{
		"config": map[string]any{
			"users": c.users, "peak_arrivals_per_sec": c.peakRate, "ramp": c.ramp.String(), "admitted_at_once": c.admit,
			"checkout_ratio": c.checkout, "snipe_ratio": c.snipe, "hot_seats": c.hotSeats,
		},
		"elapsed_seconds": elapsed.Seconds(),
		"http_requests":   reqs,
		"avg_rps":         float64(reqs) / elapsed.Seconds(),
		"client_retries":  retries.Load(),
		"latency_ms":      ops,
		"waiting_room_ms": qw,
		"user_outcomes":   rec.outcomes,
		"http_status":     rec.statuses,
	}
}
