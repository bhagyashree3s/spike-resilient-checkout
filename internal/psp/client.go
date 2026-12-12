// Package psp is the client for the third-party payment service provider.
//
// The important part is how outcomes are classified. A charge call ends in one
// of four states, and only two of them are certain:
//
//	Succeeded    - money moved.
//	Declined     - PSP answered: no money moved.
//	NotAttempted - we know the request never reached the PSP or was refused
//	               before processing (local rate limit, bulkhead, open breaker,
//	               connection refused, HTTP 429). Safe to treat as "no charge".
//	Unknown      - timeout, connection reset, 5xx. The PSP may or may not have
//	               charged. NEVER treat this as failed: the unit stays held and
//	               the reconciler replays the same idempotency key to find out.
package psp

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"strconv"
	"time"

	"flashsale/internal/resilience"
)

type Outcome int

const (
	Succeeded Outcome = iota
	Declined
	NotAttempted
	Unknown
)

func (o Outcome) String() string {
	return [...]string{"succeeded", "declined", "not_attempted", "unknown"}[o]
}

type ChargeRequest struct {
	IdempotencyKey string
	AmountMinor    int64
	Currency       string
	Metadata       map[string]string
}

type ChargeResult struct {
	Outcome    Outcome
	ChargeID   string
	Reason     string
	RetryAfter time.Duration
}

type Config struct {
	BaseURL     string
	APIKey      string
	Timeout     time.Duration // per call; must sit inside the caller's deadline
	MaxInFlight int           // bulkhead size
	RatePerSec  float64       // stay under the PSP's quota
	Breaker     resilience.BreakerConfig
}

type Client struct {
	cfg      Config
	http     *http.Client
	Breaker  *resilience.Breaker
	Bulkhead *resilience.Bulkhead
	limiter  *resilience.TokenBucket
}

func New(cfg Config) *Client {
	if cfg.Timeout <= 0 {
		cfg.Timeout = 3 * time.Second
	}
	if cfg.MaxInFlight <= 0 {
		cfg.MaxInFlight = 200
	}
	if cfg.RatePerSec <= 0 {
		cfg.RatePerSec = 800
	}
	tr := &http.Transport{
		MaxIdleConns:        cfg.MaxInFlight,
		MaxIdleConnsPerHost: cfg.MaxInFlight,
		IdleConnTimeout:     90 * time.Second,
		DialContext:         (&net.Dialer{Timeout: 500 * time.Millisecond}).DialContext,
	}
	return &Client{
		cfg:      cfg,
		http:     &http.Client{Transport: tr},
		Breaker:  resilience.NewBreaker(cfg.Breaker),
		Bulkhead: resilience.NewBulkhead(cfg.MaxInFlight),
		limiter:  resilience.NewTokenBucket(cfg.RatePerSec, int(cfg.RatePerSec)),
	}
}

type chargeResponse struct {
	ID          string `json:"id"`
	Status      string `json:"status"`
	DeclineCode string `json:"decline_code,omitempty"`
}

// Charge creates (or, for a repeated idempotency key, replays) a charge.
func (c *Client) Charge(ctx context.Context, req ChargeRequest) ChargeResult {
	if !c.limiter.Allow() {
		return ChargeResult{Outcome: NotAttempted, Reason: "local_rate_limit", RetryAfter: time.Second}
	}
	if !c.Bulkhead.TryAcquire() {
		return ChargeResult{Outcome: NotAttempted, Reason: "bulkhead_full", RetryAfter: time.Second}
	}
	defer c.Bulkhead.Release()
	if err := c.Breaker.Allow(); err != nil {
		return ChargeResult{Outcome: NotAttempted, Reason: "breaker_open", RetryAfter: 2 * time.Second}
	}

	res := c.doCharge(ctx, req)
	// Declines are a healthy PSP saying no; only transport/server trouble counts against it.
	c.Breaker.Done(res.Outcome == Succeeded || res.Outcome == Declined)
	return res
}

// Available reports whether a charge would be attempted right now, without
// consuming anything. Checkout uses it to fail fast while the breaker is open,
// before writing a payment row.
func (c *Client) Available() bool { return c.Breaker.State() != resilience.Open }

func (c *Client) doCharge(ctx context.Context, req ChargeRequest) ChargeResult {
	ctx, cancel := context.WithTimeout(ctx, c.cfg.Timeout)
	defer cancel()

	body, _ := json.Marshal(map[string]any{
		"amount":   req.AmountMinor,
		"currency": req.Currency,
		"metadata": req.Metadata,
	})
	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, c.cfg.BaseURL+"/v1/charges", bytes.NewReader(body))
	if err != nil {
		return ChargeResult{Outcome: NotAttempted, Reason: err.Error()}
	}
	httpReq.Header.Set("Content-Type", "application/json")
	httpReq.Header.Set("Idempotency-Key", req.IdempotencyKey)
	if c.cfg.APIKey != "" {
		httpReq.Header.Set("Authorization", "Bearer "+c.cfg.APIKey)
	}

	resp, err := c.http.Do(httpReq)
	if err != nil {
		// Even a connection error is Unknown: net/http transparently retries
		// requests that carry an Idempotency-Key header, so a dial failure
		// may follow an earlier attempt that did reach the PSP.
		return ChargeResult{Outcome: Unknown, Reason: "transport: " + err.Error()}
	}
	defer resp.Body.Close()
	raw, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<16))

	switch {
	case resp.StatusCode == http.StatusOK || resp.StatusCode == http.StatusCreated:
		var cr chargeResponse
		if err := json.Unmarshal(raw, &cr); err != nil || cr.ID == "" {
			return ChargeResult{Outcome: Unknown, Reason: "unparseable success body"}
		}
		switch cr.Status {
		case "succeeded":
			return ChargeResult{Outcome: Succeeded, ChargeID: cr.ID}
		case "declined", "failed":
			return ChargeResult{Outcome: Declined, ChargeID: cr.ID, Reason: cr.DeclineCode}
		default:
			// pending, processing, requires_action, ...: not final. Treating
			// these as declined would let a second attempt charge again.
			return ChargeResult{Outcome: Unknown, ChargeID: cr.ID, Reason: "psp_status_" + cr.Status}
		}
	case resp.StatusCode == http.StatusPaymentRequired:
		var cr chargeResponse
		_ = json.Unmarshal(raw, &cr)
		return ChargeResult{Outcome: Declined, ChargeID: cr.ID, Reason: cr.DeclineCode}
	case resp.StatusCode == http.StatusTooManyRequests:
		return ChargeResult{Outcome: NotAttempted, Reason: "psp_429", RetryAfter: retryAfter(resp)}
	case resp.StatusCode == http.StatusConflict:
		// Same idempotency key still being processed by the PSP.
		return ChargeResult{Outcome: Unknown, Reason: "psp_in_progress"}
	default:
		return ChargeResult{Outcome: Unknown, Reason: fmt.Sprintf("psp_http_%d", resp.StatusCode)}
	}
}

// Refund is idempotent on idempotencyKey.
func (c *Client) Refund(ctx context.Context, chargeID, idempotencyKey string) error {
	ctx, cancel := context.WithTimeout(ctx, c.cfg.Timeout)
	defer cancel()
	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, c.cfg.BaseURL+"/v1/charges/"+chargeID+"/refunds", nil)
	if err != nil {
		return err
	}
	httpReq.Header.Set("Idempotency-Key", idempotencyKey)
	if c.cfg.APIKey != "" {
		httpReq.Header.Set("Authorization", "Bearer "+c.cfg.APIKey)
	}
	resp, err := c.http.Do(httpReq)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode/100 != 2 {
		return fmt.Errorf("refund: http %d", resp.StatusCode)
	}
	return nil
}

func retryAfter(resp *http.Response) time.Duration {
	if s, err := strconv.Atoi(resp.Header.Get("Retry-After")); err == nil && s > 0 {
		return time.Duration(s) * time.Second
	}
	return time.Second
}
