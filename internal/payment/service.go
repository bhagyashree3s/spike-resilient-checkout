// Package payment runs checkout: hold -> PAYING -> charge -> CONFIRMED.
//
// Rules that keep money correct:
//  1. Write the payment row (PENDING) and commit BEFORE calling the PSP.
//  2. Send the PSP an idempotency key derived from (reservation, attempt), so
//     any retry or replay of the same attempt can never create a second charge.
//  3. A timeout or 5xx is UNKNOWN, never FAILED. The unit stays held; the
//     reconciler replays the same key until the PSP gives a definite answer.
//  4. Payment SUCCEEDED + reservation CONFIRMED + order + outbox commit together.
package payment

import (
	"context"
	"errors"
	"log/slog"
	"math/rand/v2"
	"strconv"
	"time"

	"flashsale/internal/metrics"
	"flashsale/internal/psp"
	"flashsale/internal/store"
)

type Status string

const (
	Confirmed   Status = "CONFIRMED"   // 200: order exists
	Processing  Status = "PROCESSING"  // 202: outcome pending; poll GET /v1/reservations/{id}
	Declined    Status = "DECLINED"    // 402: card declined; hold kept briefly, retry allowed
	Unavailable Status = "UNAVAILABLE" // 503: PSP not called (breaker open, rate limit); hold kept; retry later
)

type Result struct {
	Status     Status        `json:"status"`
	OrderID    string        `json:"order_id,omitempty"`
	Reason     string        `json:"reason,omitempty"`
	RetryAfter time.Duration `json:"-"`
}

type Config struct {
	DeclineGrace     time.Duration // hold extension after a decline / not-attempted charge
	MaxAttempts      int           // real charge attempts per hold (not-attempted ones don't count)
	PostChargeBudget time.Duration // PSP call + recording its outcome
	// ChaosCrashAfterCharge simulates the process dying after the PSP charged
	// the card but before the order was written. For load tests only.
	ChaosCrashAfterCharge float64
}

type Service struct {
	store *store.Store
	psp   *psp.Client
	cfg   Config
	log   *slog.Logger
}

func New(st *store.Store, client *psp.Client, cfg Config, log *slog.Logger) *Service {
	if cfg.DeclineGrace <= 0 {
		cfg.DeclineGrace = 2 * time.Minute
	}
	if cfg.MaxAttempts <= 0 {
		cfg.MaxAttempts = 5
	}
	if cfg.PostChargeBudget <= 0 {
		cfg.PostChargeBudget = 6 * time.Second
	}
	return &Service{store: st, psp: client, cfg: cfg, log: log}
}

var errSimulatedCrash = errors.New("chaos: simulated crash after charge")

func (s *Service) Checkout(ctx context.Context, reservationID, userID string) (Result, error) {
	// While the PSP breaker is open, don't start a new attempt (no payment
	// row, no attempt used up); retried clicks still get their current state.
	pay, cur, err := s.store.BeginCheckout(ctx, reservationID, userID, s.cfg.MaxAttempts, s.psp.Available())
	if errors.Is(err, store.ErrPSPUnavailable) {
		metrics.Checkouts.Inc("unavailable")
		return Result{Status: Unavailable, Reason: "breaker_open", RetryAfter: 2 * time.Second}, nil
	}
	if err != nil {
		return Result{}, err
	}
	if pay == nil { // retried click: report current state, don't charge again
		switch cur.Status {
		case "CONFIRMED":
			metrics.Checkouts.Inc("replay_confirmed")
			return Result{Status: Confirmed, OrderID: cur.OrderID}, nil
		default:
			metrics.Checkouts.Inc("replay_processing")
			return Result{Status: Processing}, nil
		}
	}

	// Detach from the client's context: if the user closes the tab mid-charge,
	// we still want to record what the PSP did. Bound it, though: the PSP call
	// has its own timeout, and the writes after it must not wait forever for a
	// pool connection (if they fail, the payment stays PENDING and the
	// reconciler finishes it).
	bg, cancel := context.WithTimeout(context.WithoutCancel(ctx), s.cfg.PostChargeBudget)
	defer cancel()
	res := s.psp.Charge(bg, psp.ChargeRequest{
		IdempotencyKey: pay.IdempotencyKey,
		AmountMinor:    pay.AmountMinor,
		Currency:       pay.Currency,
		Metadata:       map[string]string{"reservation_id": pay.ReservationID, "event_id": pay.EventID, "unit_id": itoa(pay.UnitID)},
	})
	metrics.PSPCalls.Inc(res.Outcome.String(), "checkout")
	return s.apply(bg, pay, res, "checkout")
}

// apply turns a PSP outcome into durable state. Shared with the reconciler.
func (s *Service) apply(ctx context.Context, pay *store.Payment, res psp.ChargeResult, caller string) (Result, error) {
	switch res.Outcome {
	case psp.Succeeded:
		if caller == "checkout" && s.cfg.ChaosCrashAfterCharge > 0 && rand.Float64() < s.cfg.ChaosCrashAfterCharge {
			return Result{}, errSimulatedCrash // payment stays PENDING; reconciler must fix it
		}
		orderID, refund, err := s.store.FinalizeSuccess(ctx, pay.ID, res.ChargeID)
		if err != nil {
			// Charged, but we couldn't write the order (DB trouble). Leave the
			// payment PENDING; the reconciler replays the key and finishes.
			s.log.Error("charge succeeded but finalize failed; reconciler will retry", "payment", pay.ID, "err", err)
			metrics.Checkouts.Inc("processing")
			return Result{Status: Processing}, nil
		}
		if refund {
			metrics.Checkouts.Inc("refund_pending")
			return Result{Status: Declined, Reason: "reservation no longer valid; refund issued"}, nil
		}
		metrics.Checkouts.Inc("confirmed")
		return Result{Status: Confirmed, OrderID: orderID}, nil

	case psp.Declined:
		if err := s.store.FinalizeFailure(ctx, pay.ID, "declined: "+res.Reason, s.cfg.DeclineGrace); err != nil {
			return Result{}, err
		}
		metrics.Checkouts.Inc("declined")
		return Result{Status: Declined, Reason: res.Reason}, nil

	case psp.NotAttempted:
		if err := s.store.FinalizeFailure(ctx, pay.ID, "not_attempted: "+res.Reason, s.cfg.DeclineGrace); err != nil {
			return Result{}, err
		}
		metrics.Checkouts.Inc("unavailable")
		return Result{Status: Unavailable, Reason: res.Reason, RetryAfter: res.RetryAfter}, nil

	default: // Unknown
		if err := s.store.MarkUnknown(ctx, pay.ID, res.Reason); err != nil {
			return Result{}, err
		}
		metrics.Checkouts.Inc("processing")
		return Result{Status: Processing, Reason: res.Reason}, nil
	}
}

// Resolve is called by the reconciler for a PENDING/UNKNOWN payment. It
// replays the original idempotency key: the PSP either returns the charge it
// already made or makes it now, never a second one.
func (s *Service) Resolve(ctx context.Context, pay *store.Payment) (Result, error) {
	res := s.psp.Charge(ctx, psp.ChargeRequest{
		IdempotencyKey: pay.IdempotencyKey,
		AmountMinor:    pay.AmountMinor,
		Currency:       pay.Currency,
		Metadata:       map[string]string{"reservation_id": pay.ReservationID, "event_id": pay.EventID, "unit_id": itoa(pay.UnitID)},
	})
	metrics.PSPCalls.Inc(res.Outcome.String(), "reconciler")
	if res.Outcome == psp.NotAttempted {
		// Breaker open or rate-limited: we learned nothing. Keep it unresolved.
		return Result{Status: Processing, Reason: res.Reason}, nil
	}
	return s.apply(ctx, pay, res, "reconciler")
}

// Refund reverses a charge that has no order. Idempotent on the payment id.
func (s *Service) Refund(ctx context.Context, pay store.Payment) error {
	if err := s.psp.Refund(ctx, pay.PSPChargeID, "refund:"+pay.ID); err != nil {
		return err
	}
	return s.store.MarkRefunded(ctx, pay.ID)
}

func itoa(n int) string { return strconv.Itoa(n) }
