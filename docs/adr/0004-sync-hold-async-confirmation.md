# ADR-0004: Synchronous hold, bounded synchronous payment, eventual confirmation

**Status:** Accepted · **Date:** 2026-12

## Context

Users want an immediate, honest answer to "did I get it?". The PSP is outside our control: p99 ≈ 3 s, occasional timeouts, and sometimes it charges the card and *then* times out. Last time, treating such timeouts as failures caused charges without orders.

## Decision

1. **The hold is synchronous.** `POST /reservations` returns 201 with `expires_at` or 409 `sold_out` within the 400 ms deadline. Users know immediately whether they have a seat.
2. **The payment attempt is synchronous but bounded.** Checkout calls the PSP with a 3 s timeout and returns one of:
   - `200 CONFIRMED` with the order id;
   - `402 DECLINED` (hold kept, +2 min to try another card);
   - `503 UNAVAILABLE` (PSP not called: breaker open or rate limited; hold kept; retry after);
   - `202 PROCESSING`: the outcome is unknown. The unit stays held, the client polls (or gets a push), and the reconciler resolves it by replaying the same idempotency key.
3. **Everything after the order is async:** ticket issuance, email/SMS, order-history read model, analytics. All are fed from the transactional outbox through Kafka.

## Alternatives considered

| Option | Why not |
|---|---|
| **Fully synchronous** (wait for a definite PSP answer however long) | Ties up connections and goroutines for the PSP's tail latency, the cascading failure we had. A 25 s p99 again. |
| **Fully asynchronous** (enqueue the order, answer "we'll let you know") | Users don't know if they got a seat. They refresh and retry, causing load and support tickets. Queues also hide overload until it's too late. |
| **Treat PSP timeouts as failures and let the user retry** | The cause of "charged without order" and double charges. A timeout is *unknown*. |

## Consequences

**Positive**
- Most checkouts get an answer synchronously. In the final load test, with injected PSP faults and a 10 s outage, 95% of checkout calls got one: 79.2% confirmed, 4.2% declined, and 11.5% "retry" (the PSP outage and client limits, plus the simulated crashes after a charge). The other 5.1% returned "processing", and the reconciler settled every one; 2,723 buyers saw confirmation while still polling.
- No connection or DB transaction is held across the PSP call.
- "Processing" is honest. Reconciliation guarantees it ends as an order or a definite failure.

**Negative**
- Clients must handle `202` and poll with backoff (or listen for push).
- A small fraction of users sees "processing" for seconds to minutes during PSP trouble. This needs clear UX copy, and their seat is held.
- Reconciler throughput becomes important: it must keep up with the rate at which UNKNOWNs are created during a PSP brownout. The first version didn't (up to 9 minutes to settle on the saturated VM); it now runs replays in parallel (max 41 s in the re-run on the same VM).
