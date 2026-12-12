# Spike-resilient flash sale & ticketing platform: technical strategy

> Sections 1–6 follow the order of the assignment brief. Trade-offs are summarised in §5; the full reasoning is in [`docs/adr/`](adr/). Load-test evidence from the prototype in this repo is in [`docs/load-test-results.md`](load-test-results.md).

## Summary

The last drop failed because one piece of shared state (the inventory row and the database connections around it) sat on the path of every request, and money moved before we had a durable record of it. The redesign rests on six ideas:

1. **Don't let the spike reach the origin.** A virtual waiting room at the edge turns 10M users into a controlled stream. The release rate is tied to how many units are still unsold, so 10M people never compete for 50K units at once.
2. **Make overselling structurally impossible.** Every seat or general-admission unit has an id. Redis hands out free ids in about 1 ms from 16 sharded buckets, but Postgres decides ownership with a unique index on `(event, unit)` while a hold is live. If Redis is wrong (for example after a failover lost writes), Postgres refuses the second sale.
3. **Database writes scale with inventory, not traffic.** Sold-out attempts stop at Redis. Postgres sees roughly one write per unit sold, not one per click, and every write touches a different row.
4. **Money is never in an unknown state for long, and never ambiguous in our records.** We write the payment row before calling the PSP and send an idempotency key derived from the reservation. A PSP timeout is *unknown*, never *failed*. The unit stays held until a reconciler replays the same key and gets a definite answer. Order, payment status and outbox message commit in one transaction.
5. **Fail fast and in priority order.** Each traffic class has its own bulkhead, every hop has a deadline, the PSP sits behind a circuit breaker, and clients retry with jitter. Checkout for people who already hold a unit is the last thing we shed.
6. **Prove it continuously.** Invariant checks (oversell, double charge, charge without order, stuck holds) run as live reconciliation jobs. The same checks gate every load test and game day.

The Go prototype in this repo implements ideas 2–5 and the invariant checks of idea 6. Inventory conservation runs continuously; the full check suite is a CLI that the reconciliation jobs would run on a schedule. It was tested on a MacBook Air with the real Postgres and Redis drivers, with 150,000 simulated buyers competing for 50,000 units. Faults were injected mid-sale: a 10-second PSP outage, PSP timeouts after the card was charged, simulated crashes right after a charge, and Redis "losing" 200 sold units. Result: **zero units sold twice, zero double charges, zero charges without an order**, checked against the mock PSP's own ledger ([results](load-test-results.md)).

---

## 1. Problem understanding & goals

### 1.1 What went wrong last time, and why

| Symptom in the last drop | Most likely mechanism |
|---|---|
| p99 latency 300 ms → **25 s** | Every reservation serialized on one inventory row lock (`UPDATE … SET available = available - 1`). Requests queued behind the lock, client and service retries multiplied the queue, and unbounded server queues kept working for clients who had already given up. |
| Database **hit connection limits** | Each waiting request held a connection while blocked on the row lock, and probably during the PSP call too. Autoscaling app pods made this worse: more pods meant more pools against the same `max_connections`. |
| Users **charged without receiving an order** | Dual write: charge the card, then write the order. A crash, timeout or DB error in between left money moved and no record. A timeout treated as failure, followed by a retry without an idempotency key, can also charge twice. |
| **Same seat sold twice** | Check-then-act without a database constraint (read "available", then insert), availability decided from a cache, or a hold released on TTL while its payment was still in flight and then resold. |

### 1.2 Failure modes of a naive architecture under a 250× spike

| Failure mode | Mechanism | What users see |
|---|---|---|
| **Thundering herd at T0** | Millions click at the same second; caches are cold or expire together; everything misses to the database. | Timeouts on the first click, then a retry wave. |
| **Hot row / hot key** | One inventory counter row (or one Redis key, or one Kafka partition keyed by item) serializes all writes for the item. Throughput is capped at about 1 / lock-hold-time, so 1–3K/s. | Latency grows linearly with queue length. |
| **Connection exhaustion** | Connections are held during lock waits and third-party calls. Pods × pool size exceeds what Postgres can serve. New connections cost a process fork each. | Errors unrelated to the hot item (login, browse) start failing too. |
| **Retry storms** | Immediate, synchronized retries at several layers: 3 layers × 3 retries = 27× load at the worst moment. | The system can't recover after the original cause clears. |
| **Queueing collapse** | Unbounded queues (thread pools, LB, broker) mean latency grows without bound. Work finishes after the client has left. | Goodput falls while CPU stays busy. |
| **Autoscaling lag** | CPU-based autoscaling reacts in 1–3 min and new nodes take 2–5 min, but the spike peaks in 30 s. | Capacity arrives after the damage is done. |
| **Cascading failure** | A slow PSP ties up goroutines and connections that the reservation path also needs (no bulkheads). | One dependency takes the whole service down. |
| **Dual writes and lost updates** | Charge + order or order + event published as separate writes. | Charged without order, missing tickets, missing emails. |
| **Expiry races** | Holds expire while payment is in flight, or many holds expire at once and cause a stampede. | Double sells; "sold out" flapping. |

### 1.3 Goals

| Goal | Target | Notes |
|---|---|---|
| Edge capacity | 1M req/s (2× the brief's 500K) | Served by CDN and waiting room; almost none reaches the origin. |
| Origin write capacity, home region | 20K reservation attempts/s per event | ~2× the brief's 50:1 split of 500K req/s. |
| Reservation latency | **p99 < 500 ms** (server target p99 < 150 ms) | Server deadline 400 ms, so a slow request fails fast instead of becoming a 25 s one. |
| Checkout latency | p99 < 3.5 s for the synchronous attempt; 99.5% confirmed within 30 s | Bounded by PSP latency. |
| Time to scale out | +10× pods in < 60 s; scheduled drops pre-scaled at T-60 min | Warm node headroom, not cold node provisioning. |
| Oversell | **0, always** | Hard invariant, enforced by a database constraint. |
| Double charge / charge without order | **0 lasting** (auto-completed or auto-refunded within 10 min, detected within 1 min) | The PSP ledger is reconciled against orders. |
| Availability | **99.95%** monthly for reservation + checkout APIs | 21.9 min/month error budget. |
| RPO | 0 for orders/payments within a region; ≤ 5 s cross-region | PSP ledger reconciliation closes the cross-region gap for money. |
| RTO | AZ loss < 2 min (automatic); region loss ≤ 15 min (drop paused, standby promoted) | |

### 1.4 What is strict and what can degrade

| Strict: never trade away | Can degrade under load |
|---|---|
| No unit sold twice | Freshness of availability counts (seconds stale) |
| No customer charged twice for one reservation | Queue ordering (lottery at T0, approximate FIFO after) |
| No charge without an order, or a refund within minutes | Accuracy of queue position / ETA |
| A hold is honoured until it expires; a hold with a payment in flight never expires | Confirmation latency (synchronous → "processing, we'll notify you") |
| Per-account purchase limit | Seat-map detail (section-level instead of seat-level) |
| Idempotent responses (same key → same result) | Search, recommendations, order history freshness |
| Audit trail for every money movement | Ticket/email delivery latency (minutes), analytics (hours) |

### 1.5 Assumptions

**Given by the brief:** up to 10M users in the waiting room; 50K units of a single hot item; 50:1 read:write at peak; spikes partly scheduled, partly viral or bot-driven; a third-party PSP with its own rate limits and timeouts; multi-region users; 99.95% availability; p99 < 500 ms on the reservation path.

**Added by me:**

- **Units:** seats and general admission are both modelled as unit ids. Average 2 units per order, max 4 per account per event (the prototype does 1 unit per reservation).
- **Holds:** default hold TTL 10 min, per event. A payment attempt keeps the hold alive; a declined card gets 2 more minutes; max 5 payment attempts per hold.
- **PSP:** p50 ≈ 800 ms, p99 ≈ 3 s, quota 1,000 TPS, supports idempotency keys (≥ 24 h), webhooks, and lookup of charges by idempotency key or metadata.
- **Accounts:** users must be signed in to join the queue for a hot drop, which enables per-account limits and bot controls.
- **Regions:** each event has a home region chosen by its audience (e.g. a Mumbai concert in ap-south-1). The edge is global.
- **Platform:** Kubernetes on one major cloud; managed Postgres (or Patroni), managed Redis Cluster, managed Kafka, a commercial CDN with WAF, bot management and a waiting room.
- **Traffic:** the brief's 500K req/s includes queue polling, page loads and availability checks. I size the origin using the 50:1 split.

### 1.6 Capacity model (back of the envelope)

| Flow | Rate at peak | Where it's served | Origin load |
|---|---|---|---|
| Queue status polls | 10M users ÷ ~20 s server-directed interval ≈ **500K req/s** | CDN, cached JSON, 1 s TTL | ~300 PoPs × 1/s ≈ 300 req/s (≈ 10 behind an origin shield) |
| Page loads, catalog, assets | bursty | CDN | ~0 |
| Availability checks | ~50K req/s from admitted users | CDN (1 s) + per-pod snapshot | ~1 Redis call per pod per second |
| Reservation attempts | admission ≈ 5K users/s × ~1.5 attempts ≈ **8K/s**; design for 20K/s | Reservation service → Redis | 20K Lua calls/s, spread over 16 buckets |
| Postgres hold inserts | ≤ units released + resold ≈ 50–70K over the sale; burst ≈ 5K/s | Postgres primary | Sold-out attempts never write to it (one indexed read each, to recognise a retry) |
| Payments | ≤ 50K attempts per drop; burst ≈ 300–500/s | PSP | Token bucket at 80% of the 1,000 TPS quota |
| Async events | ~150K messages per drop | Kafka | Trivial for Kafka; partitions sized for consumer parallelism |

**Postgres connections (Little's law):** 10K tx/s × 5 ms ≈ 50 busy connections. 30 pods × a 20-connection pool = 600 client connections, multiplexed by PgBouncer (transaction mode) onto about 100 server connections. Pool size × pod count is capped so it can't exceed `max_connections`.

**Redis:** the allocator script does SPOP plus ZADD, roughly tens of µs of CPU, and one Redis thread handles well over 50K/s. At 20K/s a single key would technically cope. The 16 buckets are for headroom on 10× larger drops and for unscheduled bursts before the waiting room engages. They also limit the blast radius: a shard failover only affects the buckets on that shard (about 2 of 16 on an 8-primary cluster, once the pre-drop check has spread the slots), and the service skips those buckets until the shard is back.

**Latency budget, reservation path (server side, home region, p99):** edge + WAF + token check 20 ms → gateway 5 ms → Redis 5 ms → Postgres insert with a synchronous standby 30 ms → service overhead 10 ms ≈ **70 ms**. That leaves room inside 500 ms for client RTT and tail effects. Far-away users add 150–250 ms RTT to the home region, which is why the edge terminates TLS and the gateway sits in the home region.

---

## 2. Proposed architecture

### 2.1 High-level design

![High-level design](diagrams/hld.png)

Source: [`diagrams/hld.dot`](diagrams/hld.dot) (Graphviz; `dot -Tpng`), with an SVG export alongside.

**Walkthrough.**

- **Edge (global).** The CDN serves pages, assets and two cached JSON documents: availability and the queue watermark. WAF and bot management challenge users before they get a queue ticket. The waiting room issues signed tickets and admits users by moving a watermark. None of this depends on the home region, so if the region fails, users simply stay queued.
- **Drop cell (home region, 3 AZs).** A hot event gets dedicated, pre-warmed capacity: gateway, reservation and payment services, workers, and its own Redis and Postgres shard. A mega-drop therefore can't starve normal checkout traffic. The dashed box is the bulkhead boundary.
- **Numbered flow.** ① The reservation service takes a free unit from Redis. ② It owns the unit by inserting the hold into Postgres. ③ The payment service commits a PENDING payment, then charges the PSP with a deterministic idempotency key. ④ On success it commits payment, order and outbox message in one transaction.
- **Workers.** These return expired holds to sale, resolve unknown payments by replaying their key, refund charges that have no order, and repair Redis from Postgres.
- **Async pipeline.** The outbox is relayed to Kafka (keyed by reservation id, one per order). Ticket issuance, notifications, the order-history read model and analytics consume it idempotently.
- **Failure boundaries.** These are the edge (global), the drop cell (per event), the AZ (the state is replicated synchronously across AZs), and the region (async replica in DR). The PSP sits outside every boundary, behind a breaker.
- **Admission controller.** It watches units left, p99 latency and error rate, and sets the waiting room's release rate. This is the feedback loop that keeps the origin inside its capacity.

### 2.2 Request flow

**Client → CDN/edge → gateway → reservation → payment → confirmation.**

```mermaid
sequenceDiagram
    autonumber
    participant C as Client
    participant E as Edge (CDN / waiting room)
    participant G as API gateway
    participant R as Reservation svc
    participant X as Redis
    participant P as Postgres
    C->>E: join queue (challenge passed)
    E-->>C: signed queue ticket (rank)
    loop every 5-30 s (server-directed, jittered)
        C->>E: poll watermark (cached JSON)
    end
    E-->>C: admitted: admission token (10 min)
    C->>G: POST /events/{id}/reservations + Idempotency-Key
    G->>G: verify token, per-account limit, priority class
    G->>R: forward (deadline 400 ms)
    R->>X: Lua: SPOP free unit + in-flight marker
    alt bucket empty everywhere
        R-->>C: 409 sold_out
    else got unit u
        R->>P: INSERT hold (HELD, expires_at), UNIQUE(event, u) while live
        alt insert ok
            R->>X: clear in-flight marker
            R-->>C: 201 {reservation, expires_at}
        else unique violation (Redis lost a write)
            R->>X: take another unit (unit stays out of the pool)
        end
    end
```

```mermaid
sequenceDiagram
    autonumber
    participant C as Client
    participant S as Payment svc
    participant P as Postgres
    participant Q as PSP
    participant W as Reconciler
    C->>S: POST /reservations/{id}/checkout
    S->>P: tx: lock hold, HELD and not expired → PAYING, INSERT payment PENDING (key = id:attempt)
    Note over S,P: commit BEFORE calling the PSP. No DB connection held during the call
    S->>Q: charge (Idempotency-Key = id:attempt, 3 s timeout, breaker, bulkhead)
    alt succeeded
        S->>P: tx: payment SUCCEEDED, hold CONFIRMED, INSERT order, INSERT outbox
        S-->>C: 200 CONFIRMED
    else declined
        S->>P: payment FAILED, hold back to HELD (+2 min grace)
        S-->>C: 402, try another card
    else timeout / 5xx (outcome unknown)
        S->>P: payment UNKNOWN, hold stays PAYING (never expires)
        S-->>C: 202 PROCESSING, poll status
        W->>P: claim UNKNOWN older than 15 s
        W->>Q: replay the SAME key
        Q-->>W: original charge (or a definite decline)
        W->>P: finalize exactly as above
    end
```

Confirmation then flows asynchronously. The outbox becomes an `order.confirmed` event in Kafka; the ticket issuer, notifications and read model consume it. The client polls the status endpoint (or receives a push) and sees `CONFIRMED` with the order id.

### 2.3 Traffic shaping at the edge

**Virtual waiting room.**
- **Before T0:** everyone present gets a ticket with a *random* rank, i.e. a lottery. After T0, the rank is arrival time. A strict FIFO at T0 rewards whoever has the lowest latency to our edge, which is mostly bots. See [ADR-0002](adr/0002-waiting-room-fairness.md).
- **Tickets are signed** (Ed25519) and carry `{account, event, rank, issued_at, exp}`. Verifying them needs no server-side state. **Admission is a watermark:** every ticket with rank below it may enter. The watermark is a tiny cached JSON, so polling by 10M clients is a CDN problem, not an origin problem. Poll intervals are server-directed: 30 s when you're far back, 5 s near the front, with jitter.
- **Entering:** the client swaps its ticket for an **admission token** (10 min, bound to account and device) at an edge worker. The gateway verifies it statelessly. One active admission per account is enforced on first use.
- **Release rate:** set by the **admission controller**:
  `target_active = min(capacity_cap, k × units_not_yet_held)` with k ≈ 1.5–2, because not everyone admitted buys. The rate is then adjusted with AIMD on health: +10%/s while reservation p99 < 300 ms and errors < 0.5%; ×0.7 when either is breached.
  When everything is held, admission pauses. When holds expire and units return, admission resumes. People are never let in to fight over nothing.
- **Unscheduled spikes:** the waiting room is always deployed in *pass-through* mode and engages automatically when the arrival rate or origin p99 crosses a threshold. A viral spike becomes a queue instead of an outage while autoscaling catches up.

**Rate limiting.** Limits apply at three levels:
- **Edge:** per IP, ASN and account, using a token bucket at the CDN.
- **Gateway:** per account and per admission token, so a token can't be replayed in parallel.
- **Service:** per-class concurrency bulkheads. When a bulkhead is full the service answers 503 with a jittered `Retry-After`.

**Bot protection.**
- Managed bot scoring, with a challenge before a queue ticket is issued.
- For hot drops: verified phone and minimum account age; one queue ticket per account; device binding of the admission token.
- Per-account purchase limits are enforced in the same transaction as the hold: a `(user, event)` counter row with a conditional increment. That row is per user, so it is never hot.
- Bot-score drift and per-ASN anomaly dashboards run during the drop, with kill switches to tighten the challenge for everyone.

**Request coalescing.**
- The CDN collapses concurrent misses (origin shield / collapsed forwarding), so 300 PoPs × N users become about one origin fetch per second per document.
- Inside the service, availability is a per-pod snapshot refreshed at most once a second, with concurrent misses coalesced into a single Redis call. This is implemented in `reservation.Available`.

### 2.4 Inventory reservation design

**Units, not counters.** A counter (`available = 50000`) forces every buyer through one row. Instead, each sellable thing has a unit id, and a hold is a row that owns one unit. Two buyers of different units never touch the same row.

**Redis: the fast allocator (not the source of truth).**
- Free unit ids live in 16 Redis sets per event: `inv:{event:b}:free`, where unit `u` goes in bucket `u mod 16`. Each bucket has its own hash tag, so each is its own cluster slot. That removes the hot key. Which primary owns a slot is the cluster's choice: 16 buckets on 8 primaries is about 2 each on average, not guaranteed. The pre-drop checklist runs `CLUSTER KEYSLOT` on the event's 16 tags and moves slots before the sale if one primary has too many.
- **Allocation is one Lua script per bucket.** It runs `SPOP` on a free unit and `ZADD` of an in-flight marker (score = expiry, 30 s), atomically. A specific-seat request uses `SREM` of that seat instead.
- The service starts at a random bucket and keeps a 250 ms per-pod cache of known-empty buckets. A nearly sold-out event therefore doesn't cost 16 round trips per request.
- **A failing bucket is skipped.** If a bucket's shard is failing over or times out, the service tries the next bucket instead of failing the request. If no unit was found and any bucket failed, the answer is 503 (retry), not sold out (`TestUnavailableBucketIsSkipped`).
- **The bucket count is fixed per event.** Unit `u` lives in bucket `u mod 16`, so changing the count means a full pool reset before the sale opens.
- **Sold-out requests end here** with no database write, so Postgres writes scale with inventory, not traffic. They cost one indexed read, to recognise a retry whose first response was lost. If that read fails, the answer is 503 with `Retry-After`, never sold out (`TestDatabaseErrorIsNotReportedAsSoldOut`).

**Postgres: ownership.**
- The hold is `INSERT INTO reservations (…) VALUES (…, 'HELD', now() + ttl)`.
- A partial unique index on `(event_id, unit_id) WHERE status IN ('HELD','PAYING','CONFIRMED')` makes a double sale impossible at the storage layer.
- An `orders (event_id, unit_id)` unique constraint is a second, independent guard.

**What happens when Redis is wrong (defence in depth):**

| Divergence | Cause | Effect | Repair |
|---|---|---|---|
| Unit free in Redis but owned in Postgres | Redis failover lost a `SPOP` | The next taker's insert hits the unique index, and the service silently takes another unit | Conservation job `SREM`s it within ~5 s |
| Unit in neither | Crash between `SPOP` and `INSERT`; a hold `INSERT` with an unknown outcome that didn't commit; the sweeper's release was lost | Unit is temporarily unsellable | Conservation returns it once its in-flight marker has expired |

Both happened in the load tests, and neither caused an error visible to a buyer. On a saturated VM they happened 215 and 504 times. On the Mac, 1,000 units stranded by an aborted earlier run were returned a few seconds after startup. See the [results](load-test-results.md).

**TTL holds and release on timeout.**
- The authoritative expiry is `expires_at` in Postgres. It's checked at the moment of moving to `PAYING`, so a late sweeper can never extend a hold.
- A sweeper (any number of replicas, `FOR UPDATE SKIP LOCKED`) expires overdue `HELD` rows and returns their units to Redis.
- **`PAYING` holds are never expired by time.** Only the payment outcome resolves them. That closes the "expired mid-payment, resold, then charged" race.
- I deliberately don't use Redis key TTL plus keyspace notifications to release units. Notifications are fire-and-forget, and a release must follow the durable state, not race it.

**Hot-key handling summary:**
- Bucketed sets across slots.
- Unit-level rows (no counter row).
- Random start bucket.
- A per-pod empty-bucket cache.
- Sold-out short-circuit: a flag pushed to the CDN availability JSON and the waiting room, so the traffic stops at the edge.
- For seated events: buckets per section/price tier, so "best available in section A" draws from section A's buckets.

### 2.5 Async order pipeline

- **Log:** Kafka, managed. Topic `order-events`; replication factor 3; `min.insync.replicas=2`, `acks=all`; idempotent producer. Why Kafka over a queue: we need replay (rebuild the read model, re-run reconciliation), several independent consumers, and per-key ordering ([ADR-0006](adr/0006-build-vs-buy.md)).
- **Getting events in without a dual write:** a transactional outbox. The `order.confirmed` row commits in the same transaction as the order. A relay (Debezium CDC in production; a `SKIP LOCKED` poller in the prototype) publishes it and marks it sent. A crash between publish and mark means it is published again, never lost.
- **Partition key = reservation id** (one per order), not event id. Keying by event would put an entire hot drop on one partition, the Kafka version of the hot row. Ordering is only needed per order (`confirmed → ticket issued → refunded`), and that holds within a partition. 32 partitions give consumer parallelism; volume is tiny.
- **Ordering:** one relay per outbox shard (leader-elected) preserves per-key order. Consumers also apply state changes as conditional updates, so out-of-order duplicates are harmless.
- **Idempotency:** delivery is at least once. Each consumer records `(consumer, message_id)` in the same transaction as its side effect, and redeliveries are skipped. The ticket issuer also has `UNIQUE(order_id)`.
- **Failures:** after 5 attempts with backoff a message goes to a DLQ, with an alert on DLQ depth and on consumer lag *age* (not just count).

### 2.6 Which data belongs where

| Data | Store | Why |
|---|---|---|
| Free-unit pools, in-flight markers | **Redis Cluster** (in-memory) | Atomic µs operations, sharded. Derived data, rebuildable from Postgres in seconds. |
| Holds, payments, orders, outbox | **Postgres** (sharded by event; hot drops get their own cell) | Transactions + unique constraints *are* the correctness guarantees. |
| Domain events | **Kafka** (event log) | Durable, replayable, fan-out, per-key order. |
| Order history / ticket wallet | **NoSQL** (DynamoDB / Cassandra, key = user id) | High read volume by user, simple access pattern, keeps reads off the primary. Built from Kafka. |
| Catalog, event pages, seat-map layouts | CMS/Postgres → **CDN** | Changes rarely; served from cache. |
| Waiting-room state | **Edge**: signed tickets + edge KV for the watermark | No per-user server state for 10M people. |
| Rate-limit counters, sessions | Separate **Redis** | Ephemeral; isolated from the inventory cluster. |
| Funnel, bot analysis, reconciliation reports | **ClickHouse / warehouse** (analytics) | Columnar scans; never on the hot path. |
| Tickets (PDF/barcodes), ledger exports | **Object storage** (immutable) | Blobs; compliance retention. |

### 2.7 Caching strategy

| What | Layer | TTL / invalidation | Why it's safe |
|---|---|---|---|
| Assets, event pages | CDN | Long; versioned URLs; purge on publish | Static |
| Availability count | CDN (`max-age=1, stale-while-revalidate=5, stale-if-error=60`) + per-pod snapshot (1 s, coalesced) | 1 s | A stale "available" only means a reserve gets `sold_out`. The reserve path is the truth. |
| Queue watermark / ETA | CDN / edge KV | 1 s | Read-only, monotonic |
| Event config (price, TTL, limits) | In-process | 30 s; pre-warmed; stale served if the DB is down | Changes are rare and announced |
| Known-empty buckets | In-process | 250 ms | Only skips work; correctness is unaffected |
| Seat-map layout | CDN | Long | Geometry is static; availability overlay comes separately |
| **Never cached** | — | — | Reservation and payment status (read from primary); anything that decides ownership or money |

Stampede control: request coalescing at the CDN and in-process, `stale-while-revalidate`, and jittered TTLs where many keys share a lifetime.

### 2.8 Pre-warming vs autoscaling

**Scheduled drops (the drop calendar is the source of truth):**

- **T-24 h:** capacity review against the expected audience. The PSP and CDN get volume heads-ups.
- **T-60 min:** scale the drop cell to the tested peak:
  - service replicas at `minReplicas = peak`;
  - node headroom via low-priority placeholder pods (cluster over-provisioner);
  - Redis and Postgres sized up ahead of time (managed resizes take minutes to hours, so never during the drop);
  - connection pools warmed;
  - `pg_prewarm` on hot indexes;
  - the unit pool loaded into Redis;
  - CDN cache warmed.
- **T-30 min:** deploy freeze (enforced by CI against the calendar); alerting switches to the drop profile.
- **T-15 min:** waiting room opens. **T0:** lottery, then the watermark starts moving.
- **T+60 min:** scale down gradually; keep the reconciler and sweepers sized until all payments are settled.

**Unscheduled spikes:**
- The waiting room auto-engages (§2.3) and buys time.
- Autoscaling runs on **leading signals** (§3.1) with a short stabilization window, and pods land on pre-provisioned headroom nodes in seconds. Target: +10× pods in under 60 s.
- New nodes backfill the headroom.

Cost vs risk is discussed in [ADR-0005](adr/0005-prewarm-plus-autoscale.md). In short: an hour of peak capacity for a scheduled drop costs a rounding error next to the revenue and reputation of the drop.

---

## 3. Scalability, performance & fault tolerance

### 3.1 Horizontal scaling and autoscaling signals

**What is stateless:** every service is stateless (the gateway, reservation, payment, read API and workers). State lives in Redis, Postgres and Kafka. Pods are spread over 3 AZs with topology spread constraints and PodDisruptionBudgets. Each AZ is sized at 50% of peak, so losing one AZ leaves 100%.

**Why CPU alone is too slow a signal:**
1. **These services are I/O-bound.** A reservation is two network calls. Requests pile up waiting on Redis, Postgres or the PSP long before CPU rises. When we shed load or wait on a dependency, CPU can even *fall* while users suffer.
2. **CPU measures work done, not demand.** It doesn't see requests queued at the load balancer or rejected by a bulkhead.
3. **The control loop is too slow for a 30-second spike.** Metric scrape (15 s), averaging and stabilization windows (30–300 s), image pull and startup add up. Without pre-provisioned headroom, nodes take 2–5 min more.

**Signals I'd scale on instead (KEDA / custom-metrics HPA):**
- Request arrival rate per pod at the gateway (leading).
- In-flight concurrency vs bulkhead capacity (saturation).
- Waiting-room arrival rate, which forecasts load a minute ahead.
- p99 latency, as a guard.
- For workers: queue depth *and age* (outbox lag, unresolved payments, Kafka consumer lag).

Scale-up is aggressive (no stabilization, +100% per 15 s). Scale-down is slow (10 min window), so we don't flap at the end of a drop.

### 3.2 Sharding and partitioning

- **Events → Postgres shards** via a directory (`event_id → cell`). A scheduled hot drop gets a dedicated cell, with its own Postgres primary and standby and its own Redis cluster. Normal events share cells. Moving an event between cells happens before it goes on sale, never during.
- **Within one hot event:** unit-level rows (no counter row), so there's no hot row. Inventory is spread over 16 Redis buckets on different slots, so there's no hot key. Kafka is keyed by reservation id (one per order), so there's no hot partition. Orders are partitioned by event for maintenance (archival, vacuum), and the user-facing order history lives in a NoSQL store keyed by user.
- **What we don't shard:** a single event's ownership table. Keeping one event's units in one Postgres primary gives us a simple, strongly consistent unique index. That primary only sees ~5K writes/s at burst (§1.6), well within one node.

### 3.3 Backpressure and load shedding: what to reject first

| Order | What | How it degrades |
|---|---|---|
| 1 | Bots and abusive clients | Blocked or challenged at the edge |
| 2 | New arrivals beyond what we can serve | *Queued*, not rejected; the waiting room slows release |
| 3 | Non-essential features (recommendations, search, reviews) | Turned off by flag |
| 4 | Availability freshness | Stale counts from the CDN (`stale-if-error`) |
| 5 | Seat-map detail | Section-level picker instead of individual seats |
| 6 | Status polling | Server raises the poll interval |
| 7 | New reservation attempts | Admission slows; the bulkhead returns 503 + jittered `Retry-After` |
| **never** | **Checkout for existing holds, PSP webhooks, sweeper, reconciler** | These free inventory and settle money, so shedding them makes everything worse |

**Mechanism (implemented in `internal/api`):**
- Each route belongs to a priority class with its own concurrency limit: checkout 2,000 > reserve 1,000 > read 500 in-flight per pod. A full class answers immediately; there is no queue in front of a slow dependency.
- Every request carries a deadline: 400 ms for reserve, 8 s for checkout.
- In the prototype all classes share one Postgres pool, so the bulkheads cap HTTP concurrency but not database access. Production gives checkout its own pool (or its own deployment), so reads and reservations can't starve it of connections. The load test shows why: status polls lost the pool contention at saturation.
- **Reject early rather than time out late:** a fast 503 costs microseconds, and a timeout costs a connection for 400 ms.
- In production an adaptive limiter (gradient/AIMD on latency) sets these limits instead of static numbers.

### 3.4 Retries without retry storms

| Layer | Policy |
|---|---|
| **Client SDK** | Exponential backoff with *full jitter* (100 ms base, 3 s cap, up to 4 retries); always honours `Retry-After`; same `Idempotency-Key` on every retry; server-directed poll intervals. Implemented in `cmd/loadgen` using `resilience.Backoff`. |
| **Gateway** | Never retries POSTs (it lacks the idempotency context); ejects outlier upstreams. |
| **Service → Redis / Postgres** | No retries inside the 400 ms reservation deadline. The client retries the whole idempotent call. Deadlines propagate. |
| **Service → PSP** | **No inline retries.** An ambiguous outcome is parked as UNKNOWN and the reconciler replays the same key later, with jitter and a retry budget. |
| **Workers** | Jittered intervals (no lockstep across replicas); bounded parallelism behind the PSP client's breaker and token bucket; in production, a retry budget (retries ≤ 10% of first attempts) and a DLQ after N attempts. |

**Rule:** retry at exactly one layer, the one that owns the idempotency key. Three layers retrying three times each is how 1× load becomes 27×.

### 3.5 Circuit breakers, bulkheads and timeouts

| Hop | Timeout | Retries | Breaker / bulkhead |
|---|---|---|---|
| Client → edge | 10 s (client) | 4, jittered | — |
| Gateway → service | 450 ms reserve, 9 s checkout | 0 | Outlier ejection per upstream pod |
| Reservation → Redis | 250 ms per call, inside 400 ms | 0 | Separate pool; if Redis is down, fail closed (pause sale) or fall back to the Postgres allocator (§3.7) |
| Reservation → Postgres | Request deadline (400 ms); `statement_timeout` | 0 | A bounded pool per workload, behind PgBouncer (20/pod per service in the §1.6 sizing; the prototype splits 40 per process: reservations 16, checkout 12, status reads 4, workers 8) |
| Payment → PSP | **3 s** (PSP p99 ≈ 3 s) | 0 inline | **Breaker:** trips at 50% failures over the last 100 calls (at least 20), opens 5 s, then 3 half-open probes. **Bulkhead:** 200 in flight/pod. **Token bucket:** 80% of PSP quota. |
| Workers → PSP | 3 s | Replay later | Same breaker; bounded parallelism (32) |

**Database connections are isolated too.** The HTTP bulkheads cap how many requests of each class run at once. A shared connection pool would still let a reservation flood take the connections checkout needs. In production, reservation and payment are separate services with their own pools and PgBouncer pools, and status reads go to a replica or cache. The prototype runs everything in one process, so it gives each workload its own pool (`store.OpenPools`). `TestCheckoutKeepsItsConnectionsWhenReservationsSaturate` fills the reservation pool and checks that a checkout still completes.

Declines count as *success* for the breaker (the PSP is healthy and said no). Calls rejected locally (bulkhead full, rate limit) aren't counted at all.

While the breaker is open, checkout doesn't even start an attempt: no payment row is written and none of the hold's 5 attempts is used up. In the final load test the breaker opened 0.14 s into a 10 s PSP outage. A half-open probe failed at +5 s, and it closed 0.3 s after the PSP recovered. 4,820 checkouts stopped at the open breaker before any database write, with holds kept.

The window is the last 100 calls, not a time window, because of a load-test finding. On a fast machine, a 10-second window held about 2,500 successes when the outage began, and the breaker opened only after 9.8 s. A time window reacts slowest when traffic is highest (`TestBreakerTripsFastAfterManySuccesses`).

Failing fast needs the hold policy to match. In the same run, 434 buyers gave up during the outage while their holds were still safe. So the PSP-down runbook step extends holds and tells buyers their seats are held (§4.5).

### 3.6 Idempotency keys and exactly-once effects

Exactly-once *delivery* doesn't exist across a network. Exactly-once *effects* do: at-least-once delivery + an idempotent receiver + a durable record of what was done.

| Operation | Key | Enforced by |
|---|---|---|
| `POST /reservations` | Client `Idempotency-Key`: 1–128 visible ASCII characters, scoped to event + user | Unique index `(event, user, key)`; a retry after sold-out still returns the original hold. Reusing the key for a different seat is refused (422). Keys stay valid for the life of the event (reservation rows are kept until archival). |
| `POST /checkout` | Reservation id (natural key) | Row lock + state machine (`HELD → PAYING` only once) + partial unique index *one live payment per reservation* |
| PSP charge | `reservation_id:attempt` | PSP idempotency; replay returns the original charge |
| Refund | `refund:payment_id` | PSP idempotency |
| Order creation | `reservation_id`, `payment_id` unique | `orders` constraints; finalize is a conditional update, safe to run twice |
| Event consumption | `message_id` | `processed_messages` primary key, in the same transaction as the effect |

The *only* way to charge a reservation twice would be two attempts in flight at once. The partial unique index on `payments (reservation_id) WHERE status IN ('PENDING','UNKNOWN','SUCCEEDED')` forbids exactly that. A new attempt (another card) is only possible after the previous one is *definitely* failed.

### 3.7 Handling partial failures

| Scenario | What the system does | Outcome |
|---|---|---|
| **PSP charged, then our order write failed** (crash, DB blip) | The payment row was committed as PENDING *before* the call. After 15 s the reconciler replays the same key, the PSP returns the existing charge, and the finalize transaction runs. | Order created; one charge. *Tested: `TestCrashAfterChargeIsCompletedByReconciler`, and 1% injected crashes in the load test.* |
| **PSP answers 2xx with a non-final status** (`pending`, `requires_action`) | Treated as UNKNOWN, never as declined. A decline would allow a second attempt with a new key, and the first could still succeed. | No double charge. *Tested: `TestOutcomeClassification`.* |
| **PSP timed out / 5xx** (charged or not, unknown) | Payment → UNKNOWN; hold stays PAYING (never expires); client gets 202 and polls. The reconciler replays until it gets a definite answer. | Confirmed, or definitely failed and the hold returns to HELD. *Tested.* |
| **Reservation expired mid-payment** | Can't happen by construction: `HELD → PAYING` requires `expires_at > now()` under a row lock, and the sweeper only expires `HELD`. If the hold expired *before* the pay click, it's a 410 and the PSP is never called. | No resold-then-charged race. *Tested: `TestTimeoutKeepsUnitAndReconciles`, `TestExpiredHoldCannotBePaidAndUnitReturns`.* |
| **Charge arrives for a reservation we can't confirm** (defensive) | Payment → REFUND_PENDING; the reconciler refunds with key `refund:payment_id`. | Money returned automatically; alert. |
| **Queue consumer crashes** after its effect, before ack | Redelivered (another consumer takes it over with `XAUTOCLAIM` after 30 s idle); `processed_messages` dedupes. | Exactly one ticket. *Load test: 2,596 redeliveries absorbed, 49,784 tickets for 49,784 orders. Tested: `TestCrashedConsumersMessagesAreReclaimed`.* |
| **Outbox relay crashes** after publish, before marking | Published again; consumers dedupe. | No loss, no duplicate effect. |
| **Crash between Redis pop and Postgres insert** (or the request's deadline hits mid-call) | Unit has only an in-flight marker; after 30 s conservation returns it. | ~30 s of one unit being unsellable. *Saturated-VM load test: 504 repaired.* |
| **Redis failover loses writes** | Owned units reappear as free; Postgres rejects the second owner; the service takes another unit; conservation cleans up. | No oversell. *Load tests: 200 injected. On the Mac, all were removed within ~1 s, before any buyer was offered one. On the saturated VM, 215 resell attempts were refused. 0 oversold.* |
| **Hold insert times out on the client but commits on the server** | The service can't tell whether the INSERT committed, so it does *not* put the unit back on sale: the unit keeps its in-flight marker. When the marker expires (30 s, long after Postgres' 5 s `statement_timeout` has settled the INSERT), conservation returns the unit only if Postgres doesn't own it. The client retries with the same key and gets the original hold (200). When nothing reached Postgres (no free connection, or the server refused the row), the unit goes back on sale at once. | No unit offered to two buyers. *Tested: `TestUnknownInsertOutcomeKeepsUnitOffSale` reproduces a commit after the client's timeout; `TestCheckoutKeepsItsConnectionsWhenReservationsSaturate` covers the nothing-sent case. Saturated-VM load test: 47 replays returned the original hold.* |
| **Whole Redis cluster lost** | Reservations fail fast, and the kill switch pauses them. Checkouts continue: they don't need Redis, and readiness only checks Postgres, so pods stay in the load balancer. `flashsale rebuild-pool` refills it from Postgres with a conservation pass (free = all − owned − in flight), which is safe even with sales running. The wipe-and-reload (`-reset`) is refused while the event has had reservations in the last 2 minutes. Then resume. Optional degraded mode: allocate from Postgres with `SELECT … FOR UPDATE SKIP LOCKED` at a lower admission rate. | Minutes of paused sales, no incorrect sales. |
| **Postgres primary fails** | Managed failover to the synchronous standby (no committed data lost). In-flight requests fail and clients retry with the same keys. Check invariants after failover. | ~30–60 s of errors on writes. |
| **Postgres unreachable when Redis says sold out** | The service can't check whether this is a retry of a request that already holds a unit, so it answers 503 + `Retry-After`, not sold out. | Nobody is told "sold out" while holding a unit. *Tested: `TestDatabaseErrorIsNotReportedAsSoldOut`.* |
| **One Redis shard failing** | Its buckets error; the service skips them and allocates from the rest. | Sales continue from the other buckets. *Tested: `TestUnavailableBucketIsSkipped`.* |
| **Payment still unknown when the PSP's idempotency window is about to close** (reconciler down for most of a day, or the PSP answering 5xx for that long) | The reconciler stops replaying at 23 h: replaying a key the PSP has forgotten could create a second charge. The payment stays UNKNOWN and the unit stays held. It has been paging as stuck since 5 min. A person looks the charge up in the PSP by metadata (`reservation_id`, idempotency key) or in the settlement report, then completes the order, refunds, or marks it failed if nothing was charged (§4.5). | Never charged twice by a replay. *Tested: `TestNoReplayOutsidePSPIdempotencyWindow`.* |

### 3.8 Multi-AZ / multi-region, replication, RPO/RTO

**Inside the home region (3 AZs):**
- Postgres primary + **synchronous** standby in another AZ, so RPO = 0 for committed orders and payments.
- Redis Cluster primaries spread across AZs, with replicas in other AZs.
- Kafka with RF = 3 across AZs and `min.insync=2`.
- Stateless services in all three AZs at N+1.

**Across regions:**
- Each event has **one home region that is the single writer** for its inventory and orders. Different events live in different regions (active-active across events, active-passive per event).
- The edge is global: users anywhere hit the nearest PoP, and the gateway routes by event to the home region.
- Read paths (catalog, availability snapshots, order history) are served in every region.
- A DR region holds an **async** replica of the event's Postgres (RPO ≤ 5 s) and a cold standby stack.

**Why not multi-writer inventory?** Strong consistency across regions costs a cross-region round trip per reservation (100–250 ms), which blows the latency budget. Without it we risk oversell. For truly global drops, splitting the inventory between regions (e.g. 25K units each, rebalanced as each sells out) is a v2 option; see [ADR-0003](adr/0003-inventory-consistency.md).

**Fencing the old writer.** A region can look dead to the control plane while it is still running and reachable by some clients. Promoting the DR replica then would give the event two writers. So ownership is a lease plus an epoch, kept in a strongly consistent store outside both regions (e.g. etcd or a managed lock service):
- The home region holds a lease on the event (e.g. 10 s, renewed every 2 s). If it can't renew, it stops taking reservations and checkouts for that event before the lease runs out. It fences itself.
- Promotion waits for the old lease to expire, plus a safety margin, then takes the lease with epoch + 1 and points the routing directory at the new region. Where possible, the old primary is also cut off directly (credentials revoked, instance stopped).
- Writes carry the epoch. The database refuses a write whose epoch is older than the event's `owner_epoch` (one indexed row read inside each write transaction), so an old-region service that reaches the new primary is turned away. Outbox messages and PSP charge metadata carry the epoch too, so consumers and reconciliation can spot anything the old writer did.

The lease wait is part of the 15-minute RTO. The prototype is single-region, so this is designed, not built.

| Failure | Detection | Action | RPO | RTO |
|---|---|---|---|---|
| Pod / node | Readiness, liveness | LB removes; reschedule onto headroom | 0 | seconds |
| AZ | Health checks, error rate | Traffic stays on 2 AZs (sized for it); Postgres standby promoted; Redis replicas promoted (lost writes repaired by conservation) | 0 | < 2 min |
| Region | Synthetic probes, SLO burn | Waiting room shows "paused" (the edge is unaffected). Wait for the old region's lease to expire, then promote the DR replica with the next epoch; rebuild Redis pool from Postgres; reconcile PSP charges since the last replicated LSN (PSP lookup by metadata); resume admission | ≤ 5 s data, **0 money** (PSP ledger reconciles) | ≤ 15 min |
| PSP | Breaker, error rate | Extend holds by flag; checkouts 503 + `Retry-After`; optional secondary PSP | — | PSP's |
| Redis cluster | Errors, readiness | Pause sale; rebuild pool; resume | 0 (derived data) | < 2 min |

### 3.9 Sustaining 99.95%, including deployments and dependency outages

99.95% is 21.9 minutes a month. That's too little to spend on self-inflicted outages.

- **Deployments:**
  - No deploys from T-30 min to T+60 min of a drop, enforced by the pipeline using the drop calendar.
  - Otherwise progressive delivery (1% → 10% → 50% → 100%) with automated SLO analysis at each step and automatic rollback.
  - Graceful shutdown: readiness fails first, there's a 3 s drain so the LB stops routing, then in-flight requests finish (implemented in `serve`).
  - Database migrations are expand/contract only, never a lock-taking change on a hot table during business hours.
- **Dependencies:** every dependency has a degradation mode:
  - PSP: breaker + hold extension.
  - Redis: pause sale or fall back to the Postgres allocator.
  - Kafka: the outbox buffers in Postgres; emails and tickets are delayed, sales aren't.
  - Analytics: dropped.
- **Isolation:** drop cells keep a mega-drop from consuming normal checkout capacity, and normal-traffic incidents from hitting a drop.
- **Error-budget policy:** if the budget is burnt, feature work pauses for reliability work.
- **Game days monthly**, including the failures above (§4.1).

**Error budget (21.9 min/month), planned spend:**

| Source | Budget | How it's contained |
|---|---|---|
| Dependency brownouts (PSP, Redis) | 8 min | Breaker + fast "retry" answers count as errors, but holds are kept so users don't lose seats |
| AZ failovers (≈1/month at most) | 2–4 min | Synchronous standby, N+1 per AZ |
| Bad deploys | 2 min | Canary at 1% with automatic rollback limits the blast radius to a fraction of traffic |
| Unplanned / reserve | ~8 min | |

A region loss (RTO ≤ 15 min) would use most of a month's budget on its own. That's an accepted, roughly once-a-year risk: the alternative, multi-region writers, costs latency and correctness every day (ADR-0003). The error-budget policy applies after it as after any other incident.

---

## 4. Load testing & observability

### 4.1 Load and chaos testing plan

| Profile | Shape | Pass criteria |
|---|---|---|
| **Spike** | 2K → 500K req/s in 30 s at the edge; origin at 1.5× the expected admitted rate; hold 15 min; drop sharply | Reservation p99 < 500 ms; zero invariant violations; shed requests answered < 50 ms |
| **Soak** | 2× normal (4K req/s) for 24 h | No growth in memory, connections, goroutines, outbox lag or Redis memory; latency flat |
| **Stress / breakpoint** | Ramp until something breaks | We know the knee per component, and the failure mode is graceful (fast 503s, not timeouts) |
| **Thundering herd** | 1M clients released in the same second | No cold-cache collapse; CDN hit ratio > 99% |
| **Hold-expiry wave** | Mass abandonment, then expiry and resale | Units back on sale within ~2 s of expiry; no double sales |

- **Tooling:** k6 (distributed, via the k6 operator on K8s) for the HTTP spike from several regions, plus the CDN vendor's own load-test programme for the edge. Origin tests run with the waiting room both bypassed (to find the origin's real ceiling) and engaged.
- **Dependency failure injection:**
  - PSP: latency, timeouts *after* charging, 5xx before and after charging, 429s and full outages, via a PSP simulator like `cmd/mockpsp`.
  - Redis: primary kill mid-drop; simulated lost writes (`scripts/chaos-redis-lost-writes.sh`).
  - Postgres: failover.
  - AZ blackhole and Kafka broker loss.
  - Network partitions between services (Chaos Mesh, Toxiproxy).
  - Pod kills during checkout.
- **Every test ends with the invariant checker** (`flashsale check`): a test with a violation fails even if latency was perfect.
- **Game days:** monthly, before every major drop. A synthetic "shadow event" runs in production with a fake PSP account. The on-call team runs the runbook (§4.5) live, we rotate the incident commander, and findings become tickets with owners.

**What the prototype's tests showed.** The final run was on a MacBook Air (Apple silicon, 10 cores) with the real drivers: 150K buyers for 50K units, faults injected mid-sale. A 2-vCPU VM run shows behaviour past saturation. Full numbers are in [`load-test-results.md`](load-test-results.md).

| | Result |
|---|---|
| Units sold twice / customers charged twice / charges without order | **0 / 0 / 0**, checked against the PSP's own ledger |
| Redis "lost" 200 sold units | Conservation removed all 200 within ~1 s; no buyer was offered one |
| PSP outage (10 s) | Breaker opened in 0.14 s and closed 0.3 s after recovery; 4,820 checkouts stopped before any database write, holds kept |
| PSP charged-then-timed-out, 1% simulated crashes after charge | Reconciler confirmed 2,961 and declined 43; none left unresolved |
| 5% of consumer acks dropped | 2,596 redeliveries; exactly one ticket per order |
| Reservation latency | p99 **79 ms** in the spike with faults, **4.4 ms** in the baseline; 0 requests shed |
| Past saturation (2-vCPU VM) | Reserve p99 712 ms. The service shed 2,813 requests in microseconds instead of queueing them. Correctness unaffected. |
| **Not shown by these tests** | 500K req/s at the edge, 10M queued users, origin capacity at the admitted rate, multi-region failover. One laptop ran ~2,400 req/s ([what the tests do and don't show](load-test-results.md#what-these-tests-show-and-what-they-dont)). |
| **Bugs found** | <ul><li>The breaker opened 9.8 s into the outage on the fast machine (time window full of successes); it now judges the last 100 calls.</li><li>The first reconciler took up to 9 min to settle unknown payments; it now replays in parallel.</li><li>Locally refused PSP calls used up payment attempts.</li><li>A non-final PSP status could lead to a double charge.</li><li>Tests weren't isolated.</li></ul>All fixed, with tests. |
| **Changed after code review** | Database errors no longer read as sold out; units whose INSERT outcome is unknown stay off sale; reused keys refused; failing buckets skipped; pool reset guarded; one connection pool per workload. Re-tested ([details](load-test-results.md#changes-after-these-runs)). |

### 4.2 Signals that matter

| Area | Signal | Why |
|---|---|---|
| Edge | Queue length, arrival rate, admission rate, time in queue, bot-challenge pass rate, CDN hit ratio | Leading indicators; the knob we control |
| Reservation | Success / sold_out / unit_taken / error rates; p50/p99; **inventory divergence count**; shed count by class | Divergence > 0 means Redis is wrong; Postgres saved us, investigate |
| Holds | Active by state; **age of the oldest overdue HELD** (sweeper lag); PAYING older than the lease | Stuck inventory |
| Payments | PSP latency / error / timeout rate; breaker state; **UNKNOWN count and age**; reconciler throughput; refunds | Money in limbo |
| Pipeline | **Outbox lag (age)**, Kafka consumer lag (age), DLQ depth, duplicate deliveries | Late tickets and emails |
| Saturation | DB connections in use and pool wait time; Redis CPU/ops; pod in-flight vs bulkhead; PgBouncer queue | Capacity before latency moves |
| Budget | Error-budget burn rate per SLO | What pages |

Metric names (`flashsale_*`) are defined in one place: [`internal/metrics/metrics.go`](../internal/metrics/metrics.go).

- **Traces:** OpenTelemetry from edge to database, with the trace id in every log line. Tail-based sampling keeps 100% of errors and slow traces and 1% of the rest; 100% sampling at 500K req/s would cost more than it tells us.
- **Logs:** structured JSON with `reservation_id`, `payment_id`, `trace_id`. Successes are sampled during a drop; failures are always logged.

### 4.3 SLIs, SLOs and alerting

| SLI | SLO (30 days) |
|---|---|
| Reservation availability: good = 2xx or an *expected* 409 (`sold_out`, `unit_taken`); bad = 5xx, timeouts, shed 503s | 99.95% |
| Reservation latency: share of requests served < 500 ms at the gateway | 99% (i.e. p99 < 500 ms) |
| Checkout: share of paid checkouts confirmed within 30 s | 99.5% |
| Waiting room: share of users admitted within the ETA shown at T0 + 20% | 95% |
| Invariants: oversell, double charge, unresolved charge-without-order > 10 min | **0**: not an SLO; any occurrence pages |

**Alerting without alert fatigue during an intentional spike:**
- **Page on symptoms, not causes.** We alert on SLO burn and invariant violations. High CPU, RPS or queue length during a drop is *expected*: those go to dashboards, not pagers.
- **Multi-window, multi-burn-rate.** Page at 14.4× burn over 1 h *and* 5 min, and at 6× over 6 h *and* 30 min; open a ticket at 1× over 3 days.
- **Drop mode.** A 15-minute drop finishes before a 1-hour window notices anything, so during scheduled drops (driven by the calendar) we add a short window (10× over 2 min *and* 30 s) that pages the drop war room. Cause-based capacity alerts are inhibited for the drop window. Invariant alerts are never inhibited.
- **Dedupe and route:** one alert per symptom per service; grouping in Alertmanager; a single drop war-room channel.

### 4.4 Detecting oversell, duplicate charges and stuck reservations in real time

In production these run continuously as reconciliation jobs. In the prototype, the two marked below run live in the workers, and the rest are the queries in `flashsale check`, run after every load test:

| Check | How | Frequency | Automatic action |
|---|---|---|---|
| Oversell | Units with more than one live reservation or order; orders ≤ units; divergence counter | Streaming + every 10 s | Page; pause sale on violation |
| Inventory conservation *(runs live in the prototype)* | Redis free ∩ Postgres owned = ∅; all units free, owned or in flight | 5 s | Repair Redis; alert if repairs spike |
| Duplicate charge | PSP webhooks and settlement report grouped by `reservation_id` | Streaming + daily settlement | Refund the extra charge; page |
| Charge without order | Successful PSP charge with no CONFIRMED reservation after 10 min | 1 min | Replay finalize or refund; page if > 0 after 10 min |
| Order without money | Order whose charge isn't "succeeded" in the PSP ledger | 1 min | Page (would mean a bug) |
| Stuck holds | HELD past `expires_at` + 30 s | 10 s | Alert (sweeper lag) |
| Stuck payments *(runs live in the prototype)* | Count of PENDING/UNKNOWN older than 5 min | 30 s | Page (`flashsale_stuck_payments > 0`) |
| Missing tickets | Order without a ticket after 5 min | 1 min | Alert; replay from Kafka |

### 4.5 Runbook: live incident during a drop

**Roles:** incident commander (decides), ops lead (hands on keyboard), payments liaison (PSP contact), comms lead (status page and in-queue banner), scribe.

**Pre-drop checklist (T-60 min):**
- Cell pre-scaled.
- Flags at their defaults.
- Dashboards and invariant jobs green.
- PSP and CDN briefed.
- Deploy freeze active.
- War-room channel open.
- Previous game-day actions closed.

| Symptom | First action | Then |
|---|---|---|
| Reservation p99 > 500 ms or 5xx rising | **Lower the admission rate** (admission controller override) | Check saturation: DB pool wait, Redis CPU, bulkhead full. Scale the hot tier (`kubectl patch hpa … minReplicas`) |
| PSP errors / breaker flapping | **`extend_holds`** flag (+10 min for every PAYING/HELD), so nobody loses their seat to our dependency | Switch to the secondary PSP if contracted; banner: "Payments are slow — your seats are held" |
| Oversell alarm or divergence spike | **`sale_paused`** kill switch (stops new reservations; checkouts continue) | Run conservation / `rebuild-pool`, verify invariants, resume |
| Redis down | `sale_paused` | Restore cluster, `rebuild-pool` (online repair from Postgres), resume (or switch to the Postgres allocator at a lower admission rate) |
| Postgres failover | Let it complete (~30–60 s); admission auto-backs off on errors | Post-failover invariant check before raising admission again |
| Bot surge (bot score drift, one ASN dominating) | Tighten WAF rules; challenge everyone; raise account requirements | Void suspicious holds before they're paid |
| Home region down | Waiting room shows "paused" (the edge is unaffected) | Fence the old region (lease expiry, revoke access), promote DR with the next epoch (§3.8); reconcile PSP since the last replicated LSN; resume |
| Ticket or email delays | Nothing user-facing is broken; watch outbox and consumer lag | Scale consumers; replay from Kafka |
| Database connections exhausted (pool wait rising, 503s in one class) | Lower the admission rate | Check which pool is waiting (reservations, checkout, reads, workers). Checkout has its own pool, so a reservation flood shouldn't reach it. Add PgBouncer capacity only if Postgres CPU has room |
| Stuck payments page (UNKNOWN > 5 min) | Check the PSP's status and the breaker; the reconciler keeps replaying | Under 23 h, watch it drain. After 23 h replays stop: look each charge up in the PSP by `reservation_id` or idempotency key (or in the settlement report), then complete the order, refund, or mark it failed. The unit stays held until then |

**Stop new admissions** (`sale_paused`, waiting room holds everyone) when an oversell or double-charge check fails, Redis divergence repairs spike, Redis or the event's Postgres primary is down, the home region is lost, or reservation p99 stays above the SLO after the admission rate has been cut. Checkouts keep running in every case except losing Postgres or the region.

**Communication:** status page within 5 minutes of declaring an incident, updates every 15 minutes, in-queue banner text via the CDN JSON (no deploy needed), and support macros ready for "charged but no ticket" (answer: automatic refund or completion within 10 minutes).

**After:** a blameless postmortem within 5 days, and a finance-signed reconciliation report (orders vs PSP settlement) for the drop.

---

## 5. Trade-off analysis

Each item links to an ADR with the alternatives considered and when to revisit.

| Trade-off | Decision | Why |
|---|---|---|
| **Fairness vs throughput & simplicity** ([ADR-0002](adr/0002-waiting-room-fairness.md)) | Lottery for everyone present at T0, then FIFO by arrival; stateless signed tickets and a watermark | Strict global FIFO needs a central sequencer for 10M people and mostly rewards bots with the lowest latency. A lottery is fairer to humans and needs no per-user server state. |
| **Strong consistency of inventory vs availability/latency under partition** ([ADR-0003](adr/0003-inventory-consistency.md)) | CP for ownership (single home-region writer, unique index); AP for everything read-only | We'd rather refuse a sale for a few minutes than sell a seat twice. Reads (availability, queue, catalog) stay up everywhere with stale data. |
| **Synchronous confirmation vs async with eventual confirmation** ([ADR-0004](adr/0004-sync-hold-async-confirmation.md)) | Synchronous *hold* (instant answer, about 70 ms); synchronous *payment attempt* with a 3 s budget; *eventual* confirmation for unknown outcomes; tickets and email fully async | Users need to know immediately whether they got a seat. The PSP's latency isn't ours to promise, and an honest "processing" beats a fake "failed". |
| **Over-provisioning for peak vs autoscaling lag** ([ADR-0005](adr/0005-prewarm-plus-autoscale.md)) | Pre-warm to tested peak for scheduled drops; headroom nodes + leading-signal autoscaling + auto-engaging waiting room for unscheduled spikes | An hour of peak capacity costs little next to a failed drop. For surprises, the waiting room converts a capacity problem into a queue while scaling catches up. |
| **Build vs buy** ([ADR-0006](adr/0006-build-vs-buy.md)) | **Buy:** CDN, WAF, bot management, waiting room (v0/v1), managed Kafka/Postgres/Redis. **Build:** inventory allocation, reservation and payment state machines, reconciliation, admission controller | Buy the commodity edge, where vendors have scale and threat intelligence we don't. Build the core domain, where correctness is our business. Revisit an in-house waiting room in v2 on cost. |

The foundational decision behind all of these, Redis as allocator with Postgres as the source of truth, is [ADR-0001](adr/0001-redis-allocator-postgres-truth.md).

---

## 6. Execution plan

| Phase | Scope | Validation before the next big drop | Exit criteria |
|---|---|---|---|
| **v0: stop the bleeding** (2–3 weeks; must land before the next drop) | <ul><li>Managed waiting room in front of the *existing* system, at a conservative fixed release rate</li><li>Partial unique index on live holds/orders (find and fix existing duplicates first)</li><li>Idempotency keys client→API and API→PSP</li><li>PSP call moved out of the DB transaction</li><li>PSP timeout = UNKNOWN + reconciler; PAYING holds never expire</li><li>PgBouncer + bounded pools + timeouts everywhere</li><li>Client backoff with jitter</li><li>Kill switches `sale_paused`, `extend_holds`</li></ul> | <ul><li>Replay the last drop's traffic shape (from logs) in staging at 1× and 1.5×</li><li>Chaos: PSP timeouts after charge, Postgres failover</li><li>Invariant checker must be green</li><li>Shadow-read the new constraints in prod first (log would-be violations) before enforcing</li><li><b>Canary:</b> turn the new checkout path on per event, starting with a small drop</li></ul> | Next drop: 0 oversells, 0 unreconciled charges; p99 < 2 s |
| **v1: new reservation core** (6–8 weeks) | <ul><li>Redis allocator + Postgres ownership; sweeper; conservation</li><li>Outbox + Kafka; idempotent consumers</li><li>Per-class bulkheads, PSP breaker and token bucket</li><li>Autoscaling on leading signals with headroom nodes</li><li>Pre-warm automation from the drop calendar</li><li>SLO dashboards, burn-rate + drop-mode alerting, live reconciliation jobs</li><li>Admission controller (static targets first)</li></ul> | <ul><li>**Shadow traffic:** mirror production reserve requests to the new service against a *shadow copy* of inventory; compare decisions and latency with no user impact</li><li>**Canary by event:** per-event routing flag, 1% → 10% → 50% of small drops, automatic rollback on SLO burn</li><li>**Load test** at 1.5× expected peak with the chaos suite; **game day** before the first big drop on v1</li><li>Old path kept as fallback for one drop</li></ul> | <ul><li>Two big drops on v1 meeting SLOs</li><li>Reservation p99 < 500 ms</li><li>0 invariant violations</li></ul> |
| **v2: multi-region, cells and optimization** (next quarter) | <ul><li>Drop cells (dedicated per hot event)</li><li>DR region with async replica, lease-and-epoch fencing (§3.8) and an automated promotion runbook, rehearsed in a regional-failover game day</li><li>Adaptive (AIMD) admission</li><li>Seat-map optimizations (section buckets)</li><li>Bot ML signals</li><li>Per-account limits as a first-class rule engine</li><li>Optional regional inventory split for global drops</li><li>Evaluate an in-house waiting room against vendor cost</li></ul> | <ul><li>Move events into cells one at a time, small drops first (canary by event)</li><li>Region-evacuation game day</li><li>DR promotion drill with timed RTO</li><li>2× peak spike test</li><li>Cost review</li></ul> | <ul><li>RTO ≤ 15 min demonstrated</li><li>99.95% for two consecutive quarters</li></ul> |

**Risks and mitigations:**

| Risk | Mitigation |
|---|---|
| Existing data already violates the new unique constraints | Find and resolve duplicates first; create the index `CONCURRENTLY`; shadow-log before enforcing |
| Waiting-room vendor outage at T0 | Edge-worker fallback page with a static "try again at hh:mm" and server-side admission throttle; vendor SLA; rehearse |
| PSP quota lower than assumed | Negotiate burst quota before drops; token bucket at 80%; secondary PSP for v2 |
| Redis and Postgres diverge more than expected | Divergence and repair counters on the dashboard; alert on rate; `rebuild-pool` runbook |
| Team unfamiliar with new failure modes | Game days, runbooks, prototype tests as executable documentation |
| Cost of pre-warming every drop | Pre-warm to the *tested* peak per audience size; review after each drop |

---

## Appendix: how the prototype maps to this design

| Design element | Where in the code |
|---|---|
| Bucketed Redis allocator (Lua) | [`internal/inventory/pool.go`](../internal/inventory/pool.go) |
| Unique-per-unit ownership, payment state machine, outbox | [`migrations/001_init.sql`](../migrations/001_init.sql), [`internal/store/store.go`](../internal/store/store.go) |
| Reserve path, divergence handling, coalesced availability | [`internal/reservation/service.go`](../internal/reservation/service.go) |
| Checkout, UNKNOWN handling, replay | [`internal/payment/service.go`](../internal/payment/service.go) |
| PSP client outcome classification, breaker/bulkhead/token bucket | [`internal/psp/client.go`](../internal/psp/client.go), [`internal/resilience/`](../internal/resilience/) |
| Sweeper, reconciler, conservation, outbox relay, idempotent consumer | [`internal/worker/workers.go`](../internal/worker/workers.go) |
| Priority-class load shedding, deadlines, kill switch, graceful drain | [`internal/api/server.go`](../internal/api/server.go), [`cmd/flashsale/main.go`](../cmd/flashsale/main.go) |
| A connection pool per workload | `OpenPools` in [`internal/store/store.go`](../internal/store/store.go) |
| Invariant checker (reconciliation queries) | [`cmd/flashsale/check.go`](../cmd/flashsale/check.go) |
| PSP simulator with fault injection | [`cmd/mockpsp/main.go`](../cmd/mockpsp/main.go) |
| Spike load generator with jittered retries and waiting-room cap | [`cmd/loadgen/main.go`](../cmd/loadgen/main.go) |
| Chaos scripts and end-to-end test | [`scripts/`](../scripts/) |

**Deliberately out of scope for the prototype:**
- The waiting room itself (the load generator's admission cap stands in for it).
- Authentication (an `X-User-ID` header stands in for the admission token).
- Kafka (Redis Streams provides the same partitioned, at-least-once semantics locally).
- Multi-region, including fencing a stale home region (designed in §3.8); PSP webhooks (the reconciler's replay covers the same failure).
- Per-account limits and multi-unit orders.
