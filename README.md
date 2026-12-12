# Spike-resilient flash sale & ticketing platform

A redesign proposal, with a working Go prototype, for a checkout platform that goes from **2K to 500K+ req/s in 30 seconds** when a limited drop opens. The last drop had p99 latency go from 300 ms to 25 s, the database hit its connection limit, some users were charged without getting an order, and the same seat was sold twice.

The design keeps the spike at the edge, makes double-selling structurally impossible, never leaves money in an ambiguous state, sheds load in priority order, and checks its own invariants against the database and the PSP's ledger.

## Results at a glance

Tested with 150,000 simulated buyers for 50,000 units, with faults injected mid-sale: a 10-second PSP outage, PSP timeouts *after* the card was charged, simulated crashes right after a charge, and Redis losing 200 sold units.

| | |
|---|---|
| Units sold twice | **0** |
| Customers charged twice (checked against the PSP's own ledger) | **0** |
| Charges without an order | **0** |
| Redis "lost" 200 sold units | All removed by conservation within ~1 s; **no buyer was offered one** |
| PSP outage, 10 s | Breaker opened in **0.14 s**; 4,820 checkouts stopped before any database write, holds kept |
| Payments with unknown outcome, settled by the reconciler | 2,961 confirmed, 43 declined, **0 left unresolved** |
| Reservation p99 | **79 ms** in the spike with faults, **4.4 ms** in the baseline, 0 requests shed |

These numbers come from a MacBook Air (Apple silicon, 10 cores) running the real `pgx` and `go-redis` drivers against Postgres 16 and Redis. A run on a saturated 2-vCPU VM shows behaviour past saturation: reservation p99 712 ms, with load shed instead of queued. Details, including the bugs the tests found and how they were fixed: [`docs/load-test-results.md`](docs/load-test-results.md).

That run was about 2,400 req/s on one laptop. It tests correctness and recovery under contention, not 500K req/s or 10M queued users: see [what the tests show and what they don't](docs/load-test-results.md#what-these-tests-show-and-what-they-dont).

## Where to start reading

1. **[`docs/proposal.md`](docs/proposal.md)**: the strategy and architecture, following the brief's sections 1–6 (problem and goals, architecture, scalability and fault tolerance, load testing and observability, trade-offs, execution plan).
2. **[`docs/diagrams/hld.png`](docs/diagrams/hld.png)**: the high-level design (source: [`hld.dot`](docs/diagrams/hld.dot), with an SVG export). A walkthrough is in [proposal §2.1](docs/proposal.md#21-high-level-design).
3. **[`docs/adr/`](docs/adr/)**: one decision record per major trade-off.
4. **[`docs/load-test-results.md`](docs/load-test-results.md)**: what the prototype proved and what it found.

![High-level design](docs/diagrams/hld.png)

## Key decisions

| Decision | Record |
|---|---|
| Inventory is unit ids, not a counter. **Redis hands out free units** (16 sharded buckets, Lua); **Postgres owns them** via a unique index on `(event, unit)` while a hold is live. Redis can be wrong; Postgres can't be. | [ADR-0001](docs/adr/0001-redis-allocator-postgres-truth.md) |
| A **virtual waiting room** at the edge: a lottery for everyone present at open, FIFO after, stateless signed tickets. The release rate follows units left and origin health. | [ADR-0002](docs/adr/0002-waiting-room-fairness.md) |
| **CP for ownership** (single home-region writer per event), **AP for reads** (stale caches everywhere). Sales pause rather than risk a double sell. | [ADR-0003](docs/adr/0003-inventory-consistency.md) |
| **Synchronous hold, bounded synchronous payment, eventual confirmation.** A PSP timeout is *unknown*, never *failed*; the unit stays held and the reconciler replays the same idempotency key. | [ADR-0004](docs/adr/0004-sync-hold-async-confirmation.md) |
| **Pre-warm for scheduled drops**; headroom nodes + autoscaling on leading signals (not CPU) + an auto-engaging waiting room for surprises. | [ADR-0005](docs/adr/0005-prewarm-plus-autoscale.md) |
| **Buy** the edge (CDN, WAF, bots, waiting room) and managed data stores; **build** inventory, payments and reconciliation. | [ADR-0006](docs/adr/0006-build-vs-buy.md) |

Also in the proposal:
- Per-class bulkheads (checkout > reserve > reads) with a database pool per workload, deadlines on every hop, a PSP circuit breaker and token bucket, and retries at exactly one layer with full jitter.
- A transactional outbox → Kafka keyed by reservation id (one per order, not item id), with idempotent consumers.
- Live reconciliation jobs for oversell, double charges and stuck reservations.
- A drop-day runbook and a v0 → v1 → v2 rollout validated with shadow traffic, canaries and load tests.

## Assumptions

The brief's figures are used as given. The ones I added are listed in [proposal §1.5](docs/proposal.md#15-assumptions). The main ones:
- Hold TTL is 10 minutes.
- The PSP supports idempotency keys and has a ~1,000 TPS quota.
- Users must be signed in to queue for a hot drop.
- Each event has one home region.
- The brief's 500K req/s is mostly queue polling and page loads, which the CDN serves.

## What's in the repo

```
cmd/
  flashsale/        the service: migrate | seed | serve | rebuild-pool | check (invariant checker)
  mockpsp/          PSP simulator: idempotent charges, rate limit, fault injection, ledger
  loadgen/          spike load generator: ramped arrivals, waiting-room cap, jittered retries
internal/
  inventory/        Redis allocator (bucketed sets, Lua, in-flight markers)
  store/            Postgres: holds, payment state machine, outbox, consumer dedupe
  reservation/      reserve path, Redis/Postgres divergence handling, coalesced availability
  payment/          checkout, UNKNOWN handling, idempotent replay, refunds
  psp/              PSP client: outcome classification, breaker, bulkhead, token bucket
  resilience/       circuit breaker, bulkhead, token bucket, full-jitter backoff, retry budget
  worker/           sweeper, reconciler, inventory conservation, outbox relay, ticket consumer
  api/              HTTP API, priority-class load shedding, deadlines, kill switch
  metrics/          Prometheus-format metrics (flashsale_*)
  integration/      integration tests against real Postgres + Redis (24 scenarios)
migrations/         schema: the constraints are the correctness guarantees
scripts/            end-to-end spike test, chaos scripts (PSP outage, Redis lost writes)
loadtest/           k6 spike script (for distributed runs)
docs/               proposal, ADRs, diagrams, load-test results and raw outputs
```

## How to run it

**Prerequisites:** Go 1.24+, Docker with Compose, `make`. The scripts are bash and use `curl`; on Windows run them in WSL2. `psql` and `redis-cli` are optional, since the chaos script falls back to `docker compose exec`. Graphviz (`dot`) is only needed to re-render the diagram (`make diagram`).

```bash
go mod download             # fetches pgx and go-redis (versions pinned in go.sum)
cp .env.example .env        # then set POSTGRES_PASSWORD
make test                   # unit tests (make test-race for the race detector)

make up                     # Postgres, Redis, mock PSP, migrations, service on :8080
./scripts/spike-test.sh     # 50K units, 150K buyers, PSP faults + chaos, then the invariant check
```

Integration tests (concurrency, hot seat, Redis lost writes, an INSERT that commits after a timeout, database errors, exhausted pools, crash after charge, PSP timeout, duplicate clicks, redelivered messages) need Postgres and Redis:

```bash
make up
set -a; source .env; set +a
go test ./internal/integration/ -v
```

**Without Docker,** with Postgres and Redis running locally and the variables from `.env.example` exported:

```bash
go build -o bin/ ./cmd/...
bin/mockpsp &                                  # :8090
bin/flashsale migrate
bin/flashsale serve &                          # :8080, API + workers
./scripts/spike-test.sh
```

**Try it by hand:**

```bash
bin/flashsale seed -event demo -units 100 -hold-ttl 2m
curl -s -X POST localhost:8080/v1/events/demo/reservations -H 'X-User-ID: alice' -H 'Idempotency-Key: k1'
curl -s -X POST localhost:8080/v1/reservations/<id>/checkout -H 'X-User-ID: alice'
curl -s localhost:8080/v1/events/demo/availability
bin/flashsale check -event demo
```

| Endpoint | Purpose | Responses |
|---|---|---|
| `POST /v1/events/{event}/reservations` | Hold one unit (body `{"unit_id": n}` for a specific seat) | 201 held · 200 replay · 400 bad `Idempotency-Key` (1–128 visible ASCII) · 409 `sold_out` / `unit_taken` · 422 key already used for another seat · 503 + `Retry-After` |
| `POST /v1/reservations/{id}/checkout` | Pay for a hold | 200 `CONFIRMED` · 202 `PROCESSING` · 402 declined · 409 `too_many_payment_attempts` · 410 expired · 503 PSP unavailable |
| `GET /v1/reservations/{id}` | Status (poll while `PROCESSING`) | 200 · 404 |
| `GET /v1/events/{event}/availability` | Cached count (`Cache-Control: max-age=1`) | 200 |
| `GET /metrics`, `/healthz`, `/readyz` | Prometheus metrics, liveness, readiness | |
| `GET/PUT /admin/flags` | Kill switch `sale_paused` (needs `ADMIN_TOKEN`) | |

All configuration comes from environment variables, documented in [`.env.example`](.env.example). The repo contains **no secrets**: `.env` is git-ignored, and only placeholders are committed.

## Prototype scope

Built to prove the parts where correctness lives. The following are deliberately simplified, and the proposal describes the production versions:

- **Waiting room:** the load generator's admission cap stands in for it.
- **Authentication:** an `X-User-ID` header stands in for the admission token.
- **Kafka:** Redis Streams with 8 partitions, giving similar at-least-once, per-partition-ordered, consumer-group semantics.
- **Regions:** single region. Fencing a stale home region is designed ([proposal §3.8](docs/proposal.md#38-multi-az--multi-region-replication-rporto)), not built.
- **PSP webhooks:** not implemented; the reconciler's replay covers the same failure.
- **Orders:** one unit per reservation; per-account limits aren't implemented.
