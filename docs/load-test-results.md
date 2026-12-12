# Load and chaos test results (prototype)

All 14 correctness invariants held in every run: no unit sold twice, no customer charged twice, no charge without an order. That holds with injected PSP outages and timeouts, crashes after a charge, Redis losing writes, and dropped message acks. Every number below comes from a file in [`results/`](results/).

## Where the tests ran

| Environment | Hardware | Drivers | Used for |
|---|---|---|---|
| **MacBook Air** (main results) | Apple silicon, 10 cores, 16 GB, macOS 26.6; Postgres 16.16 and Redis via Homebrew | **Real** `pgx v5.7.2`, `go-redis v9.7.0` | Final spike + chaos run, baseline, unit and integration tests |
| **Cloud VM** (overload study) | 2 vCPUs, 8 GB; Postgres 16, Redis 7, service **and** load generator all sharing the 2 cores | Minimal stand-ins with the same API (the VM couldn't download Go modules) | Behaviour under saturation; the first bugs found |

On both machines the load generator ran on the same box as the service, so latency includes contention with the load generator itself.

## What these tests show, and what they don't

The final run pushed about 2,400 HTTP requests per second through one process on one laptop. The 150,000 "buyers" are simulated users arriving over about a minute and a half, at most 1,500 inside at once, not 150,000 open connections. That is enough contention to exercise every race and failure path below. It is far short of the brief's traffic.

| Claim | Status | Evidence |
|---|---|---|
| No double sale: concurrency, hot seats, Redis losing writes, unknown INSERT outcomes | Tested | Spike + chaos runs; integration tests (`TestNoOversellUnderConcurrency`, `TestHotSeatHasExactlyOneWinner`, `TestRedisLostWritesCannotOversell`, `TestUnknownInsertOutcomeKeepsUnitOffSale`) |
| Idempotent reservation and checkout: retries, duplicate clicks, reused keys | Tested | `TestReserveIsIdempotent`, `TestIdempotencyKeyStandsForOneRequest`, `TestConcurrentCheckoutClicksChargeOnce` |
| No double charge and no charge without an order, against the PSP's own ledger | Tested | The invariant check after every run; `TestCrashAfterChargeIsCompletedByReconciler`, `TestNoReplayOutsidePSPIdempotencyWindow` |
| Recovery from PSP outages and timeouts, crashes after a charge, consumer crashes, a failed Redis bucket, a lost Redis | Tested | Chaos in the spike runs; the tests listed in [proposal §3.7](proposal.md#37-handling-partial-failures) |
| Checkout keeps database connections when reservations saturate | Tested (integration) | `TestCheckoutKeepsItsConnectionsWhenReservationsSaturate` |
| Reservation latency under contention, one machine | Measured | p99 79 ms in the spike with faults, 4.4 ms in the baseline |
| Origin capacity at the design's admitted rate (~8K reservation attempts/s, 20K/s headroom, [§1.6](proposal.md#16-capacity-model-back-of-the-envelope)) | Not shown | Needs the distributed k6 runs in [proposal §4.1](proposal.md#41-load-and-chaos-testing-plan) |
| 500K req/s at the edge, 10M users in the waiting room | Not shown | The CDN and waiting room are bought ([ADR-0006](adr/0006-build-vs-buy.md)) and load-tested with the vendor's programme and the §4.1 spike profile |
| Multi-region failover and fencing of a stale home region | Design only | [Proposal §3.8](proposal.md#38-multi-az--multi-region-replication-rporto) |
| Production-like latency: separate load generators, network hops, a synchronous standby | Not shown | Every run shared one machine with its load generator |

## Scenario (`scripts/spike-test.sh`)

| | |
|---|---|
| Inventory | 50,000 units; hold TTL 20 s (short, so abandoned holds expire and resell during the test) |
| Wave 1 | 150,000 buyers; arrivals ramp 0 → 6,000/s over 10 s; 1,500 inside at once (stands in for the waiting room); 80% pay, 20% abandon; 10% all want the same 100 hot seats |
| Wave 2 | 30,000 buyers 25 s after wave 1, for units released by expired holds |
| Client behaviour | Idempotency-Key on every request and retry; up to 4 retries with exponential backoff and full jitter; honours `Retry-After`; polls `PROCESSING` payments with backoff for up to 60 s |
| PSP faults (whole run) | 50–250 ms latency; 5% declines; **2% charged then too slow to answer** (client times out); **1% charged then HTTP 500**; 1% hang without charging; 1% 500 before charging; 3,000/s rate limit |
| Service chaos | **1% of successful charges: the process "crashes"** before writing the order; **5% of consumer acks dropped** (messages redelivered) |
| Injected mid-wave | **PSP outage, 10 s** (every call 503) at +8 s; **Redis "loses" 200 sold units** at +14 s (owned units put back into the free sets) |
| Verification | `flashsale check` against Postgres, Redis **and the PSP's own ledger**, waiting up to 3 min for reconciliation to settle |

Service settings: `PSP_TIMEOUT=2s PAYMENT_UNKNOWN_AFTER=8s RECONCILE_INTERVAL=1s DB_MAX_CONNS=40 PSP_RATE_PER_SEC=2500 CHAOS_CRASH_AFTER_CHARGE=0.01 CHAOS_SKIP_ACK=0.05`.

## Final run: spike + chaos on the Mac ([`results/mac-final-spike-chaos/`](results/mac-final-spike-chaos/))

**Invariants: all 14 hold** ([check.txt](results/mac-final-spike-chaos/check.txt)). 49,784 units sold; 49,784 PSP charges kept; 2,502 declines; no refunds needed.

| Invariant | Result |
|---|---|
| No unit sold twice / no unit with two live holds | 0 / 0 |
| Each confirmed hold has exactly 1 order + 1 paid payment | 0 violations |
| No customer charged twice (PSP ledger) | 0 |
| No charge without an order (PSP ledger) | 0 |
| No order without a kept charge | 0 |
| Inventory conserved (Redis free vs Postgres owned) | 90 free + 49,910 owned = 50,000; 0 double-listed, 0 leaked |
| No overdue holds, no unresolved payments, no pending refunds | 0 / 0 / 0 |
| Exactly one ticket per order; outbox drained | 0 missing / 0 unpublished |

**What the faults did, and what absorbed them** (server log: [server-warnings.txt](results/mac-final-spike-chaos/server-warnings.txt)):

| Fault | Observed | Absorbed by |
|---|---|---|
| PSP outage, 10 s (12:46:00–12:46:10) | Breaker **opened 0.14 s into the outage**. A half-open probe failed at +5 s. It **closed 0.3 s after the PSP recovered** ([timeline](results/mac-final-spike-chaos/breaker-timeline.txt)) | **4,820** checkouts stopped at the open breaker *before any database write*. Over the whole run, 1,470 more were refused inside the PSP client before sending (bulkhead, rate limit or probe limit). All 6,290 got "PSP unavailable, retry" without a charge, holds kept and no payment attempts used up. |
| Redis "lost" 200 sold units | Conservation removed all 200 from Redis within about a second of the injection | No buyer was offered one of them (the divergence counter stayed at 0) |
| PSP timeouts / 5xx (charged or not) + 1% simulated crashes after a charge | 2,538 checkout calls ended UNKNOWN; 466 crashed after charging | The reconciler replayed the same idempotency keys: **2,961 confirmed**, 43 definitively declined. In wave 1, **2,723** buyers saw `CONFIRMED` while still polling. Nothing was left unresolved. |
| 5% of consumer acks dropped | **2,596** redeliveries | Dedupe table: 49,784 tickets for 49,784 orders |
| 14,790 buyers wanting one of 100 hot seats | Told `unit_taken` (409) | `SREM` on that seat's bucket; no contention elsewhere |
| Leftovers from an earlier aborted run: 1,000 units stranded (a test had expired their holds without releasing them) | Found at service start | Conservation returned all 1,000 to sale a few seconds after the service started. (The test was then fixed.) |

**Latency and load (wave 1):** 219,749 HTTP requests in 1 min 33 s (~2,360 req/s); 5,810 client retries.

| | count | p50 | p95 | p99 | max |
|---|---:|---:|---:|---:|---:|
| reserve (ms) | 150,000 | 7.1 | 54.0 | **79.1** | 386 |
| checkout (ms, includes PSP) | 54,349 | 141 | 246 | 2,001 | 2,146 |
| status poll (ms) | 15,400 | 0.2 | 0.6 | 18.6 | 39.2 |

The checkout p99 of 2.0 s is the PSP client's 2 s timeout on the faulted calls, so it shows the faults, not the service.

**Where requests failed:**
- **Reserve:** none. 0 × 503: no load shedding, no timeouts.
- **Checkout, 6,244 × 503 in wave 1:** the "PSP unavailable, retry" answers above, plus the simulated crashes after a charge (all completed later by the reconciler).
- **434 buyers gave up after their 4 retries**, unable to pay during the outage, and their holds expired (finding 2).

**Final checkout answers (wave 1):**

| Answer | Share |
|---|---:|
| 200 confirmed | 79.2% |
| 402 declined | 4.2% |
| 503 retry | 11.5% |
| 202 processing (all later settled) | 5.1% |

**Wave 2** (30,000 buyers): reserve p99 **3.2 ms**; 4,002 released units resold; the other 25,998 buyers were told sold out. 512 checkouts got a quick 503 (the PSP client's limits or a simulated crash) and were retried; no wave-2 buyer gave up.

## Baseline on the Mac, no faults ([`results/mac-final-baseline/`](results/mac-final-baseline/))

20,000 units; 40,000 buyers; 2,000 arrivals/s peak; 400 inside at once; mock PSP adds latency only.

| | count | p50 | p95 | p99 | max |
|---|---:|---:|---:|---:|---:|
| reserve (ms) | 40,000 | 0.6 | 2.2 | **4.4** | 99 |
| checkout (ms, includes 50–250 ms PSP) | 18,228 | 152 | 242 | **250** | 332 |

0 errors, 0 retries, all invariants hold.

## What the Mac runs found

The [build and tests](results/mac-final-build-and-tests.txt) compiled cleanly against the real drivers on the first try. All unit tests and the 17 integration tests pass, with and without the race detector. The first Mac run ([`results/mac-first-run/`](results/mac-first-run/)) held every invariant but found two real problems:

1. **The circuit breaker opened 9.8 s into a 10 s PSP outage** ([timeline](results/mac-first-run/breaker-timeline.txt)).
   - **Cause:** it counted outcomes in a 10-second window. On the fast Mac, the window held about 2,500 successful charges before the outage, so failures couldn't reach 50% until the window reset.
   - **Effect:** checkouts kept going to the dead PSP. 3,639 calls ended UNKNOWN, about 1,100 more than in the final run. The reconciler settled them all, but a breaker that gets slower as traffic grows fails exactly when it matters. The cloud VM probably didn't show it because its traffic was lower.
   - **Fix:** the breaker now judges the last 100 calls, so it opens within 50 failures at any traffic level (`TestBreakerTripsFastAfterManySuccesses`, which fails on the old breaker).
   - **Result:** in the final run it opened in 0.14 s, and only 2,538 calls ended UNKNOWN, about the background fault rate.
2. **Integration tests weren't isolated** ([integration-tests.txt](results/mac-first-run/integration-tests.txt)). A second test run failed, because tests resolved and expired *other* events' leftover payments and holds. One leftover payment was replayed against a different test's fake PSP and looked like a double charge. The product behaved correctly; the tests touched data that wasn't theirs. Tests now act only on their own event, and sweep the way the real sweeper does (expire *and* release). They pass repeatedly with 1,500 foreign overdue holds and an unresolved payment planted in the database.

## Overload study: 2-vCPU cloud VM with stand-in drivers ([`results/vm-saturated-spike-chaos/`](results/vm-saturated-spike-chaos/), [`results/vm-baseline/`](results/vm-baseline/))

This run used the code before the breaker and test fixes. The VM is CPU-starved, so it shows how the service behaves past saturation. Connection-level details (what a deadline does to a database connection) depend on the driver, so the error counts here are indicative only.

- **All 14 invariants held:** 49,911 sold, 0 double sales, 0 double charges, 0 charges without an order.
- **Reservation latency:** p99 712 ms at ~1,500 req/s.
- **Where reservations failed (5,050 × 503):**
  - 2,813 shed instantly by the reserve bulkhead;
  - 1,887 hit the 400 ms deadline;
  - 253 broken connections;
  - 97 Postgres connection timeouts.
  - [Causes](results/vm-saturated-spike-chaos/reserve-503-causes.txt).
- **Status polls:** 22% got 503s, because the read class shares the 40-connection pool with writes.
- **Ambiguous commits:** hold inserts committed after the service had given up on them.
  - 47 client retries got their original hold back.
  - Redis offered already-owned units 215 times (200 injected + ambiguous commits), and Postgres refused all of them.
  - Conservation returned 504 units that requests had popped without learning which unit they got.
- **Payment settle time:** p99 18.8 s, max 40.8 s ([settle-times.txt](results/vm-saturated-spike-chaos/settle-times.txt)).
- **Baseline on the VM:** reserve p99 183 ms, checkout p99 395 ms.

The VM's first runs ([`results/vm-first-version/`](results/vm-first-version/)) found the first bugs:

| Issue | Effect | Fix | Test |
|---|---|---|---|
| The reconciler resolved UNKNOWN payments one at a time | Payments settled after up to **9 minutes** (p99 332 s) after the PSP outage; 3,953 buyers gave up polling ([settle-times.txt](results/vm-first-version/settle-times.txt)) | Parallel replays (32, behind the PSP client's limits) | Load test: p99 18.8 s |
| The invariant checker read the PSP ledger before the orders table | A false "order without a kept charge" | Read orders → ledger → orders | Re-check passed ([check-rerun.txt](results/vm-first-version/check-rerun.txt)) |
| A locally refused PSP call (breaker open, rate limit) used up one of the hold's 5 attempts | 34 buyers hit "too many payment attempts" ([intermediate run](results/vm-intermediate-run/wave1.txt)) | Open breaker → no payment row; refused attempts don't count | `TestNotAttemptedChargesDoNotUseUpAttempts`, `TestOpenBreakerStartsNoAttempt` |
| A 2xx with a non-final PSP status (`pending`) was treated as declined | A retry with a new key could charge twice | Only `succeeded`/`declined` are final | `TestOutcomeClassification` |
| A connection error was treated as "not attempted" | `net/http` retries requests carrying `Idempotency-Key`, so the PSP may have seen one | Connection errors are UNKNOWN | `TestConnectionErrorIsUnknown` |
| A crashed consumer's un-acked messages stayed with its dead name | Orders without tickets after a pod reschedule | `XAUTOCLAIM` after 30 s idle | `TestCrashedConsumersMessagesAreReclaimed` |
| Smaller issues: a false "sold out" on a failed first availability refresh; readiness failing when Redis is down (holders couldn't pay); no deadline on writes after the PSP call | — | Fixed | — |

## Changes after these runs

A code review after the runs above led to these changes, each with a test:

- A database error while checking for a retried request was reported as `sold_out`. It is now a 503 with `Retry-After`.
- A hold INSERT whose outcome is unknown (the deadline hit after it was sent) no longer puts its unit straight back on sale. The unit stays off sale until conservation sees what Postgres decided. When nothing reached Postgres, the unit is still released at once.
- Reusing an `Idempotency-Key` for a different seat is refused (422), and malformed keys are rejected (400).
- A failing Redis bucket is skipped instead of failing the request.
- `rebuild-pool` repairs online by default. Wiping and reloading the pool is refused while the event has recent reservations.
- Each workload has its own database pool: 40 connections per process, split 16 / 12 / 4 / 8.

The Mac numbers above come from the code before these changes. Afterwards, the unit, integration (24 scenarios) and race-detector tests passed on the Mac with the real drivers ([output](results/mac-after-review-fixes-tests.txt)) and on the VM. A scaled-down spike with the same faults on the VM (4,000 units, 12,000 buyers) passed all 14 invariants ([output](results/vm-after-review-fixes/)).

## Findings to carry into the design

1. **Breakers must judge recent calls, not a time window.** A time window is slowest exactly when traffic is highest.
2. **A breaker that fails fast needs a hold policy to match.** In the final run, 434 buyers gave up during the 10 s outage. Their holds were safe, but nothing told them that, and the test client stopped retrying after ~10 s. Pair the breaker with the `extend_holds` kill switch and a client message ("payments are paused, your seats are held"), so failing fast costs nobody their seat.
3. **Reconciler throughput is a capacity item.** Size it for the rate UNKNOWNs appear during a PSP brownout, and page on payments unresolved past 5 minutes.
4. **Ambiguous commits are real under deadline pressure.** Without the unique index and idempotency keys they become double sales or duplicate holds. A unit whose INSERT outcome is unknown now stays off sale until conservation has seen the outcome; `TestUnknownInsertOutcomeKeepsUnitOffSale` reproduces an INSERT that commits after the client gave up.
5. **Self-healing is what makes "fail fast" safe.** Every leaked or double-listed unit in these runs was repaired automatically within seconds, including 1,000 stranded by an aborted earlier run.
6. **Each workload needs its own connections.** On the saturated VM, status polls shared the write pool and lost. The service now gives reservations, checkout, status reads and workers separate pools. In production they are separate services with their own PgBouncer pools, and reads go to a replica or cache.

## Reproduce

```bash
cp .env.example .env                 # set POSTGRES_PASSWORD
go mod download                      # fetch pgx + go-redis (pinned in go.sum)
make up                              # Postgres, Redis, mock PSP, service
./scripts/spike-test.sh              # the spike + chaos scenario
UNITS=20000 USERS=40000 PEAK=2000 ADMIT=400 ./scripts/spike-test.sh   # lighter (still injects faults)
```

For the run's service settings, put the values listed under the scenario table into `.env` before `make up`.
