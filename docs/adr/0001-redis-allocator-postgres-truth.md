# ADR-0001: Redis hands out units, Postgres owns them

**Status:** Accepted · **Date:** 2026-12 · **Deciders:** platform team

## Context

A single hot item has 50K units and may see 10–20K reservation attempts per second. The last drop serialized every attempt on one inventory row (`UPDATE … SET available = available - 1`), hit Postgres connection limits, and sold the same seat twice. We need:

- **Correctness:** a unit can never have two owners, even during failovers.
- **Throughput:** sold-out traffic (most of it once the drop is a minute old) must not touch the database.
- **Latency:** p99 < 500 ms on the reservation path.

## Decision

1. **Model inventory as unit ids, not a counter.** Seats and general-admission units are both rows-to-be, numbered 1..N. A hold owns one unit.
2. **Redis is the allocator.** Free ids live in 16 sets per event (`inv:{event:b}:free`, each bucket with its own hash tag, so they spread over cluster slots). A Lua script pops a free id and records an in-flight marker atomically. Sold-out requests end here.
3. **Postgres is the source of truth.** The hold `INSERT` is the moment of ownership. A partial unique index `(event_id, unit_id) WHERE status IN ('HELD','PAYING','CONFIRMED')` rejects a second owner, and `orders(event_id, unit_id)` is a second guard.
4. **Repair, don't trust.** A conservation job makes Redis agree with Postgres every few seconds. It removes free-but-owned units and returns units that are neither free nor owned once their in-flight marker expires.

## Alternatives considered

| Option | Why not |
|---|---|
| Postgres counter row with `available > 0` guard | The exact failure we had: one hot row, throughput ≈ 1 / lock-hold-time, connection pile-up. |
| Postgres counter split into N rows | Fixes the hot row but every sold-out attempt still costs a DB round trip and a connection; 500K req/s of "sold out" lands on Postgres. |
| Postgres `SELECT … FOR UPDATE SKIP LOCKED` over unit rows | Correct and simple, but scans and locks under contention degrade badly at 10K+/s. **Kept as the degraded mode** when Redis is unavailable, at a lower admission rate. |
| Redis only (counter or set) as the truth | Async replication: a failover can lose acknowledged writes and resell units. Not acceptable for a hard invariant. |
| Redis with `WAIT`/AOF `always` | Narrows the window, doesn't close it, and costs most of Redis's latency advantage. |
| Distributed consensus store (etcd, Spanner, CockroachDB, FoundationDB) for inventory | Viable at scale, but new operational surface for one table. Postgres already gives the guarantee we need inside one region. Revisit for v2 multi-region writes. |

## Consequences

**Positive**
- A double sale is impossible at the storage layer, whatever Redis does. In the load tests Redis was made to "lose" 200 sold units. On a saturated VM it offered already-owned units 215 times (lost writes plus ambiguous commits), and Postgres refused every one. On a MacBook Air, conservation removed all 200 within a second, before any buyer was offered one.
- Postgres writes scale with inventory (about one insert per unit sold, plus resales) and never contend on the same row.
- Redis can be rebuilt from Postgres without pausing sales: `flashsale rebuild-pool` runs a conservation pass. The wipe-and-reload variant is refused while the event has recent reservations.

**Negative**
- Two systems to keep in agreement, and a repair job to operate and monitor (`flashsale_inventory_divergence_total`, `flashsale_inventory_repairs_total`).
- A unit lost between Redis pop and Postgres insert (crash) is unsellable for up to 30 s, the in-flight marker TTL.
- "Specific seat" requests and "best available" need bucket design (by section/price tier) to stay fast.

## Revisit when

- The divergence rate is regularly non-zero outside failovers (that points to a bug or misconfiguration).
- We need multi-region writers for one event (see ADR-0003).
