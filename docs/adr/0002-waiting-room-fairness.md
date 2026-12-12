# ADR-0002: Waiting room: lottery at open, FIFO after, stateless tickets

**Status:** Accepted · **Date:** 2026-12

## Context

Up to 10M users wait for 50K units. Users expect fairness; bots are optimized to win races. Holding per-user queue state for 10M people at 333K joins/s (10M in 30 s) is itself a hot-key and scaling problem. The waiting room must also keep working if the home region is down.

## Decision

- **Before T0:** everyone in the room gets a signed ticket with a **random rank** (a lottery). After T0, rank = arrival time (FIFO).
- **Tickets are signed** (Ed25519) and carry `{account, event, rank, issued_at, exp}`. No server state is needed to verify them.
- **Admission is a watermark.** All ranks below it may enter. The watermark is a cached JSON at the CDN, polled at server-directed, jittered intervals.
- **Entering** swaps the ticket for a short-lived admission token (10 min, bound to account and device). One active admission per account.
- **Release rate** comes from the admission controller (units not yet held, origin p99, error rate). See the proposal §2.3.

## Alternatives considered

| Option | Why not |
|---|---|
| **Strict global FIFO** | Needs a central sequencer for 10M arrivals, which is itself a hot key. At T0, "first" is decided by milliseconds of network latency, so the people who win are bots and those closest to our edge. FIFO looks fair but isn't. |
| **No waiting room; rate-limit at the origin** | Users get 429s and retry, so you have a retry storm with extra steps. There's no ordering, and bots win on retry speed. |
| **Server-side queue (sorted set per event)** | Works, but 10M members and hundreds of thousands of writes/s on one key need their own sharding and failover, and it doesn't survive a region loss. |
| **Pure lottery for the whole sale** | Fine for scheduled drops, but people arriving 10 minutes late would be placed ahead of people who came on time. Lottery at T0 then FIFO matches user intuition. |

## Consequences

**Positive**
- Fairer to humans; bot advantage at T0 disappears (bots still face challenges and per-account limits).
- No per-user state, so it scales with the CDN and survives a region loss (users just see "paused").
- Ordering is something we're allowed to degrade (proposal §1.4): if the watermark moves in jumps, nobody is harmed.
- **Throughput:** admission is a number broadcast through the CDN, not a dequeue operation, so we can let in thousands of users per second without a central queue becoming the bottleneck. Strict FIFO would cap admission at the sequencer's write rate.

**Negative**
- Users can't see an exact position, only an estimate. ETAs need communicating carefully.
- Release happens in watermark steps (every second), so for a moment after units free up, capacity can sit idle. It costs a little throughput for simplicity; the admission controller's step size bounds it.
- Signed tickets can be shared or resold. This is mitigated by binding to account and device and one admission per account, but not eliminated.
- Depends on a vendor (or edge workers) for the room itself (ADR-0006).

## Revisit when

- Bot share of admissions exceeds an agreed threshold even after challenges.
- Product wants explicit priority tiers (presale, members). These fit as rank bands: lottery within a band.
