# ADR-0003: Inventory ownership is CP; everything read-only is AP

**Status:** Accepted · **Date:** 2026-12

## Context

Users are global, and the target is 99.95% availability. Under a network partition (between AZs, between regions, or between our service and its database) we can't have both strongly consistent ownership of a unit *and* keep accepting reservations on both sides.

## Decision

- **Ownership (holds, payments, orders) is strongly consistent (CP).**
  - Each event has one **home region** that is the single writer.
  - Inside it, Postgres commits synchronously to a standby in another AZ.
  - If a component can't reach the authority for an event, it **refuses to sell** (503 + `Retry-After`; waiting room pauses). It never guesses.
- **Everything read-only is available (AP):** catalog, availability counts, queue position, order history. These are served from caches and replicas everywhere, possibly stale.
- **Payments in flight are never released on uncertainty.** A PAYING hold keeps its unit until the PSP gives a definite answer.

## Alternatives considered

| Option | Why not |
|---|---|
| **Multi-region active-active writes with eventual consistency** (CRDT counters, async replication) | Two regions can sell the same unit during a partition. Any reconciliation afterwards means telling someone their paid ticket doesn't exist. |
| **Multi-region strongly consistent store** (Spanner / CockroachDB, consensus across regions) | Correct, but every reservation pays a cross-region round trip (100–250 ms) and depends on a quorum of regions. It also adds a new database to operate. Worth evaluating for v2 if global single-event drops become common. |
| **Static split of inventory between regions** (e.g. 25K units each, rebalanced as one sells out) | Keeps each region CP and fast for its users. The costs: rebalancing logic, and one region selling out while another still has stock looks unfair. **Planned as a v2 option** for truly global drops. |

## Consequences

**Positive**
- The strict guarantees (no double sell, no double charge) hold under every failure we can name. The failure mode is "sales paused for minutes", never "sold twice".
- Read paths stay up during partitions and region loss.

**Negative**
- Users far from the home region pay extra RTT on the reservation path. We stay within p99 < 500 ms by terminating TLS at the edge and keeping server time around 70 ms.
- A home-region outage pauses that event's sale until DR promotion (RTO ≤ 15 min). Promotion is fenced: the old region's lease must expire first, and writes carry an ownership epoch, so the old region can't keep selling ([proposal §3.8](../proposal.md#38-multi-az--multi-region-replication-rporto)). The waiting room holds users at the edge meanwhile.

## Revisit when

- Global single-event drops are common enough that home-region latency or RTO hurts conversion.
