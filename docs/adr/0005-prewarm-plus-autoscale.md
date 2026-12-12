# ADR-0005: Pre-warm for scheduled drops; headroom + leading-signal autoscaling for the rest

**Status:** Accepted · **Date:** 2026-12

## Context

Traffic goes from 2K to 500K+ req/s within 30 s. CPU-based autoscaling reacts in 1–3 minutes and new nodes take 2–5 more, so capacity arrives after the spike has peaked. Some spikes are scheduled (drops on a calendar); others are viral or bot-driven.

## Decision

- **Scheduled drops:** pre-scale the drop cell to the *load-tested* peak at T-60 min. That covers service replicas, node headroom, Redis/Postgres sizing (done days ahead), warm pools and caches, and the CDN. Deploy freeze T-30 to T+60. Scale down slowly after.
- **Unscheduled spikes:**
  1. The waiting room is always deployed in pass-through mode and engages automatically on arrival-rate or p99 thresholds. That turns the spike into a queue.
  2. Autoscale on **leading signals**: request rate, in-flight concurrency vs bulkhead capacity, waiting-room arrival rate, queue age. Scale up aggressively, scale down slowly.
  3. Keep **headroom nodes** (low-priority placeholder pods) so new pods schedule in seconds, not minutes. Target: +10× pods in < 60 s.
- **Baseline:** each AZ is sized at 50% of normal peak, so losing one AZ leaves 100%.

## Alternatives considered

| Option | Why not |
|---|---|
| **Permanent over-provisioning for 500K req/s** | Paying for drop-scale capacity 24/7 for an event that happens a few times a week. The edge and waiting room absorb most of the spike anyway. |
| **Autoscaling only (CPU)** | Too slow (see Context) and the wrong signal: I/O-bound services saturate on connections and dependencies before CPU. |
| **Serverless for the hot path** | Cold starts and concurrency limits at exactly the wrong moment, and connection storms against Postgres. |

## Cost vs risk

An hour of a pre-warmed drop cell at peak size costs on the order of a few hundred dollars for compute. A failed drop costs that drop's revenue, refunds, support load and reputation. For unscheduled spikes we accept running with ~30% headroom plus placeholder nodes, which is cheap insurance, and we rely on the waiting room for anything bigger.

## Consequences

- We need a drop calendar integrated with CI (freeze), alerting (drop mode) and capacity automation.
- Peak numbers must come from load tests, not guesses. Each drop's actuals feed the next drop's sizing.
- Unscheduled spikes larger than headroom still queue users for a minute or two. That's acceptable; it beats an outage.
