# ADR-0006: Buy the edge and the plumbing, build the core domain

**Status:** Accepted · **Date:** 2026-12

## Context

We need a CDN, WAF, bot protection, a waiting room, a log/queue, and data stores, plus the reservation, payment and reconciliation logic. The team's time is best spent where correctness is our business and nobody can sell it to us.

## Decision

| Component | Build or buy | Reasoning |
|---|---|---|
| CDN, WAF, DDoS | **Buy** | Global PoPs and capacity we can't match. |
| Bot management | **Buy** | Vendors see traffic across thousands of sites; their models and threat intel beat anything we'd train on our own traffic. We add account-level rules (limits, account age, phone verification) ourselves. |
| Virtual waiting room | **Buy for v0/v1** (vendor or CDN's waiting-room product) | Fastest way to stop the bleeding before the next drop. It must support signed tokens, lottery at open, and an API to set the release rate from our admission controller. **Re-evaluate building on edge workers in v2** if cost per drop is high, since the design (ADR-0002) is stateless and simple. |
| Admission controller | **Build** | Our signals (units left, origin health) and our policy. Small. |
| Event log | **Buy managed Kafka** | Replay, multiple consumers, per-key order; managed so we don't run brokers. SQS/SNS would work for fan-out but loses replay and ordering at our partition count. |
| Postgres, Redis | **Buy managed** (with a tested failover story) | Operations, backups and failover are commodity. Data model and constraints are ours. |
| Inventory allocation, holds, payment state machine, outbox, reconciliation | **Build** | This is the product's correctness. It needs to be understood line by line by the people on call. |
| PSP | **Buy** (primary + secondary for v2) | We own the idempotency and reconciliation around it. |
| Load testing | k6 (open source) + vendor's edge load testing | |

## Alternatives considered

- **Build the waiting room now:** it's on the critical path for the next drop and has bot-defence implications. Too risky to build in 3 weeks.
- **Buy a complete ticketing platform:** loses control of the checkout experience, fees, and data. It's a business decision beyond this proposal.

## Consequences

- Vendor dependencies at the edge need contractual SLAs, load-test permission and a rehearsed fallback (static "try again at hh:mm" page and origin throttle) if the vendor fails at T0.
- Costs scale with traffic; reviewed after each drop.
