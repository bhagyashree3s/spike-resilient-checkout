-- Schema for the reservation prototype.
--
-- Postgres is the system of record. Redis only *hands out* unit IDs quickly;
-- the constraints below are what make double-selling and double-charging
-- impossible, even if Redis loses writes during a failover.

CREATE TABLE IF NOT EXISTS events (
    id               TEXT PRIMARY KEY,
    name             TEXT        NOT NULL,
    total_units      INT         NOT NULL CHECK (total_units > 0),
    price_minor      BIGINT      NOT NULL CHECK (price_minor >= 0),
    currency         TEXT        NOT NULL DEFAULT 'INR',
    hold_ttl_seconds INT         NOT NULL DEFAULT 600,
    created_at       TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- Every sellable thing (a seat, or one general-admission unit) has a unit_id
-- in 1..total_units. A reservation is a hold on exactly one unit.
CREATE TABLE IF NOT EXISTS reservations (
    id          UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    event_id    TEXT        NOT NULL REFERENCES events (id),
    unit_id     INT         NOT NULL,
    user_id     TEXT        NOT NULL,
    request_key TEXT        NOT NULL,           -- client Idempotency-Key
    status      TEXT        NOT NULL CHECK (status IN ('HELD', 'PAYING', 'CONFIRMED', 'EXPIRED', 'RELEASED')),
    expires_at  TIMESTAMPTZ NOT NULL,           -- hold expiry; only enforced while HELD
    created_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- Guarantee 1: no double-sell. At most one live reservation per unit.
-- This is a partial index over *distinct* unit rows, so concurrent buyers of
-- different units never contend on the same row (no hot row).
CREATE UNIQUE INDEX IF NOT EXISTS reservations_one_active_per_unit
    ON reservations (event_id, unit_id)
    WHERE status IN ('HELD', 'PAYING', 'CONFIRMED');

-- A retried POST /reservations with the same Idempotency-Key returns the same hold.
CREATE UNIQUE INDEX IF NOT EXISTS reservations_request_idempotency
    ON reservations (event_id, user_id, request_key);

CREATE INDEX IF NOT EXISTS reservations_held_by_expiry
    ON reservations (expires_at) WHERE status = 'HELD';

CREATE INDEX IF NOT EXISTS reservations_active_by_event
    ON reservations (event_id) WHERE status IN ('HELD', 'PAYING', 'CONFIRMED');

CREATE TABLE IF NOT EXISTS payments (
    id              UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    reservation_id  UUID        NOT NULL REFERENCES reservations (id),
    attempt         INT         NOT NULL,
    idempotency_key TEXT        NOT NULL UNIQUE, -- sent to the PSP; derived from reservation + attempt
    amount_minor    BIGINT      NOT NULL,
    currency        TEXT        NOT NULL,
    -- PENDING: written before the PSP call. UNKNOWN: PSP call timed out / 5xx,
    -- outcome not known yet. Neither is ever treated as "failed".
    status          TEXT        NOT NULL CHECK (status IN ('PENDING', 'UNKNOWN', 'SUCCEEDED', 'FAILED', 'REFUND_PENDING', 'REFUNDED')),
    psp_charge_id   TEXT,
    last_error      TEXT,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (reservation_id, attempt)
);

-- Guarantee 2: no double-charge (our side). While one attempt is in flight or
-- has succeeded, no other attempt for the same reservation can start.
CREATE UNIQUE INDEX IF NOT EXISTS payments_one_live_per_reservation
    ON payments (reservation_id)
    WHERE status IN ('PENDING', 'UNKNOWN', 'SUCCEEDED');

CREATE INDEX IF NOT EXISTS payments_unresolved
    ON payments (updated_at) WHERE status IN ('PENDING', 'UNKNOWN', 'REFUND_PENDING');

CREATE TABLE IF NOT EXISTS orders (
    id             UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    reservation_id UUID        NOT NULL UNIQUE REFERENCES reservations (id),
    payment_id     UUID        NOT NULL UNIQUE REFERENCES payments (id),
    event_id       TEXT        NOT NULL,
    unit_id        INT         NOT NULL,
    user_id        TEXT        NOT NULL,
    amount_minor   BIGINT      NOT NULL,
    created_at     TIMESTAMPTZ NOT NULL DEFAULT now(),
    -- Last line of defence for "same seat sold twice". (A real system with
    -- cancellations would scope this to non-cancelled orders.)
    UNIQUE (event_id, unit_id)
);

-- Transactional outbox: written in the same transaction as the state change,
-- relayed to the log afterwards. No dual write.
CREATE TABLE IF NOT EXISTS outbox (
    id            BIGSERIAL PRIMARY KEY,
    message_id    UUID        NOT NULL UNIQUE DEFAULT gen_random_uuid(),
    topic         TEXT        NOT NULL,
    partition_key TEXT        NOT NULL,
    payload       JSONB       NOT NULL,
    created_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
    published_at  TIMESTAMPTZ
);

CREATE INDEX IF NOT EXISTS outbox_unpublished ON outbox (id) WHERE published_at IS NULL;

-- Consumer side: dedupe table + the side effect (ticket issuance).
-- At-least-once delivery + idempotent handler = exactly-once effect.
CREATE TABLE IF NOT EXISTS processed_messages (
    consumer     TEXT        NOT NULL,
    message_id   UUID        NOT NULL,
    processed_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (consumer, message_id)
);

CREATE TABLE IF NOT EXISTS tickets (
    id        UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    order_id  UUID        NOT NULL UNIQUE REFERENCES orders (id),
    code      TEXT        NOT NULL,
    issued_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
