-- 0001 — shipment, shipment_event, outbox
--
-- Rollback position: every image from 0.1.0 on can run against this migration.
-- It is the first migration, so there is nothing to roll back to but an empty
-- database. A revert to an image that predates it needs the schema dropped by an
-- operator, which is a deliberate act, not part of a deploy.
--
-- Additive only: created with IF NOT EXISTS so re-running against a database that
-- already has it is a no-op rather than an error. Nothing here drops or alters
-- an existing object.
--
-- Gen_random_uuid() is in core from PostgreSQL 13; no pgcrypto extension is
-- needed, which matters because CREATE EXTENSION needs superuser-like rights the
-- migration role deliberately does not hold on RDS.

CREATE TABLE IF NOT EXISTS shipment (
    id           uuid        PRIMARY KEY DEFAULT gen_random_uuid(),
    reference    text        NOT NULL UNIQUE,
    origin       text        NOT NULL,
    destination  text        NOT NULL,
    status       text        NOT NULL,
    created_at   timestamptz NOT NULL DEFAULT now(),
    updated_at   timestamptz NOT NULL DEFAULT now(),

    -- The enum lives in the database too. The Rust Status type and this constraint
    -- both have to change together, which is the point: adding a status is a
    -- migration, not an enum edit that silently writes an unreadable value.
    CONSTRAINT shipment_status_known
        CHECK (status IN ('created', 'in_transit', 'delivered', 'cancelled')),

    -- Coarse synthetic site codes only; DATA_AND_MESSAGING.md section 1 rules out
    -- addresses. Length bounds stop a caller storing free text here.
    CONSTRAINT shipment_origin_shape
        CHECK (origin ~ '^[A-Z0-9]{1,8}$'),
    CONSTRAINT shipment_destination_shape
        CHECK (destination ~ '^[A-Z0-9]{1,8}$'),
    CONSTRAINT shipment_reference_shape
        CHECK (reference ~ '^[A-Za-z0-9-]{4,64}$')
);

CREATE INDEX IF NOT EXISTS shipment_status_idx ON shipment (status);

-- Append-only tracking timeline. DATA_AND_MESSAGING.md section 3 requires
-- consumers to be idempotent on idempotency_key, and this UNIQUE constraint is
-- what enforces it. Application logic alone would lose that guarantee the first
-- time two consumers raced.
CREATE TABLE IF NOT EXISTS shipment_event (
    id               uuid        PRIMARY KEY DEFAULT gen_random_uuid(),
    shipment_id      uuid        NOT NULL REFERENCES shipment (id) ON DELETE CASCADE,
    type             text        NOT NULL,
    payload          jsonb       NOT NULL,
    occurred_at      timestamptz NOT NULL,
    recorded_at      timestamptz NOT NULL DEFAULT now(),
    idempotency_key  text        NOT NULL,

    CONSTRAINT shipment_event_type_known
        CHECK (type IN ('created', 'status_changed')),
    CONSTRAINT shipment_event_idempotency_key_unique
        UNIQUE (idempotency_key),
    CONSTRAINT shipment_event_idempotency_key_not_empty
        CHECK (length(idempotency_key) BETWEEN 1 AND 200)
);

-- The tracking timeline is read newest-first, per shipment, paginated.
CREATE INDEX IF NOT EXISTS shipment_event_shipment_recorded_idx
    ON shipment_event (shipment_id, recorded_at DESC, id DESC);

-- Transactional outbox. The publisher writes state and outbox in one transaction
-- and publishes from here, so a crash between commit and publish cannot lose the
-- event. DATA_AND_MESSAGING.md section 3 asks for a decision and the reason;
-- docs/PUBLISHING.md states both.
CREATE TABLE IF NOT EXISTS outbox (
    id            uuid        PRIMARY KEY DEFAULT gen_random_uuid(),
    aggregate_id  uuid        NOT NULL,
    type          text        NOT NULL,
    subject       text        NOT NULL,
    payload       jsonb       NOT NULL,
    headers       jsonb       NOT NULL DEFAULT '{}'::jsonb,
    created_at    timestamptz NOT NULL DEFAULT now(),
    published_at  timestamptz
);

-- The relay only ever asks for unpublished rows in age order. A partial index
-- keeps that scan proportional to the backlog, not to total history.
CREATE INDEX IF NOT EXISTS outbox_unpublished_idx
    ON outbox (created_at, id)
    WHERE published_at IS NULL;
