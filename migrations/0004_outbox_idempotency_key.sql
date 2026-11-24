-- 0004 — the outbox carries the idempotency key it was written under
--
-- Rollback position: every image from 0.1.0 on can run against this migration.
-- It adds one nullable column and backfills it; no image reads it as required and
-- nothing is dropped.
--
-- Why this exists, stated as the defect it fixes.
--
-- A message's `Nats-Msg-Id` was the outbox row's own id. The row's id is unique per
-- publish attempt, so the consumer could not recognise that a message was the same
-- event it had already applied in the write transaction: the producer stored
-- `shipment_event` under the caller's `idempotency_key`, and the consumer stored the
-- same logical event under a different key. The unique constraint could not see the
-- duplicate, so one event became two rows. Found by an end-to-end test; no amount of
-- reading the consumer alone would have shown it.
--
-- The fix is that the key travels with the event. `idempotency_key` here is the same
-- value as the `shipment_event` row written in the same transaction, so the consumer
-- asserting on it collides with that row and the duplicate is recognised.

ALTER TABLE outbox
    ADD COLUMN IF NOT EXISTS idempotency_key text;

-- The backfill is omitted deliberately. There is no deployed data: this schema has
-- never run outside the local development database, and a best-effort join on
-- aggregate and JSON timestamps would be a guess written to look careful. If a row
-- exists without a key, the relay publishes it and the consumer dead-letters it with
-- a reason, which is visible; a wrong backfill would be silent.

CREATE INDEX IF NOT EXISTS outbox_idempotency_key_idx ON outbox (idempotency_key);
