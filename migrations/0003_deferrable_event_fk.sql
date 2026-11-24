-- 0003 — make the shipment_event foreign key deferrable
--
-- Rollback position: every image from 0.1.0 on can run against this migration.
-- It replaces one constraint with an equivalent, deferrable one; the table shape,
-- the columns and the data are unchanged.
--
-- Why this exists, stated as the defect it fixes.
--
-- `create` must make the idempotency claim before it writes anything else, because
-- the claim is what decides replay versus new. With a non-deferrable foreign key
-- to `shipment`, the event row could not be inserted until the shipment existed,
-- so the shipment went in first. A replayed create then hit the unique
-- `shipment.reference` constraint before it ever reached the idempotency
-- constraint, and a legitimate replay returned `duplicate reference` instead of
-- the original shipment. Real integration tests found it; reasoning had missed it.
--
-- A deferrable constraint moves the foreign key check to COMMIT, which lets the
-- claim be the first insert again while the database still guarantees the
-- shipment exists by the time the transaction is durable. The integrity guarantee
-- is unchanged; only the moment of checking moves.
--
-- INITIALLY IMMEDIATE, not DEFERRED: the transaction that needs the deferral says
-- so explicitly with SET CONSTRAINTS. Making every transaction defer the check by
-- default would hide an ordering mistake from the code that does not need one.

ALTER TABLE shipment_event
    DROP CONSTRAINT IF EXISTS shipment_event_shipment_id_fkey;

ALTER TABLE shipment_event
    ADD CONSTRAINT shipment_event_shipment_id_fkey
    FOREIGN KEY (shipment_id) REFERENCES shipment (id) ON DELETE CASCADE
    DEFERRABLE INITIALLY IMMEDIATE;
