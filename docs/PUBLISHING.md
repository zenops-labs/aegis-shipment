# Publishing: the outbox decision

**Status:** `Proposed`. Next action: review alongside the `AEGIS-052` report.

`DATA_AND_MESSAGING.md` §3 says the publisher must *either* write state and outbox in
one transaction and publish from the outbox, *or* document the dual-write gap and the
reconciliation job. It calls this "a decision, not an accident". This is the decision.

## Decision

**Transactional outbox.** The state change, its `shipment_event` row and its `outbox`
row are written in one transaction. A relay reads unpublished rows and publishes them.

This is already implemented, not proposed for later: `crates/store/src/shipment.rs`
writes all three, `crates/store/src/outbox.rs` reads and marks them, and
`crates/service/src/consumer.rs` runs the relay.

## Why not the alternative

The two alternatives both leave a window where the database and the broker disagree:

| Approach | The gap | The consequence |
| --- | --- | --- |
| Publish after commit | process dies between commit and publish | the shipment exists with no event; no consumer ever sees it, and nothing notices |
| Publish before commit | the transaction then rolls back | an event describes a shipment that does not exist; the consumer cannot insert it because the foreign key fails, and it retries until it dead-letters |

The outbox removes the gap rather than shrinking it: the event becomes a row in the
same transaction as the state it describes, so "the event exists" and "the state
changed" are one fact. The relay's remaining job — turn a row into a message — is
idempotent on both sides.

## What the outbox does not give you

**It is at-least-once, not exactly-once.** Exactly-once publication across a database
and a message broker is not achievable, and pretending otherwise is how the duplicate
path goes untested. Specifically:

1. The relay publishes, then marks the row published. Between those two statements the
   process can die, and the row is republished on the next poll.
2. Two relays may read the same row at once. `mark_published` is conditional on
   `published_at IS NULL`, so one wins and the other is a no-op, but both may already
   have published.

Both are handled rather than ignored: the message id is the event's **own idempotency
key** (not the outbox row id — using the row id was a real defect, see below), so a
second publish is dropped by the stream's duplicate window, and a second delivery is
refused by the unique constraint on `shipment_event.idempotency_key`.

**The relay does not publish rows with no key.** A row with a null
`idempotency_key` is left unpublished and logged, because publishing it under any other
identity recreates the defect below. Leaving it in the backlog keeps it visible.

## The defect this design had, recorded because it is instructive

An end-to-end test showed one logical event becoming two rows. The write transaction
stored it under the caller's `idempotency_key`; the relay published with the outbox
row's id; the consumer applied it under that second identity. Two keys, one event, and
the unique constraint could not see the duplicate because the values differed.

Migration 0004 adds `outbox.idempotency_key`, populated from the same value as the
event written in the same transaction. No amount of reading the consumer would have
found this, because the consumer was correct in isolation: it deduplicated on the key
it was given.

## Backlog

The relay is a poll loop: 200 ms interval, batches of 50. Polling is deliberate — a
trigger would need its own at-least-once delivery guarantee, and the row already *is*
the guarantee. The cost is latency of up to one poll interval, and a steady query load
against a partial index sized to the backlog rather than to history.

`outbox` rows are never deleted by this service. Retention is a separate concern and
is not implemented: a row accumulates roughly 200 bytes per event. Marking a
reconciliation job that trims published rows older than the stream's `max_age` is
the obvious next step and is not done.
