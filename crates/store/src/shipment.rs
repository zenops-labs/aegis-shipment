//! Shipment reads and writes, including the idempotency path.
//!
//! # How idempotency works here
//!
//! The unique constraint is the guard. The application does not ask "does a row
//! exist for this key?" and then insert, because that is a race that loses under
//! concurrency. Instead:
//!
//! 1. Insert the event row. If the constraint rejects it, the key was already
//!    used, and the existing row is returned.
//! 2. Only when the insert succeeded does the state change get written, in the
//!    same transaction as the outbox row.
//!
//! Step 1 is the decision point, and the database makes it atomically.
//!
//! `ON CONFLICT DO NOTHING` is deliberately **not** used: it would turn a
//! constraint violation into a silent no-op, and then this code could not tell
//! "this is a replay" from "this insert was skipped". Catching the violation
//! keeps the distinction explicit and testable.

use chrono::{DateTime, Utc};
use serde_json::Value;
use sqlx::{PgPool, Row};
use uuid::Uuid;

use crate::StoreError;
use shipment_domain::{EventType, NewShipment, Shipment, ShipmentEvent, Status};

/// The constraint name that means "this idempotency key was already used".
/// Named once so a rename in a migration breaks one constant, not three call
/// sites that each match on a string.
pub const IDEMPOTENCY_CONSTRAINT: &str = "shipment_event_idempotency_key_unique";

/// What a successful write produced.
#[derive(Debug, Clone)]
pub struct WriteOutcome {
    pub shipment: Shipment,
    /// True when the idempotency key was already used and nothing was written.
    pub replayed: bool,
}

pub fn map_shipment_row(row: &sqlx::postgres::PgRow) -> Result<Shipment, StoreError> {
    let status_text: String = row.try_get("status").map_err(StoreError::from_sqlx)?;
    let status = Status::from_db_str(&status_text).ok_or_else(|| {
        StoreError::Integrity(format!(
            "shipment.status holds unknown value {status_text:?}"
        ))
    })?;
    Ok(Shipment {
        id: row.try_get("id").map_err(StoreError::from_sqlx)?,
        reference: row.try_get("reference").map_err(StoreError::from_sqlx)?,
        origin: row.try_get("origin").map_err(StoreError::from_sqlx)?,
        destination: row.try_get("destination").map_err(StoreError::from_sqlx)?,
        status,
        created_at: row.try_get("created_at").map_err(StoreError::from_sqlx)?,
        updated_at: row.try_get("updated_at").map_err(StoreError::from_sqlx)?,
    })
}

pub fn map_event_row(row: &sqlx::postgres::PgRow) -> Result<ShipmentEvent, StoreError> {
    let type_text: String = row.try_get("type").map_err(StoreError::from_sqlx)?;
    let event_type = EventType::from_db_str(&type_text).ok_or_else(|| {
        StoreError::Integrity(format!(
            "shipment_event.type holds unknown value {type_text:?}"
        ))
    })?;
    Ok(ShipmentEvent {
        id: row.try_get("id").map_err(StoreError::from_sqlx)?,
        shipment_id: row.try_get("shipment_id").map_err(StoreError::from_sqlx)?,
        event_type,
        payload: row.try_get("payload").map_err(StoreError::from_sqlx)?,
        occurred_at: row.try_get("occurred_at").map_err(StoreError::from_sqlx)?,
        recorded_at: row.try_get("recorded_at").map_err(StoreError::from_sqlx)?,
        idempotency_key: row
            .try_get("idempotency_key")
            .map_err(StoreError::from_sqlx)?,
    })
}

/// An outbox row to write in the same transaction as the state change.
pub struct OutboxWrite<'a> {
    pub aggregate_id: Uuid,
    pub event_type: EventType,
    pub subject: &'a str,
    pub payload: &'a Value,
    /// The same idempotency key as the `shipment_event` row written in this
    /// transaction. It travels with the event so the consumer can recognise that a
    /// message is an event it has already applied; without it the consumer's own
    /// key is different and the unique constraint cannot see the duplicate.
    pub idempotency_key: &'a str,
}

async fn insert_outbox(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    write: &OutboxWrite<'_>,
) -> Result<(), StoreError> {
    sqlx::query(
        r#"
        INSERT INTO outbox (aggregate_id, type, subject, payload, idempotency_key)
        VALUES ($1, $2, $3, $4, $5)
        "#,
    )
    .bind(write.aggregate_id)
    .bind(write.event_type.as_db_str())
    .bind(write.subject)
    .bind(write.payload)
    .bind(write.idempotency_key)
    .execute(&mut **tx)
    .await
    .map_err(StoreError::from_sqlx)?;
    Ok(())
}

/// Look up an existing shipment for a replayed create.
async fn shipment_for_event_key(
    pool: &PgPool,
    idempotency_key: &str,
) -> Result<Option<Shipment>, StoreError> {
    let row = sqlx::query(
        r#"
        SELECT s.id, s.reference, s.origin, s.destination, s.status,
               s.created_at, s.updated_at
        FROM shipment_event e
        JOIN shipment s ON s.id = e.shipment_id
        WHERE e.idempotency_key = $1
        "#,
    )
    .bind(idempotency_key)
    .fetch_optional(pool)
    .await
    .map_err(StoreError::from_sqlx)?;

    row.as_ref().map(map_shipment_row).transpose()
}

/// Create a shipment, idempotently on `idempotency_key`.
///
/// Writes three things in one transaction: the shipment, its `created` tracking
/// event, and the outbox row that will become `aegis.shipment.created.v1`. Either
/// all three exist or none does, which is what makes the outbox a safe stand-in
/// for a dual write.
///
/// The idempotency claim goes **first**. That ordering is the whole design: the
/// claim decides replay versus new, and if it came after the shipment insert a
/// replay would hit `shipment.reference` UNIQUE first and report a duplicate
/// reference instead of returning the original. The claim refers to a shipment
/// that does not exist yet, so the foreign key is deferred to commit in this
/// transaction only (migration 0003, `SET CONSTRAINTS`).
pub async fn create(
    pool: &PgPool,
    new: &NewShipment,
    idempotency_key: &str,
    build_payload: impl FnOnce(Uuid) -> Result<Value, serde_json::Error>,
    occurred_at: DateTime<Utc>,
) -> Result<WriteOutcome, StoreError> {
    let mut tx = pool.begin().await.map_err(StoreError::from_sqlx)?;

    let shipment_id = Uuid::new_v4();
    // The payload is built from the id this function is about to use, so the event,
    // the outbox row and the shipment cannot disagree about which id they describe.
    let event_payload = build_payload(shipment_id).map_err(|e| {
        StoreError::Integrity(format!("event payload could not be serialised: {e}"))
    })?;
    let event_payload = &event_payload;

    sqlx::query("SET CONSTRAINTS shipment_event_shipment_id_fkey DEFERRED")
        .execute(&mut *tx)
        .await
        .map_err(StoreError::from_sqlx)?;

    // The idempotency claim, and the decision point.
    let claim = sqlx::query(
        r#"
        INSERT INTO shipment_event
            (shipment_id, type, payload, occurred_at, idempotency_key)
        VALUES ($1, $2, $3, $4, $5)
        "#,
    )
    .bind(shipment_id)
    .bind(EventType::Created.as_db_str())
    .bind(event_payload)
    .bind(occurred_at)
    .bind(idempotency_key)
    .execute(&mut *tx)
    .await;

    match claim {
        Ok(_) => {}
        Err(err) => {
            let mapped = StoreError::from_sqlx(err);
            tx.rollback().await.map_err(StoreError::from_sqlx)?;
            if matches!(&mapped, StoreError::Duplicate { constraint } if constraint == IDEMPOTENCY_CONSTRAINT)
            {
                let existing = shipment_for_event_key(pool, idempotency_key)
                    .await?
                    .ok_or(StoreError::NotFound(shipment_id))?;
                return Ok(WriteOutcome {
                    shipment: existing,
                    replayed: true,
                });
            }
            return Err(mapped);
        }
    }

    let row = sqlx::query(
        r#"
        INSERT INTO shipment (id, reference, origin, destination, status)
        VALUES ($1, $2, $3, $4, $5)
        RETURNING id, reference, origin, destination, status, created_at, updated_at
        "#,
    )
    .bind(shipment_id)
    .bind(new.reference.as_str())
    .bind(new.origin.as_str())
    .bind(new.destination.as_str())
    .bind(Status::Created.as_db_str())
    .fetch_one(&mut *tx)
    .await
    .map_err(StoreError::from_sqlx)?;

    let shipment = map_shipment_row(&row)?;

    insert_outbox(
        &mut tx,
        &OutboxWrite {
            aggregate_id: shipment.id,
            event_type: EventType::Created,
            subject: shipment_contract::Subject::ShipmentCreated.as_str(),
            payload: event_payload,
            idempotency_key,
        },
    )
    .await?;

    tx.commit().await.map_err(StoreError::from_sqlx)?;

    Ok(WriteOutcome {
        shipment,
        replayed: false,
    })
}

/// Advance a shipment's status, idempotently on `idempotency_key`.
///
/// The legality of the move has already been decided by the domain table before
/// this is called. What this function must guarantee is the other two things:
///
/// - the update is **conditional on the status we read**, so two concurrent
///   advances cannot both succeed and skip a state;
/// - the state change, the tracking event and the outbox row are one transaction.
///
/// A replay of an already-applied advance returns the current shipment without
/// appending a second timeline row: the claim insert is rejected by the unique
/// constraint and the transaction rolls back.
pub async fn advance_status(
    pool: &PgPool,
    id: Uuid,
    expected_from: Status,
    to: Status,
    idempotency_key: &str,
    event_payload: &Value,
    occurred_at: DateTime<Utc>,
) -> Result<WriteOutcome, StoreError> {
    let mut tx = pool.begin().await.map_err(StoreError::from_sqlx)?;

    // The claim comes before the update, for the same reason as in `create`: on a
    // replay the status has already moved, so a conditional update first would
    // report a transition race for a request that is merely a retry. The claim
    // answers "is this a replay?" before anything else can answer wrongly.
    let claim = sqlx::query(
        r#"
        INSERT INTO shipment_event
            (shipment_id, type, payload, occurred_at, idempotency_key)
        VALUES ($1, $2, $3, $4, $5)
        "#,
    )
    .bind(id)
    .bind(EventType::StatusChanged.as_db_str())
    .bind(event_payload)
    .bind(occurred_at)
    .bind(idempotency_key)
    .execute(&mut *tx)
    .await;

    match claim {
        Ok(_) => {}
        Err(err) => {
            let mapped = StoreError::from_sqlx(err);
            tx.rollback().await.map_err(StoreError::from_sqlx)?;
            if matches!(&mapped, StoreError::Duplicate { constraint } if constraint == IDEMPOTENCY_CONSTRAINT)
            {
                let existing = get(pool, id).await?.ok_or(StoreError::NotFound(id))?;
                return Ok(WriteOutcome {
                    shipment: existing,
                    replayed: true,
                });
            }
            return Err(mapped);
        }
    }

    let updated = sqlx::query(
        r#"
        UPDATE shipment
        SET status = $2, updated_at = now()
        WHERE id = $1 AND status = $3
        RETURNING id, reference, origin, destination, status, created_at, updated_at
        "#,
    )
    .bind(id)
    .bind(to.as_db_str())
    .bind(expected_from.as_db_str())
    .fetch_optional(&mut *tx)
    .await
    .map_err(StoreError::from_sqlx)?;

    let shipment = match updated {
        Some(row) => map_shipment_row(&row)?,
        None => {
            // The claim insert is rolled back with the rest, so a refused move
            // leaves no timeline row behind.
            tx.rollback().await.map_err(StoreError::from_sqlx)?;
            return match get(pool, id).await? {
                Some(_) => Err(StoreError::TransitionRace { id }),
                None => Err(StoreError::NotFound(id)),
            };
        }
    };

    insert_outbox(
        &mut tx,
        &OutboxWrite {
            aggregate_id: shipment.id,
            event_type: EventType::StatusChanged,
            subject: shipment_contract::Subject::ShipmentStatusChanged.as_str(),
            payload: event_payload,
            idempotency_key,
        },
    )
    .await?;

    tx.commit().await.map_err(StoreError::from_sqlx)?;

    Ok(WriteOutcome {
        shipment,
        replayed: false,
    })
}

/// Read one shipment.
pub async fn get(pool: &PgPool, id: Uuid) -> Result<Option<Shipment>, StoreError> {
    let row = sqlx::query(
        r#"
        SELECT id, reference, origin, destination, status, created_at, updated_at
        FROM shipment
        WHERE id = $1
        "#,
    )
    .bind(id)
    .fetch_optional(pool)
    .await
    .map_err(StoreError::from_sqlx)?;

    row.as_ref().map(map_shipment_row).transpose()
}

/// Apply one message from the stream to `shipment_event`.
///
/// Returns `Ok(true)` when a row was written and `Ok(false)` when the message was a
/// duplicate. The distinction is recorded here, in one place, rather than left to
/// each caller to infer from an error type.
///
/// The whole method is one insert. There is no read-then-write, because the unique
/// constraint is the guard: a duplicate delivery is refused by the database, and the
/// refusal is the expected answer rather than a failure. That is what makes duplicate
/// delivery a test case (E-3) rather than an incident.
///
/// The `shipment_id` and `type` come from the payload, and both are validated before
/// the insert: a message naming a shipment that does not exist must fail the foreign
/// key rather than silently create a timeline with no shipment behind it.
pub async fn apply_stream_event(
    pool: &PgPool,
    idempotency_key: &str,
    payload: &Value,
) -> Result<bool, StoreError> {
    use shipment_contract::{CreatedPayload, StatusChangedPayload};
    use shipment_domain::EventType;

    let shipment_id_text = payload
        .get("shipment_id")
        .and_then(|v| v.as_str())
        .ok_or_else(|| StoreError::Integrity("payload has no shipment_id".to_owned()))?;
    let shipment_id = Uuid::parse_str(shipment_id_text)
        .map_err(|_| StoreError::Integrity("payload shipment_id is not a uuid".to_owned()))?;

    // The event type follows from which payload shape validates, and each shape
    // rejects an unknown field, so a malformed message cannot be half-accepted.
    let (event_type, occurred_at) =
        match serde_json::from_value::<StatusChangedPayload>(payload.clone()) {
            Ok(changed) => {
                changed
                    .validate()
                    .map_err(|e| StoreError::Integrity(e.to_string()))?;
                (EventType::StatusChanged, changed.occurred_at)
            }
            Err(_) => {
                let created =
                    serde_json::from_value::<CreatedPayload>(payload.clone()).map_err(|e| {
                        StoreError::Integrity(format!("payload matches no event schema: {e}"))
                    })?;
                created
                    .validate()
                    .map_err(|e| StoreError::Integrity(e.to_string()))?;
                (EventType::Created, created.occurred_at)
            }
        };

    let result = sqlx::query(
        r#"
        INSERT INTO shipment_event
            (shipment_id, type, payload, occurred_at, idempotency_key)
        VALUES ($1, $2, $3, $4, $5)
        "#,
    )
    .bind(shipment_id)
    .bind(event_type.as_db_str())
    .bind(payload)
    .bind(occurred_at)
    .bind(idempotency_key)
    .execute(pool)
    .await;

    match result {
        Ok(_) => Ok(true),
        Err(err) => {
            let mapped = StoreError::from_sqlx(err);
            if matches!(&mapped, StoreError::Duplicate { constraint } if constraint == IDEMPOTENCY_CONSTRAINT)
            {
                Ok(false)
            } else {
                Err(mapped)
            }
        }
    }
}
///
/// Read the tracking timeline, newest first, one page at a time.
///
/// Pagination is keyset on `(recorded_at, id)` rather than `OFFSET`, so a page
/// boundary does not shift underneath a caller while events are being appended.
pub async fn list_events(
    pool: &PgPool,
    shipment_id: Uuid,
    limit: i64,
    before: Option<(DateTime<Utc>, Uuid)>,
) -> Result<Vec<ShipmentEvent>, StoreError> {
    let rows = match before {
        Some((recorded_at, id)) => {
            sqlx::query(
                r#"
                SELECT id, shipment_id, type, payload, occurred_at, recorded_at, idempotency_key
                FROM shipment_event
                WHERE shipment_id = $1
                  AND (recorded_at, id) < ($2, $3)
                ORDER BY recorded_at DESC, id DESC
                LIMIT $4
                "#,
            )
            .bind(shipment_id)
            .bind(recorded_at)
            .bind(id)
            .bind(limit)
            .fetch_all(pool)
            .await
        }
        None => {
            sqlx::query(
                r#"
                SELECT id, shipment_id, type, payload, occurred_at, recorded_at, idempotency_key
                FROM shipment_event
                WHERE shipment_id = $1
                ORDER BY recorded_at DESC, id DESC
                LIMIT $2
                "#,
            )
            .bind(shipment_id)
            .bind(limit)
            .fetch_all(pool)
            .await
        }
    }
    .map_err(StoreError::from_sqlx)?;

    rows.iter().map(map_event_row).collect()
}
