//! The transactional outbox: rows written with the state change, published later.
//!
//! Why an outbox and not a publish after commit: the two are not atomic, and the
//! gap is a real outage scenario. Publish-after-commit loses the event if the
//! process dies between commit and publish. Publish-before-commit publishes an
//! event for a shipment that was never created. The outbox removes the gap by
//! making the event a row in the same transaction as the state it describes; the
//! relay then only has to make "row exists" into "message exists", which is
//! idempotent on both sides. `docs/PUBLISHING.md` records this decision.

use chrono::{DateTime, Utc};
use serde_json::Value;
use sqlx::PgPool;
use uuid::Uuid;

use crate::StoreError;

/// One unpublished outbox row.
#[derive(Debug, Clone)]
pub struct OutboxMessage {
    pub id: Uuid,
    pub aggregate_id: Uuid,
    pub subject: String,
    pub payload: Value,
    pub headers: Value,
    pub created_at: DateTime<Utc>,
    /// The idempotency key the event was written under. Published as `Nats-Msg-Id`
    /// so the consumer sees the producer's key, not a per-attempt one.
    pub idempotency_key: Option<String>,
}

/// Read a batch of unpublished rows, oldest first.
///
/// `FOR UPDATE SKIP LOCKED` is deliberately **not** used here. It only holds a
/// lock for the enclosing transaction, and there is none at this point, so it
/// would read as a mutual-exclusion guarantee the code does not provide.
///
/// Correctness does not need one. Two relays may read the same row and both
/// publish it; `mark_published` is conditional on `published_at IS NULL`, so one
/// of them updates the row and the other does nothing. The event is therefore
/// published **at least once**, which is why the consumer is idempotent on
/// `idempotency_key` and why duplicate delivery is a test case rather than a bug
/// report. Exactly-once publication is not achievable across a database and a
/// message broker, and pretending otherwise is how the duplicate path goes
/// untested.
pub async fn unpublished(pool: &PgPool, limit: i64) -> Result<Vec<OutboxMessage>, StoreError> {
    let rows = sqlx::query(
        r#"
        SELECT id, aggregate_id, subject, payload, headers, created_at, idempotency_key
        FROM outbox
        WHERE published_at IS NULL
        ORDER BY created_at, id
        LIMIT $1
        "#,
    )
    .bind(limit)
    .fetch_all(pool)
    .await
    .map_err(StoreError::from_sqlx)?;

    rows.iter()
        .map(|row| {
            use sqlx::Row;
            Ok(OutboxMessage {
                id: row.try_get("id").map_err(StoreError::from_sqlx)?,
                aggregate_id: row.try_get("aggregate_id").map_err(StoreError::from_sqlx)?,
                subject: row.try_get("subject").map_err(StoreError::from_sqlx)?,
                payload: row.try_get("payload").map_err(StoreError::from_sqlx)?,
                headers: row.try_get("headers").map_err(StoreError::from_sqlx)?,
                created_at: row.try_get("created_at").map_err(StoreError::from_sqlx)?,
                idempotency_key: row
                    .try_get("idempotency_key")
                    .map_err(StoreError::from_sqlx)?,
            })
        })
        .collect()
}

/// Mark rows published. Idempotent: marking an already-published row is a no-op.
pub async fn mark_published(pool: &PgPool, ids: &[Uuid]) -> Result<u64, StoreError> {
    if ids.is_empty() {
        return Ok(0);
    }
    let result = sqlx::query(
        r#"
        UPDATE outbox
        SET published_at = now()
        WHERE id = ANY($1) AND published_at IS NULL
        "#,
    )
    .bind(ids)
    .execute(pool)
    .await
    .map_err(StoreError::from_sqlx)?;
    Ok(result.rows_affected())
}

/// Count rows still waiting. Exposed so the relay can report backlog as a gauge
/// rather than only as behaviour someone notices later.
pub async fn unpublished_count(pool: &PgPool) -> Result<i64, StoreError> {
    let row: (i64,) = sqlx::query_as("SELECT count(*) FROM outbox WHERE published_at IS NULL")
        .fetch_one(pool)
        .await
        .map_err(StoreError::from_sqlx)?;
    Ok(row.0)
}
