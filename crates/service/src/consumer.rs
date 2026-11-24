//! Event publication and in-process consumption, shared by both binaries.
//!
//! The outbox relay turns unpublished rows into messages; the consumer projects
//! messages back into `shipment_event` on the receiving side of the contract. Both
//! live here so "deploy the worker separately" changes **where** they run and
//! nothing about **what** they do.

use std::time::Duration;

use async_nats::jetstream;
use sqlx::PgPool;
use tracing::{error, info, warn};

use shipment_messaging::{Delivery, Disposition, Handler, StreamConfig};
use shipment_store::StoreError;

/// How the relay behaves.
#[derive(Debug, Clone)]
pub struct RelayConfig {
    /// Pause between polls. The outbox is polled, not triggered, because a trigger
    /// would need its own delivery guarantee and the poll already has one: the row
    /// is the guarantee.
    pub poll_interval: Duration,
    /// Rows per batch. Bounded for the same reason the consumer is.
    pub batch_size: i64,
    /// How long to wait for the broker's acknowledgement before treating the
    /// publish as failed and leaving the row unpublished.
    pub publish_timeout: Duration,
}

impl Default for RelayConfig {
    fn default() -> RelayConfig {
        RelayConfig {
            poll_interval: Duration::from_millis(200),
            batch_size: 50,
            publish_timeout: Duration::from_secs(5),
        }
    }
}

/// Publish unpublished outbox rows until shutdown.
///
/// A failed publish leaves the row unpublished, so it is retried on the next poll.
/// That is the whole point of the outbox: the failure costs a delay, not an event.
pub async fn run_relay(
    pool: PgPool,
    jetstream: jetstream::Context,
    config: RelayConfig,
    mut shutdown: tokio::sync::watch::Receiver<bool>,
) {
    info!(?config, "outbox relay started");
    let mut ticker = tokio::time::interval(config.poll_interval);

    loop {
        tokio::select! {
            _ = ticker.tick() => {}
            _ = shutdown.changed() => break,
        }
        if *shutdown.borrow() {
            break;
        }

        let batch = match shipment_store::unpublished(&pool, config.batch_size).await {
            Ok(batch) => batch,
            Err(error) => {
                error!(error = %error, "could not read the outbox");
                continue;
            }
        };

        if batch.is_empty() {
            continue;
        }

        let mut published = Vec::with_capacity(batch.len());
        for message in batch {
            // The message id is the key the event was *written* under, so the
            // consumer's insert collides with the row the write transaction already
            // made and the duplicate is recognised.
            //
            // A row with no key is not published. Publishing it under the row id would
            // give the same logical event a second identity, which is exactly the
            // defect that made one event become two rows. Leaving it unpublished keeps
            // it visible in the backlog instead of losing the signal.
            let Some(key) = message.idempotency_key.clone() else {
                error!(
                    outbox_id = %message.id,
                    subject = %message.subject,
                    "outbox row has no idempotency key; not publishing, because the consumer \
                     could not deduplicate it"
                );
                continue;
            };

            match shipment_messaging::publish_to_subject(
                &jetstream,
                &message.subject,
                &key,
                &message.payload,
                config.publish_timeout,
            )
            .await
            {
                Ok(()) => published.push(message.id),
                Err(error) => {
                    warn!(error = %error, subject = %message.subject, "publish failed; row stays unpublished");
                }
            }
        }

        if let Err(error) = shipment_store::mark_published(&pool, &published).await {
            error!(error = %error, "could not mark outbox rows published");
        }
    }

    info!("outbox relay stopped");
}

/// The handler that applies an event from the stream.
///
/// The contract says a consumer is idempotent on `idempotency_key` with a unique
/// constraint behind it. Here the consumer's job is to ignore a duplicate: the row
/// it would write is already there, and the constraint reports that. Treating the
/// duplicate as success is the correct behaviour, not a special case — duplicate
/// delivery is a test case, not a bug report.
pub struct ApplyingHandler {
    pool: PgPool,
}

impl ApplyingHandler {
    pub fn new(pool: PgPool) -> ApplyingHandler {
        ApplyingHandler { pool }
    }
}

impl Handler for ApplyingHandler {
    async fn handle(&self, delivery: &Delivery) -> Result<Disposition, String> {
        let payload: serde_json::Value = serde_json::from_slice(&delivery.payload)
            .map_err(|e| format!("payload is not JSON: {e}"))?;

        let Some(key) = delivery.idempotency_key() else {
            // Without a key the message cannot be deduplicated, so it can never be
            // safely applied. This is a producer fault and must be visible.
            return Ok(Disposition::DeadLetter(
                "message has no Nats-Msg-Id".to_owned(),
            ));
        };

        match shipment_store::apply_stream_event(&self.pool, key, &payload).await {
            Ok(applied) => {
                if !applied {
                    info!(key, "duplicate delivery ignored");
                }
                Ok(Disposition::Ack)
            }
            Err(StoreError::Integrity(detail)) => {
                // A malformed event will never apply, so retrying burns the
                // delivery budget and delays everything behind it.
                Ok(Disposition::DeadLetter(detail))
            }
            Err(error) => Err(error.to_string()),
        }
    }
}

/// Set up the stream and the durable consumer, then run consumption until shutdown.
///
pub async fn run_consumer(
    nano: jetstream::Context,
    pool: PgPool,
    consumer_name: &str,
    stream_config: StreamConfig,
    buffer: usize,
    shutdown: tokio::sync::watch::Receiver<bool>,
) -> Result<u64, Box<dyn std::error::Error>> {
    let stream = shipment_messaging::ensure_stream(&nano, &stream_config).await?;
    let consumer = stream
        .get_or_create_consumer(
            &shipment_messaging::durable_name(consumer_name),
            shipment_messaging::consumer_config(consumer_name, &stream_config),
        )
        .await?;

    let handler = std::sync::Arc::new(ApplyingHandler::new(pool));
    let handled = shipment_messaging::run(consumer, handler, buffer, shutdown).await?;
    Ok(handled)
}
