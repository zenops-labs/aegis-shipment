//! Publication, with the headers every message carries.

use std::time::Duration;

use async_nats::jetstream;
use serde_json::Value;

use crate::error::MessagingError;
use shipment_contract::Subject;

/// Headers every message carries.
///
/// `Nats-Msg-Id` is JetStream's own duplicate window: publishing the same id
/// twice within it is dropped by the server. That is a second idempotency guard
/// alongside the unique constraint in the database, not a substitute for it,
/// because the window is time-bounded and the database is not.
pub fn headers(idempotency_key: &str) -> async_nats::HeaderMap {
    let mut map = async_nats::HeaderMap::new();
    map.insert("Nats-Msg-Id", idempotency_key);
    map
}

/// Publish one event and wait for the server's acknowledgement.
///
/// Waiting matters: a fire-and-forget publish reports success before the server
/// has stored anything, so the outbox row would be marked published against a
/// message that never existed.
pub async fn publish(
    jetstream: &jetstream::Context,
    subject: Subject,
    idempotency_key: &str,
    payload: &Value,
    timeout: Duration,
) -> Result<(), MessagingError> {
    publish_to_subject(
        jetstream,
        subject.as_str(),
        idempotency_key,
        payload,
        timeout,
    )
    .await
}

/// Publish to a subject by name.
///
/// The outbox relay uses this: it reads the subject from the row it wrote, so the
/// published subject is the one that was committed rather than one re-derived at
/// send time. It also lets the integration tests run under a per-test prefix
/// without inventing a second publisher.
pub async fn publish_to_subject(
    jetstream: &jetstream::Context,
    subject: &str,
    idempotency_key: &str,
    payload: &Value,
    timeout: Duration,
) -> Result<(), MessagingError> {
    let bytes = serde_json::to_vec(payload)
        .map_err(|e| MessagingError::PublishRefused(format!("payload is not serialisable: {e}")))?;

    // The message-id header is what the stream's duplicate window uses to drop a
    // repeated publish. It must be the same value as the idempotency key, so a
    // replay at the outbox relay is caught here as well as by the unique
    // constraint in the database.
    let ack_future = jetstream
        .send_publish(
            subject.to_owned(),
            async_nats::jetstream::message::PublishMessage::build()
                .payload(bytes.into())
                .message_id(idempotency_key),
        )
        .await;

    let ack = match ack_future {
        Ok(ack) => ack,
        Err(e) => return Err(MessagingError::PublishRefused(e.to_string())),
    };

    match tokio::time::timeout(timeout, ack).await {
        Ok(Ok(_)) => Ok(()),
        Ok(Err(e)) => Err(MessagingError::PublishRefused(e.to_string())),
        Err(_) => Err(MessagingError::Timeout("publish acknowledgement")),
    }
}
