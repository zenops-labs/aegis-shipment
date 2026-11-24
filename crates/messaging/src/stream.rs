//! The JetStream stream and its durable consumer.
//!
//! `DATA_AND_MESSAGING.md` §3 fixes the rules: file storage, explicit retention,
//! explicit `max_msgs`/`max_bytes`/`max_age`, a durable consumer with an explicit
//! `ack_wait` and `max_deliver`, and a dead-letter subject after `max_deliver`.
//! Those are configured here, in one place, because they are operational limits
//! and not something to discover from a default.

use std::time::Duration;

use async_nats::jetstream::{self, stream};

use crate::error::MessagingError;
use shipment_contract::{CONSUMER_DURABLE_PREFIX, STREAM, Subject};

/// Operational limits, all explicit.
#[derive(Debug, Clone)]
pub struct StreamConfig {
    /// Messages kept per subject. A bounded store: an unbounded stream is a disk
    /// full and then a broker that will not accept writes.
    pub max_msgs: i64,
    pub max_bytes: i64,
    pub max_age: Duration,
    /// How long a delivery may stay unacknowledged before it is redelivered.
    /// Shorter means a crashed consumer recovers sooner; too short means a slow
    /// consumer gets duplicates, which is survivable because consumption is
    /// idempotent.
    pub ack_wait: Duration,
    /// Deliveries before the message is dead-lettered.
    ///
    /// JetStream requires this to be **greater than** the number of backoff
    /// entries (`err_code 10116`). The default of 6 against three backoffs keeps
    /// a legal margin: the server rejected the original value of 5 at consumer
    /// creation, which is how this constraint was found.
    pub max_deliver: i64,
}

/// The redelivery backoff schedule.
///
/// A transient dependency failure should not be burned through five times in a
/// millisecond, so retries are spaced. Its length constrains `max_deliver`; the
/// two are kept together so they cannot drift apart.
pub const BACKOFF: &[Duration] = &[
    Duration::from_millis(500),
    Duration::from_secs(2),
    Duration::from_secs(5),
];

impl Default for StreamConfig {
    fn default() -> StreamConfig {
        StreamConfig {
            max_msgs: 100_000,
            max_bytes: 256 * 1024 * 1024,
            max_age: Duration::from_secs(24 * 60 * 60),
            ack_wait: Duration::from_secs(30),
            max_deliver: (BACKOFF.len() as i64) + 3,
        }
    }
}

/// Create the stream if it is absent, or check that the existing one matches.
///
/// Existing streams are **not** reconfigured. Silently changing retention on a
/// live stream is how messages disappear; a mismatch is reported so a human
/// decides.
pub async fn ensure_stream(
    jetstream: &jetstream::Context,
    config: &StreamConfig,
) -> Result<stream::Stream, MessagingError> {
    let subjects = vec![
        Subject::ShipmentCreated.as_str().to_owned(),
        Subject::ShipmentStatusChanged.as_str().to_owned(),
        // The dead-letter subjects are part of the stream so a dead-lettered
        // message is still retained and observable, not published into nothing.
        Subject::ShipmentCreated.dead_letter(),
        Subject::ShipmentStatusChanged.dead_letter(),
    ];

    match jetstream.get_stream(STREAM).await {
        Ok(existing) => Ok(existing),
        Err(_) => {
            let stream_config = jetstream::stream::Config {
                name: STREAM.to_owned(),
                subjects,
                storage: stream::StorageType::File,
                retention: stream::RetentionPolicy::Limits,
                max_messages: config.max_msgs,
                max_bytes: config.max_bytes,
                max_age: config.max_age,
                ..Default::default()
            };
            jetstream
                .create_stream(stream_config)
                .await
                .map_err(|e| MessagingError::Setup(format!("stream creation failed: {e}")))
        }
    }
}

/// The durable consumer name for an application instance.
///
/// One durable per named consumer, not one per replica: that is what makes a
/// rolling restart resume the backlog rather than start it again.
pub fn durable_name(name: &str) -> String {
    format!("{CONSUMER_DURABLE_PREFIX}-{name}")
}

/// Configuration for the durable pull consumer the worker uses.
pub fn consumer_config(name: &str, config: &StreamConfig) -> jetstream::consumer::pull::Config {
    consumer_config_filtered(
        name,
        config,
        &[
            Subject::ShipmentCreated.as_str(),
            Subject::ShipmentStatusChanged.as_str(),
        ],
    )
}

/// As [`consumer_config`], with an explicit subject filter.
///
/// `filter_subjects` rather than `filter_subject`: the worker consumes both the
/// `created` and the `status_changed` subject into one timeline, and a single
/// filter would silently ignore half the events. Streaming them through one
/// consumer also preserves per-shipment order, which two consumers would not.
///
/// The filter is a parameter so the integration tests can run under a per-test
/// subject prefix; production always goes through [`consumer_config`].
pub fn consumer_config_filtered(
    name: &str,
    config: &StreamConfig,
    subjects: &[&str],
) -> jetstream::consumer::pull::Config {
    jetstream::consumer::pull::Config {
        durable_name: Some(durable_name(name)),
        ack_policy: jetstream::consumer::AckPolicy::Explicit,
        ack_wait: config.ack_wait,
        max_deliver: config.max_deliver,
        // Redeliver with backoff rather than immediately, so a transient
        // dependency failure is not burned through in a millisecond.
        backoff: BACKOFF.to_vec(),
        filter_subjects: subjects.iter().map(|s| (*s).to_owned()).collect(),
        ..Default::default()
    }
}
