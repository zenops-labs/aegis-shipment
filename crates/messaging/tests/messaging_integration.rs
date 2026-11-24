//! Integration tests for messaging against a real NATS JetStream.
//!
//! A mock would prove nothing. The properties that matter here are the broker's:
//! that a durable consumer survives a restart, that `max_deliver` redelivers, that
//! the ack window controls redelivery, and that the pull loop stops pulling when
//! the handler is slow. An in-memory fake would test this repository's beliefs
//! about those rules instead of the rules.
//!
//! Gated on the `integration` feature so the default `cargo test` needs no
//! broker and never passes by skipping. Run with:
//!
//! ```bash
//! cargo test --features integration -p shipment-messaging
//! ```
//!
//! Needs `AEGIS_TEST_NATS_URL`. `tests/README.md` states how to start a broker.
#![cfg(feature = "integration")]
// Test code: a failed assertion should say what it saw.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use async_nats::jetstream;

use shipment_messaging::{Delivery, Disposition, Handler, StreamConfig};
use tokio::sync::watch;

/// A per-test namespace `(stream_name, subject_prefix)`.
///
/// The slug is also the durable-consumer suffix. A fixed durable name would make
/// a second run of the suite resume a consumer that had already acknowledged the
/// messages, and the test would fail having done nothing wrong - which it did,
/// once.
///
/// JetStream forbids two streams claiming overlapping subjects, so isolation
/// cannot be done by stream name alone while every stream subscribes to the
/// production subjects. Tests therefore run under a unique subject prefix and
/// `shipment_contract::Subject` is used only for its paths and the dead-letter
/// rule, never for the literal subscription. The production names are asserted
/// separately in the contract crate's unit tests, which is where they belong.
fn namespace(test: &str) -> (String, String) {
    static COUNTER: AtomicU64 = AtomicU64::new(0);
    let n = COUNTER.fetch_add(1, Ordering::SeqCst);

    // A per-process counter alone is not enough. The broker outlives the test
    // process, so a second run would recreate the same stream names and inherit
    // the previous run's messages and durable-consumer progress. That is not a
    // hypothetical: it made a duplicate-publication test fail with two messages,
    // both legitimate, from two different runs. The process id and wall clock
    // make the namespace unique per run.
    let run = format!(
        "{}-{}",
        std::process::id(),
        chrono::Utc::now().timestamp_millis()
    );
    let slug = format!("{test}-{run}-{n}");
    (format!("T_{slug}"), format!("t.{slug}"))
}

fn created_subject(prefix: &str) -> String {
    format!("{prefix}.shipment.created.v1")
}

/// Durable consumer names must be unique per run and per test, for the reason in
/// [`namespace`]. They still go through the production helper so the prefix under
/// test is the real one.
fn durable(slug: &str) -> String {
    shipment_messaging::durable_name(slug)
}

async fn connect() -> jetstream::Context {
    let url = std::env::var("AEGIS_TEST_NATS_URL").unwrap_or_else(|_| {
        panic!(
            "AEGIS_TEST_NATS_URL is not set. The integration tests need a real NATS \
             server with JetStream enabled. See tests/README.md."
        )
    });
    let client = async_nats::connect(url).await.expect("connect to NATS");
    jetstream::new(client)
}

fn fast_config() -> StreamConfig {
    StreamConfig {
        // Short ack_wait so a redelivery test finishes in seconds, not minutes.
        ack_wait: Duration::from_secs(2),
        // One more than the backoff schedule. JetStream rejects
        // max_deliver <= backoff.len() with err_code 10116, so this is the
        // smallest legal value and the fastest redelivery test.
        max_deliver: shipment_messaging::BACKOFF.len() as i64 + 1,
        ..StreamConfig::default()
    }
}

/// Create a stream under a per-test name, with the same subject set as production.
async fn stream_for(
    js: &jetstream::Context,
    name: &str,
    prefix: &str,
) -> jetstream::stream::Stream {
    let config = fast_config();
    js.create_stream(jetstream::stream::Config {
        name: name.to_owned(),
        subjects: vec![format!("{prefix}.>")],
        storage: jetstream::stream::StorageType::File,
        retention: jetstream::stream::RetentionPolicy::Limits,
        max_messages: config.max_msgs,
        max_bytes: config.max_bytes,
        max_age: config.max_age,
        ..Default::default()
    })
    .await
    .expect("create stream")
}

fn payload(id: u64) -> serde_json::Value {
    serde_json::json!({
        "shipment_id": "00000000-0000-0000-0000-000000000000",
        "reference": format!("REF-{id}"),
        "origin": "LHR1",
        "destination": "NYC1",
        "occurred_at": "2026-11-24T12:00:00Z",
    })
}

/// Records what the handler saw; optionally slow, so the pausing behaviour can be
/// observed rather than asserted from a comment.
struct RecordingHandler {
    seen: Arc<tokio::sync::Mutex<Vec<String>>>,
    delay: Duration,
    fail_first_n: AtomicU64,
}

/// A handler that also records the peak number of messages in flight, which is the
/// measurement the bounded-queue requirement is about.
struct HighWaterHandler {
    seen: Arc<tokio::sync::Mutex<Vec<String>>>,
    delay: Duration,
    in_flight: Arc<AtomicU64>,
    high_water: Arc<AtomicU64>,
}

impl Handler for HighWaterHandler {
    async fn handle(&self, delivery: &Delivery) -> Result<Disposition, String> {
        let now = self.in_flight.fetch_add(1, Ordering::SeqCst) + 1;
        self.high_water.fetch_max(now, Ordering::SeqCst);

        tokio::time::sleep(self.delay).await;
        self.seen
            .lock()
            .await
            .push(delivery.idempotency_key().unwrap_or("missing").to_owned());

        self.in_flight.fetch_sub(1, Ordering::SeqCst);
        Ok(Disposition::Ack)
    }
}

impl Handler for RecordingHandler {
    async fn handle(&self, delivery: &Delivery) -> Result<Disposition, String> {
        if !self.delay.is_zero() {
            tokio::time::sleep(self.delay).await;
        }
        let key = delivery.idempotency_key().unwrap_or("missing").to_owned();
        let fail = self.fail_first_n.load(Ordering::SeqCst);
        if fail > 0 {
            self.fail_first_n.fetch_sub(1, Ordering::SeqCst);
            return Ok(Disposition::Retry);
        }
        self.seen.lock().await.push(key);
        Ok(Disposition::Ack)
    }
}

#[tokio::test]
async fn publish_then_consume_round_trips() {
    let js = connect().await;
    let (name, prefix) = namespace("roundtrip");
    let stream = stream_for(&js, &name, &prefix).await;

    shipment_messaging::publish_to_subject(
        &js,
        &created_subject(&prefix),
        "rt-1",
        &payload(1),
        Duration::from_secs(5),
    )
    .await
    .expect("publish");

    let consumer = stream
        .create_consumer(shipment_messaging::consumer_config_filtered(
            &name,
            &fast_config(),
            &[&created_subject(&prefix)],
        ))
        .await
        .expect("create consumer");

    let seen = Arc::new(tokio::sync::Mutex::new(Vec::new()));
    let handler = Arc::new(RecordingHandler {
        seen: Arc::clone(&seen),
        delay: Duration::ZERO,
        fail_first_n: AtomicU64::new(0),
    });

    let (tx, rx) = watch::channel(false);
    let runner = tokio::spawn(shipment_messaging::run(consumer, handler, 8, rx));

    tokio::time::sleep(Duration::from_millis(500)).await;
    tx.send(true).expect("signal shutdown");
    let handled = runner.await.expect("runner task").expect("run completes");

    assert_eq!(handled, 1, "one message handled");
    assert_eq!(seen.lock().await.as_slice(), &["rt-1".to_owned()]);
}

#[tokio::test]
async fn duplicate_publication_is_dropped_by_the_message_id_window() {
    let js = connect().await;
    let (name, prefix) = namespace("dupe");
    let mut stream = stream_for(&js, &name, &prefix).await;

    for _ in 0..3 {
        shipment_messaging::publish_to_subject(
            &js,
            &created_subject(&prefix),
            "dupe-1",
            &payload(1),
            Duration::from_secs(5),
        )
        .await
        .expect("publish");
    }

    // The server keeps one, because Nats-Msg-Id is the same. This is the second
    // guard, alongside the unique constraint in the database.
    let info = stream.info().await.expect("stream info");
    assert_eq!(
        info.state.messages, 1,
        "three publishes with one Nats-Msg-Id must store one message"
    );
}

#[tokio::test]
async fn a_handler_that_retries_gets_a_redelivery_and_stops_at_max_deliver() {
    let js = connect().await;
    let (name, prefix) = namespace("redeliver");
    let stream = stream_for(&js, &name, &prefix).await;

    shipment_messaging::publish_to_subject(
        &js,
        &created_subject(&prefix),
        "redeliver-1",
        &payload(1),
        Duration::from_secs(5),
    )
    .await
    .expect("publish");

    let consumer = stream
        .create_consumer(shipment_messaging::consumer_config_filtered(
            &name,
            &fast_config(),
            &[&created_subject(&prefix)],
        ))
        .await
        .expect("create consumer");

    // Always retry. max_deliver is 2, so the message must stop being delivered.
    let seen = Arc::new(tokio::sync::Mutex::new(Vec::new()));
    let handler = Arc::new(RecordingHandler {
        seen: Arc::clone(&seen),
        delay: Duration::ZERO,
        fail_first_n: AtomicU64::new(u64::MAX),
    });

    let (tx, rx) = watch::channel(false);
    let runner = tokio::spawn(shipment_messaging::run(consumer, handler, 8, rx));

    // ack_wait is 2 s and max_deliver is 2, so this covers both deliveries.
    tokio::time::sleep(Duration::from_secs(6)).await;
    tx.send(true).expect("signal shutdown");
    let _ = runner.await.expect("runner task");

    // The consumer was moved into the runner; re-read it from the stream, which
    // is also how an operator would check lag.
    let mut consumer = stream
        .get_consumer::<jetstream::consumer::pull::Config>(&durable(&name))
        .await
        .expect("re-read consumer");
    let info = consumer.info().await.expect("consumer info");
    assert!(
        info.num_pending == 0 && info.num_ack_pending == 0,
        "after max_deliver the message must not stay pending: {info:?}"
    );
}

#[tokio::test]
async fn a_slow_handler_pauses_the_pull_instead_of_growing_memory() {
    let js = connect().await;
    let (name, prefix) = namespace("backpressure");
    let stream = stream_for(&js, &name, &prefix).await;

    const PUBLISHED: u64 = 40;
    const BUFFER: usize = 4;

    for id in 0..PUBLISHED {
        shipment_messaging::publish_to_subject(
            &js,
            &created_subject(&prefix),
            &format!("bp-{id}"),
            &payload(id),
            Duration::from_secs(5),
        )
        .await
        .expect("publish");
    }

    let consumer = stream
        .create_consumer(shipment_messaging::consumer_config_filtered(
            &name,
            &fast_config(),
            &[&created_subject(&prefix)],
        ))
        .await
        .expect("create consumer");

    // Each message takes 100 ms, so 40 messages need 4 s of handler time while the
    // run lasts 1.5 s. The consumer cannot finish, and what it does with the
    // remaining backlog is the question this test answers.
    let seen = Arc::new(tokio::sync::Mutex::new(Vec::new()));

    let (tx, rx) = watch::channel(false);

    // Track the high-water mark of messages this process holds at once. That
    // number, not an instantaneous broker counter, is what "bounded" means: the
    // requirement is that memory cannot grow with the backlog. The channel has
    // capacity BUFFER and one message may also be in the handler, so the ceiling
    // is BUFFER + 1. Anything above that is a message held somewhere unbounded.
    let high_water = Arc::new(AtomicU64::new(0));
    let gauge = Arc::new(HighWaterHandler {
        seen: Arc::clone(&seen),
        delay: Duration::from_millis(100),
        in_flight: Arc::new(AtomicU64::new(0)),
        high_water: Arc::clone(&high_water),
    });

    let runner = tokio::spawn(shipment_messaging::run(consumer, gauge, BUFFER, rx));

    tokio::time::sleep(Duration::from_millis(1500)).await;

    let observed_high_water = high_water.load(Ordering::SeqCst);
    let handled = seen.lock().await.len() as u64;

    // The handler is slow (100 ms x 40 messages = 4 s of work) and the run only
    // lasts 1.5 s, so it cannot have finished. If it had, the messages were not
    // being handled at the rate the test assumes and the rest of this proves
    // nothing.
    assert!(
        handled < PUBLISHED,
        "the slow handler must still be working through the backlog; it finished {handled} of {PUBLISHED}, \
         so this test is not exercising backpressure"
    );
    assert!(handled > 0, "the handler must have done some work");

    // The bound. This is the assertion the requirement is about.
    let ceiling = BUFFER as u64 + 1;
    assert!(
        observed_high_water <= ceiling,
        "at most {ceiling} messages may be held by the process at once (buffer {BUFFER} plus one in the \
         handler); observed {observed_high_water} while the backlog was {PUBLISHED}"
    );

    // And the backlog is still on the server, which is where the rest of it went.
    let mut consumer = stream
        .get_consumer::<jetstream::consumer::pull::Config>(&durable(&name))
        .await
        .expect("re-read consumer");
    let info = consumer.info().await.expect("consumer info");
    let still_on_server = info.num_pending + info.num_ack_pending as u64;
    assert!(
        still_on_server > 0,
        "the unhandled backlog must remain on the broker, not in the process; broker reports {info:?}"
    );

    tx.send(true).expect("signal shutdown");
    let _ = runner.await.expect("runner task");
}

#[tokio::test]
async fn a_durable_consumer_resumes_where_it_left_off() {
    let js = connect().await;
    let (name, prefix) = namespace("durable");
    let stream = stream_for(&js, &name, &prefix).await;

    for id in 0..3u64 {
        shipment_messaging::publish_to_subject(
            &js,
            &created_subject(&prefix),
            &format!("dur-{id}"),
            &payload(id),
            Duration::from_secs(5),
        )
        .await
        .expect("publish");
    }

    let config = shipment_messaging::consumer_config_filtered(
        &name,
        &fast_config(),
        &[&created_subject(&prefix)],
    );
    let durable = durable(&name);

    // First run: handle the backlog, then stop.
    {
        let consumer = stream
            .create_consumer(config.clone())
            .await
            .expect("create consumer");
        let seen = Arc::new(tokio::sync::Mutex::new(Vec::new()));
        let handler = Arc::new(RecordingHandler {
            seen: Arc::clone(&seen),
            delay: Duration::ZERO,
            fail_first_n: AtomicU64::new(0),
        });
        let (tx, rx) = watch::channel(false);
        let runner = tokio::spawn(shipment_messaging::run(consumer, handler, 8, rx));
        tokio::time::sleep(Duration::from_millis(700)).await;
        tx.send(true).expect("shutdown");
        runner.await.expect("task").expect("first run");
    }

    // Second run against the same durable: the backlog must not be replayed.
    shipment_messaging::publish_to_subject(
        &js,
        &created_subject(&prefix),
        "dur-new",
        &payload(99),
        Duration::from_secs(5),
    )
    .await
    .expect("publish after restart");

    // The durable already exists; get it rather than trying to create it again,
    // which is what a restarted process does.
    let consumer = stream
        .get_consumer::<jetstream::consumer::pull::Config>(&durable)
        .await
        .expect("durable consumer still exists");

    let seen = Arc::new(tokio::sync::Mutex::new(Vec::new()));
    let handler = Arc::new(RecordingHandler {
        seen: Arc::clone(&seen),
        delay: Duration::ZERO,
        fail_first_n: AtomicU64::new(0),
    });
    let (tx, rx) = watch::channel(false);
    let runner = tokio::spawn(shipment_messaging::run(consumer, handler, 8, rx));
    tokio::time::sleep(Duration::from_millis(700)).await;
    tx.send(true).expect("shutdown");
    let handled = runner.await.expect("task").expect("second run");

    assert_eq!(
        handled, 1,
        "only the new message is delivered; the acknowledged three are not replayed"
    );
    assert_eq!(seen.lock().await.as_slice(), &["dur-new".to_owned()]);
}
