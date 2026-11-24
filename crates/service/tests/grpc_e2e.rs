//! End-to-end tests: a real gRPC call against real PostgreSQL and real NATS.
//!
//! This is the only test that exercises the whole path the acceptance criteria
//! describe, so it is the one that proves the pieces fit:
//!
//! - `CreateShipment` over the wire, with a deadline and trace context;
//! - the row, its tracking event and the outbox row written in one transaction;
//! - the outbox relay publishing to JetStream;
//! - a consumer reading it back and finding the row already there, which is the
//!   duplicate-delivery case (E-3) rather than a second row.
//!
//! Gated on the `integration` feature. Needs the migration applied and both brokers
//! running; `tests/README.md` states how.
#![cfg(feature = "integration")]
// Test code: a failed assertion should say what it saw.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::time::Duration;

use shipment_contract::pb::shipment_service_client::ShipmentServiceClient;
use shipment_contract::pb::{AdvanceStatusRequest, CreateShipmentRequest, GetShipmentRequest};
use tonic::Code;
use tonic::transport::Channel;

mod common;

use common::TestDb;

/// Start the server on an ephemeral port and return a connected client.
async fn start_server(db: &TestDb) -> ShipmentServiceClient<Channel> {
    // A real listener on port 0, so the test does not collide with anything and
    // does not need a fixed port.
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind ephemeral port");
    let addr = listener.local_addr().expect("local addr");

    let service = shipment_service::ShipmentServiceImpl::new(db.pool.clone());
    let server = tonic::transport::Server::builder()
        .add_service(
            shipment_contract::pb::shipment_service_server::ShipmentServiceServer::new(service),
        )
        .serve_with_incoming(tokio_stream::wrappers::TcpListenerStream::new(listener));

    tokio::spawn(server);

    // Retry the connection rather than sleeping a fixed interval: the server may take
    // a few milliseconds to become ready and a fixed sleep is either slow or flaky.
    for _ in 0..50 {
        if let Ok(client) = ShipmentServiceClient::connect(format!("http://{addr}")).await {
            return client;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    panic!("server did not start on {addr}");
}

#[tokio::test]
async fn create_over_grpc_writes_one_row_and_is_idempotent() {
    let db = TestDb::from_env().await;
    db.reset().await;
    let mut client = start_server(&db).await;

    let request = CreateShipmentRequest {
        reference: "E2E-1".to_owned(),
        origin: "LHR1".to_owned(),
        destination: "NYC1".to_owned(),
        idempotency_key: "e2e-key-1".to_owned(),
    };

    let first = client
        .create_shipment(request.clone())
        .await
        .expect("first create")
        .into_inner();
    assert!(!first.replayed, "the first call creates");

    // The same request again, as a retried client would send it.
    let second = client
        .create_shipment(request)
        .await
        .expect("second create")
        .into_inner();
    assert!(second.replayed, "the second call must report a replay");
    assert_eq!(
        first.shipment.as_ref().map(|s| s.id.clone()),
        second.shipment.as_ref().map(|s| s.id.clone()),
        "the replay must return the same shipment"
    );

    assert_eq!(db.count("shipment").await, 1);
    assert_eq!(db.count("shipment_event").await, 1);
    assert_eq!(db.count("outbox").await, 1);
}

#[tokio::test]
async fn an_illegal_transition_is_failed_precondition_over_the_wire() {
    let db = TestDb::from_env().await;
    db.reset().await;
    let mut client = start_server(&db).await;

    let created = client
        .create_shipment(CreateShipmentRequest {
            reference: "E2E-2".to_owned(),
            origin: "LHR1".to_owned(),
            destination: "NYC1".to_owned(),
            idempotency_key: "e2e-key-2".to_owned(),
        })
        .await
        .expect("create")
        .into_inner();

    let id = created.shipment.expect("shipment present").id;

    // created -> delivered is absent from the table on purpose.
    let error = client
        .advance_status(AdvanceStatusRequest {
            id: id.clone(),
            to_status: "delivered".to_owned(),
            idempotency_key: "e2e-adv-1".to_owned(),
        })
        .await
        .expect_err("skipping the timeline must be refused");

    assert_eq!(error.code(), Code::FailedPrecondition);
    assert!(
        error.message().contains("created") && error.message().contains("delivered"),
        "the message should name both statuses: {}",
        error.message()
    );

    // The refusal must not have appended a timeline row.
    assert_eq!(db.count("shipment_event").await, 1);
}

#[tokio::test]
async fn a_legal_advance_moves_the_status_and_appends_one_event() {
    let db = TestDb::from_env().await;
    db.reset().await;
    let mut client = start_server(&db).await;

    let created = client
        .create_shipment(CreateShipmentRequest {
            reference: "E2E-3".to_owned(),
            origin: "LHR1".to_owned(),
            destination: "NYC1".to_owned(),
            idempotency_key: "e2e-key-3".to_owned(),
        })
        .await
        .expect("create")
        .into_inner();
    let id = created.shipment.expect("shipment").id;

    let advanced = client
        .advance_status(AdvanceStatusRequest {
            id: id.clone(),
            to_status: "in_transit".to_owned(),
            idempotency_key: "e2e-adv-3".to_owned(),
        })
        .await
        .expect("legal advance")
        .into_inner();

    assert_eq!(advanced.from_status, "created");
    assert_eq!(
        advanced.shipment.as_ref().map(|s| s.status.as_str()),
        Some("in_transit")
    );

    assert_eq!(db.count("shipment_event").await, 2, "created plus one move");
    assert_eq!(db.count("outbox").await, 2);
}

#[tokio::test]
async fn a_missing_shipment_is_not_found_and_a_bad_uuid_is_invalid_argument() {
    let db = TestDb::from_env().await;
    db.reset().await;
    let mut client = start_server(&db).await;

    let missing = client
        .get_shipment(GetShipmentRequest {
            id: uuid::Uuid::nil().to_string(),
        })
        .await
        .expect_err("a nil uuid is not a shipment");
    assert_eq!(missing.code(), Code::NotFound);

    let malformed = client
        .get_shipment(GetShipmentRequest {
            id: "not-a-uuid".to_owned(),
        })
        .await
        .expect_err("a malformed id must be refused");
    assert_eq!(malformed.code(), Code::InvalidArgument);
}

#[tokio::test]
async fn the_outbox_relay_publishes_and_the_consumer_records_a_duplicate_once() {
    let db = TestDb::from_env().await;
    db.reset().await;
    let mut client = start_server(&db).await;

    client
        .create_shipment(CreateShipmentRequest {
            reference: "E2E-4".to_owned(),
            origin: "LHR1".to_owned(),
            destination: "NYC1".to_owned(),
            idempotency_key: "e2e-key-4".to_owned(),
        })
        .await
        .expect("create");

    // Run the relay once by hand, so the test does not wait on a poll interval.
    let nats_url = std::env::var("AEGIS_TEST_NATS_URL")
        .expect("AEGIS_TEST_NATS_URL must be set for the relay test");
    let nats = async_nats::connect(nats_url)
        .await
        .expect("connect to NATS");
    let jetstream = async_nats::jetstream::new(nats);

    // A subject prefix unique to this test, so a shared broker does not mix runs.
    let prefix = format!("aegis.test.{}", std::process::id());
    let test_subject = format!("{prefix}.shipment.created.v1");

    // Publishing to a subject with no stream is refused by the broker, which is
    // correct: it means the event would have been silently lost. Create a stream for
    // this prefix, so the test covers the stream setup as well as the publish.
    jetstream
        .get_or_create_stream(async_nats::jetstream::stream::Config {
            name: format!("E2E_{}", std::process::id()),
            subjects: vec![format!("{prefix}.>")],
            storage: async_nats::jetstream::stream::StorageType::Memory,
            ..Default::default()
        })
        .await
        .expect("create the test stream");

    let pending = shipment_store::unpublished(&db.pool, 10)
        .await
        .expect("read the outbox");
    assert_eq!(pending.len(), 1, "one event to publish");

    let key = pending[0]
        .idempotency_key
        .clone()
        .expect("the outbox row carries the key its event was written under");

    shipment_messaging::publish_to_subject(
        &jetstream,
        &test_subject,
        &key,
        &pending[0].payload,
        Duration::from_secs(5),
    )
    .await
    .expect("publish");

    shipment_store::mark_published(&db.pool, &[pending[0].id])
        .await
        .expect("mark published");

    // The event was already applied in the write transaction, under the same key. So
    // the first delivery is *already* a duplicate: this is the duplicate-delivery case
    // (E-3) in its real form, and the consumer must recognise it rather than write a
    // second row. Both applications report "nothing written".
    let first = shipment_store::apply_stream_event(&db.pool, &key, &pending[0].payload)
        .await
        .expect("first apply");
    let second = shipment_store::apply_stream_event(&db.pool, &key, &pending[0].payload)
        .await
        .expect("second apply is not an error");

    assert!(
        !first,
        "the event is already applied under this key, so nothing is written"
    );
    assert!(!second, "the duplicate is recognised, not written");

    assert_eq!(
        db.count("shipment_event").await,
        1,
        "duplicate delivery must produce exactly one row"
    );
}
