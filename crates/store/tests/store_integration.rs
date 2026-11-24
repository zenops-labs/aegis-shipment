//! Integration tests for the store against a real PostgreSQL.
//!
//! A mock would prove nothing here. The behaviour that matters is the behaviour
//! of the *database*: a unique constraint rejecting the second insert, and a
//! transaction rolling back all three writes together. An in-memory double would
//! test this repository's opinion of those rules, not the rules.
//!
//! Gated on the `integration` feature so the default `cargo test` neither needs
//! infrastructure nor passes by skipping. Run with:
//!
//! ```bash
//! cargo test --features integration -p shipment-store
//! ```
//!
//! Needs `AEGIS_TEST_DATABASE_URL` pointing at a database where the migrations
//! have been applied. `tests/README.md` states how to start one.
#![cfg(feature = "integration")]
// Test code: a failed assertion should name what it saw.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

mod common;

use chrono::Utc;
use common::{TestDb, new_shipment, payload_for};
use shipment_domain::{Status, transition};

#[tokio::test]
async fn migrations_are_applied_and_the_runtime_role_has_no_ddl_rights() {
    let db = TestDb::from_env().await;
    db.reset().await;

    // The runtime role must not be able to create a table. If it can, the
    // role separation is documentation.
    let result = sqlx::query("CREATE TABLE must_not_exist (id int)")
        .execute(&db.pool)
        .await;
    assert!(
        result.is_err(),
        "runtime role was able to run DDL; migrations/0002 was not applied or the 
         test connected as an admin role"
    );

    let err = result.unwrap_err().to_string();
    assert!(
        err.contains("permission denied"),
        "expected a permission error, got: {err}"
    );
}

#[tokio::test]
async fn create_then_get_round_trips() {
    let db = TestDb::from_env().await;
    db.reset().await;

    let new = new_shipment("REF-RT-1");
    let occurred_at = Utc::now();
    let payload = payload_for(&new);

    let outcome = shipment_store::create(
        &db.pool,
        &new,
        "rt-key-1",
        |_id| Ok(payload.clone()),
        occurred_at,
    )
    .await
    .expect("create succeeds");
    assert!(!outcome.replayed);
    assert_eq!(outcome.shipment.status, Status::Created);

    let fetched = shipment_store::get(&db.pool, outcome.shipment.id)
        .await
        .expect("get succeeds")
        .expect("shipment exists");
    assert_eq!(fetched.reference, new.reference.as_str());
    assert_eq!(fetched.origin, new.origin.as_str());
}

#[tokio::test]
async fn replaying_a_create_writes_nothing_second_time() {
    let db = TestDb::from_env().await;
    db.reset().await;

    let new = new_shipment("REF-IDEM-1");
    let occurred_at = Utc::now();
    let payload = payload_for(&new);

    let first = shipment_store::create(
        &db.pool,
        &new,
        "same-key",
        |_id| Ok(payload.clone()),
        occurred_at,
    )
    .await
    .expect("first create");
    let second = shipment_store::create(
        &db.pool,
        &new,
        "same-key",
        |_id| Ok(payload.clone()),
        occurred_at,
    )
    .await
    .expect("second create");

    assert!(second.replayed, "the second create must report a replay");
    assert_eq!(first.shipment.id, second.shipment.id);
    assert_eq!(db.count("shipment").await, 1);
    assert_eq!(db.count("shipment_event").await, 1);
    assert_eq!(db.count("outbox").await, 1);
}

#[tokio::test]
async fn concurrent_creates_with_the_same_key_produce_one_row() {
    let db = TestDb::from_env().await;
    db.reset().await;

    let new = new_shipment("REF-RACE-1");
    let occurred_at = Utc::now();
    let payload = payload_for(&new);

    // Eight callers race on one key. The unique constraint, not application
    // logic, decides; so exactly one insert wins and the rest read it back.
    let mut handles = Vec::new();
    for _ in 0..8 {
        let pool = db.pool.clone();
        let new = new.clone();
        let payload = payload.clone();
        handles.push(tokio::spawn(async move {
            shipment_store::create(
                &pool,
                &new,
                "race-key",
                |_id| Ok(payload.clone()),
                occurred_at,
            )
            .await
        }));
    }

    let mut created = 0;
    let mut replayed = 0;
    for handle in handles {
        match handle.await.expect("task did not panic") {
            Ok(outcome) => {
                if outcome.replayed {
                    replayed += 1;
                } else {
                    created += 1;
                }
            }
            Err(e) => panic!("a concurrent create failed: {e}"),
        }
    }

    assert_eq!(created, 1, "exactly one caller creates the shipment");
    assert_eq!(replayed, 7, "the rest are replays");
    assert_eq!(db.count("shipment").await, 1);
    assert_eq!(db.count("shipment_event").await, 1);
}

#[tokio::test]
async fn advance_status_is_idempotent_and_appends_one_event() {
    let db = TestDb::from_env().await;
    db.reset().await;

    let new = new_shipment("REF-ADV-1");
    let created = shipment_store::create(
        &db.pool,
        &new,
        "adv-create",
        |_id| Ok(payload_for(&new)),
        Utc::now(),
    )
    .await
    .expect("create");

    let applied =
        transition(Status::Created, Status::InTransit).expect("created -> in_transit is legal");
    let payload = serde_json::json!({
        "shipment_id": created.shipment.id.to_string(),
        "from": applied.from.as_db_str(),
        "to": applied.to.as_db_str(),
        "occurred_at": Utc::now().to_rfc3339(),
    });

    let first = shipment_store::advance_status(
        &db.pool,
        created.shipment.id,
        Status::Created,
        Status::InTransit,
        "adv-key",
        &payload,
        Utc::now(),
    )
    .await
    .expect("first advance");
    assert!(!first.replayed);
    assert_eq!(first.shipment.status, Status::InTransit);

    // Same key again: no second timeline row, no second outbox row.
    let second = shipment_store::advance_status(
        &db.pool,
        created.shipment.id,
        Status::Created,
        Status::InTransit,
        "adv-key",
        &payload,
        Utc::now(),
    )
    .await
    .expect("replayed advance");
    assert!(second.replayed);

    assert_eq!(db.count("shipment_event").await, 2, "created plus one move");
    assert_eq!(db.count("outbox").await, 2);
}

#[tokio::test]
async fn a_concurrent_advance_is_refused_rather_than_skipping_a_state() {
    let db = TestDb::from_env().await;
    db.reset().await;

    let new = new_shipment("REF-RACE-2");
    let created = shipment_store::create(
        &db.pool,
        &new,
        "race-adv-create",
        |_id| Ok(payload_for(&new)),
        Utc::now(),
    )
    .await
    .expect("create");

    // Both callers read `created` and both try to move to in_transit, each with
    // its own idempotency key. The conditional UPDATE means only one wins; the
    // other must see TransitionRace, not a second successful move.
    let payload = serde_json::json!({
        "shipment_id": created.shipment.id.to_string(),
        "from": "created",
        "to": "in_transit",
        "occurred_at": Utc::now().to_rfc3339(),
    });

    let pool_a = db.pool.clone();
    let pool_b = db.pool.clone();
    let id = created.shipment.id;
    let p_a = payload.clone();
    let p_b = payload.clone();

    let (a, b) = tokio::join!(
        async move {
            shipment_store::advance_status(
                &pool_a,
                id,
                Status::Created,
                Status::InTransit,
                "race-adv-a",
                &p_a,
                Utc::now(),
            )
            .await
        },
        async move {
            shipment_store::advance_status(
                &pool_b,
                id,
                Status::Created,
                Status::InTransit,
                "race-adv-b",
                &p_b,
                Utc::now(),
            )
            .await
        }
    );

    let successes = [&a, &b].iter().filter(|r| r.is_ok()).count();
    let races = [&a, &b]
        .iter()
        .filter(|r| matches!(r, Err(shipment_store::StoreError::TransitionRace { .. })))
        .count();

    assert_eq!(successes, 1, "only one advance may win: a={a:?} b={b:?}");
    assert_eq!(races, 1, "the loser is a transition race: a={a:?} b={b:?}");
    assert_eq!(db.count("shipment_event").await, 2);
}

#[tokio::test]
async fn the_outbox_holds_one_row_per_event_and_marks_published() {
    let db = TestDb::from_env().await;
    db.reset().await;

    let new = new_shipment("REF-OUTBOX-1");
    shipment_store::create(
        &db.pool,
        &new,
        "outbox-key",
        |_id| Ok(payload_for(&new)),
        Utc::now(),
    )
    .await
    .expect("create");

    let pending = shipment_store::unpublished(&db.pool, 10)
        .await
        .expect("read outbox");
    assert_eq!(pending.len(), 1);
    assert_eq!(pending[0].subject, "aegis.shipment.created.v1");

    let marked = shipment_store::mark_published(&db.pool, &[pending[0].id])
        .await
        .expect("mark published");
    assert_eq!(marked, 1);

    // Marking again is a no-op, not an error.
    let again = shipment_store::mark_published(&db.pool, &[pending[0].id])
        .await
        .expect("mark published again");
    assert_eq!(again, 0);

    let count = shipment_store::unpublished_count(&db.pool)
        .await
        .expect("count");
    assert_eq!(count, 0);
}

#[tokio::test]
async fn list_events_pages_newest_first_without_repeating() {
    let db = TestDb::from_env().await;
    db.reset().await;

    let new = new_shipment("REF-PAGE-1");
    let created = shipment_store::create(
        &db.pool,
        &new,
        "page-create",
        |_id| Ok(payload_for(&new)),
        Utc::now(),
    )
    .await
    .expect("create");
    let id = created.shipment.id;

    let payload = serde_json::json!({
        "shipment_id": id.to_string(),
        "from": "created",
        "to": "in_transit",
        "occurred_at": Utc::now().to_rfc3339(),
    });
    shipment_store::advance_status(
        &db.pool,
        id,
        Status::Created,
        Status::InTransit,
        "page-adv",
        &payload,
        Utc::now(),
    )
    .await
    .expect("advance");

    let first_page = shipment_store::list_events(&db.pool, id, 1, None)
        .await
        .expect("first page");
    assert_eq!(first_page.len(), 1);

    let cursor = (first_page[0].recorded_at, first_page[0].id);
    let second_page = shipment_store::list_events(&db.pool, id, 1, Some(cursor))
        .await
        .expect("second page");
    assert_eq!(second_page.len(), 1);
    assert_ne!(
        first_page[0].id, second_page[0].id,
        "a keyset page must not repeat a row"
    );
    assert!(
        second_page[0].recorded_at <= first_page[0].recorded_at,
        "newest first"
    );

    let third_page = shipment_store::list_events(
        &db.pool,
        id,
        1,
        Some((second_page[0].recorded_at, second_page[0].id)),
    )
    .await
    .expect("third page");
    assert!(third_page.is_empty(), "no rows left");
}
