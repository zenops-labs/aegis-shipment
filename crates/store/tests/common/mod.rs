//! Shared test harness for the store integration tests.
//!
//! Two pools, deliberately:
//!
//! - `pool` connects as the **runtime role** and is what the code under test
//!   uses. Connecting as an admin would make the DDL-refusal test vacuous and
//!   would hide a missing grant.
//! - `fixtures` connects as the **migration role**, which is the only role that
//!   can clear tables. Test isolation is the harness's problem; the response is
//!   not to hand production a DELETE it must not have.
//!
//! Both URLs are required. A test that silently points at the wrong database is
//! worse than a test that refuses to run.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use serde_json::Value;
use shipment_domain::{NewShipment, Reference, SiteCode};
use sqlx::{PgPool, Row};

pub struct TestDb {
    /// The connection the code under test uses: the runtime role.
    pub pool: PgPool,
    /// A privileged connection used only to reset state between tests.
    fixtures: PgPool,
}

impl TestDb {
    pub async fn from_env() -> TestDb {
        let runtime_url = env_url(
            "AEGIS_TEST_DATABASE_URL",
            "the runtime role (the service's own connection)",
        );
        let fixture_url = env_url(
            "AEGIS_TEST_FIXTURE_DATABASE_URL",
            "a role that can clear tables, normally the migration role",
        );

        let pool = shipment_store::connect_runtime(&runtime_url)
            .await
            .expect("connect as the runtime role");
        let fixtures = sqlx::postgres::PgPoolOptions::new()
            .max_connections(2)
            .connect(&fixture_url)
            .await
            .expect("connect as the fixture role");

        TestDb { pool, fixtures }
    }

    /// Empty the three tables between tests.
    pub async fn reset(&self) {
        sqlx::query("DELETE FROM outbox")
            .execute(&self.fixtures)
            .await
            .expect("clear outbox as the fixture role");
        sqlx::query("DELETE FROM shipment")
            .execute(&self.fixtures)
            .await
            .expect("clear shipment as the fixture role (shipment_event cascades)");
    }

    pub async fn count(&self, table: &str) -> i64 {
        // `table` is not interpolated into SQL. It selects between three fixed
        // statements, because a string-built table name would be exactly the
        // injection pattern this repository forbids.
        let sql = match table {
            "shipment" => "SELECT count(*) AS n FROM shipment",
            "shipment_event" => "SELECT count(*) AS n FROM shipment_event",
            "outbox" => "SELECT count(*) AS n FROM outbox",
            other => panic!("unknown table {other}"),
        };
        let row = sqlx::query(sql)
            .fetch_one(&self.pool)
            .await
            .expect("count query");
        row.try_get("n").expect("count column")
    }
}

fn env_url(name: &str, what_it_must_be: &str) -> String {
    std::env::var(name).unwrap_or_else(|_| {
        panic!(
            "{name} is not set. The integration tests need a real PostgreSQL with \
             migrations/0001 and migrations/0002 applied. {name} must connect as \
             {what_it_must_be}. See tests/README.md."
        )
    })
}

pub fn new_shipment(reference: &str) -> NewShipment {
    NewShipment {
        reference: Reference::parse(reference).expect("valid reference"),
        origin: SiteCode::parse("LHR1").expect("valid site"),
        destination: SiteCode::parse("NYC1").expect("valid site"),
    }
}

pub fn payload_for(new: &NewShipment) -> Value {
    serde_json::json!({
        "shipment_id": uuid::Uuid::new_v4().to_string(),
        "reference": new.reference.as_str(),
        "origin": new.origin.as_str(),
        "destination": new.destination.as_str(),
        "occurred_at": chrono::Utc::now().to_rfc3339(),
    })
}
