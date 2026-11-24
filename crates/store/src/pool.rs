//! The connection pool.
//!
//! Bounded and impatient, per `DATA_AND_MESSAGING.md` §6: max 10 connections and
//! a 2 s acquire timeout. The timeout matters as much as the size. Without it a
//! saturated pool turns into requests queued past their own deadline, which is a
//! latency spike that looks like a database problem and is not.

use std::time::Duration;

use sqlx::PgPool;
use sqlx::postgres::PgPoolOptions;

pub const DEFAULT_MAX_CONNECTIONS: u32 = 10;
pub const DEFAULT_ACQUIRE_TIMEOUT: Duration = Duration::from_secs(2);

/// Connect as the runtime role. Readiness calls this, so it must fail rather
/// than hang when the database is unavailable.
pub async fn connect_runtime(database_url: &str) -> Result<PgPool, sqlx::Error> {
    connect_runtime_with_acquire_timeout(database_url, DEFAULT_ACQUIRE_TIMEOUT).await
}

pub async fn connect_runtime_with_acquire_timeout(
    database_url: &str,
    acquire_timeout: Duration,
) -> Result<PgPool, sqlx::Error> {
    PgPoolOptions::new()
        .max_connections(DEFAULT_MAX_CONNECTIONS)
        .acquire_timeout(acquire_timeout)
        // One statement at a time per connection keeps a slow query from holding
        // several pool slots and is the default; stated so it is not changed
        // without thought.
        .connect(database_url)
        .await
}
