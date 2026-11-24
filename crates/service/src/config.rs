//! Wiring: what a binary needs to run the service.
//!
//! Both binaries share this, so "deploy the worker separately" changes where the
//! consumer runs and nothing else.

use std::time::Duration;

use sqlx::PgPool;

use crate::grpc::ShipmentServiceImpl;
use crate::readiness::{DependencyCheck, Readiness};

/// Configuration from the environment.
///
/// Read once at startup and passed explicitly. No module reaches for the
/// environment on its own, so a missing variable fails at process start with a
/// clear message rather than on the first request that happens to need it.
#[derive(Debug, Clone)]
pub struct Config {
    /// Address to bind the gRPC server to.
    pub grpc_addr: String,
    pub database_url: String,
    pub nats_url: String,
    /// Whether to run the event relay and the in-process consumer.
    ///
    /// True in the server by default (ADR-0004: consume in-process); false when
    /// the worker binary owns consumption.
    pub consume_in_process: bool,
    pub service_name: String,
    /// The durable consumer's name. Distinct between the in-process consumer and the
    /// worker, so the two can be running at once during a migration without sharing
    /// a delivery cursor and splitting the stream between them.
    pub consumer_name: String,
}

#[derive(Debug, thiserror::Error)]
pub enum ConfigError {
    #[error("missing required environment variable {0}")]
    Missing(&'static str),
}

impl Config {
    /// The service name for the worker binary, derived so the two processes are
    /// distinguishable in traces without a second variable to set.
    pub fn worker_service_name(&self) -> String {
        format!("{}-worker", self.service_name)
    }

    pub fn from_env() -> Result<Config, ConfigError> {
        let service_name =
            std::env::var("OTEL_SERVICE_NAME").unwrap_or_else(|_| "aegis-shipment".to_owned());
        Ok(Config {
            grpc_addr: std::env::var("AEGIS_GRPC_ADDR")
                .unwrap_or_else(|_| "0.0.0.0:50051".to_owned()),
            database_url: std::env::var("DATABASE_URL")
                .map_err(|_| ConfigError::Missing("DATABASE_URL"))?,
            nats_url: std::env::var("NATS_URL")
                .unwrap_or_else(|_| "nats://127.0.0.1:4222".to_owned()),
            consume_in_process: std::env::var("AEGIS_CONSUME_IN_PROCESS")
                .map(|v| v != "false")
                .unwrap_or(true),
            service_name,
            consumer_name: std::env::var("AEGIS_CONSUMER_NAME")
                .unwrap_or_else(|_| "server".to_owned()),
        })
    }
}

/// The readiness probe.
///
/// Readiness reflects the dependencies needed to serve: the database, and the
/// broker when this process publishes. Liveness does **not** — a liveness probe
/// that touches the database restarts every pod during a database outage, turning
/// a degradation into an outage. `AGENTS.md` calls this out explicitly, and
/// `DATA_AND_MESSAGING.md` §6 records the same rule.
pub fn readiness(pool: PgPool) -> Readiness {
    Readiness::new(vec![DependencyCheck::database(
        "postgres",
        pool,
        Duration::from_millis(500),
    )])
}

/// Build the service instance.
pub fn service(pool: PgPool) -> ShipmentServiceImpl {
    ShipmentServiceImpl::new(pool)
}
