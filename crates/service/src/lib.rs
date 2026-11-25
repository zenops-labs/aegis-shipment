//! The service: gRPC handlers, deadlines, trace propagation, readiness and the
//! consumer wiring both binaries share.

pub mod config;
pub mod consumer;
pub mod deadline;
pub mod error;
pub mod grpc;
pub mod metrics;
pub mod metrics_server;
pub mod readiness;
pub mod telemetry;

pub use config::{Config, ConfigError};
pub use consumer::{ApplyingHandler, RelayConfig, run_consumer, run_relay};
pub use error::ServiceError;
pub use grpc::ShipmentServiceImpl;
pub use readiness::{Readiness, ReadinessReport, liveness};
pub use telemetry::Telemetry;
