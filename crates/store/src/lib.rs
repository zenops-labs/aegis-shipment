//! Schema access. One module per concern.
//!
//! Every query in this crate is a `sqlx::query!`/`query_as!` or a
//! `query(...)` with bind parameters. There is no `format!` around SQL anywhere,
//! and a reviewer should treat any that appears as a build failure.

pub mod error;
pub mod outbox;
pub mod pool;
pub mod shipment;

pub use error::StoreError;
pub use outbox::{OutboxMessage, mark_published, unpublished, unpublished_count};
pub use pool::{
    connect_runtime, connect_runtime_with_acquire_timeout, ensure_tls_or_refuse, requires_tls,
};
pub use shipment::{
    IDEMPOTENCY_CONSTRAINT, WriteOutcome, advance_status, apply_stream_event, create, get,
    list_events, map_event_row, map_shipment_row,
};
