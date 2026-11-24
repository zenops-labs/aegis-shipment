//! The gRPC and event shapes.
//!
//! The protobuf is generated from `contracts/proto/`, which is a vendored copy of
//! the canonical contract. Read `docs/CONTRACT_PROVENANCE.md` before changing
//! anything in this crate: the vendored copy is reconstructed, and an event
//! subject or field may not be changed here at all.

pub mod pb {
    tonic::include_proto!("aegis.shipment.v1");
}

pub mod convert;
pub mod event;
mod event_error;
pub mod subject;

pub use event::{CreatedPayload, StatusChangedPayload};
pub use event_error::EventError;
pub use subject::{CONSUMER_DURABLE_PREFIX, DEAD_LETTER_PREFIX, STREAM, Subject};
