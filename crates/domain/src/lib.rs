//! The shipment domain: the model, the transition table and typed errors.
//!
//! This crate has no I/O, no async and no database types. That is deliberate:
//! the transition table is the rule the REST edge is forbidden from duplicating
//! (`DATA_AND_MESSAGING.md` §2), so it must be testable without infrastructure
//! and usable from both binaries.

mod model;
mod status;

pub use model::{
    EventType, IdempotencyKey, IdempotencyKeyError, NewShipment, Reference, ReferenceError,
    Shipment, ShipmentEvent, SiteCode, SiteCodeError,
};
pub use status::{
    Status, TRANSITIONS, Transition, TransitionApplied, TransitionError, transition,
    transition_by_name,
};
