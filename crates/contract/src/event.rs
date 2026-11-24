//! Event payloads, matching `contracts/events/*.json`.
//!
//! These are the bytes on the wire. The schema files are the contract; this
//! module is one implementation of them, and `tests/contract.rs` checks the two
//! against each other. A field may be added here only after the schema gains it.
//!
//! `deny_unknown_fields` is deliberate on both: a consumer that silently ignores
//! a field it does not understand is how a schema change goes unnoticed.

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::event_error::EventError;

/// `aegis.shipment.created.v1`
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CreatedPayload {
    pub shipment_id: Uuid,
    pub reference: String,
    pub origin: String,
    pub destination: String,
    pub occurred_at: DateTime<Utc>,
}

/// `aegis.shipment.status_changed.v1`
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct StatusChangedPayload {
    pub shipment_id: Uuid,
    pub from: String,
    pub to: String,
    pub occurred_at: DateTime<Utc>,
}

impl StatusChangedPayload {
    /// The `from -> to` move must be one the transition table allows. An event
    /// describing an illegal move can only come from a bug or a forged message,
    /// and the consumer refuses to record it either way.
    ///
    /// An unknown status stays a distinct error from an illegal move: the first
    /// means the producer is out of step with the contract, the second means it
    /// sent a move the domain refuses. Collapsing them loses that distinction at
    /// exactly the point where it matters for diagnosis.
    pub fn validate(&self) -> Result<(), EventError> {
        use shipment_domain::TransitionError;
        shipment_domain::transition_by_name(
            shipment_domain::Status::from_db_str(&self.from)
                .ok_or_else(|| EventError::UnknownStatus(self.from.clone()))?,
            &self.to,
        )
        .map(|_| ())
        .map_err(|e| match e {
            TransitionError::UnknownStatus(value) => EventError::UnknownStatus(value),
            TransitionError::Illegal { .. } => EventError::IllegalTransition(e.to_string()),
        })
    }
}

impl CreatedPayload {
    pub fn validate(&self) -> Result<(), EventError> {
        if self.reference.is_empty() {
            return Err(EventError::EmptyField("reference"));
        }
        if self.origin.is_empty() {
            return Err(EventError::EmptyField("origin"));
        }
        if self.destination.is_empty() {
            return Err(EventError::EmptyField("destination"));
        }
        Ok(())
    }
}
