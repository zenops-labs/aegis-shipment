//! The shipment aggregate and the append-only tracking event.

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::Status;

/// Coarse site code, for example `LHR1`. Synthetic, never a real address.
///
/// Validated only for shape. `DATA_AND_MESSAGING.md` §1 rules out addresses
/// beyond coarse site codes, so this deliberately does not try to model
/// geography.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct SiteCode(String);

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum SiteCodeError {
    #[error("site code must be 1 to 8 characters of A-Z or 0-9, got {0:?}")]
    Invalid(String),
}

impl SiteCode {
    pub const MAX_LEN: usize = 8;

    pub fn parse(value: &str) -> Result<SiteCode, SiteCodeError> {
        let ok = !value.is_empty()
            && value.len() <= Self::MAX_LEN
            && value
                .bytes()
                .all(|b| b.is_ascii_uppercase() || b.is_ascii_digit());
        if ok {
            Ok(SiteCode(value.to_owned()))
        } else {
            Err(SiteCodeError::Invalid(value.to_owned()))
        }
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

/// Opaque, unique, human-quotable reference. Not derived from anything.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct Reference(String);

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum ReferenceError {
    #[error("reference must be 4 to 64 characters of A-Z, a-z, 0-9 or '-', got {0:?}")]
    Invalid(String),
}

impl Reference {
    pub const MIN_LEN: usize = 4;
    pub const MAX_LEN: usize = 64;

    pub fn parse(value: &str) -> Result<Reference, ReferenceError> {
        let ok = (Self::MIN_LEN..=Self::MAX_LEN).contains(&value.len())
            && value
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b == b'-');
        if ok {
            Ok(Reference(value.to_owned()))
        } else {
            Err(ReferenceError::Invalid(value.to_owned()))
        }
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

/// The caller's idempotency key. Unique per event in the schema, so replaying a
/// delivery cannot insert a second row.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct IdempotencyKey(String);

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum IdempotencyKeyError {
    #[error("idempotency key must be 1 to 200 visible ASCII characters, got {0:?}")]
    Invalid(String),
}

impl IdempotencyKey {
    pub const MAX_LEN: usize = 200;

    pub fn parse(value: &str) -> Result<IdempotencyKey, IdempotencyKeyError> {
        let ok = !value.is_empty()
            && value.len() <= Self::MAX_LEN
            && value.bytes().all(|b| (b'!'..=b'~').contains(&b));
        if ok {
            Ok(IdempotencyKey(value.to_owned()))
        } else {
            Err(IdempotencyKeyError::Invalid(value.to_owned()))
        }
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

/// What a caller supplies to create a shipment.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NewShipment {
    pub reference: Reference,
    pub origin: SiteCode,
    pub destination: SiteCode,
}

/// A shipment as stored.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Shipment {
    pub id: Uuid,
    pub reference: String,
    pub origin: String,
    pub destination: String,
    pub status: Status,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

/// The type of a tracking event. The two values are the two event subjects in
/// `DATA_AND_MESSAGING.md` §3; there is no third.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum EventType {
    Created,
    StatusChanged,
}

impl EventType {
    pub const fn as_db_str(self) -> &'static str {
        match self {
            EventType::Created => "created",
            EventType::StatusChanged => "status_changed",
        }
    }

    pub fn from_db_str(value: &str) -> Option<EventType> {
        match value {
            "created" => Some(EventType::Created),
            "status_changed" => Some(EventType::StatusChanged),
            _ => None,
        }
    }
}

/// One row of the append-only tracking timeline.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ShipmentEvent {
    pub id: Uuid,
    pub shipment_id: Uuid,
    pub event_type: EventType,
    pub payload: serde_json::Value,
    pub occurred_at: DateTime<Utc>,
    pub recorded_at: DateTime<Utc>,
    pub idempotency_key: String,
}
