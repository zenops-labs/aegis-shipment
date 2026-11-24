//! Conversions between the storage model and the protobuf shapes.
//!
//! Kept in one module so a change to either side is a change in one place.

use chrono::{DateTime, Utc};
use shipment_domain::{Shipment, ShipmentEvent, Status};

use crate::pb;

pub fn timestamp_to_wire(value: DateTime<Utc>) -> String {
    // RFC 3339 with nanosecond precision, UTC. The contract does not pin a
    // precision; milliseconds would lose ordering information the timeline uses.
    value.to_rfc3339_opts(chrono::SecondsFormat::Nanos, true)
}

pub fn shipment_to_wire(shipment: &Shipment) -> pb::Shipment {
    pb::Shipment {
        id: shipment.id.to_string(),
        reference: shipment.reference.clone(),
        origin: shipment.origin.clone(),
        destination: shipment.destination.clone(),
        status: shipment.status.as_db_str().to_owned(),
        created_at: timestamp_to_wire(shipment.created_at),
        updated_at: timestamp_to_wire(shipment.updated_at),
    }
}

pub fn event_to_wire(event: &ShipmentEvent) -> pb::ShipmentEvent {
    pb::ShipmentEvent {
        id: event.id.to_string(),
        shipment_id: event.shipment_id.to_string(),
        // `type` is a Rust keyword; prost keeps the proto name as a raw identifier.
        r#type: event.event_type.as_db_str().to_owned(),
        payload: event.payload.to_string(),
        occurred_at: timestamp_to_wire(event.occurred_at),
        recorded_at: timestamp_to_wire(event.recorded_at),
        idempotency_key: event.idempotency_key.clone(),
    }
}

pub fn status_to_wire(status: Status) -> &'static str {
    status.as_db_str()
}
