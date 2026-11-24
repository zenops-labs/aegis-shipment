//! Subject names, from `DATA_AND_MESSAGING.md` §3.
//!
//! These are contract. The `.v1` suffix is the major version, and adding the
//! stream name or the dead-letter prefix in front of it does not change it.
//! Changing any string here requires a contract PR in `aegis-project` first.

/// The single stream that carries both subjects.
///
/// One stream rather than two because the worker consumes both in one order per
/// shipment, and JetStream orders within a stream. Two streams would give two
/// independent orders and a created event could arrive after a status change.
pub const STREAM: &str = "AEGIS_SHIPMENT";

/// Durable consumer names share this prefix so a listing can find them.
pub const CONSUMER_DURABLE_PREFIX: &str = "aegis-shipment";

/// Prefix for dead-lettered messages. The original subject is appended, so a
/// message on `aegis.shipment.created.v1` that exhausts its deliveries lands on
/// `aegis.shipment.dlq.aegis.shipment.created.v1`.
pub const DEAD_LETTER_PREFIX: &str = "aegis.shipment.dlq.";

/// The two event subjects this service produces.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Subject {
    ShipmentCreated,
    ShipmentStatusChanged,
}

impl Subject {
    pub const fn as_str(self) -> &'static str {
        match self {
            Subject::ShipmentCreated => "aegis.shipment.created.v1",
            Subject::ShipmentStatusChanged => "aegis.shipment.status_changed.v1",
        }
    }

    /// The subject a message lands on after `max_deliver` failed deliveries.
    pub fn dead_letter(self) -> String {
        format!("{DEAD_LETTER_PREFIX}{}", self.as_str())
    }

    pub fn parse(value: &str) -> Option<Subject> {
        match value {
            "aegis.shipment.created.v1" => Some(Subject::ShipmentCreated),
            "aegis.shipment.status_changed.v1" => Some(Subject::ShipmentStatusChanged),
            _ => None,
        }
    }

    /// The `type` column value in `shipment_event`, which is also the event
    /// schema's identity. Lower case with an underscore, matching the design
    /// document's event names.
    pub const fn event_type(self) -> shipment_domain::EventType {
        match self {
            Subject::ShipmentCreated => shipment_domain::EventType::Created,
            Subject::ShipmentStatusChanged => shipment_domain::EventType::StatusChanged,
        }
    }

    pub fn from_event_type(event_type: shipment_domain::EventType) -> Subject {
        match event_type {
            shipment_domain::EventType::Created => Subject::ShipmentCreated,
            shipment_domain::EventType::StatusChanged => Subject::ShipmentStatusChanged,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Pinned literally. If someone edits a subject string to "tidy" it, this
    /// test fails, because the subjects are a cross-repository contract and not
    /// local naming.
    #[test]
    fn subjects_are_exactly_the_contract_strings() {
        assert_eq!(
            Subject::ShipmentCreated.as_str(),
            "aegis.shipment.created.v1"
        );
        assert_eq!(
            Subject::ShipmentStatusChanged.as_str(),
            "aegis.shipment.status_changed.v1"
        );
    }

    #[test]
    fn subject_strings_round_trip() {
        for subject in [Subject::ShipmentCreated, Subject::ShipmentStatusChanged] {
            assert_eq!(Subject::parse(subject.as_str()), Some(subject));
        }
    }

    #[test]
    fn near_miss_subjects_are_not_accepted() {
        for value in [
            "aegis.shipment.created",
            "aegis.shipment.created.v2",
            "aegis.shipment.Created.v1",
            "aegis.shipment.status-changed.v1",
            "",
        ] {
            assert_eq!(Subject::parse(value), None, "{value:?}");
        }
    }

    #[test]
    fn dead_letter_subject_keeps_the_original() {
        assert_eq!(
            Subject::ShipmentCreated.dead_letter(),
            "aegis.shipment.dlq.aegis.shipment.created.v1"
        );
    }

    #[test]
    fn event_type_mapping_round_trips() {
        for subject in [Subject::ShipmentCreated, Subject::ShipmentStatusChanged] {
            assert_eq!(Subject::from_event_type(subject.event_type()), subject);
        }
    }
}
