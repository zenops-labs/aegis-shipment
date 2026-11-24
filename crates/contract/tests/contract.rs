//! Contract tests: the Rust event types against the vendored JSON schemas.
//!
//! These do not use an integration environment - they read the schema files and
//! compare. That is the point: when the canonical contract lands and the schema
//! changes, this test fails locally, before an image is built.

// Test code, not a request path: a failing assertion should say what it saw.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use chrono::{TimeZone, Utc};
use shipment_contract::{CreatedPayload, EventError, StatusChangedPayload};
use uuid::Uuid;

fn schema_path(name: &str) -> std::path::PathBuf {
    std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../contracts/events")
        .join(name)
}

fn load_schema(name: &str) -> serde_json::Value {
    let path = schema_path(name);
    let raw = std::fs::read_to_string(&path)
        .unwrap_or_else(|e| panic!("cannot read schema {}: {e}", path.display()));
    serde_json::from_str(&raw)
        .unwrap_or_else(|e| panic!("schema {} is not valid JSON: {e}", path.display()))
}

fn sample_id() -> Uuid {
    Uuid::nil()
}

fn created() -> CreatedPayload {
    CreatedPayload {
        shipment_id: sample_id(),
        reference: "AB-1234".to_owned(),
        origin: "LHR1".to_owned(),
        destination: "NYC1".to_owned(),
        occurred_at: Utc
            .with_ymd_and_hms(2026, 11, 24, 12, 0, 0)
            .single()
            .unwrap_or_default(),
    }
}

fn status_changed() -> StatusChangedPayload {
    StatusChangedPayload {
        shipment_id: sample_id(),
        from: "created".to_owned(),
        to: "in_transit".to_owned(),
        occurred_at: Utc
            .with_ymd_and_hms(2026, 11, 24, 12, 0, 0)
            .single()
            .unwrap_or_default(),
    }
}

/// Every property the Rust type serialises must be declared in the schema, and
/// every required schema property must be present. This is the check that stops
/// the two drifting in either direction.
fn assert_matches_schema(
    value: &serde_json::Value,
    schema: &serde_json::Value,
) -> Result<(), String> {
    let obj = value.as_object().ok_or("payload is not an object")?;
    let props = schema["properties"]
        .as_object()
        .ok_or("schema has no properties")?;
    let required: Vec<&str> = schema["required"]
        .as_array()
        .ok_or("schema has no required list")?
        .iter()
        .filter_map(|v| v.as_str())
        .collect();

    for key in obj.keys() {
        if !props.contains_key(key) {
            return Err(format!("payload field `{key}` is not in the schema"));
        }
    }
    for key in required {
        if !obj.contains_key(key) {
            return Err(format!("required field `{key}` is missing"));
        }
    }

    // Enum fields must carry a value the schema allows.
    for (key, spec) in props {
        let Some(allowed) = spec
            .get("enum")
            .or_else(|| spec.get("$comment").map(|_| &serde_json::Value::Null))
            .and_then(|v| v.as_array())
        else {
            continue;
        };
        if let Some(actual) = obj.get(key)
            && !allowed.contains(actual)
        {
            return Err(format!("field `{key}` value {actual} is not in the enum"));
        }
    }
    Ok(())
}

#[test]
fn created_payload_matches_the_schema() {
    let schema = load_schema("aegis.shipment.created.v1.json");
    let value = serde_json::to_value(created()).expect("serialises");
    if let Err(e) = assert_matches_schema(&value, &schema) {
        panic!("created payload does not match the schema: {e}");
    }
}

#[test]
fn status_changed_payload_matches_the_schema() {
    let schema = load_schema("aegis.shipment.status_changed.v1.json");
    let value = serde_json::to_value(status_changed()).expect("serialises");
    if let Err(e) = assert_matches_schema(&value, &schema) {
        panic!("status_changed payload does not match the schema: {e}");
    }
}

#[test]
fn an_undeclared_field_is_rejected_on_deserialisation() {
    // A consumer that ignores an unknown field is how a schema change slips
    // through. deny_unknown_fields turns it into a loud failure.
    let raw = r#"{"shipment_id":"00000000-0000-0000-0000-000000000000",
                 "reference":"AB-1234","origin":"LHR1","destination":"NYC1",
                 "occurred_at":"2026-11-24T12:00:00Z","surprise":true}"#;
    let parsed: Result<CreatedPayload, _> = serde_json::from_str(raw);
    assert!(parsed.is_err(), "unknown field must be rejected");
}

#[test]
fn an_unknown_status_in_an_event_is_rejected() {
    let mut payload = status_changed();
    payload.to = "teleported".to_owned();
    assert_eq!(
        payload.validate(),
        Err(EventError::UnknownStatus("teleported".to_owned()))
    );
}

#[test]
fn an_event_describing_an_illegal_move_is_rejected() {
    let mut payload = status_changed();
    payload.from = "delivered".to_owned();
    payload.to = "created".to_owned();
    let result = payload.validate();
    assert!(
        matches!(result, Err(EventError::IllegalTransition(_))),
        "expected IllegalTransition, got {result:?}"
    );
}

#[test]
fn a_legal_event_payload_validates() {
    assert_eq!(created().validate(), Ok(()));
    assert_eq!(status_changed().validate(), Ok(()));
}

#[test]
fn payloads_round_trip_through_json() {
    let original = created();
    let json = serde_json::to_string(&original).expect("serialises");
    let parsed: CreatedPayload = serde_json::from_str(&json).expect("deserialises");
    assert_eq!(parsed, original);
}
