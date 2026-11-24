//! Deadline handling.
//!
//! `DATA_AND_MESSAGING.md` §2 requires every gRPC call to carry a deadline; §6
//! fixes the numbers: 2 s at the edge, 1.5 s at the domain, "leaves room for one
//! retry".
//!
//! Tonic parses the `grpc-timeout` header into the request's extensions, so the
//! deadline arrives as data. What this module adds is the two things Tonic does
//! not do by itself:
//!
//! 1. A **ceiling**. A caller may ask for a shorter deadline than 1.5 s but not a
//!    longer one, and a caller that sends none gets the ceiling. Without this, a
//!    buggy client that omits the header holds a database connection open
//!    indefinitely, and the first symptom is pool exhaustion in production.
//! 2. A **remaining-time helper**, so a handler can give a downstream call (here,
//!    the database) only the time it has left rather than a fresh budget.

use std::time::Duration;

use tonic::Status;
use tonic::metadata::MetadataMap;

/// The domain service's ceiling, from `DATA_AND_MESSAGING.md` §6.
pub const DOMAIN_DEADLINE: Duration = Duration::from_millis(1500);

/// The value of the `grpc-timeout` header, if present, parsed per the gRPC spec.
///
/// The header format is a positive integer followed by a unit: `H` hours, `M`
/// minutes, `S` seconds, `m` milliseconds, `u` microseconds, `n` nanoseconds.
/// Anything unparseable is treated as absent rather than as an error, because a
/// malformed deadline is not the same as no willingness to wait, and rejecting the
/// call outright would be a worse answer than applying the ceiling.
pub fn parse_grpc_timeout(metadata: &MetadataMap) -> Option<Duration> {
    let raw = metadata.get("grpc-timeout")?.to_str().ok()?;
    parse_timeout_str(raw)
}

fn parse_timeout_str(raw: &str) -> Option<Duration> {
    if raw.len() < 2 {
        return None;
    }
    let (digits, unit) = raw.split_at(raw.len() - 1);
    let value: u64 = digits.parse().ok()?;
    // max(1) semantics: the spec says a value of 0 means "as soon as possible",
    // and a zero-duration timeout is indistinguishable from cancellation inside
    // tokio, so it is clamped to one nanosecond.
    let millis_multiplier: u64 = match unit {
        "H" => 60 * 60 * 1000,
        "M" => 60 * 1000,
        "S" => 1000,
        "m" => 1,
        "u" => 0,
        "n" => 0,
        _ => return None,
    };

    match unit {
        "u" => Some(Duration::from_micros(value.max(1))),
        "n" => Some(Duration::from_nanos(value.max(1))),
        _ => {
            let millis = value.checked_mul(millis_multiplier)?;
            Some(Duration::from_millis(millis.max(1)))
        }
    }
}

/// The effective deadline for a call: the caller's, capped at the ceiling.
///
/// Returns the duration the handler may spend in total, measured from now.
pub fn effective_timeout(metadata: &MetadataMap) -> Duration {
    match parse_grpc_timeout(metadata) {
        Some(requested) if requested < DOMAIN_DEADLINE => requested,
        _ => DOMAIN_DEADLINE,
    }
}

/// Wrap a handler's work in the deadline, returning a gRPC error the client can act
/// on when it expires.
///
/// `DEADLINE_EXCEEDED` is the correct code and is deliberately distinct from
/// `CANCELLED`: the first means the budget ran out, the second means the caller
/// walked away, and an operator reading metrics needs to tell those apart.
pub async fn with_deadline<F, T>(timeout: Duration, work: F) -> Result<T, Status>
where
    F: std::future::Future<Output = Result<T, Status>>,
{
    match tokio::time::timeout(timeout, work).await {
        Ok(result) => result,
        Err(_) => Err(Status::deadline_exceeded(
            "the request exceeded its deadline",
        )),
    }
}

/// As [`with_deadline`], for work that fails with [`crate::error::ServiceError`].
///
/// Handlers are written in terms of `ServiceError` so a `?` on a domain error does
/// the right thing; the conversion to `Status` happens once, at the boundary.
pub async fn with_deadline_service<F, T>(timeout: Duration, work: F) -> Result<T, Status>
where
    F: std::future::Future<Output = Result<T, crate::error::ServiceError>>,
{
    match tokio::time::timeout(timeout, work).await {
        Ok(Ok(value)) => Ok(value),
        Ok(Err(error)) => Err(error.into_status()),
        Err(_) => Err(Status::deadline_exceeded(
            "the request exceeded its deadline",
        )),
    }
}

#[cfg(test)]
mod tests {
    // Test code, not a request path: a failing assertion should say what it saw.
    #![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

    use super::*;

    #[test]
    fn parses_each_unit() {
        assert_eq!(parse_timeout_str("1H"), Some(Duration::from_secs(3600)));
        assert_eq!(parse_timeout_str("2M"), Some(Duration::from_secs(120)));
        assert_eq!(parse_timeout_str("3S"), Some(Duration::from_secs(3)));
        assert_eq!(
            parse_timeout_str("1500m"),
            Some(Duration::from_millis(1500))
        );
        assert_eq!(parse_timeout_str("250u"), Some(Duration::from_micros(250)));
        assert_eq!(parse_timeout_str("5n"), Some(Duration::from_nanos(5)));
    }

    #[test]
    fn rejects_malformed_values() {
        for raw in ["", "S", "abcS", "12", "12X", "-5S", "1.5S"] {
            assert_eq!(parse_timeout_str(raw), None, "{raw:?}");
        }
    }

    #[test]
    fn zero_is_clamped_not_treated_as_no_wait() {
        assert_eq!(parse_timeout_str("0n"), Some(Duration::from_nanos(1)));
        assert_eq!(parse_timeout_str("0S"), Some(Duration::from_millis(1)));
    }

    #[test]
    fn a_missing_header_gets_the_ceiling() {
        let metadata = MetadataMap::new();
        assert_eq!(effective_timeout(&metadata), DOMAIN_DEADLINE);
    }

    #[test]
    fn a_shorter_requested_deadline_is_honoured() {
        let mut metadata = MetadataMap::new();
        metadata.insert("grpc-timeout", "200m".parse().expect("valid header"));
        assert_eq!(effective_timeout(&metadata), Duration::from_millis(200));
    }

    #[test]
    fn a_longer_requested_deadline_is_capped() {
        // A caller asking for a minute does not get a minute. Without the cap, one
        // client bug holds a pooled database connection for as long as it likes.
        let mut metadata = MetadataMap::new();
        metadata.insert("grpc-timeout", "1M".parse().expect("valid header"));
        assert_eq!(effective_timeout(&metadata), DOMAIN_DEADLINE);
    }

    #[test]
    fn the_ceiling_matches_the_design_document() {
        assert_eq!(DOMAIN_DEADLINE, Duration::from_millis(1500));
    }
}
