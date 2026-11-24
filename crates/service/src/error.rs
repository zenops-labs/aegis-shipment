//! Mapping between domain and store failures and gRPC status codes.
//!
//! One module, because a status code is an interface decision. Scattering
//! `Status::internal(...)` through handlers produces a service where every failure
//! is INTERNAL and the client cannot tell "retry this" from "stop trying".
//!
//! The rule: the code says what the caller should **do**.
//!
//! | Failure | Code | Why the caller cares |
//! | --- | --- | --- |
//! | illegal transition | `FAILED_PRECONDITION` | the request was well formed; the state forbids it. Do not retry unchanged |
//! | unknown status | `INVALID_ARGUMENT` | the caller is out of step with the contract |
//! | not found | `NOT_FOUND` | |
//! | concurrent modification | `ABORTED` | retry, ideally after re-reading |
//! | duplicate reference | `ALREADY_EXISTS` | a different shipment owns that reference |
//! | deadline | `DEADLINE_EXCEEDED` | raised in `deadline.rs` |
//! | anything else | `INTERNAL` | a bug or an outage; retry with backoff at most once |
//!
//! No internal detail goes in a response. `AGENTS.md` in `aegis-api` states the same
//! rule for the edge: no stack traces, no internal error strings. A database error
//! message can contain a table name, a constraint and sometimes a value, and none
//! of that belongs on a network.

use tonic::Status;

use shipment_domain::{ReferenceError, SiteCodeError, TransitionError};
use shipment_store::StoreError;

/// A failure from the service layer that already knows its gRPC code.
#[derive(Debug)]
pub struct ServiceError {
    status: Status,
}

impl ServiceError {
    pub fn new(status: Status) -> ServiceError {
        ServiceError { status }
    }

    pub fn into_status(self) -> Status {
        self.status
    }
}

impl From<Status> for ServiceError {
    fn from(status: Status) -> ServiceError {
        ServiceError { status }
    }
}

pub fn invalid_argument(message: &str) -> ServiceError {
    ServiceError::new(Status::invalid_argument(message))
}

impl From<TransitionError> for ServiceError {
    fn from(error: TransitionError) -> ServiceError {
        match error {
            TransitionError::Illegal { from, to } => {
                // The message names both statuses because that is what tells the
                // caller what to do next. It contains no internal state: both
                // values were supplied or returned by the caller.
                ServiceError::new(Status::failed_precondition(format!(
                    "illegal transition from `{from}` to `{to}`"
                )))
            }
            TransitionError::UnknownStatus(value) => ServiceError::new(Status::invalid_argument(
                format!("unknown status `{value}`"),
            )),
        }
    }
}

impl From<ReferenceError> for ServiceError {
    fn from(error: ReferenceError) -> ServiceError {
        ServiceError::new(Status::invalid_argument(error.to_string()))
    }
}

impl From<SiteCodeError> for ServiceError {
    fn from(error: SiteCodeError) -> ServiceError {
        ServiceError::new(Status::invalid_argument(error.to_string()))
    }
}

impl From<shipment_domain::IdempotencyKeyError> for ServiceError {
    fn from(error: shipment_domain::IdempotencyKeyError) -> ServiceError {
        ServiceError::new(Status::invalid_argument(error.to_string()))
    }
}

impl From<StoreError> for ServiceError {
    fn from(error: StoreError) -> ServiceError {
        match error {
            StoreError::NotFound(_) => {
                // The id is not echoed: it is in the request already, and echoing a
                // path or id back is how an error message becomes a log-injection
                // vector.
                ServiceError::new(Status::not_found("shipment not found"))
            }
            StoreError::TransitionRace { .. } => ServiceError::new(Status::aborted(
                "the shipment was modified concurrently; retry",
            )),
            StoreError::Duplicate { ref constraint } if constraint == "shipment_reference_key" => {
                ServiceError::new(Status::already_exists("reference already in use"))
            }
            StoreError::Duplicate { .. } => {
                // Any other unique violation is an unhandled case, not a conflict
                // the caller can act on.
                ServiceError::new(Status::internal("request could not be completed"))
            }
            StoreError::Integrity(detail) => {
                // The detail goes to the log, never to the client.
                tracing::error!(detail = %detail, "integrity violation");
                ServiceError::new(Status::internal("request could not be completed"))
            }
            StoreError::Database(detail) => {
                tracing::error!(error = %detail, "database error");
                ServiceError::new(Status::unavailable(
                    "the service is temporarily unavailable",
                ))
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tonic::Code;

    #[test]
    fn an_illegal_transition_is_failed_precondition_not_internal() {
        let error = ServiceError::from(TransitionError::Illegal {
            from: "delivered",
            to: "created",
        });
        let status = error.into_status();
        assert_eq!(status.code(), Code::FailedPrecondition);
        assert!(status.message().contains("delivered"));
        assert!(status.message().contains("created"));
    }

    #[test]
    fn an_unknown_status_is_invalid_argument() {
        let error = ServiceError::from(TransitionError::UnknownStatus("teleported".to_owned()));
        assert_eq!(error.into_status().code(), Code::InvalidArgument);
    }

    #[test]
    fn a_missing_shipment_is_not_found() {
        let error = ServiceError::from(StoreError::NotFound(uuid::Uuid::nil()));
        let status = error.into_status();
        assert_eq!(status.code(), Code::NotFound);
        assert!(
            !status.message().contains("0000"),
            "the id must not be echoed: {}",
            status.message()
        );
    }

    #[test]
    fn a_concurrent_modification_is_aborted_so_the_caller_retries() {
        let error = ServiceError::from(StoreError::TransitionRace {
            id: uuid::Uuid::nil(),
        });
        assert_eq!(error.into_status().code(), Code::Aborted);
    }

    #[test]
    fn a_duplicate_reference_is_already_exists() {
        let error = ServiceError::from(StoreError::Duplicate {
            constraint: "shipment_reference_key".to_owned(),
        });
        assert_eq!(error.into_status().code(), Code::AlreadyExists);
    }

    #[test]
    fn a_database_failure_is_unavailable_and_leaks_nothing() {
        let error = ServiceError::from(StoreError::Integrity(
            "relation shipment column secret_token is null".to_owned(),
        ));
        let status = error.into_status();
        assert_eq!(status.code(), Code::Internal);
        assert!(
            !status.message().contains("secret_token"),
            "internal detail leaked: {}",
            status.message()
        );
    }
}
