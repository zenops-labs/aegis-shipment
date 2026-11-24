//! Errors raised while reading or checking an event payload.

use thiserror::Error;

#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum EventError {
    #[error("event payload is not valid JSON for this schema: {0}")]
    Malformed(String),

    #[error("event payload has an empty `{0}` field")]
    EmptyField(&'static str),

    #[error("event payload names an unknown status `{0}`")]
    UnknownStatus(String),

    #[error("event payload describes an illegal transition: {0}")]
    IllegalTransition(String),
}
