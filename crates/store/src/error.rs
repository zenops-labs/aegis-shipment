//! Errors from the store.
//!
//! Two of these are the whole reason this type exists rather than `sqlx::Error`
//! everywhere: [`StoreError::Duplicate`] is *not* a failure of the request (it is
//! the idempotency path), and [`StoreError::TransitionRace`] is not a database
//! fault but a concurrent writer that the caller must report as a conflict.

use thiserror::Error;

#[derive(Debug, Error)]
pub enum StoreError {
    /// A unique constraint refused the row. For an idempotency key this is the
    /// expected outcome of a replay, not an error to show the caller.
    #[error("duplicate value for constraint `{constraint}`")]
    Duplicate { constraint: String },

    /// The row moved between our read and our conditional update. Someone else
    /// changed it; the caller should retry or report a conflict.
    #[error("shipment {id} was modified concurrently")]
    TransitionRace { id: uuid::Uuid },

    #[error("shipment {0} not found")]
    NotFound(uuid::Uuid),

    #[error("integrity violation: {0}")]
    Integrity(String),

    #[error("database error: {0}")]
    Database(#[from] sqlx::Error),
}

impl StoreError {
    /// Translate a SQLx error into a duplicate if a unique constraint caused it.
    ///
    /// This is the only place the database's own error code is interpreted, so
    /// every caller treats a duplicate the same way.
    pub fn from_sqlx(err: sqlx::Error) -> StoreError {
        if let sqlx::Error::Database(db_err) = &err
            && db_err.code().as_deref() == Some("23505")
        {
            return StoreError::Duplicate {
                constraint: db_err.constraint().unwrap_or("unknown").to_owned(),
            };
        }
        StoreError::Database(err)
    }
}
