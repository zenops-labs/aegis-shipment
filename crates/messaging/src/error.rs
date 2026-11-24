//! Errors from messaging.

use thiserror::Error;

#[derive(Debug, Error)]
pub enum MessagingError {
    #[error("nats error: {0}")]
    Nats(#[from] async_nats::Error),

    #[error("publish was refused by the stream: {0}")]
    PublishRefused(String),

    #[error("stream or consumer setup failed: {0}")]
    Setup(String),

    #[error("acknowledgement was not accepted: {0}")]
    AckFailed(String),

    #[error("the consumer stopped unexpectedly: {0}")]
    ConsumerStopped(String),

    #[error("timed out waiting for {0}")]
    Timeout(&'static str),
}
