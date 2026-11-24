//! NATS JetStream publication, bounded consumption and dead-lettering.
//!
//! Three concerns, one module each:
//!
//! - [`stream`] creates the stream and the durable consumer with explicit limits.
//! - [`publish`] waits for the server's acknowledgement before reporting success.
//! - [`consume`] pulls at a fixed rate and pauses when the handler is slow, so the
//!   backlog stays on the server instead of growing in memory.

pub mod consume;
pub mod error;
pub mod publish;
pub mod stream;

pub use consume::{DEFAULT_BUFFER, Delivery, Disposition, Handler, run};
pub use error::MessagingError;
pub use publish::{headers, publish as publish_event, publish_to_subject};
pub use stream::{
    BACKOFF, StreamConfig, consumer_config, consumer_config_filtered, durable_name, ensure_stream,
};
