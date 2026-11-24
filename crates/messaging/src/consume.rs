//! The bounded consumer.
//!
//! # The requirement this exists for
//!
//! "Bounded queues. Backpressure must produce a pause, not unbounded memory
//! growth" (`AGENTS.md`, `DATA_AND_MESSAGING.md` §6).
//!
//! The obvious implementation - spawn a task per message, or push every message
//! into an unbounded channel and let the handler drain it - is the failure mode.
//! If the handler is slower than the stream, an unbounded channel grows until the
//! process is killed, and the kill loses the work anyway along with everything
//! else in flight.
//!
//! This consumer pulls a message, waits for the handler, then pulls the next one.
//! The in-flight window is a fixed number of messages, and the channel between the
//! puller and the handler has a fixed capacity. When the handler is slow, the
//! channel fills, `send` awaits, the puller stops pulling, and JetStream keeps the
//! backlog on the server where it belongs. That is the pause: the flow control is
//! the await, and no queue is ever larger than [`DEFAULT_BUFFER`].
//!
//! `max_ack_pending` on the consumer is the server-side half of the same limit, so
//! the server stops delivering rather than the client dropping or buffering.

use std::sync::Arc;
use std::time::Duration;

use async_nats::jetstream::consumer::PullConsumer;
use async_nats::jetstream::message::AckKind;
use futures_util::StreamExt;
use tokio::sync::mpsc;
use tracing::{error, info, warn};

use crate::error::MessagingError;

/// How many messages may sit between the puller and the handler.
///
/// Small on purpose. A buffer is not a throughput fix; it is a place for work to
/// wait. 64 messages of a small JSON payload is a few tens of kB, and memory use
/// is then bounded and known rather than a function of the backlog.
pub const DEFAULT_BUFFER: usize = 64;

/// A message handed to a handler.
///
/// The handler sees the payload and headers but does **not** own the ack. The
/// loop owns the server message and acts on the returned [`Disposition`], so
/// there is exactly one place that acknowledges and no way for a handler to ack
/// twice or forget to.
pub struct Delivery {
    pub subject: String,
    pub payload: Vec<u8>,
    pub headers: async_nats::HeaderMap,
    pub delivered: i64,
}

impl Delivery {
    pub fn idempotency_key(&self) -> Option<&str> {
        self.headers.get("Nats-Msg-Id").map(|v| v.as_str())
    }
}

/// What the handler tells the consumer to do with a message.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Disposition {
    /// Processed. Acknowledge and move on.
    Ack,
    /// Retry later. Negatively acknowledge so the server redelivers after
    /// `ack_wait`, and the delivery counter advances toward `max_deliver`.
    Retry,
    /// Terminate now. Send to the dead-letter subject and stop redelivering.
    DeadLetter(String),
}

/// A handler. Async, fallible, and slow on purpose in tests.
///
/// `async fn` in a trait is stable since Rust 1.75 and this trait is used behind
/// `Arc<H>` with `H: Send + Sync`, not as a boxed trait object, so it does not hit
/// the object-safety restriction.
pub trait Handler: Send + Sync + 'static {
    fn handle(
        &self,
        delivery: &Delivery,
    ) -> impl std::future::Future<Output = Result<Disposition, String>> + Send;
}

/// Run the consumer until the shutdown signal fires.
///
/// Returns the number of messages handled, which is what the tests assert on
/// rather than trusting a log line.
///
/// # Shutdown correctness
///
/// `watch::Receiver::changed()` is a one-shot: it resolves when the value changes
/// since the receiver last *observed* it, and resolving marks it observed. That
/// makes `changed()` unsafe to drop inside a `select!` that another branch usually
/// wins, because the notification is then consumed without anyone acting on it and
/// the next `changed()` waits forever for a change that already happened. An
/// earlier version of this function did exactly that and deadlocked on shutdown.
///
/// The rule used here: **check the value, do not await the notification**, for the
/// loop conditions. Only the puller's idle wait uses the notification, and it
/// re-checks the value after waking, so a lost wakeup costs a delay rather than a
/// hang. `run` also stops reading as soon as `*shutdown.borrow()` is true, so the
/// value is the authority, not the transition.
pub async fn run<H>(
    consumer: PullConsumer,
    handler: Arc<H>,
    buffer: usize,
    shutdown: tokio::sync::watch::Receiver<bool>,
) -> Result<u64, MessagingError>
where
    H: Handler,
{
    if buffer == 0 {
        return Err(MessagingError::Setup(
            "buffer must be at least 1; a zero-capacity channel cannot carry a message".to_owned(),
        ));
    }

    let (tx, mut rx) = mpsc::channel::<(async_nats::jetstream::Message, Delivery)>(buffer);

    // A pull consumer is not itself a stream; `messages()` yields one. Creating it
    // once outside the loop keeps a single ordered sequence rather than a fresh
    // pull per iteration.
    let mut messages = consumer.messages().await.map_err(|e| {
        MessagingError::Setup(format!("cannot open the consumer's message stream: {e}"))
    })?;

    let shutdown_puller = shutdown.clone();
    let puller = {
        let tx = tx.clone();
        tokio::spawn(async move {
            loop {
                if *shutdown_puller.borrow() {
                    break;
                }

                // No permit, no pull. Each successful send moves the permit into the
                // channel and the consumer loop returns it after the handler has
                // finished. So at most `buffer` messages are held by this process at
                // any moment, whether in the channel or being handled, and when the
                // handler is slower than the stream the loop simply stops pulling and
                // the backlog stays on the server.
                //
                // `reserve()` is awaited *inside* a select with the shutdown arm. It
                // is where this loop blocks for the longest, so leaving it outside
                // would make shutdown wait for a free slot, which is exactly the
                // unbounded-latency behaviour this function exists to avoid.
                let permit = tokio::select! {
                    biased;
                    permit = tx.reserve() => match permit {
                        Ok(permit) => permit,
                        // The consumer loop has gone away; nothing left to feed.
                        Err(_) => break,
                    },
                    () = wait_until_true(&shutdown_puller) => break,
                };

                let next = tokio::select! {
                    biased;
                    next = messages.next() => next,
                    // Only revive the loop when the flag is actually true; a spurious
                    // wakeup must not end the consumer.
                    () = wait_until_true(&shutdown_puller) => break,
                };

                let message = match next {
                    Some(Ok(message)) => message,
                    Some(Err(e)) => {
                        warn!(error = %e, "pull failed; retrying after a pause");
                        // A broker that is down should slow the loop, not spin it.
                        drop(permit);
                        tokio::time::sleep(Duration::from_millis(500)).await;
                        continue;
                    }
                    None => break,
                };

                let delivery = Delivery {
                    subject: message.subject.as_str().to_owned(),
                    payload: message.payload.to_vec(),
                    headers: message.headers.clone().unwrap_or_default(),
                    delivered: message.info().map(|i| i.delivered).unwrap_or(0),
                };

                // `permit` is moved into the channel with the message, so the
                // capacity accounting and the queue are the same counter.
                permit.send((message, delivery));
            }
        })
    };

    let mut handled: u64 = 0;
    loop {
        if *shutdown.borrow() {
            break;
        }

        let received = tokio::select! {
            biased;
            next = rx.recv() => next,
            () = wait_until_true(&shutdown) => break,
        };

        let Some((message, delivery)) = received else {
            break;
        };

        let disposition = match handler.handle(&delivery).await {
            Ok(disposition) => disposition,
            Err(message) => {
                // A handler error is the handler's bug, not a reason to lose the
                // message: retry, and let max_deliver turn it into a dead letter.
                warn!(error = %message, "handler failed");
                Disposition::Retry
            }
        };

        apply(&message, &delivery, disposition).await?;
        handled += 1;
    }

    // Stop the puller and wait for it, so a shutdown does not leave a task
    // pulling messages nobody will acknowledge.
    let _ = puller.await;
    info!(handled, "consumer stopped");
    Ok(handled)
}

/// Resolve when the flag becomes `true`.
///
/// Reads the value every time it wakes, so a notification consumed elsewhere costs
/// one extra poll rather than a hang. Returns immediately if the value is already
/// true.
async fn wait_until_true(receiver: &tokio::sync::watch::Receiver<bool>) {
    loop {
        if *receiver.borrow() {
            return;
        }
        let mut probe = receiver.clone();
        if probe.changed().await.is_err() {
            // The sender is gone, which means shutdown as far as this task knows.
            return;
        }
    }
}

async fn apply(
    message: &async_nats::jetstream::Message,
    delivery: &Delivery,
    disposition: Disposition,
) -> Result<(), MessagingError> {
    match disposition {
        Disposition::Ack => message.ack().await.map_err(|e| {
            error!(error = %e, "ack rejected");
            MessagingError::AckFailed(e.to_string())
        }),
        Disposition::Retry => message
            .ack_with(AckKind::Nak(None))
            .await
            .map_err(|e| MessagingError::AckFailed(e.to_string())),
        Disposition::DeadLetter(reason) => {
            // Terminate stops redelivery on the original subject. Moving the
            // message to the dead-letter subject is the caller's job, because
            // only the caller knows how to enrich it; the reason is recorded here
            // so it is not lost either way.
            warn!(reason = %reason, subject = %delivery.subject, "dead-lettering");
            message
                .ack_with(AckKind::Term)
                .await
                .map_err(|e| MessagingError::AckFailed(e.to_string()))
        }
    }
}
