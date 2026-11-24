//! The optional separate event consumer.
//!
//! **Not the default.** ADR-0004 and `AGENTS.md` say the worker is deployed
//! separately only if an experiment demonstrates independent scaling or failure
//! isolation. Until then the server consumes in-process, and this binary exists so
//! that the experiment is a deployment change rather than a code change.
//!
//! It is a second binary in this repository, not a third service and not a new
//! repository (D-001). It shares the domain crate, the schema and the consumer
//! implementation with the server: `shipment_service::run_consumer` is the same
//! function the server calls.
//!
//! What it deliberately does **not** do is run the outbox relay. Publishing stays
//! with the process that writes the state, because the outbox row and the state are
//! one transaction; a second process publishing on behalf of another would reintroduce
//! the dual write the outbox exists to remove.

use std::time::Duration;

use shipment_service::{Config, Telemetry, config::readiness};
use tracing::{error, info};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let config = Config::from_env()?;
    let telemetry = Telemetry::init(&config.worker_service_name())?;

    info!(
        nats = %config.nats_url,
        consumer = %config.consumer_name,
        "starting shipment-worker"
    );

    let pool = shipment_store::connect_runtime(&config.database_url).await?;

    // The worker's liveness is "the process can run". Its readiness is the database
    // and the broker; the database check is the shared one so the two binaries cannot
    // disagree about what "ready" means.
    let readiness_probe = readiness(pool.clone());

    let client = async_nats::connect(&config.nats_url).await?;
    let jetstream = async_nats::jetstream::new(client);
    let stream_config = shipment_messaging::StreamConfig::default();

    let (shutdown_tx, shutdown_rx) = tokio::sync::watch::channel(false);

    {
        let mut shutdown = shutdown_rx.clone();
        tokio::spawn(async move {
            let mut ticker = tokio::time::interval(Duration::from_secs(5));
            loop {
                tokio::select! {
                    _ = ticker.tick() => {
                        let report = readiness_probe.check().await;
                        if !report.ready {
                            // Logged, not fatal: a consumer that exits when the
                            // database blinks loses its place for no reason.
                            info!(summary = %report.summary(), "worker readiness failing");
                        }
                    }
                    _ = shutdown.changed() => break,
                }
            }
        });
    }

    let consumer_pool = pool.clone();
    let consumer_shutdown = shutdown_rx.clone();
    let name = config.consumer_name.clone();

    // Await the consumer against the signal, not as a spawned task. `run_consumer`
    // returns a boxed error, which is not `Send` and cannot cross a spawn boundary;
    // more importantly, when the signal wins this future is dropped, which stops the
    // pull loop without a second shutdown path to keep correct.
    let consumed = tokio::select! {
        _signal = wait_for_signal() => {
            info!("shutdown signal received; stopping consumer");
            let _ = shutdown_tx.send(true);
            Ok(0)
        }
        outcome = shipment_service::run_consumer(
            jetstream,
            consumer_pool,
            &name,
            stream_config,
            shipment_messaging::DEFAULT_BUFFER,
            consumer_shutdown,
        ) => outcome,
    };

    match consumed {
        Ok(handled) => info!(handled, "worker stopped"),
        Err(error) => error!(error = %error, "worker consumer failed"),
    }

    telemetry.shutdown();
    Ok(())
}

/// Resolve on SIGTERM or Ctrl-C.
async fn wait_for_signal() {
    let ctrl_c = async {
        if let Err(error) = tokio::signal::ctrl_c().await {
            error!(error = %error, "could not listen for Ctrl-C");
        }
    };

    #[cfg(unix)]
    {
        match tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()) {
            Ok(mut sigterm) => {
                tokio::select! {
                    _ = ctrl_c => {}
                    _ = sigterm.recv() => {}
                }
            }
            Err(error) => {
                error!(error = %error, "could not listen for SIGTERM; Ctrl-C only");
                ctrl_c.await;
            }
        }
    }

    #[cfg(not(unix))]
    {
        ctrl_c.await;
    }
}
