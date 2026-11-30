//! The gRPC server.
//!
//! This is the default deployment (ADR-0004). It serves the four gRPC methods and,
//! unless told otherwise, also consumes events in-process.
//!
//! # Shutdown
//!
//! SIGTERM triggers `serve_with_shutdown`, which stops accepting new connections
//! and waits for in-flight requests to finish before returning. EKS sends SIGTERM and
//! then SIGKILL after the pod's termination grace period (20 s is the intended budget
//! from `DATA_AND_MESSAGING.md` §6), so the pod spec must allow at least that long;
//! the drain itself does not impose a second deadline here, because Tonic's is the
//! one that matters and a second, shorter timer would cut requests the server was
//! happily serving.

use std::time::Duration;

use shipment_contract::pb::shipment_service_server::ShipmentServiceServer;
use shipment_service::{Config, ShipmentServiceImpl, Telemetry, config::readiness};
use tonic_health::server::health_reporter;
use tracing::{error, info};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let config = Config::from_env()?;
    let telemetry = Telemetry::init(&config.service_name)?;

    info!(
        addr = %config.grpc_addr,
        consume_in_process = config.consume_in_process,
        "starting shipment-server"
    );

    // Refuse a plaintext database before connecting.
    //
    // Checked here rather than inside `connect_runtime` so the failure names the
    // deployment problem in the startup log instead of surfacing as a TLS
    // negotiation error from the driver, which reads like a network fault.
    if let Err(reason) = shipment_store::ensure_tls_or_refuse(&config.database_url) {
        tracing::error!(%reason, "refusing to start");
        return Err(reason.into());
    }

    let pool = shipment_store::connect_runtime(&config.database_url).await?;
    let service = ShipmentServiceImpl::new(pool.clone());

    // gRPC health reporting, driven by the same readiness check as the HTTP probe
    // so the two cannot disagree.
    let (health_reporter, health_service) = health_reporter();
    health_reporter
        .set_serving::<ShipmentServiceServer<ShipmentServiceImpl>>()
        .await;

    let readiness_probe = readiness(pool.clone());
    let (shutdown_tx, shutdown_rx) = tokio::sync::watch::channel(false);

    // ADR-0004: consume in-process by default. The worker binary exists and is the
    // same code; running it separately is a deployment decision, not a code change.
    // When `AEGIS_CONSUME_IN_PROCESS=false` the worker owns both, and this process
    // publishes nothing either, so there is no double consumption.
    if config.consume_in_process {
        let client = async_nats::connect(&config.nats_url).await?;
        let jetstream = async_nats::jetstream::new(client);
        let stream_config = shipment_messaging::StreamConfig::default();

        // Fail fast if the stream cannot be created: a consumer that starts against
        // a missing stream silently consumes nothing, which looks healthy.
        shipment_messaging::ensure_stream(&jetstream, &stream_config).await?;

        let relay_pool = pool.clone();
        let relay_jetstream = jetstream.clone();
        let relay_shutdown = shutdown_rx.clone();
        tokio::spawn(async move {
            shipment_service::run_relay(
                relay_pool,
                relay_jetstream,
                shipment_service::RelayConfig::default(),
                relay_shutdown,
            )
            .await;
        });

        let consumer_pool = pool.clone();
        let consumer_shutdown = shutdown_rx.clone();
        let name = config.consumer_name.clone();
        tokio::spawn(async move {
            match shipment_service::run_consumer(
                jetstream,
                consumer_pool,
                &name,
                stream_config,
                shipment_messaging::DEFAULT_BUFFER,
                consumer_shutdown,
            )
            .await
            {
                Ok(handled) => info!(handled, "in-process consumer stopped"),
                Err(error) => error!(error = %error, "in-process consumer failed"),
            }
        });
    }

    // Readiness in the background: failing the check must not fail the process.
    // Liveness is not checked against anything, by design: a liveness probe that
    // touches the database restarts every pod during a database outage.
    {
        let reporter = health_reporter.clone();
        let mut shutdown = shutdown_rx.clone();
        tokio::spawn(async move {
            let mut ticker = tokio::time::interval(Duration::from_secs(5));
            loop {
                tokio::select! {
                    _ = ticker.tick() => {
                        let report = readiness_probe.check().await;
                        if report.ready {
                            reporter
                                .set_serving::<ShipmentServiceServer<ShipmentServiceImpl>>()
                                .await;
                        } else {
                            reporter
                                .set_not_serving::<ShipmentServiceServer<ShipmentServiceImpl>>()
                                .await;
                            info!(summary = %report.summary(), "readiness failing");
                        }
                    }
                    _ = shutdown.changed() => break,
                }
            }
        });
    }

    let addr = config.grpc_addr.parse()?;

    // The metrics listener runs alongside gRPC and stops when the same shutdown
    // signal fires. It has its own port because gRPC cannot serve the Prometheus
    // text format; see crates/service/src/metrics_server.rs.
    let metrics_addr: std::net::SocketAddr = std::env::var("AEGIS_METRICS_ADDR")
        .unwrap_or_else(|_| "0.0.0.0:9090".to_owned())
        .parse()?;
    let metrics_shutdown = shutdown_rx.clone();
    tokio::spawn(async move {
        let mut watch = metrics_shutdown;
        let stop = async move {
            // `changed()` errors when the sender is dropped, which is also a
            // reason to stop. Either way the listener ends.
            let _ = watch.changed().await;
        };
        if let Err(error) =
            shipment_service::metrics_server::serve_metrics(metrics_addr, stop).await
        {
            error!(error = %error, "metrics listener stopped with an error");
        }
    });

    let serve = tonic::transport::Server::builder()
        .add_service(health_service)
        .add_service(ShipmentServiceServer::new(service))
        .serve_with_shutdown(addr, async move {
            wait_for_signal().await;
            info!("shutdown signal received; draining");
            let _ = shutdown_tx.send(true);
        });

    if let Err(error) = serve.await {
        error!(error = %error, "server stopped with an error");
    }

    // `serve_with_shutdown` has already drained in-flight requests. Flush telemetry
    // next, so buffered spans are not lost: without the flush a trace looks
    // truncated rather than absent.
    telemetry.shutdown();
    info!("shipment-server stopped");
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
