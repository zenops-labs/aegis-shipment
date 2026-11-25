//! A minimal HTTP listener serving `/metrics`.
//!
//! This exists because the service is gRPC-only and Prometheus scrapes HTTP. The
//! alternative -- a gRPC method returning metrics -- would need a bespoke
//! scraper, so a second listener is the smaller and more standard answer.
//!
//! It serves exactly one path. Any other request gets 404, and that includes a
//! request for `/` or for a health path: health belongs to the gRPC health
//! service, and duplicating it here would create a second definition that can
//! disagree with the first.

use std::net::SocketAddr;

use http_body_util::Full;
use hyper::body::Bytes;
use hyper::service::service_fn;
use hyper::{Request, Response, StatusCode};
use hyper_util::rt::TokioIo;
use tokio::net::TcpListener;

use crate::metrics::Metrics;

/// Serve `/metrics` until the provided shutdown future resolves.
pub async fn serve_metrics(
    addr: SocketAddr,
    shutdown: impl std::future::Future<Output = ()>,
) -> std::io::Result<()> {
    let listener: TcpListener = TcpListener::bind(addr).await?;
    tracing::info!(%addr, "metrics listener bound");

    tokio::pin!(shutdown);

    loop {
        tokio::select! {
            _ = &mut shutdown => {
                tracing::info!("metrics listener shutting down");
                return Ok(());
            }
            accepted = listener.accept() => {
                let (stream, _peer) = match accepted {
                    Ok(pair) => pair,
                    Err(error) => {
                        // A single failed accept must not stop the listener; the
                        // process would then lose metrics for the rest of its life.
                        tracing::warn!(error = %error, "metrics accept failed");
                        continue;
                    }
                };

                tokio::spawn(async move {
                    let io = TokioIo::new(stream);
                    let service = service_fn(|request: Request<hyper::body::Incoming>| async move {
                        Ok::<_, std::convert::Infallible>(respond(request))
                    });
                    if let Err(error) = hyper::server::conn::http1::Builder::new()
                        .serve_connection(io, service)
                        .await
                    {
                        tracing::debug!(error = %error, "metrics connection ended");
                    }
                });
            }
        }
    }
}

fn respond(request: Request<hyper::body::Incoming>) -> Response<Full<Bytes>> {
    if request.uri().path() != "/metrics" {
        return Response::builder()
            .status(StatusCode::NOT_FOUND)
            .body(Full::new(Bytes::from_static(b"not found\n")))
            .unwrap_or_else(|_| Response::new(Full::new(Bytes::from_static(b"not found\n"))));
    }

    match Metrics::global().render() {
        Ok(body) => Response::builder()
            .status(StatusCode::OK)
            .header("content-type", "text/plain; version=0.0.4; charset=utf-8")
            .body(Full::new(Bytes::from(body)))
            .unwrap_or_else(|_| Response::new(Full::new(Bytes::from_static(b"")))),
        Err(error) => {
            // Log the cause, return no detail: an HTTP body is not the place for
            // an internal error string, and the same rule applies here as at the
            // edge.
            tracing::error!(error = %error, "metrics could not be rendered");
            Response::builder()
                .status(StatusCode::INTERNAL_SERVER_ERROR)
                .body(Full::new(Bytes::from_static(b"metrics unavailable\n")))
                .unwrap_or_else(|_| {
                    Response::new(Full::new(Bytes::from_static(b"metrics unavailable\n")))
                })
        }
    }
}
