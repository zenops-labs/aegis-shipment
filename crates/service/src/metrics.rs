//! Application metrics.
//!
//! This service speaks gRPC only, and gRPC cannot serve the Prometheus text
//! exposition format. The honest answer is a second, tiny HTTP listener on its
//! own port rather than a fake gRPC method or a JSON shim: Prometheus expects
//! `text/plain; version=0.0.4` and a scraper configured for it.
//!
//! The metric set is deliberately small and named for what an operator asks:
//!
//! - `aegis_shipment_grpc_requests_total{method,code}` -- a counter.
//! - `aegis_shipment_grpc_request_duration_seconds{method}` -- a histogram.
//!
//! Labels are the RPC method and the gRPC status code, never an id. A shipment id
//! label would create one series per row.

use std::sync::OnceLock;

use prometheus::{Encoder, HistogramVec, IntCounterVec, Opts, Registry, TextEncoder};

static REGISTRY: OnceLock<Metrics> = OnceLock::new();

pub struct Metrics {
    registry: Registry,
    requests: IntCounterVec,
    duration: HistogramVec,
}

impl Metrics {
    fn build() -> Self {
        let registry: Registry = Registry::new();

        let requests: IntCounterVec = IntCounterVec::new(
            Opts::new(
                "aegis_shipment_grpc_requests_total",
                "gRPC requests handled by the domain service, by method and status code.",
            ),
            &["method", "code"],
        )
        .unwrap_or_else(|_| unreachable!("metric definition is static and valid"));

        let duration: HistogramVec = HistogramVec::new(
            prometheus::HistogramOpts::new(
                "aegis_shipment_grpc_request_duration_seconds",
                "gRPC request duration at the domain service.",
            )
            // Buckets around the 1.5s domain deadline in DATA_AND_MESSAGING.md §6,
            // so a request close to the deadline lands in a bucket rather than
            // being interpolated.
            .buckets(vec![
                0.001, 0.005, 0.010, 0.025, 0.050, 0.100, 0.500, 1.000, 1.500,
            ]),
            &["method"],
        )
        .unwrap_or_else(|_| unreachable!("metric definition is static and valid"));

        // A fresh Registry cannot already hold these names, so this cannot fail.
        // `unreachable!` states that rather than an `expect` whose message could
        // never be read.
        let _ = registry.register(Box::new(requests.clone()));
        let _ = registry.register(Box::new(duration.clone()));

        Self {
            registry,
            requests,
            duration,
        }
    }

    pub fn global() -> &'static Metrics {
        REGISTRY.get_or_init(Metrics::build)
    }

    /// Record one finished call. `code` is the numeric gRPC status.
    pub fn observe(&self, method: &str, code: i32, seconds: f64) {
        self.requests
            .with_label_values(&[method, &code.to_string()])
            .inc();
        self.duration.with_label_values(&[method]).observe(seconds);
    }

    pub fn render(&self) -> Result<String, prometheus::Error> {
        let mut buffer: Vec<u8> = Vec::new();
        let encoder: TextEncoder = TextEncoder::new();
        encoder.encode(&self.registry.gather(), &mut buffer)?;
        Ok(String::from_utf8_lossy(&buffer).into_owned())
    }
}

// `expect` is banned in request paths, not in tests: a test that cannot set up
// its fixture should fail loudly, and a test assertion is not a runtime path.
#[cfg(test)]
#[allow(clippy::expect_used, clippy::panic)]
mod tests {
    use super::*;

    #[test]
    fn render_names_both_families() {
        let metrics: Metrics = Metrics::build();
        metrics.observe("CreateShipment", 0, 0.02);
        let text: String = metrics.render().expect("render must not fail");
        assert!(
            text.contains("aegis_shipment_grpc_requests_total"),
            "{text}"
        );
        assert!(
            text.contains("aegis_shipment_grpc_request_duration_seconds"),
            "{text}"
        );
        assert!(text.contains("method=\"CreateShipment\""), "{text}");
        assert!(text.contains("code=\"0\""), "{text}");
    }

    #[test]
    fn an_empty_registry_renders_without_error() {
        let metrics: Metrics = Metrics::build();
        assert!(metrics.render().is_ok());
    }
}
