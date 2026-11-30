//! Trace context propagation and telemetry setup.
//!
//! `DATA_AND_MESSAGING.md` §2 requires each gRPC call to carry a trace context, and
//! acceptance test B-6 requires that one trace id is findable across services. That
//! only works if the id is *propagated*, not regenerated: a new id at each hop gives
//! three traces of one request, which looks connected and is not.
//!
//! # The header
//!
//! W3C `traceparent` (`version-traceid-parentid-flags`). It is what OpenTelemetry
//! uses by default and what a reverse proxy, a mesh or a future non-Rust service
//! will also understand. gRPC's own metadata carries it as an ordinary header, so no
//! protobuf field is needed and the contract does not have to change.

use opentelemetry::KeyValue;
use opentelemetry::trace::TracerProvider as _;
use opentelemetry_otlp::WithExportConfig;
use opentelemetry_sdk::Resource;
use opentelemetry_sdk::trace::SdkTracerProvider;
use tracing_subscriber::EnvFilter;
use tracing_subscriber::layer::SubscriberExt;
use tracing_subscriber::util::SubscriberInitExt;

/// The metadata key. Lower case: gRPC metadata keys are case-insensitive and
/// Tonic normalises to lower case on insert.
pub const TRACEPARENT: &str = "traceparent";

/// Build a parent [`Context`] from an inbound `traceparent` header.
///
/// Without this, a service that defines the header constant and never uses it
/// produces traces that look correct in isolation and are disconnected from the
/// caller: the edge starts a span, this service starts another, and the two are
/// separate traces of one request. That is worse than no tracing, because a
/// dashboard shows two healthy traces instead of one broken chain.
///
/// A malformed header yields an empty context rather than an error. An
/// observability header must not be able to fail a business request, and the
/// resulting trace simply starts here.
pub fn parent_from_traceparent(value: &str) -> opentelemetry::Context {
    use opentelemetry::trace::{
        SpanContext, SpanId, TraceContextExt as _, TraceFlags, TraceId, TraceState,
    };

    // W3C format: 00-<32 hex trace id>-<16 hex span id>-<2 hex flags>
    let mut parts = value.split('-');
    let (Some(version), Some(trace), Some(span), Some(flags), None) = (
        parts.next(),
        parts.next(),
        parts.next(),
        parts.next(),
        parts.next(),
    ) else {
        return opentelemetry::Context::new();
    };

    if version != "00" || trace.len() != 32 || span.len() != 16 || flags.len() != 2 {
        return opentelemetry::Context::new();
    }

    let (Ok(trace_id), Ok(span_id), Ok(flags)) = (
        TraceId::from_hex(trace),
        SpanId::from_hex(span),
        u8::from_str_radix(flags, 16),
    ) else {
        return opentelemetry::Context::new();
    };

    let span_context = SpanContext::new(
        trace_id,
        span_id,
        TraceFlags::new(flags),
        true,
        TraceState::default(),
    );

    opentelemetry::Context::new().with_remote_span_context(span_context)
}

/// The metadata key for baggage, propagated but never used to make decisions.
pub const TRACESTATE: &str = "tracestate";

/// A minimal initialised telemetry bundle.
///
/// Deliberately small: an OTLP trace exporter configured by environment
/// (`OTEL_EXPORTER_OTLP_ENDPOINT`), a resource naming the service, and a log
/// subscriber that emits JSON so a log pipeline can index it. Metrics and logs
/// export are not wired here; that is a separate concern and this service exists to
/// exercise the path, not to be complete.
pub struct Telemetry {
    provider: Option<SdkTracerProvider>,
}

impl Telemetry {
    /// Initialise with an OTLP exporter, or with no exporter when the endpoint is
    /// absent.
    ///
    /// Absence is not an error. A developer running the service locally should not
    /// need a collector to start it, and a service that refuses to boot without a
    /// telemetry backend is a service that turns an observability outage into a
    /// total outage.
    pub fn init(service_name: &str) -> Result<Telemetry, Box<dyn std::error::Error>> {
        let filter = EnvFilter::try_from_default_env()
            .unwrap_or_else(|_| EnvFilter::new("info,shipment=debug"));

        let exporter_endpoint = std::env::var("OTEL_EXPORTER_OTLP_ENDPOINT").ok();

        let (provider, tracer) = match exporter_endpoint {
            Some(endpoint) => {
                let exporter = opentelemetry_otlp::SpanExporter::builder()
                    .with_tonic()
                    .with_endpoint(endpoint)
                    .build()?;
                let provider = SdkTracerProvider::builder()
                    .with_batch_exporter(exporter)
                    .with_resource(
                        Resource::builder()
                            .with_service_name(service_name.to_owned())
                            .with_attribute(KeyValue::new(
                                "service.version",
                                env!("CARGO_PKG_VERSION"),
                            ))
                            .build(),
                    )
                    .build();
                let tracer = provider.tracer(service_name.to_owned());
                (Some(provider), Some(tracer))
            }
            None => (None, None),
        };

        let otel_layer = tracer.map(|tracer| tracing_opentelemetry::layer().with_tracer(tracer));

        tracing_subscriber::registry()
            .with(filter)
            .with(otel_layer)
            .with(tracing_subscriber::fmt::layer().json())
            .try_init()?;

        Ok(Telemetry { provider })
    }

    /// Flush and shut down. Called on graceful shutdown so buffered spans are not
    /// lost, which would make the trace look truncated rather than missing.
    pub fn shutdown(self) {
        if let Some(provider) = self.provider
            && let Err(error) = provider.shutdown()
        {
            eprintln!("telemetry shutdown failed: {error}");
        }
    }
}
