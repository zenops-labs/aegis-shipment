# Direct dependencies

**Status:** `Verified` for the versions below, 2026-11-24. Next action: re-check on the
next dependency change; a new crate without a row here is an incomplete change.

27 direct dependencies. Licences read from `cargo metadata`, not assumed. All are
Apache-2.0, MIT, or dual-licensed with one of those available, so the permissive path is
always open and nothing copyleft-only is pulled in.

## Why each is here

| Crate | Version | Licence | Why it is here |
| --- | --- | --- | --- |
| `tokio` | 1.54.1 | MIT | the async runtime; one runtime for Tonic, SQLx and NATS |
| `tonic` | 0.14.9 | MIT | the gRPC server and client |
| `tonic-prost` | 0.14.9 | MIT | tonic 0.14 emits code referencing `tonic_prost::ProstCodec`, so any crate that includes generated code must declare it |
| `tonic-prost-build` | 0.14.9 | MIT | build-time protobuf codegen |
| `tonic-health` | 0.14.9 | MIT | the standard gRPC health service, used for readiness |
| `prost` | 0.14.6 | Apache-2.0 | generated message types |
| `sqlx` | 0.8.6 | MIT OR Apache-2.0 | parameterised SQL, chosen over an ORM by ADR-0004 to keep SQL visible and catch schema drift |
| `async-nats` | 0.53.0 | Apache-2.0 | JetStream client: streams, durable consumers, acks |
| `futures-util` | 0.3.34 | MIT OR Apache-2.0 | `StreamExt` for the pull consumer's message stream |
| `opentelemetry` | 0.32.0 | Apache-2.0 | trace API, pinned by ADR-0004 |
| `opentelemetry_sdk` | 0.32.1 | Apache-2.0 | the tracer provider and batch exporter |
| `opentelemetry-otlp` | 0.32.0 | Apache-2.0 | OTLP export over gRPC |
| `opentelemetry-semantic-conventions` | 0.32.1 | Apache-2.0 | standard attribute names |
| `tracing-opentelemetry` | 0.33.0 | MIT | the bridge from `tracing` spans to OpenTelemetry |
| `tracing` | 0.1.44 | MIT | structured logging and spans |
| `tracing-subscriber` | 0.3.23 | MIT | JSON log output and environment filtering |
| `serde` | 1.0.229 | MIT OR Apache-2.0 | derive for the event payloads |
| `serde_json` | 1.0.154 | MIT OR Apache-2.0 | event payloads; JSON because `DATA_AND_MESSAGING.md` section 3 names no encoding and JSON needs no schema registry |
| `thiserror` | 2.0.21 | MIT OR Apache-2.0 | typed errors without hand-written `Display` impls |
| `uuid` | 1.29.3 | Apache-2.0 OR MIT | shipment and event identifiers |
| `chrono` | 0.4.45 | MIT OR Apache-2.0 | timestamps; chosen over `time` for its RFC 3339 formatting, which the event schema requires |
| `tokio-stream` | 0.1.19 | MIT | **dev only**: adapting a `TcpListener` for the in-process gRPC test server |

## Transitive licences

333 crates in the graph. Every licence found is permissive or dual-licensed with a
permissive option. Two crates (`r-efi`) are `MIT OR Apache-2.0 OR LGPL-2.1-or-later`,
so the MIT/Apache-2.0 option is available and no copyleft obligation attaches. No crate
is licensed under GPL, AGPL or SSPL alone.

`cargo test` does not generate an SBOM. That is a supply-chain task (`AEGIS-056`) and is
not claimed here.

## How to re-check

```bash
cargo metadata --format-version 1 --all-features | \
  jq -r '.packages[] | "\(.name) \(.version) \(.license)"' | sort
```

or `cargo deny check licenses` once that tool is in the verified toolchain. It is not
today, so this file was produced from `cargo metadata` by hand.
