# syntax=docker/dockerfile:1.7
#
# The image for `aegis-shipment`. AEGIS-067.
#
# Multi-stage: a Rust builder compiles one binary, and the runtime is distroless
# `cc-debian12:nonroot` at uid 65532, which is the same account the manifest
# declares. An image whose user disagreed with the manifest would fail at
# start-up with a permission error rather than at build time.
#
# Base images are pinned by digest, not tag. A tag is mutable, so `rust:1.97`
# would silently become a different compiler between two builds of the same
# commit.
#
# Both digests below are the arm64/v8 variants, verified with
# `docker buildx imagetools inspect`. Building this on an amd64 host requires
# changing them, which is deliberate friction: picking the wrong-architecture
# image fails loudly here rather than silently at runtime.

# --------------------------------------------------------------------------- build
FROM rust:1.97-bookworm@sha256:6e957ef098dcc77d33e310261e4ed5843bb108d5c3b5dc2b476cbc8b6caf53fa AS builder

# `--locked` everywhere: Cargo.lock is the reviewed set of versions, and a build
# that resolves its own would compile something nobody reviewed.
#
# protobuf-compiler is needed because the contract crate generates gRPC types in
# build.rs. It lives only in the builder; the runtime image has no protoc.
RUN apt-get update \
 && apt-get install --no-install-recommends --yes protobuf-compiler \
 && rm -rf /var/lib/apt/lists/*

WORKDIR /src

# The whole workspace is required, not just crates/server: the server depends on
# domain, store, messaging and contract through path dependencies, so a partial
# copy would not resolve. Cargo needs every member's manifest present.
COPY Cargo.toml Cargo.lock rust-toolchain.toml ./
COPY crates ./crates
COPY contracts ./contracts

# Only the server binary. The worker is a second binary in this repository by
# ADR-0004 and has its own Deployment decision; it is not baked in here, so this
# image has exactly one entrypoint and no ambiguity about what starts.
RUN cargo build --release --locked --bin shipment-server

# -------------------------------------------------------------------------- runtime
FROM gcr.io/distroless/cc-debian12:nonroot@sha256:9ae6393649d0c55122c66fe6d4803b0d85b2d7b60b2b09b690ce80c086f40a83

# Migrations are copied in because the server applies them at start-up in the
# local profile. They are read-only data, owned by the runtime uid, so a
# read-only root filesystem stays possible.
COPY --from=builder --chown=65532:65532 /src/target/release/shipment-server /usr/local/bin/shipment-server
COPY --chown=65532:65532 migrations /migrations

USER 65532:65532

# 50051 is the gRPC port in docs/architecture/DATA_AND_MESSAGING.md. This image
# serves gRPC only -- it has no HTTP listener at all -- so Kubernetes probes must
# be gRPC health probes, not httpGet. The standard gRPC health service is
# registered by `tonic_health` in crates/server/src/main.rs.
EXPOSE 50051

# No HEALTHCHECK: probes belong to the orchestrator, which can distinguish
# readiness from liveness. A Docker-embedded check would be a second, silently
# disagreeing definition of health.

# `exec` form so the binary is PID 1 and receives SIGTERM directly. With the
# shell form the signal would go to a shell, and the graceful drain in
# main.rs would never run.
ENTRYPOINT ["/usr/local/bin/shipment-server"]
