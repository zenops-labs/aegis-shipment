# Aegis shipment domain service

A Rust workspace. Two binaries share one domain crate and one schema:

| Binary | Purpose | Default in the milestone |
| --- | --- | --- |
| `shipment-server` | gRPC server, owns the state machine and the database | yes |
| `shipment-worker` | JetStream consumer; projects events into the read model | **no** — in-process consumption is the default (ADR-0004) |

## Crates

| Crate | Owns |
| --- | --- |
| `shipment-domain` | the domain model and the transition table. No I/O, no async |
| `shipment-store` | schema access: SQLx queries, idempotency, the transactional outbox |
| `shipment-messaging` | NATS JetStream publication, consumption and bounded delivery |
| `shipment-contract` | the gRPC and event shapes, generated from the vendored contract |
| `shipment-service` | the Tonic implementation and the wiring both binaries share |
| `shipment-server` | binary: gRPC server |
| `shipment-worker` | binary: the optional separate consumer |

## Contract provenance — read this before changing a message shape

`aegis-project/contracts/proto/` and `aegis-project/contracts/events/` are the
canonical contracts and exist as of 2026-11-25 (ADR-0003 is `Accepted`). This
repository vendors them and pins the commit in `contracts/PINNED_CONTRACT`;
`scripts/verify-contract-pin.sh` fails if a vendored byte differs from that commit.
See [docs/CONTRACT_PROVENANCE.md](docs/CONTRACT_PROVENANCE.md) before changing a
message shape: a shape change starts in `aegis-project`, not here.

## Toolchain

Pinned in `rust-toolchain.toml` to **1.97.1** — the version recorded as verified in
`aegis-project/coordination/repositories.yaml`.

> [!WARNING]
> A version number does not prove a toolchain is complete. On the machine this
> was written the named `1.97.1` toolchain was installed **rustc-only**: no
> `rust-std`, and no `cargo` of its own. `rustc --version` and `cargo --version`
> both printed `1.97.1`, and every build failed with `can't find crate for std`.
>
> On a fresh machine run:
>
> ```bash
> rustup toolchain install 1.97.1 --component rustfmt clippy
> rustc --version && cargo --version && cargo build --workspace
> ```
>
> If `rustup toolchain uninstall 1.97.1` then reinstalling fixes a broken install,
> do that rather than switching the pin. Do not fall back to `stable` to make a
> build pass: `stable` moves without a commit, so the compiler would change
> unreviewed.

## Verification

```bash
cargo fmt --all --check
cargo clippy --workspace --all-targets --all-features -- -D warnings
cargo test --workspace                             # 39 unit and contract tests, no infrastructure
cargo test --workspace --features integration -- --test-threads=1   # +18, needs Postgres and NATS
```

The integration tests are gated on the `integration` **feature** so they never run
silently and never pass by skipping. `tests/README.md` has the commands to start
PostgreSQL and NATS on loopback, the migration order, and which profile the results
in the `AEGIS-052` report came from.

Last full run, 2026-11-24, against fresh containers (`postgres:17-alpine`,
`nats:2.11-alpine -js`) on loopback:

```
cargo test --workspace --features integration -- --test-threads=1   exit 0
  57 passed; 0 failed; 0 ignored
    contract  5 unit + 7 contract
    domain   11
    service  16
    messaging 5 integration
    service   5 end-to-end over gRPC
    store     8 integration
```

## Dependencies

27 direct dependencies, all Apache-2.0, MIT, or dual-licensed with one of the two
available. None is copyleft-only. The record and the reasoning for each are in
`docs/DEPENDENCIES.md`.

## Migrations

Forward-only and additive within a release, so reverting the image stays safe.
The runtime role has no DDL rights; migrations run as a separate role. See
`migrations/README.md`, which states each migration's rollback position.

## Canonical context

[aegis-project](https://github.com/zenops-labs/aegis-project) holds requirements,
decisions, contracts and the data design. This README summarises; it does not
decide.

## Licence

Apache-2.0. See `LICENSE` and `NOTICE`.
