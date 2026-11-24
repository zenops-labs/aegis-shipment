# aegis-shipment

The shipment domain service: owns the data model, the state machine, the database schema and the events.

**Status: scaffold only.** No application code exists. First implementation task `AEGIS-052` is unapproved.

## Responsibility

This service owns:

- the domain model and the legal state transitions;
- the gRPC contract implementation (`aegis-project/contracts/proto/`);
- SQL migrations and the per-environment database role usage;
- event publication and consumption, including idempotency and dead-lettering;
- an optional worker binary, deployable separately if independent scaling or failure isolation is demonstrated.

It does **not** own the external REST shape, authentication, or Kubernetes deployment.

## Domain, deliberately small

| Entity | Purpose |
| --- | --- |
| `shipment` | one parcel journey: `created`, `in_transit`, `delivered`, `cancelled` |
| `shipment_event` | append-only tracking timeline, unique on `idempotency_key` |
| `outbox` | only if the outbox pattern is adopted (see the data design doc) |

No real people, no addresses beyond coarse synthetic site codes, no payment data.

## Events

| Subject | Consumers |
| --- | --- |
| `aegis.shipment.created.v1` | worker, audit |
| `aegis.shipment.status_changed.v1` | worker, audit |

Rules that must hold in code, not only in a document:

- a consumer is idempotent on `idempotency_key`;
- duplicate delivery is a test case;
- failures after `max_deliver` reach a dead-letter subject with headers preserved;
- the publisher either uses an outbox or documents the dual-write gap.

## Stack

Rust: Tonic, Tokio, SQLx, `tracing` + OpenTelemetry. PostgreSQL. NATS JetStream. See `aegis-project/docs/adr/0004-application-runtime-topology.md` (Proposed).

## Verification

```bash
# Not yet runnable. Once code exists:
cargo fmt --check
cargo clippy --all-targets -- -D warnings
cargo test
# integration tests need a live database; state the connection method used
```

## Migrations

Forward-only, additive within one release so a Git revert of the image stays safe. Every migration states which image versions can run against it. Runtime roles never hold DDL rights.

## Canonical context

[aegis-project](https://github.com/zenops-labs/aegis-project) holds requirements, decisions, contracts and the data design. This README summarises; it does not decide.

## Licence

Apache-2.0. See `LICENSE` and `NOTICE`.
