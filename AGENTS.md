# Agent instructions — aegis-shipment

This repository owns the shipment domain: data model, state machine, schema, events and the optional worker.

**No application code exists yet.** Do not start implementing until `AEGIS-052` is approved in `aegis-project/coordination/APPROVALS.md`.

## Read first

1. `aegis-project/docs/architecture/DATA_AND_MESSAGING.md` — the authoritative data and messaging design.
2. `aegis-project/contracts/proto/` and `contracts/events/` — the contracts you implement.
3. `aegis-project/docs/adr/0004-application-runtime-topology.md`.

## Boundaries

You may:

- write Rust code, SQL migrations, tests and documentation here;
- add dependencies, recording licence and purpose in the PR.

You may not:

- shape the external REST API — that is `aegis-api`;
- change an event subject or field without a contract PR in `aegis-project` first;
- run a destructive migration inside a single release (see the one-release compatibility rule);
- grant the runtime database role DDL rights;
- commit credentials, `.env` files, dumps or state.

## Non-negotiables in this codebase

- **Parameterised SQL only.** No string-built queries, ever.
- **Additive migrations within a release**, so reverting the image is safe.
- **Idempotency on `idempotency_key`**, enforced by a unique constraint, not by application logic alone.
- **Bounded queues.** Backpressure must produce a pause, not unbounded memory growth.
- **Deadlines on every gRPC call**, propagated from the caller.
- **Readiness reflects dependencies; liveness does not.** A liveness probe that checks the database causes a restart loop during a database outage.

## Worker

The worker is a second binary in this repository, not a third service and not a new repository (D-001). Deploy it separately only if an experiment demonstrates independent scaling or failure isolation; otherwise consume in-process.

## Testing

Unit tests for the transition table and idempotency. Integration tests against a real PostgreSQL and a real NATS, because a mock would prove nothing about the behaviour that matters. Label any test that needs a cluster.

## Handoff

Put the commands you ran and their output in the PR body. "Tests pass" is not evidence.
