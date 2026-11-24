# Tests

Two kinds, with a hard boundary between them.

| Kind | Runs with | Needs |
| --- | --- | --- |
| Unit and contract | `cargo test` | nothing |
| Integration | `cargo test --features integration` | a real PostgreSQL and a real NATS |

The integration tests are gated on a **feature**, not on an environment variable and
not on `#[ignore]`.

Why the feature and not the alternatives:

- An `#[ignore]`d test silently does not run. A suite that reports "ok" while skipping
the tests that matter is worse than no suite.
- Detecting the environment and returning early makes a green run mean "the database
was not there", which is not a result.
- A feature makes the requirement visible in the command. If you did not type
`--features integration`, you did not run the integration tests and the output says so.

A mock would prove nothing here. The behaviour under test is the *database's* and the
*broker's*: a unique constraint rejecting a second insert, a transaction rolling back
all three writes, `max_deliver` stopping redelivery, a durable consumer resuming.
Substituting an in-memory double tests this repository's opinion of those rules instead
of the rules.

## Starting the dependencies

PostgreSQL 17, on loopback only:

```bash
docker run -d --name aegis-pg \
  -p 127.0.0.1:55432:5432 \
  -e POSTGRES_PASSWORD=aegis -e POSTGRES_USER=aegis_admin -e POSTGRES_DB=aegis \
  postgres:17-alpine
```

Apply the migrations, **in numeric order**. Only 0005 needs the schema owner, and it
must run before any migration that creates an object:

```bash
for m in 0001_shipment 0002_roles 0005_migration_role_can_create 0003_deferrable_event_fk 0004_outbox_idempotency_key; do
  docker exec -i aegis-pg psql -U aegis_admin -d aegis -v ON_ERROR_STOP=1 < migrations/$m.sql
done
```

> [!IMPORTANT]
> 0005 is numbered after the migrations it unblocks, which is confusing and is
> recorded here rather than hidden. It grants the migration role `CREATE` on the
> schema, which 0003 and 0004 need for `ALTER`/`CREATE INDEX`. Applying the files in
> strict numeric order is therefore **wrong**: 0003 runs before 0005 and fails. This
> happened during verification, and the fresh database silently lacked the deferrable
> constraint, which made every create return `Unavailable`.
>
> The clean fix is to fold the grant into 0002, which cannot be done by editing a
> migration that has already run. Until then this ordering is the documented one.

Give the two roles local passwords. These are throwaway and belong to a container on
loopback; they are never committed and never used anywhere else:

```bash
docker exec -i aegis-pg psql -U aegis_admin -d aegis <<'SQL'
ALTER ROLE aegis_shipment_migrate LOGIN PASSWORD 'migrate-local-dev';
ALTER ROLE aegis_shipment_runtime LOGIN PASSWORD 'runtime-local-dev';
SQL
```

NATS 2.11 with JetStream, on loopback only:

```bash
docker run -d --name aegis-nats \
  -p 127.0.0.1:4222:4222 -p 127.0.0.1:8222:8222 \
  nats:2.11-alpine -js -m 8222
```

## Running them

```bash
AEGIS_TEST_DATABASE_URL="postgres://aegis_shipment_runtime:runtime-local-dev@127.0.0.1:55432/aegis" \
AEGIS_TEST_FIXTURE_DATABASE_URL="postgres://aegis_shipment_migrate:migrate-local-dev@127.0.0.1:55432/aegis" \
AEGIS_TEST_NATS_URL="nats://127.0.0.1:4222" \
cargo test --workspace --features integration -- --test-threads=1
```

`--test-threads=1` because several tests clear the same tables. That is a limitation of
this harness, not of the service: the honest fix is a database per test, and it is worth
it once there are more than a dozen of them.

**No default connection string.** A test that silently points at the wrong database is
worse than one that refuses to run, so a missing variable panics with a message naming
what it must be.

## Which profile was run

Record this whenever you report integration results. The distinction matters: local
containers prove the SQL and the protocol, not the cloud behaviour.

- **Local profile** — containers on loopback, as above. This is what the `AEGIS-052`
  report used. It says nothing about RDS, IAM authentication, or an EKS-hosted broker.
- **Cluster profile** — the k3d profile. Not run for this task, and not claimed.

## The store harness uses two connections, on purpose

`tests/common/mod.rs` connects as the **runtime role** for the code under test, so the
DDL-refusal test is not vacuous, and as the **migration role** only to clear tables
between tests. The runtime role has no `DELETE` on `shipment_event` — the timeline is
append-only — and the response to that is not to weaken the production grant so tests
can tidy up.

## What each integration test proves

| Test | Proves |
| --- | --- |
| `store::migrations_are_applied_and_the_runtime_role_has_no_ddl_rights` | the role split is real |
| `store::replaying_a_create_writes_nothing_second_time` | idempotency on the constraint |
| `store::concurrent_creates_with_the_same_key_produce_one_row` | the constraint, not the application, decides under a race |
| `store::a_concurrent_advance_is_refused_rather_than_skipping_a_state` | a lost update is refused, not ignored |
| `messaging::a_slow_handler_pauses_the_pull_instead_of_growing_memory` | bounded memory, backlog on the broker |
| `messaging::a_durable_consumer_resumes_where_it_left_off` | a restart does not replay |
| `messaging::duplicate_publication_is_dropped_by_the_message_id_window` | `Nats-Msg-Id` dedup |
| `service::create_over_grpc_writes_one_row_and_is_idempotent` | the whole path, over the wire |
| `service::the_outbox_relay_publishes_and_the_consumer_records_a_duplicate_once` | duplicate delivery produces exactly one row (E-3) |
