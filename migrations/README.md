# Migrations

Forward-only and additive within one release, so that reverting the image is
always safe. Read this before adding one.

## The rule

A migration may add. It may not drop a table, drop a column, rename a column,
narrow a type, or add a `NOT NULL` column without a default — not inside one
release. A destructive change takes **two releases**:

1. Release N stops writing the thing.
2. Release N+1 removes it, once N can no longer be running.

Why: a Git revert of the image has to work. If N+1's migration dropped a column
that N reads, the revert deploys code that crashes on its first query, and the
rollback path *is* the incident.

The runtime role has no DDL rights (`0002_roles.sql`), so a running service
cannot apply a migration even by accident. Migrations are a separate role's job.

## Each migration states its rollback position

"Rollback position" answers: which image versions can run against this schema?
It goes at the top of the file, because that is where the person under pressure
looks.

| Migration | Adds | Rollback position |
| --- | --- | --- |
| `0001_shipment.sql` | `shipment`, `shipment_event`, `outbox` and their indexes and constraints | every image from 0.1.0 on; it is the first migration, so reverting below 0.1.0 means dropping the schema deliberately |
| `0002_roles.sql` | `aegis_shipment_migrate` and `aegis_shipment_runtime` roles, owners and grants | every image from 0.1.0 on; it changes no data and no table shape |

## Roles

| Role | Rights | Used by |
| --- | --- | --- |
| `aegis_shipment_migrate` | owns the tables; DDL | the migration job only |
| `aegis_shipment_runtime` | `SELECT`, `INSERT`, `UPDATE` on `shipment` and `outbox`; `SELECT`, `INSERT` on `shipment_event`; no DDL, no ownership | the service and the worker |

`DELETE` is deliberately absent on `shipment_event`. The timeline is append-only;
a consumer bug must surface as a privilege error, not as a silent gap.

Neither role is given a password in a migration. Committing one would put it in
every image and in the Git history. Passwords are set out of band — a managed
secret in AWS, an uncommitted `.env` locally.

Verified locally, 2026-11-24, PostgreSQL 17 (`postgres:17-alpine`):

```
SET ROLE aegis_shipment_runtime;
CREATE TABLE should_not_exist (id int);
-- ERROR:  permission denied for schema public
ALTER TABLE shipment ADD COLUMN should_not_exist int;
-- ERROR:  must be owner of table shipment
DROP TABLE shipment;
-- ERROR:  must be owner of table shipment
DELETE FROM shipment_event;
-- ERROR:  permission denied for table shipment_event
```

## Applying them

```bash
# local, against the container from tests/README.md
docker exec -i <pg-container> psql -U <admin> -d <db> -v ON_ERROR_STOP=1 < migrations/0001_shipment.sql
docker exec -i <pg-container> psql -U <admin> -d <db> -v ON_ERROR_STOP=1 < migrations/0002_roles.sql
```

Every migration is written to be re-runnable: `IF NOT EXISTS` on every object,
`DO` blocks instead of bare `CREATE ROLE`. That is not a substitute for a
migration tracker; it is a safeguard for the person who ran one by hand.

## Compile-time checked queries

ADR-0004 chooses SQLx for compile-time checking. `SQLX_OFFLINE_DIR` and a
committed `.sqlx` cache are the mechanism: `cargo sqlx prepare` against a migrated
database, then CI builds with `SQLX_OFFLINE=true` and never needs a live
Postgres. The cache is **not** committed yet — see the AEGIS-052 report, which
records this as a known gap rather than a finished control.
