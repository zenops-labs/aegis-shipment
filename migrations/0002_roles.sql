-- 0002 — roles and grants: runtime cannot own or alter the schema
--
-- Rollback position: every image from 0.1.0 on can run against this migration.
-- It creates roles and grants; it changes no data and no table shape, so an
-- image revert is unaffected by it.
--
-- Why this is a migration and not a bootstrap script: the privileges the runtime
-- must NOT have are part of the schema's definition of correctness. If they lived
-- only in a runbook, a fresh environment would get them right by luck.
--
-- The credentials are not here. Roles are created without LOGIN passwords; the
-- password is set out of band by whatever provisions the environment (RDS managed
-- secret in AWS, a local .env that is never committed). Committing a password in a
-- migration would put it in every image and in the git history.
--
-- DO blocks are used because CREATE ROLE has no IF NOT EXISTS and re-running this
-- migration must be harmless.

DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'aegis_shipment_migrate') THEN
        -- Owns the schema and runs migrations. DDL rights, never used at runtime.
        CREATE ROLE aegis_shipment_migrate NOLOGIN;
    END IF;
    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'aegis_shipment_runtime') THEN
        -- What the service and worker log in as. DML only. No CREATE, no ALTER,
        -- no DROP, no ownership of any object below.
        CREATE ROLE aegis_shipment_runtime NOLOGIN;
    END IF;
END
$$;

-- The runtime must not be able to grant its own way out, and must not be able to
-- write the schema. NOCREATEROLE and NOSUPERUSER are the defaults but are set
-- explicitly so a reviewer does not have to know the PostgreSQL defaults.
ALTER ROLE aegis_shipment_runtime NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION;
ALTER ROLE aegis_shipment_migrate NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION;

-- The migration role owns the objects so the runtime cannot ALTER them.
ALTER TABLE shipment OWNER TO aegis_shipment_migrate;
ALTER TABLE shipment_event OWNER TO aegis_shipment_migrate;
ALTER TABLE outbox OWNER TO aegis_shipment_migrate;

GRANT USAGE ON SCHEMA public TO aegis_shipment_runtime, aegis_shipment_migrate;

-- Read and write rows; no TRUNCATE, no REFERENCES, no TRIGGER.
-- No DELETE on shipment_event: the timeline is append-only. A consumer mistake
-- must surface as a constraint violation, not as a silent gap in the history.
GRANT SELECT, INSERT, UPDATE ON shipment TO aegis_shipment_runtime;
GRANT SELECT, INSERT ON shipment_event TO aegis_shipment_runtime;

-- The outbox relay reads unpublished rows and marks them published.
GRANT SELECT, INSERT, UPDATE ON outbox TO aegis_shipment_runtime;

-- New objects created later by the migration role inherit the same grants, so a
-- future migration does not have to remember to repeat them.
ALTER DEFAULT PRIVILEGES FOR ROLE aegis_shipment_migrate IN SCHEMA public
    GRANT SELECT, INSERT, UPDATE, DELETE ON TABLES TO aegis_shipment_runtime;
