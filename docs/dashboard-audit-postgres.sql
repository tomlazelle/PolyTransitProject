-- PolyTransit dashboard audit store (docs/dashboard-audit.md, US-009). One row per sensitive dashboard action: who, what, where, the outcome.
-- Rows are append-only through the dashboard: the intent is inserted before the action runs (completed_at and result are NULL, which reads as "incomplete"),
-- then completed once with the outcome. Nothing else is updated, and only the retention role may delete.
-- Payload text is never stored. The one exception is a repair diff, which is encrypted by the application (AES-GCM) before it reaches repair_diff.
-- Apply this script with a role that may create schemas and roles (a migration), never from the running dashboard.

CREATE SCHEMA IF NOT EXISTS dashboard_audit;

-- Group roles. Grant membership to the login the dashboard uses (writer) and to the login of the retention job (retention); they are different logins.
DO $$ BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'dashboard_audit_writer') THEN CREATE ROLE dashboard_audit_writer NOLOGIN; END IF;
    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'dashboard_audit_retention') THEN CREATE ROLE dashboard_audit_retention NOLOGIN; END IF;
END $$;

CREATE TABLE IF NOT EXISTS dashboard_audit.actions (
    id                    uuid        PRIMARY KEY,
    seq                   bigint      GENERATED ALWAYS AS IDENTITY UNIQUE,
    actor_subject         text        NOT NULL,
    actor_name            text,
    actor_roles           text[]      NOT NULL,
    action                text        NOT NULL CHECK (action IN ('payload-reveal', 'replay-dry-run', 'replay-execute', 'repair', 'contract-publish', 'retention-purge')),
    environment           text,
    provider              text,
    destination           text,
    message_ids           text[]      NOT NULL DEFAULT '{}',
    correlation_id        text        NOT NULL,
    started_at            timestamptz NOT NULL,
    completed_at          timestamptz,
    result                text        CHECK (result IN ('dry-run', 'accepted', 'unknown', 'rejected', 'denied', 'failed')),
    outcomes              jsonb,
    detail                text,
    repair_original_id    text,
    repair_new_id         text,
    repair_original_sha256 text,
    repair_new_sha256     text,
    repair_diff           bytea,
    repair_key_id         text,
    CHECK ((completed_at IS NULL) = (result IS NULL))
);
CREATE INDEX IF NOT EXISTS dashboard_audit_started_idx ON dashboard_audit.actions (started_at);
CREATE INDEX IF NOT EXISTS dashboard_audit_actor_idx ON dashboard_audit.actions (actor_subject, seq);
CREATE INDEX IF NOT EXISTS dashboard_audit_environment_idx ON dashboard_audit.actions (environment, seq);
CREATE INDEX IF NOT EXISTS dashboard_audit_message_ids_idx ON dashboard_audit.actions USING gin (message_ids);

-- A completed record never changes again, whoever asks (the column grants below already stop the dashboard from touching anything but the outcome).
CREATE OR REPLACE FUNCTION dashboard_audit.actions_complete_once() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF OLD.completed_at IS NOT NULL THEN
        RAISE EXCEPTION 'an audit record that is completed cannot be changed' USING ERRCODE = 'insufficient_privilege';
    END IF;
    RETURN NEW;
END $$;
DROP TRIGGER IF EXISTS actions_complete_once ON dashboard_audit.actions;
CREATE TRIGGER actions_complete_once BEFORE UPDATE ON dashboard_audit.actions FOR EACH ROW EXECUTE FUNCTION dashboard_audit.actions_complete_once();

REVOKE ALL ON SCHEMA dashboard_audit FROM PUBLIC;
REVOKE ALL ON ALL TABLES IN SCHEMA dashboard_audit FROM PUBLIC;
GRANT USAGE ON SCHEMA dashboard_audit TO dashboard_audit_writer, dashboard_audit_retention;
-- The dashboard: add records, read them, complete them. No DELETE, and UPDATE only of the outcome columns.
GRANT INSERT, SELECT ON dashboard_audit.actions TO dashboard_audit_writer;
GRANT UPDATE (completed_at, result, outcomes, detail, repair_original_id, repair_new_id, repair_original_sha256, repair_new_sha256, repair_diff, repair_key_id)
    ON dashboard_audit.actions TO dashboard_audit_writer;
-- The retention job: the only role that may delete (it needs SELECT for the WHERE clause).
GRANT SELECT, DELETE ON dashboard_audit.actions TO dashboard_audit_retention;
