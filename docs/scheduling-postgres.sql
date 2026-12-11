-- PolyTransit native scheduler (PT-611, docs/adr/009-native-postgres-scheduler.md).
-- Created automatically by PolyTransit.Scheduling.Postgres unless you pass createSchema: false; run this file yourself in that case.
-- One table, not one queue per delay. The database clock decides due times and leases.
CREATE TABLE IF NOT EXISTS polytransit_schedules (
    id               text        PRIMARY KEY,
    kind             text        NOT NULL CHECK (kind IN ('event', 'command')),
    contract         text        NOT NULL,
    contract_version text        NOT NULL,
    endpoint         text,
    message_id       uuid        NOT NULL,
    headers          jsonb       NOT NULL,
    body             text        NOT NULL,
    owner_key        text        NOT NULL DEFAULT '',
    idempotency_key  text,
    fingerprint      text,
    state            text        NOT NULL DEFAULT 'scheduled' CHECK (state IN ('scheduled', 'dispatching', 'dispatched', 'cancelled', 'failed')),
    due_at           timestamptz NOT NULL,
    next_attempt_at  timestamptz NOT NULL DEFAULT now(),
    attempts         integer     NOT NULL DEFAULT 0,
    lease_until      timestamptz,
    claim_token      text,
    last_error       text,
    created_at       timestamptz NOT NULL,
    updated_at       timestamptz NOT NULL DEFAULT now(),
    dispatched_at    timestamptz
);
CREATE UNIQUE INDEX IF NOT EXISTS polytransit_schedules_idem_idx ON polytransit_schedules (owner_key, idempotency_key) WHERE idempotency_key IS NOT NULL;
CREATE INDEX IF NOT EXISTS polytransit_schedules_due_idx ON polytransit_schedules (due_at) WHERE state = 'scheduled';
CREATE INDEX IF NOT EXISTS polytransit_schedules_lease_idx ON polytransit_schedules (lease_until) WHERE state = 'dispatching';
CREATE INDEX IF NOT EXISTS polytransit_schedules_done_idx ON polytransit_schedules (updated_at) WHERE state IN ('dispatched', 'cancelled');
