-- PolyTransit Python outbox, schema version 1 (docs/outbox-python.md). Isolated from the .NET table 'polytransit_outbox'.
-- One row per message, written in the SAME PostgreSQL transaction as the caller's business change. owner is the mandatory logical scope:
-- a dispatcher claims only rows of its own scope. message_id is the envelope messageId, reused on every attempt; headers/body are the wire
-- message exactly. A claim sets claim_token and lease_until (database clock); state 'failed' is poison and is never retried automatically.
-- attempts counts claims that reached the broker's decision; deferrals counts claims that never left the process (broker unreachable) and are not
-- charged against max_attempts, so an outage never poisons committed messages.
SELECT pg_advisory_xact_lock(hashtext('polytransit_py_outbox_v1'));
CREATE TABLE IF NOT EXISTS polytransit_py_outbox_v1 (
    seq             bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    owner           text        NOT NULL CHECK (owner <> '' AND length(owner) <= 200),
    message_id      uuid        NOT NULL,
    contract        text        NOT NULL,
    endpoint        text,
    headers         jsonb       NOT NULL,
    body            text        NOT NULL,
    state           text        NOT NULL DEFAULT 'pending' CHECK (state IN ('pending', 'sent', 'failed')),
    attempts        integer     NOT NULL DEFAULT 0,
    deferrals       integer     NOT NULL DEFAULT 0,
    next_attempt_at timestamptz NOT NULL DEFAULT now(),
    lease_until     timestamptz,
    claim_token     text,
    last_error      text,
    created_at      timestamptz NOT NULL DEFAULT now(),
    sent_at         timestamptz,
    failed_at       timestamptz,
    UNIQUE (owner, message_id)
);
CREATE INDEX IF NOT EXISTS polytransit_py_outbox_v1_pending_idx ON polytransit_py_outbox_v1 (owner, next_attempt_at, seq) WHERE state = 'pending';
CREATE INDEX IF NOT EXISTS polytransit_py_outbox_v1_sent_idx ON polytransit_py_outbox_v1 (owner, sent_at) WHERE state = 'sent';
