-- PolyTransit outbox (docs/outbox.md). One row per message to publish, written in the SAME local transaction as your business change.
-- seq orders rows; message_id is the envelope messageId and is reused on every attempt; headers/body are the wire message exactly.
-- ordering_key (optional): rows with one key are published one at a time in seq order. attempts is counted when a dispatcher claims the row.
-- owner is the logical outbox scope (ADR 014): a dispatcher claims only rows of its own scope; '' is the default scope.
-- The dispatcher claims due rows with FOR UPDATE SKIP LOCKED plus a lease (lease_until, database clock); state 'failed' is poison.
CREATE TABLE IF NOT EXISTS polytransit_outbox (
    seq             bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    message_id      uuid        NOT NULL UNIQUE,
    contract        text        NOT NULL,
    endpoint        text,
    ordering_key    text,
    headers         jsonb       NOT NULL,
    body            text        NOT NULL,
    state           text        NOT NULL DEFAULT 'pending' CHECK (state IN ('pending', 'sent', 'failed')),
    attempts        integer     NOT NULL DEFAULT 0,
    next_attempt_at timestamptz NOT NULL DEFAULT now(),
    lease_until     timestamptz,
    claim_token     text,
    last_error      text,
    created_at      timestamptz NOT NULL DEFAULT now(),
    sent_at         timestamptz,
    failed_at       timestamptz,
    owner           text        NOT NULL DEFAULT ''
);
DO $$ BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_attribute WHERE attrelid = to_regclass('polytransit_outbox') AND attname = 'owner' AND NOT attisdropped) THEN
        ALTER TABLE polytransit_outbox ADD COLUMN owner text NOT NULL DEFAULT '';
        DROP INDEX IF EXISTS polytransit_outbox_pending_idx;
        DROP INDEX IF EXISTS polytransit_outbox_key_idx;
    END IF;
END $$;
CREATE INDEX IF NOT EXISTS polytransit_outbox_pending_owner_idx ON polytransit_outbox (owner, next_attempt_at, seq) WHERE state = 'pending';
CREATE INDEX IF NOT EXISTS polytransit_outbox_key_owner_idx ON polytransit_outbox (owner, ordering_key, seq) WHERE ordering_key IS NOT NULL AND state <> 'sent';
CREATE INDEX IF NOT EXISTS polytransit_outbox_sent_idx ON polytransit_outbox (sent_at) WHERE state = 'sent';
