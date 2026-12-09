-- PolyTransit inbox (docs/idempotency.md). One table shared by every SDK and every consumer; the key is (consumer, message_id)
-- where consumer is the consumer queue name "<application>.<contract-name>" and message_id the envelope messageId.
CREATE TABLE IF NOT EXISTS polytransit_inbox (
    consumer     text        NOT NULL,
    message_id   text        NOT NULL,
    state        text        NOT NULL CHECK (state IN ('processing', 'done')),
    lease_until  timestamptz NOT NULL,
    completed_at timestamptz,
    created_at   timestamptz NOT NULL DEFAULT now(),
    claim_token  text,
    PRIMARY KEY (consumer, message_id)
);
ALTER TABLE polytransit_inbox ADD COLUMN IF NOT EXISTS claim_token text;
CREATE INDEX IF NOT EXISTS polytransit_inbox_done_idx ON polytransit_inbox (completed_at) WHERE state = 'done';
