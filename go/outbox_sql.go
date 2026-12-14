package polytransit

// The SQL the outbox runs: the shared table and the versioned stored functions (docs/adr/018-outbox-stored-functions.md). Generated from docs/ and
// kept equal to it by outbox_test.go; change the SQL in docs/ (and the .NET store) first, then regenerate this file.

// OutboxSchema is the outbox table and indexes (shared with the .NET, Python and TypeScript SDKs). Identical to docs/outbox-postgres.sql; a test keeps them equal.
const OutboxSchema = `-- PolyTransit outbox (docs/outbox.md). One row per message to publish, written in the SAME local transaction as your business change.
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
`

// OutboxFunctions is the versioned functions every outbox operation calls. Identical to docs/outbox-postgres-functions.sql; a test keeps them equal.
const OutboxFunctions = `-- revision: 2
-- PolyTransit outbox functions, version 1 (docs/adr/018-outbox-stored-functions.md). Apply AFTER docs/outbox-postgres.sql, as a migration, with a
-- role that owns (or may use) the polytransit_outbox table and can create functions. Idempotent; the table and its rows are not changed.
-- Every function is SECURITY DEFINER with a search_path pinned to the schema that holds the table, so a caller needs only EXECUTE and no table privilege. The scope (owner) is an argument: the functions do not authenticate it, exactly as the direct-SQL stores do not.
-- Names end in _v1 and keep their signature and result forever; an incompatible change is a new _v2 function next to them, so old and new SDK
-- releases can run side by side against one database. The revision above (also stored as a comment on the enqueue function) counts bodies and additions within
-- v1: an SDK that installs the functions itself does so only when the installed revision is older than its own, so an older build never overwrites a newer one. Rows are claimed and fenced as the .NET store does; see the ADR for the deliberate differences.
BEGIN;
SELECT pg_advisory_xact_lock(hashtextextended('polytransit_outbox_schema', 0));
-- Pin the functions to the schema that holds the table (found by name, quoted), not to whatever the installing session happens to list first.
DO $do$
DECLARE
    table_schema text;
BEGIN
    SELECT n.nspname INTO table_schema FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace WHERE c.oid = to_regclass('polytransit_outbox');
    IF table_schema IS NULL THEN
        RAISE EXCEPTION 'The polytransit_outbox table is not visible on this session''s search_path: apply docs/outbox-postgres.sql first (and install from a session whose search_path lists the table''s schema).';
    END IF;
    PERFORM set_config('search_path', quote_ident(table_schema) || ', pg_catalog, pg_temp', true);
END
$do$;

-- Writer: store one message in the caller's transaction. Returns 'enqueued' (a row was written), 'duplicate' (an identical retry: same message id, owner
-- and content, nothing written) or 'conflict' (the id is taken by different content or another owner, nothing written). A result, not an error, so the
-- caller's transaction stays usable. Writers of one ordering key are serialized until commit (the .NET lock key), so commit order equals seq order.
CREATE OR REPLACE FUNCTION polytransit_outbox_enqueue_v1(p_owner text, p_message_id uuid, p_contract text, p_endpoint text, p_ordering_key text, p_headers jsonb, p_body text)
RETURNS text LANGUAGE plpgsql SECURITY DEFINER SET search_path FROM CURRENT AS $fn$
DECLARE
    existing polytransit_outbox%ROWTYPE;
BEGIN
    IF p_owner IS NULL OR p_message_id IS NULL OR p_contract IS NULL OR p_headers IS NULL OR p_body IS NULL THEN
        RAISE EXCEPTION 'polytransit_outbox_enqueue_v1: owner, message id, contract, headers and body are required' USING ERRCODE = '22004';
    END IF;
    IF p_ordering_key IS NOT NULL THEN
        PERFORM pg_advisory_xact_lock(hashtextextended(CASE WHEN p_owner = '' THEN p_ordering_key ELSE p_owner || chr(1) || p_ordering_key END, 1));
    END IF;
    INSERT INTO polytransit_outbox (message_id, contract, endpoint, ordering_key, headers, body, owner)
    VALUES (p_message_id, p_contract, p_endpoint, p_ordering_key, p_headers, p_body, p_owner)
    ON CONFLICT (message_id) DO NOTHING;
    IF FOUND THEN
        RETURN 'enqueued';
    END IF;
    SELECT * INTO existing FROM polytransit_outbox WHERE message_id = p_message_id;
    IF NOT FOUND THEN
        -- The id is taken by a row committed after this transaction's snapshot (REPEATABLE READ or SERIALIZABLE): not a conflict we can judge, so retry the transaction.
        RAISE EXCEPTION 'outbox message % exists but is not visible to this transaction; retry the transaction', p_message_id USING ERRCODE = '40001';
    END IF;
    IF existing.owner = p_owner AND existing.contract = p_contract AND existing.endpoint IS NOT DISTINCT FROM p_endpoint
       AND existing.ordering_key IS NOT DISTINCT FROM p_ordering_key AND existing.body = p_body AND existing.headers = p_headers THEN
        RETURN 'duplicate';
    END IF;
    RETURN 'conflict';
END
$fn$;

-- Dispatcher: rows of this owner that used every attempt without a recorded result (a dispatcher crashed or was cancelled holding them, or
-- max_attempts was lowered) become poison. Returns how many. polytransit_outbox_claim_v1 does this too unless told not to; call this first, then claim with p_reap = false, to learn the count.
CREATE OR REPLACE FUNCTION polytransit_outbox_reap_v1(p_owner text, p_max_attempts integer)
RETURNS integer LANGUAGE plpgsql SECURITY DEFINER SET search_path FROM CURRENT AS $fn$
DECLARE
    reaped integer;
BEGIN
    UPDATE polytransit_outbox SET state = 'failed', failed_at = now(), lease_until = NULL, claim_token = NULL,
           last_error = COALESCE(last_error || E'\n', '') || 'Abandoned: ' || attempts || ' attempt(s) used (max_attempts ' || p_max_attempts
                        || ') without a recorded result: a dispatcher crashed or was cancelled, or max_attempts was lowered.'
     WHERE seq IN (SELECT o.seq FROM polytransit_outbox o
                    WHERE o.owner = p_owner AND o.state = 'pending' AND o.attempts >= p_max_attempts AND (o.lease_until IS NULL OR o.lease_until < now())
                    FOR UPDATE SKIP LOCKED);
    GET DIAGNOSTICS reaped = ROW_COUNT;
    RETURN reaped;
END
$fn$;

-- Dispatcher: claim up to p_batch_size due rows of this owner under a lease (database clock) and the caller's fencing token. Every claim counts as
-- an attempt. A row of an ordering key waits while an earlier row of that key is not 'sent' (a failed row blocks its key). Abandoned rows are reaped
-- first, so a crash loop can never leave rows pending forever; pass p_reap = false only after calling polytransit_outbox_reap_v1 yourself (to learn
-- the count) in the same transaction, which avoids scanning twice.
CREATE OR REPLACE FUNCTION polytransit_outbox_claim_v1(p_owner text, p_batch_size integer, p_lease interval, p_token text, p_max_attempts integer, p_reap boolean DEFAULT true)
RETURNS TABLE (seq bigint, message_id uuid, contract text, endpoint text, ordering_key text, headers jsonb, body text, attempts integer, claim_token text)
LANGUAGE plpgsql SECURITY DEFINER SET search_path FROM CURRENT AS $fn$
#variable_conflict use_column
BEGIN
    IF p_reap THEN
        PERFORM polytransit_outbox_reap_v1(p_owner, p_max_attempts);
    END IF;
    RETURN QUERY
    WITH due AS (
        SELECT o.seq FROM polytransit_outbox o
         WHERE o.owner = p_owner AND o.state = 'pending' AND o.attempts < p_max_attempts AND o.next_attempt_at <= now()
           AND (o.lease_until IS NULL OR o.lease_until < now())
           AND (o.ordering_key IS NULL OR NOT EXISTS (
                SELECT 1 FROM polytransit_outbox p
                 WHERE p.owner = o.owner AND p.ordering_key = o.ordering_key AND p.seq < o.seq AND p.state <> 'sent'))
         ORDER BY o.seq LIMIT p_batch_size
         FOR UPDATE OF o SKIP LOCKED),
    claimed AS (
        UPDATE polytransit_outbox o SET attempts = o.attempts + 1, lease_until = now() + p_lease, claim_token = p_token
          FROM due WHERE o.seq = due.seq
        RETURNING o.seq, o.message_id, o.contract, o.endpoint, o.ordering_key, o.headers, o.body, o.attempts, o.claim_token)
    SELECT c.seq, c.message_id, c.contract, c.endpoint, c.ordering_key, c.headers, c.body, c.attempts, c.claim_token FROM claimed c ORDER BY c.seq;
END
$fn$;

-- Dispatcher: mark a claimed row sent. False when the claim expired or was replaced (the row is untouched).
CREATE OR REPLACE FUNCTION polytransit_outbox_complete_v1(p_owner text, p_message_id uuid, p_token text)
RETURNS boolean LANGUAGE plpgsql SECURITY DEFINER SET search_path FROM CURRENT AS $fn$
BEGIN
    UPDATE polytransit_outbox SET state = 'sent', sent_at = now(), lease_until = NULL, claim_token = NULL, last_error = NULL
     WHERE owner = p_owner AND message_id = p_message_id AND claim_token = p_token AND state = 'pending' AND lease_until > now();
    RETURN FOUND;
END
$fn$;

-- Dispatcher: record a failed attempt. Returns 'pending' (retry after the backoff delay), 'failed' (poison) or NULL when the claim expired or was
-- replaced. p_permanent poisons at once. p_not_sent (nothing left the process, e.g. the broker was unreachable) does not count the attempt against
-- p_max_attempts and delays the retry by a quarter of the row's age, between p_initial_delay (at least 1 s) and p_max_delay. Otherwise the delay is
-- p_initial_delay * p_factor^(attempts - 1), capped at p_max_delay.
CREATE OR REPLACE FUNCTION polytransit_outbox_fail_v1(p_owner text, p_message_id uuid, p_token text, p_permanent boolean, p_not_sent boolean,
        p_max_attempts integer, p_initial_delay double precision, p_max_delay double precision, p_factor double precision, p_error text)
RETURNS text LANGUAGE plpgsql SECURITY DEFINER SET search_path FROM CURRENT AS $fn$
DECLARE
    uncounted boolean := COALESCE(p_not_sent, false) AND NOT COALESCE(p_permanent, false);
    new_state text;
BEGIN
    UPDATE polytransit_outbox SET
           state = CASE WHEN p_permanent OR (NOT uncounted AND attempts >= p_max_attempts) THEN 'failed' ELSE 'pending' END,
           failed_at = CASE WHEN p_permanent OR (NOT uncounted AND attempts >= p_max_attempts) THEN now() END,
           next_attempt_at = now() + make_interval(secs => CASE
                WHEN uncounted THEN GREATEST(1.0, LEAST(p_max_delay, GREATEST(p_initial_delay, extract(epoch FROM now() - created_at) / 4)))
                WHEN p_initial_delay = 0 THEN 0
                ELSE LEAST(p_max_delay, p_initial_delay * power(p_factor, LEAST(GREATEST(attempts - 1, 0), 60))) END),
           attempts = CASE WHEN uncounted THEN GREATEST(attempts - 1, 0) ELSE attempts END,
           lease_until = NULL, claim_token = NULL, last_error = left(p_error, 4000)
     WHERE owner = p_owner AND message_id = p_message_id AND claim_token = p_token AND state = 'pending' AND lease_until > now()
    RETURNING state INTO new_state;
    RETURN new_state;
END
$fn$;

-- Dispatcher: give a claimed row back at once. p_count_attempt = false for a row never handed to the transport (the attempt is not charged).
CREATE OR REPLACE FUNCTION polytransit_outbox_release_v1(p_owner text, p_message_id uuid, p_token text, p_count_attempt boolean)
RETURNS boolean LANGUAGE plpgsql SECURITY DEFINER SET search_path FROM CURRENT AS $fn$
BEGIN
    UPDATE polytransit_outbox SET lease_until = NULL, claim_token = NULL, next_attempt_at = now(),
           attempts = CASE WHEN p_count_attempt THEN attempts ELSE GREATEST(attempts - 1, 0) END
     WHERE owner = p_owner AND message_id = p_message_id AND claim_token = p_token AND state = 'pending';
    RETURN FOUND;
END
$fn$;

-- Dispatcher: delete this owner's rows sent more than p_retention ago. Returns how many.
CREATE OR REPLACE FUNCTION polytransit_outbox_purge_v1(p_owner text, p_retention interval)
RETURNS integer LANGUAGE plpgsql SECURITY DEFINER SET search_path FROM CURRENT AS $fn$
DECLARE
    purged integer;
BEGIN
    DELETE FROM polytransit_outbox WHERE owner = p_owner AND state = 'sent' AND sent_at < now() - p_retention;
    GET DIAGNOSTICS purged = ROW_COUNT;
    RETURN purged;
END
$fn$;

-- Diagnostics: this owner's poison rows, oldest failure first.
CREATE OR REPLACE FUNCTION polytransit_outbox_failed_v1(p_owner text, p_limit integer)
RETURNS TABLE (message_id uuid, contract text, endpoint text, attempts integer, last_error text)
LANGUAGE sql SECURITY DEFINER SET search_path FROM CURRENT AS $fn$
    SELECT o.message_id, o.contract, o.endpoint, o.attempts, o.last_error FROM polytransit_outbox o
     WHERE o.owner = p_owner AND o.state = 'failed' ORDER BY o.failed_at, o.seq LIMIT p_limit
$fn$;

-- Diagnostics: this owner's rows per state (the backlog and poison gauges).
CREATE OR REPLACE FUNCTION polytransit_outbox_counts_v1(p_owner text)
RETURNS TABLE (state text, total bigint)
LANGUAGE sql SECURITY DEFINER SET search_path FROM CURRENT AS $fn$
    SELECT o.state, count(*) FROM polytransit_outbox o WHERE o.owner = p_owner GROUP BY o.state
$fn$;

-- Operator: return one of this owner's poison rows to pending with its attempts reset. False when there is no such failed row.
CREATE OR REPLACE FUNCTION polytransit_outbox_requeue_failed_v1(p_owner text, p_message_id uuid)
RETURNS boolean LANGUAGE plpgsql SECURITY DEFINER SET search_path FROM CURRENT AS $fn$
BEGIN
    UPDATE polytransit_outbox SET state = 'pending', attempts = 0, next_attempt_at = now(), failed_at = NULL, last_error = NULL
     WHERE owner = p_owner AND message_id = p_message_id AND state = 'failed';
    RETURN FOUND;
END
$fn$;

-- Operator: delete one of this owner's poison rows (which also unblocks its ordering key). False when there is no such failed row.
CREATE OR REPLACE FUNCTION polytransit_outbox_discard_failed_v1(p_owner text, p_message_id uuid)
RETURNS boolean LANGUAGE plpgsql SECURITY DEFINER SET search_path FROM CURRENT AS $fn$
BEGIN
    DELETE FROM polytransit_outbox WHERE owner = p_owner AND message_id = p_message_id AND state = 'failed';
    RETURN FOUND;
END
$fn$;

-- Nobody but the owner may call them until you grant it. Example grants (roles are yours to name):
--   GRANT EXECUTE ON FUNCTION polytransit_outbox_enqueue_v1(text, uuid, text, text, text, jsonb, text) TO app_writer;
--   GRANT EXECUTE ON FUNCTION polytransit_outbox_reap_v1(text, integer), polytransit_outbox_claim_v1(text, integer, interval, text, integer, boolean),
--         polytransit_outbox_complete_v1(text, uuid, text), polytransit_outbox_fail_v1(text, uuid, text, boolean, boolean, integer, double precision, double precision, double precision, text),
--         polytransit_outbox_release_v1(text, uuid, text, boolean), polytransit_outbox_purge_v1(text, interval),
--         polytransit_outbox_failed_v1(text, integer), polytransit_outbox_counts_v1(text),
--         polytransit_outbox_requeue_failed_v1(text, uuid), polytransit_outbox_discard_failed_v1(text, uuid) TO app_dispatcher;
REVOKE ALL ON FUNCTION polytransit_outbox_enqueue_v1(text, uuid, text, text, text, jsonb, text) FROM PUBLIC;
REVOKE ALL ON FUNCTION polytransit_outbox_reap_v1(text, integer) FROM PUBLIC;
REVOKE ALL ON FUNCTION polytransit_outbox_claim_v1(text, integer, interval, text, integer, boolean) FROM PUBLIC;
REVOKE ALL ON FUNCTION polytransit_outbox_complete_v1(text, uuid, text) FROM PUBLIC;
REVOKE ALL ON FUNCTION polytransit_outbox_fail_v1(text, uuid, text, boolean, boolean, integer, double precision, double precision, double precision, text) FROM PUBLIC;
REVOKE ALL ON FUNCTION polytransit_outbox_release_v1(text, uuid, text, boolean) FROM PUBLIC;
REVOKE ALL ON FUNCTION polytransit_outbox_purge_v1(text, interval) FROM PUBLIC;
REVOKE ALL ON FUNCTION polytransit_outbox_failed_v1(text, integer) FROM PUBLIC;
REVOKE ALL ON FUNCTION polytransit_outbox_counts_v1(text) FROM PUBLIC;
REVOKE ALL ON FUNCTION polytransit_outbox_requeue_failed_v1(text, uuid) FROM PUBLIC;
REVOKE ALL ON FUNCTION polytransit_outbox_discard_failed_v1(text, uuid) FROM PUBLIC;
COMMENT ON FUNCTION polytransit_outbox_enqueue_v1(text, uuid, text, text, text, jsonb, text) IS 'polytransit outbox functions revision 2';
COMMIT;
`
