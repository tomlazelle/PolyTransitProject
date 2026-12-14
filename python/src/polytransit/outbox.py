"""Transactional PostgreSQL outbox for Python (docs/outbox-python.md, PT-920).

The caller's business rows and the message to publish commit in **one PostgreSQL transaction**; a separate dispatcher publishes committed
messages afterwards and retries until the broker confirms. The guarantee is **at-least-once**, never exactly-once: a crash after the broker
confirmed but before the result was recorded publishes the same message (same ``messageId``) again, which the consumer inbox deduplicates.

Three parts, deliberately separate:

* :class:`PostgresOutboxWriter` joins the transaction *you* opened on an ``asyncpg`` connection. It never opens or commits one.
* :class:`PostgresOutboxStore` is the dispatcher's side: claim, record a result, retry, poison, retain. Claims carry a token and a lease on
  the database clock, so a holder whose lease was taken over cannot change the row.
* :class:`OutboxDispatcher` publishes claimed rows through any :class:`~polytransit.transport.MessageTransport`.

Storage is the **same table as the .NET outbox** (``polytransit_outbox``, docs/outbox-postgres.sql): rows are separated by the owner scope,
which Python requires to be non-empty. A Python worker claims with the .NET rule, so it also honours the ordering keys .NET writers set.
Nothing here creates tables implicitly; call :meth:`PostgresOutboxStore.create_schema` or apply ``docs/outbox-postgres.sql``.
"""
from __future__ import annotations

import asyncio
import contextlib
import enum
import json
import logging
import random
import re
import uuid
from collections.abc import Iterator
from dataclasses import dataclass, field
from datetime import timedelta
from typing import TYPE_CHECKING, Any

from .contracts import ContractIdentity
from .envelope import H_CONTRACT_VERSION
from .errors import PolyTransitError, StartupError, TransportUnavailableError
from .transport import (
    EventRouteTransport, MessageTransport, OutboundTransportMessage, PublishOutcome, TransportCapabilities, UnsupportedTransportCapabilityError,
    classify_publish_outcome,
)

if TYPE_CHECKING:
    from .client import Messaging

log = logging.getLogger("polytransit.outbox")

TABLE = "polytransit_outbox"
MAX_SCOPE_LENGTH = 200

# Identical to the .NET store's schema (docs/outbox-postgres.sql); a test keeps them equal. The advisory lock is the .NET one, so a .NET
# and a Python process creating the table at the same time serialize with each other.
SCHEMA = """SELECT pg_advisory_xact_lock(hashtextextended('polytransit_outbox_schema', 0));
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
"""


# The versioned functions every operation below calls (docs/outbox-postgres-functions.sql, ADR 018); a test keeps the two identical.
FUNCTIONS = r"""-- revision: 2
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
"""

FUNCTIONS_REVISION = int(re.search(r"^-- revision: (\d+)$", FUNCTIONS, re.MULTILINE).group(1))


# -- errors ----------------------------------------------------------------------------------------------------------------
class OutboxError(PolyTransitError):
    """Base class of outbox failures."""


class OutboxTransactionRequiredError(OutboxError):
    """Enqueue was called on a connection with no active transaction. The row would commit on its own, which is exactly the dual write the
    outbox exists to prevent, so nothing is written."""


class OutboxMessageConflictError(OutboxError):
    """A different message with the same message id is already in this scope's outbox. Messages are immutable once enqueued."""


class OutboxContractNotValidatedError(OutboxError):
    """The contract is declared without registry validation (``validate=False``) or not declared. The worker republishes the stored bytes
    without re-validating them, and several publishers can share one scope, so the enqueue-time check is the only gate: it is mandatory."""


class OutboxSchemaError(OutboxError):
    """The outbox table does not exist (or is not the expected version). Schema creation is explicit: see :meth:`PostgresOutboxStore.create_schema`."""


def _validate_scope(scope: str) -> str:
    if not isinstance(scope, str) or not scope.strip():
        raise ValueError("The outbox scope is required and cannot be empty: it isolates this application's messages from every other "
                         "application sharing the database.")
    if len(scope) > MAX_SCOPE_LENGTH:
        raise ValueError(f"The outbox scope is longer than {MAX_SCOPE_LENGTH} characters.")
    return scope


@contextlib.contextmanager
def _schema_guard() -> Iterator[None]:
    try:
        import asyncpg
    except ImportError as ex:  # pragma: no cover
        raise RuntimeError("The PostgreSQL outbox needs asyncpg: pip install polytransit[postgres]") from ex
    try:
        yield
    except asyncpg.UndefinedFunctionError as ex:
        raise OutboxSchemaError("The outbox functions are not installed (or are an older version than this SDK needs). Apply "
                                "docs/outbox-postgres-functions.sql as a migration, or call PostgresOutboxStore.create_schema().") from ex
    except asyncpg.UndefinedTableError as ex:
        raise OutboxSchemaError(f"The outbox table '{TABLE}' does not exist. Call PostgresOutboxStore.create_schema() once, or apply "
                                "docs/outbox-postgres.sql and docs/outbox-postgres-functions.sql as migrations.") from ex


# -- records ---------------------------------------------------------------------------------------------------------------
@dataclass(frozen=True)
class OutboxRecord:
    """A claimed row. ``claim_token`` fences it: only the holder of the current token can record a result."""

    seq: int
    message_id: str
    contract: str
    endpoint: str | None
    headers: dict[str, str]
    body: bytes
    attempts: int
    claim_token: str

    def to_message(self) -> OutboundTransportMessage:
        """The stored wire message, unchanged: bytes, headers and message id are exactly what was enqueued."""
        # The .NET store keeps only the contract *name* in the contract column; the version travels in x-contract-version.
        version = self.headers.get(H_CONTRACT_VERSION)
        identity = ContractIdentity(self.contract, version) if version is not None else ContractIdentity.parse(self.contract)
        return OutboundTransportMessage(identity, self.body, dict(self.headers), self.endpoint)


@dataclass(frozen=True)
class FailedMessage:
    """A poison row, for diagnostics (no automatic replay: fix the cause, then requeue it yourself, see docs/outbox-python.md)."""

    message_id: str
    contract: str
    endpoint: str | None
    attempts: int
    last_error: str | None


class FailOutcome(enum.Enum):
    RETRY = "retry"      #: scheduled for another attempt after a delay
    POISON = "poison"    #: attempts exhausted (or a permanent failure): kept as 'failed'
    LOST = "lost"        #: the claim expired or was replaced: the row was not touched


@dataclass
class OutboxOptions:
    batch_size: int = 50                              # rows claimed per round
    lease: timedelta = timedelta(minutes=1)           # well above the broker confirm timeout, or a slow publish can be published twice
    max_attempts: int = 10                            # claims per row, a crashed attempt included; then poison
    retry_initial_delay: float = 1.0                  # seconds before attempt 2; * factor^(n-1), capped
    retry_max_delay: float = 300.0
    retry_backoff_factor: float = 2.0
    poll_interval: float = 1.0                        # idle wait between rounds
    retention: timedelta = timedelta(days=7)          # sent rows older than this are deleted
    purge_interval: timedelta = timedelta(hours=1)
    shutdown_timeout: float = 30.0                    # how long stop() lets the running round finish before cancelling it
    startup_retry_timeout: float = 30.0               # how long start() keeps retrying a transport that is not reachable yet (0: fail at once)

    def __post_init__(self) -> None:
        if self.batch_size < 1:
            raise ValueError("batch_size must be at least 1")
        if self.max_attempts < 1:
            raise ValueError("max_attempts must be at least 1")
        if self.lease <= timedelta(0):
            raise ValueError("lease must be positive")
        if self.retry_initial_delay < 0 or self.retry_max_delay < self.retry_initial_delay:
            raise ValueError("retry delays must satisfy 0 <= retry_initial_delay <= retry_max_delay")
        if self.retry_backoff_factor < 1:
            raise ValueError("retry_backoff_factor must be at least 1")
        if self.poll_interval < 0 or self.shutdown_timeout < 0 or self.startup_retry_timeout < 0:
            raise ValueError("poll_interval, shutdown_timeout and startup_retry_timeout cannot be negative")
        if self.retention < timedelta(0) or self.purge_interval <= timedelta(0):
            raise ValueError("retention cannot be negative and purge_interval must be positive")


# -- writer ----------------------------------------------------------------------------------------------------------------
_ENQUEUE = "SELECT polytransit_outbox_enqueue_v1($1, $2, $3, $4, $5, $6::jsonb, $7)"


class PostgresOutboxWriter:
    """Writes messages into the caller's own PostgreSQL transaction (an ``asyncpg`` connection with ``connection.transaction()`` open).

    Pass ``messaging`` to use :meth:`enqueue_event` and :meth:`enqueue_command`, which validate and build the message exactly like
    ``publish`` and ``send``. Without it, :meth:`enqueue` stores a message you prepared yourself. There is deliberately no HTTP enqueue:
    a remote write to another database would break atomicity.
    """

    def __init__(self, scope: str, messaging: "Messaging | None" = None):
        self.scope = _validate_scope(scope)
        self._messaging = messaging

    async def enqueue(self, connection: Any, message: OutboundTransportMessage) -> bool:
        """Store ``message`` in the transaction open on ``connection``. Returns ``True`` if a row was written and ``False`` if the identical
        message was already enqueued (a retry of the same unit of work). A *different* message with the same id raises
        :class:`OutboxMessageConflictError`. Without an active transaction nothing is written and
        :class:`OutboxTransactionRequiredError` is raised."""
        is_in_transaction = getattr(connection, "is_in_transaction", None)
        if not callable(is_in_transaction):
            raise TypeError("enqueue needs the asyncpg connection that holds your transaction (not a pool): "
                            "async with pool.acquire() as conn, conn.transaction(): ...")
        if not is_in_transaction():
            raise OutboxTransactionRequiredError("Enqueue needs an active transaction on this connection: open one with `async with connection.transaction():` "
                                                 "and write your business rows in it. The message was not stored.")
        if message.ttl_seconds is not None or not message.persistent:
            raise ValueError("An outbox message is stored and published as a persistent message with no expiry; ttl_seconds and persistent=False "
                             "cannot be stored. Use publish() for a message that expires.")
        if any("\x00" in text for pair in message.headers.items() for text in pair):
            raise ValueError("A header contains a NUL character, which PostgreSQL cannot store in jsonb; remove it from the header.")
        message_id = uuid.UUID(message.message_id)
        contract, headers, body = message.contract.name, json.dumps(message.headers, ensure_ascii=False), message.body.decode("utf-8")
        with _schema_guard():
            result = await connection.fetchval(_ENQUEUE, self.scope, message_id, contract, message.endpoint, None, headers, body)
        if result == "enqueued":
            return True
        if result == "duplicate":
            return False
        raise OutboxMessageConflictError(f"Message id {message_id} is already in the outbox with different content or in another scope (or its row is "
                                         "not visible to this transaction). Message ids are unique across the whole table and a message is immutable "
                                         "once enqueued; use a new message id for a new message.")

    async def enqueue_event(self, connection: Any, contract_name: str, payload: Any, *, correlation_id: str | None = None,
                            causation_id: str | None = None) -> uuid.UUID:
        """Validate ``payload`` and store the event ``publish`` would send. Returns its message id. Needs ``messaging`` with the contract
        declared by ``publishes`` and loaded (``await messaging.load_contracts()`` or ``start()``)."""
        message = self._validated_messaging(contract_name, command=False).prepare_event(contract_name, payload, correlation_id=correlation_id,
                                                                                         causation_id=causation_id)
        await self.enqueue(connection, message)
        return uuid.UUID(message.message_id)

    async def enqueue_command(self, connection: Any, contract_name: str, endpoint: str, payload: Any, *, correlation_id: str | None = None,
                              causation_id: str | None = None) -> uuid.UUID:
        """The command counterpart of :meth:`enqueue_event` (the contract is declared with ``sends``)."""
        message = self._validated_messaging(contract_name, command=True).prepare_command(contract_name, endpoint, payload, correlation_id=correlation_id,
                                                                                          causation_id=causation_id)
        await self.enqueue(connection, message)
        return uuid.UUID(message.message_id)

    def _validated_messaging(self, contract_name: str, *, command: bool) -> "Messaging":
        messaging = self._require_messaging()
        if not messaging.is_validated(contract_name, command=command):
            declare = "sends" if command else "publishes"
            raise OutboxContractNotValidatedError(
                f"{contract_name} is not declared with registry validation, so it cannot be enqueued in the outbox. Declare it with "
                f"{declare}('{contract_name}:<version>') (validate defaults to True) and register the contract; a message that skipped validation could "
                "otherwise reach every consumer through the shared outbox. Nothing was written.")
        return messaging

    def _require_messaging(self) -> "Messaging":
        if self._messaging is None:
            raise ValueError("enqueue_event and enqueue_command need PostgresOutboxWriter(scope, messaging); or prepare the message yourself and call enqueue().")
        return self._messaging


# -- store -----------------------------------------------------------------------------------------------------------------
_REAP = "SELECT polytransit_outbox_reap_v1($1, $2)"
_CLAIM = "SELECT seq, message_id::text, contract, endpoint, headers::text, body, attempts, claim_token FROM polytransit_outbox_claim_v1($1, $2, $3::interval, $4, $5, false)"
_COMPLETE = "SELECT polytransit_outbox_complete_v1($1, $2, $3)"
_FAIL = "SELECT polytransit_outbox_fail_v1($1, $2, $3, $4, $5, $6, $7::float8, $8::float8, $9::float8, $10)"
_RELEASE = "SELECT polytransit_outbox_release_v1($1, $2, $3, $4)"
_PURGE = "SELECT polytransit_outbox_purge_v1($1, $2::interval)"
_FAILED = "SELECT message_id::text, contract, endpoint, attempts, last_error FROM polytransit_outbox_failed_v1($1, $2)"
_COUNTS = "SELECT state, total FROM polytransit_outbox_counts_v1($1)"


class PostgresOutboxStore:
    """The dispatcher's view of the outbox table for one scope. Needs ``pip install polytransit[postgres]``.

    Give it a ``dsn`` (it owns the pool) or an existing ``asyncpg`` ``pool``. It never creates the table on its own.
    """

    def __init__(self, scope: str, dsn: str | None = None, *, pool: Any = None):
        self.scope = _validate_scope(scope)
        if dsn is None and pool is None:
            raise ValueError("dsn or pool is required")
        self._dsn, self._pool, self._owns_pool = dsn, pool, pool is None
        self._ready = asyncio.Lock()
        self.abandoned = 0   # rows poisoned at claim time for using every attempt without a result; a crash loop's only signal

    async def _get_pool(self) -> Any:
        if self._pool is None:
            async with self._ready:
                if self._pool is None:
                    try:
                        import asyncpg
                    except ImportError as ex:  # pragma: no cover
                        raise RuntimeError("PostgresOutboxStore needs asyncpg: pip install polytransit[postgres]") from ex
                    self._pool = await asyncpg.create_pool(self._dsn, min_size=1, max_size=5)
        return self._pool

    async def close(self) -> None:
        """Close the pool this store created (a pool you passed in is yours to close)."""
        if self._owns_pool and self._pool is not None:
            pool, self._pool = self._pool, None
            await pool.close()

    async def create_schema(self) -> None:
        """Create the outbox table and indexes if missing (idempotent, serialized by an advisory lock). In production prefer applying
        ``docs/outbox-postgres.sql`` and ``docs/outbox-postgres-functions.sql`` as migrations, so the application role needs no DDL rights. The functions are installed only when missing or older than this build's revision."""
        pool = await self._get_pool()
        await pool.execute(SCHEMA)
        comment = await pool.fetchval("SELECT obj_description(to_regprocedure('polytransit_outbox_enqueue_v1(text, uuid, text, text, text, jsonb, text)'), 'pg_proc')")
        installed = re.search(r"revision (\d+)", comment or "")
        if installed is None or int(installed.group(1)) < FUNCTIONS_REVISION:   # never overwrite functions a newer build installed
            await pool.execute(FUNCTIONS)

    async def claim(self, batch_size: int, lease: timedelta, max_attempts: int) -> list[OutboxRecord]:
        """Claim up to ``batch_size`` due rows under ``lease``; every claim counts as an attempt. Rows that already used ``max_attempts``
        without a recorded result (a dispatcher crashed holding them) become poison instead of being claimed again."""
        return (await self.claim_counted(batch_size, lease, max_attempts))[0]

    async def claim_counted(self, batch_size: int, lease: timedelta, max_attempts: int) -> tuple[list[OutboxRecord], int]:
        """:meth:`claim`, also returning how many rows this call poisoned for using every attempt without a result."""
        pool = await self._get_pool()
        token = uuid.uuid4().hex
        with _schema_guard():
            async with pool.acquire() as conn, conn.transaction():
                abandoned = await conn.fetchval(_REAP, self.scope, max_attempts)
                rows = await conn.fetch(_CLAIM, self.scope, batch_size, lease, token, max_attempts)
        if abandoned:
            self.abandoned += abandoned
            log.error("Outbox '%s': %d message(s) used all %d attempts without a recorded result (a dispatcher crashed or was cancelled while "
                      "holding them) and are now poison; see list_failed()", self.scope, abandoned, max_attempts)
        return [OutboxRecord(r[0], r[1], r[2], r[3], json.loads(r[4]), r[5].encode("utf-8"), r[6], r[7]) for r in sorted(rows, key=lambda r: r[0])], abandoned

    async def complete(self, record: OutboxRecord) -> bool:
        """Mark the row sent. ``False`` when the claim expired or was replaced (the row is untouched and will be published again)."""
        pool = await self._get_pool()
        with _schema_guard():
            return bool(await pool.fetchval(_COMPLETE, self.scope, uuid.UUID(record.message_id), record.claim_token))

    async def fail(self, record: OutboxRecord, error: str, options: OutboxOptions, *, permanent: bool = False, not_sent: bool = False) -> FailOutcome:
        """Record a failed attempt: retry after the backoff delay, or poison when attempts are exhausted or ``permanent``. ``not_sent``: nothing
        left this process (the broker was unreachable), so the attempt is not charged against ``max_attempts``; the delay grows with the row's age (no extra column: the table is shared with .NET)."""
        pool = await self._get_pool()
        with _schema_guard():
            state = await pool.fetchval(_FAIL, self.scope, uuid.UUID(record.message_id), record.claim_token, permanent, not_sent,
                                        options.max_attempts, options.retry_initial_delay, options.retry_max_delay, options.retry_backoff_factor, error)
        return FailOutcome.LOST if state is None else FailOutcome.POISON if state == "failed" else FailOutcome.RETRY

    async def release(self, records: list[OutboxRecord], *, count_attempt: bool) -> None:
        """Give claimed rows back at once. ``count_attempt=False`` for rows that were never handed to the transport; ``True`` for one whose
        publish was in flight (its outcome is unknown, so the attempt stands)."""
        if not records:
            return
        pool = await self._get_pool()
        with _schema_guard():
            async with pool.acquire() as conn:
                await conn.executemany(_RELEASE, [(self.scope, uuid.UUID(r.message_id), r.claim_token, count_attempt) for r in records])

    async def purge_sent(self, retention: timedelta) -> int:
        """Delete this scope's rows sent more than ``retention`` ago."""
        pool = await self._get_pool()
        with _schema_guard():
            return await pool.fetchval(_PURGE, self.scope, retention)

    async def list_failed(self, limit: int = 100) -> list[FailedMessage]:
        pool = await self._get_pool()
        with _schema_guard():
            rows = await pool.fetch(_FAILED, self.scope, limit)
        return [FailedMessage(*r) for r in rows]

    async def counts(self) -> dict[str, int]:
        """Rows per state for this scope (``pending``, ``sent``, ``failed``): the backlog and poison gauges."""
        pool = await self._get_pool()
        with _schema_guard():
            rows = await pool.fetch(_COUNTS, self.scope)
        counts = {"pending": 0, "sent": 0, "failed": 0}
        counts.update({r[0]: r[1] for r in rows})
        return counts


# -- dispatcher ------------------------------------------------------------------------------------------------------------
@dataclass
class DispatchResult:
    claimed: int = 0
    sent: int = 0
    retried: int = 0
    poisoned: int = 0
    lost: int = 0          #: results that could not be recorded because the claim had expired or been replaced
    released: int = 0      #: rows handed back unattempted (shutdown, or the batch outlasted half the lease)


@dataclass
class DispatcherStats:
    sent: int = 0
    retried: int = 0
    poisoned: int = 0
    lost: int = 0
    round_errors: int = 0
    last_error: str | None = field(default=None)


class OutboxDispatcher:
    """Publishes committed outbox rows through ``transport`` and records the result.

    Run any number of dispatchers per scope: rows are claimed with ``FOR UPDATE SKIP LOCKED`` under a lease, so no row is dispatched by two
    at once. ``start()`` runs the loop in the background; ``run_once()`` is one round (tests, or your own scheduler).
    """

    def __init__(self, store: PostgresOutboxStore, transport: MessageTransport, options: OutboxOptions | None = None):
        self._store, self._transport, self._options = store, transport, options or OutboxOptions()
        self.stats = DispatcherStats()
        self._routes: set[ContractIdentity] = set()
        self._task: asyncio.Task[None] | None = None
        self._stopping = asyncio.Event()
        self._start_lock = asyncio.Lock()
        self._started_transport = False

    # -- lifecycle ------------------------------------------------------------------------------------------
    async def start(self) -> None:
        """Start the transport if it is not ready, then dispatch in the background until :meth:`stop`."""
        async with self._start_lock:
            if self._task is not None:
                return
            if not self._transport.is_ready:
                await self._start_transport()
                self._started_transport = True
            self._stopping.clear()
            self._task = asyncio.ensure_future(self._run())

    async def _start_transport(self) -> None:
        """Start the transport, retrying a transient failure (the broker is not up yet) within ``startup_retry_timeout``, like ``Messaging.start``."""
        loop = asyncio.get_running_loop()
        deadline, delay = loop.time() + self._options.startup_retry_timeout, 0.5
        while True:
            try:
                await self._transport.start()
                return
            except StartupError as ex:
                await self._transport.stop()   # a half-started transport must not leak its connection
                if not self._transport.is_transient(ex.__cause__) or loop.time() >= deadline:
                    raise
                wait = min(delay, 10.0) * (0.5 + random.random())
                log.warning("Outbox '%s': the transport is not available yet (%s); retrying in %.1fs", self._store.scope, ex, wait)
                await asyncio.sleep(wait)
                delay *= 2

    async def stop(self) -> None:
        """Let the running round finish (bounded by ``shutdown_timeout``), release what was not attempted, and stop. Safe to cancel: the loop
        is cancelled and the transport stopped even then."""
        task = self._task
        try:
            if task is not None:
                self._stopping.set()
                try:
                    await asyncio.wait_for(asyncio.shield(task), self._options.shutdown_timeout)
                except asyncio.TimeoutError:
                    task.cancel()
                await asyncio.gather(task, return_exceptions=True)
        finally:
            if task is not None and not task.done():   # stop() itself was cancelled: do not leave the loop running unreachable
                task.cancel()
            self._task = None
            if self._started_transport:
                self._started_transport = False
                await self._transport.stop()

    async def __aenter__(self) -> "OutboxDispatcher":
        await self.start()
        return self

    async def __aexit__(self, *exc: object) -> None:
        await self.stop()

    async def _run(self) -> None:
        loop, o = asyncio.get_running_loop(), self._options
        next_purge = loop.time()
        while not self._stopping.is_set():
            idle = True
            try:
                idle = (await self.run_once()).claimed == 0
            except asyncio.CancelledError:
                raise
            except Exception as ex:  # noqa: BLE001 - the loop must survive a database or transport outage
                self.stats.round_errors += 1
                self.stats.last_error = f"{type(ex).__name__}: {ex}"
                log.error("Outbox '%s': dispatch round failed: %s", self._store.scope, ex)
            if loop.time() >= next_purge:   # its own failure (for example a role without DELETE) is not a failed dispatch round
                next_purge = loop.time() + o.purge_interval.total_seconds()
                try:
                    purged = await self._store.purge_sent(o.retention)
                    if purged:
                        log.info("Outbox '%s': purged %d sent row(s)", self._store.scope, purged)
                except asyncio.CancelledError:
                    raise
                except Exception as ex:  # noqa: BLE001
                    log.error("Outbox '%s': purging sent rows failed (will retry in %s): %s", self._store.scope, o.purge_interval, ex)
            if idle:
                with contextlib.suppress(asyncio.TimeoutError):
                    await asyncio.wait_for(self._stopping.wait(), max(o.poll_interval, 0.05))

    # -- one round ------------------------------------------------------------------------------------------
    async def run_once(self) -> DispatchResult:
        """Claim a batch, publish each row with its stored message id, record every result. Cancellation hands the batch back first."""
        o, result = self._options, DispatchResult()
        records, abandoned = await self._store.claim_counted(o.batch_size, o.lease, o.max_attempts)
        result.poisoned += abandoned
        self.stats.poisoned += abandoned
        result.claimed = len(records)
        if not records:
            return result
        loop = asyncio.get_running_loop()
        deadline = loop.time() + o.lease.total_seconds() / 2   # past this, rows still queued could expire before their turn
        in_flight: OutboxRecord | None = None
        index = 0
        try:
            for index, record in enumerate(records):
                if self._stopping.is_set() or loop.time() >= deadline:
                    await self._store.release(records[index:], count_attempt=False)
                    result.released = len(records) - index
                    break
                in_flight = record
                await self._dispatch(record, result)
                in_flight = None
        except asyncio.CancelledError:
            # Rows not yet attempted are returned without counting; the one in flight keeps its attempt (the outcome is unknown).
            rest = records[index + 1:] if in_flight is not None else records[index:]
            await asyncio.shield(self._release_after_cancel(in_flight, rest))
            raise
        except Exception:
            # The database failed while recording a result: hand the rest back at once instead of holding it for the lease. The row whose
            # result was lost stays leased and is published again after its lease (at-least-once).
            await asyncio.shield(self._release_after_cancel(None, records[index + 1:] if in_flight is not None else records[index:]))
            raise
        return result

    async def _release_after_cancel(self, in_flight: OutboxRecord | None, rest: list[OutboxRecord]) -> None:
        try:
            if in_flight is not None:
                await self._store.release([in_flight], count_attempt=True)
            await self._store.release(rest, count_attempt=False)
        except Exception as ex:  # noqa: BLE001 - the leases expire anyway
            log.warning("Outbox '%s': could not release a cancelled batch (%s); its rows are reclaimed when the lease expires", self._store.scope, ex)

    async def _dispatch(self, record: OutboxRecord, result: DispatchResult) -> None:
        try:
            message = record.to_message()
            self._transport.require(TransportCapabilities.COMMANDS if message.endpoint is not None else TransportCapabilities.EVENTS,
                                    "The outbox row cannot be dispatched through this transport.")
            if message.endpoint is None and message.contract not in self._routes and isinstance(self._transport, EventRouteTransport):
                await self._transport.ensure_event_route(message.contract)
                self._routes.add(message.contract)
            await self._transport.publish(message)
        except asyncio.CancelledError:
            raise
        except UnsupportedTransportCapabilityError as ex:
            # Never degraded and never worth retrying: a command is not published as an event. Poison it with an explicit reason.
            log.error("Outbox '%s': message %s (%s) cannot be dispatched: %s", self._store.scope, record.message_id, record.contract, ex)
            await self._record_failure(record, f"unsupported: {ex}", result, permanent=True)
        except Exception as ex:  # noqa: BLE001
            try:
                label = classify_publish_outcome(ex).value
            except BaseException:  # not a publish outcome: a bug or an unexpected provider error
                label = type(ex).__name__
            log.warning("Outbox '%s': publishing message %s (%s) failed on attempt %d (%s): %s", self._store.scope, record.message_id,
                        record.contract, record.attempts, label, ex)
            await self._record_failure(record, f"{label}: {ex}", result, not_sent=label == PublishOutcome.NOT_SENT.value and isinstance(ex, TransportUnavailableError))
        else:
            if await self._store.complete(record):
                result.sent += 1
                self.stats.sent += 1
            else:
                self._lost(record, result)

    async def _record_failure(self, record: OutboxRecord, error: str, result: DispatchResult, *, permanent: bool = False,
                              not_sent: bool = False) -> None:
        outcome = await self._store.fail(record, error, self._options, permanent=permanent, not_sent=not_sent)
        if outcome is FailOutcome.LOST:
            self._lost(record, result)
        elif outcome is FailOutcome.POISON:
            result.poisoned += 1
            self.stats.poisoned += 1
            log.error("Outbox '%s': message %s (%s) is poison after %d attempt(s): %s", self._store.scope, record.message_id, record.contract,
                      record.attempts, error)
        else:
            result.retried += 1
            self.stats.retried += 1

    def _lost(self, record: OutboxRecord, result: DispatchResult) -> None:
        result.lost += 1
        self.stats.lost += 1
        log.warning("Outbox '%s': the claim on message %s expired or was replaced before its result was recorded; it will be published again (at-least-once)",
                    self._store.scope, record.message_id)


__all__ = [
    "TABLE", "SCHEMA", "FUNCTIONS", "FUNCTIONS_REVISION", "OutboxError", "OutboxTransactionRequiredError", "OutboxMessageConflictError", "OutboxContractNotValidatedError", "OutboxSchemaError",
    "OutboxRecord", "FailedMessage", "FailOutcome", "OutboxOptions", "PostgresOutboxWriter", "PostgresOutboxStore", "DispatchResult",
    "DispatcherStats", "OutboxDispatcher",
]
