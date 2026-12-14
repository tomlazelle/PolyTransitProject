"""PT-920: the Python transactional PostgreSQL outbox (docs/outbox-python.md).

Unit tests need nothing. The ``needs_pg`` tests need PostgreSQL (POLYTRANSIT_POSTGRES_URL) and the ``needs_amqp`` tests also RabbitMQ
(POLYTRANSIT_AMQP_URL); the Compose stack provides both. Only the end-to-end tests need the registry (POLYTRANSIT_REGISTRY_URL): the outbox accepts only registry-validated contracts, so the others load their schema directly.
"""
import asyncio
import json
import os
import re
import uuid
from pathlib import Path
from datetime import timedelta

import aio_pika
import pytest

from conftest import ROOT
from polytransit import (
    Contract, ContractIdentity, ContractValidationError, EndpointNotFoundError, Messaging, MessageTransport, OutboundTransportMessage,
    OutboxContractNotValidatedError, OutboxDispatcher, OutboxMessageConflictError, OutboxOptions, OutboxSchemaError, OutboxTransactionRequiredError, PostgresOutboxStore,
    PostgresOutboxWriter, PublishOutcomeUnknownError, PublishRejectedError, RabbitMqTransport, StartupError, SchemaValidator, TransportCapabilities, TransportUnavailableError, topology,
)
from polytransit import outbox as ob
from polytransit.telemetry import CurrentMessage, message_scope

PG = os.environ.get("POLYTRANSIT_POSTGRES_URL")
AMQP = os.environ.get("POLYTRANSIT_AMQP_URL")
needs_pg = pytest.mark.skipif(not PG, reason="no PostgreSQL configured")
REGISTRY = os.environ.get("POLYTRANSIT_REGISTRY_URL")
needs_amqp = pytest.mark.skipif(not (PG and AMQP and REGISTRY), reason="no PostgreSQL, RabbitMQ and registry configured")

CONTRACT = "tests.outbox-order"
IDENTITY = ContractIdentity.parse(f"{CONTRACT}:1.0")
SCHEMA_JSON = {"$schema": "https://json-schema.org/draft/2020-12/schema", "type": "object", "additionalProperties": False,
               "required": ["id"], "properties": {"id": {"type": "string", "format": "uuid"}}}


def _payload() -> dict:
    return {"id": str(uuid.uuid4())}


class CaptureTransport(MessageTransport):
    """Records what is published; ``fail`` is raised instead (once per entry) to script outcomes."""

    provider = "capture"

    def __init__(self, capabilities=TransportCapabilities.EVENTS | TransportCapabilities.COMMANDS):
        self.capabilities = capabilities
        self.published: list[OutboundTransportMessage] = []
        self.fail: list[BaseException] = []
        self.block: asyncio.Event | None = None
        self.entered = asyncio.Event()
        self.ready = True

    @property
    def is_ready(self) -> bool:
        return self.ready

    async def start(self) -> None:
        self.ready = True

    async def stop(self) -> None:
        self.ready = False

    async def publish(self, message: OutboundTransportMessage) -> None:
        self.published.append(message)
        self.entered.set()
        if self.block is not None:
            await self.block.wait()
        if self.fail:
            raise self.fail.pop(0)


def _messaging(transport=None) -> Messaging:
    """Declared WITH validation, schema loaded directly (no registry needed)."""
    m = Messaging("outbox-app", transport=transport or CaptureTransport())
    m.publishes(f"{CONTRACT}:1.0")
    m._store.add(Contract(IDENTITY, "sha256:x", SchemaValidator(SCHEMA_JSON)))
    return m


async def _loaded(commands: bool = False) -> Messaging:
    """A Messaging whose contracts are declared WITH validation (the outbox requires it); the schema is loaded directly, so no registry is needed."""
    m = Messaging("outbox-app", transport=CaptureTransport())
    m.publishes(f"{CONTRACT}:1.0")
    m._store.add(Contract(IDENTITY, "sha256:x", SchemaValidator(SCHEMA_JSON)))
    if commands:
        cmd = ContractIdentity.parse(f"{CONTRACT}.cmd:1.0")
        m.sends(str(cmd))
        m._store.add(Contract(cmd, "sha256:x", SchemaValidator(SCHEMA_JSON)))
    await m.load_contracts()
    return m


def _register(contract: str, version: str = "1.0") -> None:
    """Register a permissive schema so a producer can declare the contract WITH validation."""
    import httpx
    r = httpx.post(f"{REGISTRY}/contracts", json={"name": contract, "version": version, "schemaType": "json-schema", "schemaVersion": "2020-12",
                                                  "schema": {"$schema": "https://json-schema.org/draft/2020-12/schema", "type": "object"}})
    assert r.status_code in (200, 201), r.text


# -- AC-1: one preparation path, no broker ---------------------------------------------------------------------------------
async def test_a_prepared_event_is_what_publish_sends_and_needs_no_broker():
    transport = CaptureTransport()
    m = Messaging("outbox-app", transport=transport)
    m.publishes(f"{CONTRACT}:1.0", validate=False)
    transport.ready = False                                 # not started, no connection
    await m.load_contracts()
    payload = _payload()
    prepared = m.prepare_event(CONTRACT, payload, correlation_id="c-1", causation_id="k-1")
    assert transport.published == []                        # preparing sends nothing

    transport.ready = True
    m._ready = True
    await m.publish(CONTRACT, payload, correlation_id="c-1", causation_id="k-1")
    sent = transport.published[0]

    def shape(message):
        envelope = json.loads(message.body)
        envelope.pop("messageId"), envelope.pop("timestamp")
        headers = {k: v for k, v in message.headers.items() if k != "x-message-id"}
        return message.contract, message.endpoint, envelope, headers

    assert shape(prepared) == shape(sent)
    envelope = json.loads(prepared.body)
    assert envelope["messageId"] == prepared.message_id == prepared.headers["x-message-id"]
    assert envelope["correlationId"] == "c-1" and envelope["causationId"] == "k-1" and envelope["source"] == "outbox-app"


async def test_a_prepared_command_carries_its_endpoint_like_send():
    m = Messaging("outbox-app", transport=CaptureTransport())
    m.sends(f"{CONTRACT}:1.0", validate=False)
    await m.load_contracts()
    prepared = m.prepare_command(CONTRACT, "billing", _payload())
    assert prepared.endpoint == "billing" and prepared.headers["x-message-kind"] == "command" and prepared.headers["x-endpoint"] == "billing"
    with pytest.raises(ValueError, match="endpoint name"):
        m.prepare_command(CONTRACT, "bad endpoint", _payload())


async def test_preparing_validates_the_payload_against_the_contract():
    m = _messaging()
    assert m.prepare_event(CONTRACT, _payload()).message_id
    with pytest.raises(ContractValidationError):
        m.prepare_event(CONTRACT, {"id": "not-a-uuid"})


async def test_preparing_inside_a_handler_inherits_correlation():
    m = await _loaded()
    inbound = uuid.uuid4()
    with message_scope(CurrentMessage(inbound, "corr-9", None)):
        envelope = json.loads(m.prepare_event(CONTRACT, _payload()).body)
    assert envelope["correlationId"] == "corr-9" and envelope["causationId"] == str(inbound)


async def test_preparing_before_contracts_are_loaded_says_so():
    m = Messaging("outbox-app", transport=CaptureTransport())
    m.publishes(f"{CONTRACT}:1.0", validate=False)
    with pytest.raises(Exception, match="load_contracts"):
        m.prepare_event(CONTRACT, _payload())


async def test_an_undeclared_contract_is_refused():
    m = await _loaded()
    with pytest.raises(ValueError, match="not declared"):
        m.prepare_event("other.thing", {})


def test_the_trace_context_is_captured_at_enqueue_time():
    pytest.importorskip("opentelemetry.sdk")
    from opentelemetry.sdk.trace import TracerProvider
    from polytransit import telemetry
    provider = TracerProvider()

    async def go():
        m = await _loaded()
        with provider.get_tracer("t").start_as_current_span("caller") as span:
            return span, m.prepare_event(CONTRACT, _payload())

    original = telemetry._tracer
    telemetry._tracer = lambda: provider.get_tracer("polytransit")
    try:
        span, message = asyncio.run(go())
    finally:
        telemetry._tracer = original
    assert message.headers["traceparent"].split("-")[1] == format(span.get_span_context().trace_id, "032x")


# -- schema / options (no services) ----------------------------------------------------------------------------------------
def _statements(sql: str) -> list[str]:
    """The DDL without comments, the advisory-lock line and whitespace differences."""
    lines = [l for l in sql.splitlines() if not l.lstrip().startswith("--") and "pg_advisory_xact_lock" not in l]
    return [" ".join(stmt.split()).rstrip(";") for stmt in "\n".join(lines).split(";\n") if stmt.strip()]


def test_the_python_schema_is_the_dotnet_schema():
    """One shared table: the Python DDL must equal docs/outbox-postgres.sql, which the .NET store's schema mirrors."""
    assert ob.TABLE == "polytransit_outbox"
    assert _statements(ob.SCHEMA) == _statements((ROOT / "docs" / "outbox-postgres.sql").read_text())


def test_the_dotnet_store_creates_the_same_schema():
    cs = (ROOT / "dotnet/src/PolyTransit.Outbox.Postgres/PostgresOutboxStore.cs").read_text()
    ddl = cs[cs.index('public const string Schema = """') + len('public const string Schema = """'):]
    ddl = ddl[:ddl.index('""";')]
    assert _statements(ddl) == _statements(ob.SCHEMA)


@pytest.mark.parametrize("scope", ["", "   ", "x" * 201])
def test_a_scope_is_mandatory_and_bounded(scope):
    with pytest.raises(ValueError):
        PostgresOutboxWriter(scope)
    with pytest.raises(ValueError):
        PostgresOutboxStore(scope, "postgresql://x")


@pytest.mark.parametrize("kwargs", [{"batch_size": 0}, {"max_attempts": 0}, {"lease": timedelta(0)}, {"retry_backoff_factor": 0.5},
                                    {"retry_initial_delay": 5, "retry_max_delay": 1}, {"purge_interval": timedelta(0)}])
def test_options_are_validated(kwargs):
    with pytest.raises(ValueError):
        OutboxOptions(**kwargs)


async def test_enqueue_without_a_connection_is_a_clear_error():
    with pytest.raises(TypeError, match="connection"):
        await PostgresOutboxWriter("s").enqueue(object(), (await _loaded()).prepare_event(CONTRACT, _payload()))


# -- PostgreSQL ------------------------------------------------------------------------------------------------------------
@pytest.fixture
async def pool():
    import asyncpg
    p = await asyncpg.create_pool(PG, min_size=1, max_size=12)
    await p.execute(ob.SCHEMA)
    await p.execute("CREATE TABLE IF NOT EXISTS pt920_business (id uuid PRIMARY KEY, scope text NOT NULL)")
    yield p
    await p.close()


@pytest.fixture
def scope():
    return "t-" + uuid.uuid4().hex[:12]


def _store(pool, scope) -> PostgresOutboxStore:
    return PostgresOutboxStore(scope, pool=pool)


def _opts(**kw) -> OutboxOptions:
    base = dict(retry_initial_delay=0, retry_max_delay=0, poll_interval=0.05, lease=timedelta(seconds=30))
    base.update(kw)
    return OutboxOptions(**base)


async def _enqueue(pool, scope, m=None, n=1, endpoint=None) -> list[uuid.UUID]:
    m = m or await _loaded(commands=endpoint is not None)
    writer = PostgresOutboxWriter(scope, m)
    ids = []
    async with pool.acquire() as conn, conn.transaction():
        for _ in range(n):
            ids.append(await (writer.enqueue_command(conn, f"{CONTRACT}.cmd", endpoint, _payload()) if endpoint
                              else writer.enqueue_event(conn, CONTRACT, _payload())))
    return ids


async def _row(pool, scope, message_id):
    return await pool.fetchrow(f"SELECT state, attempts, last_error, lease_until, claim_token, next_attempt_at > now() AS delayed "
                               f"FROM {ob.TABLE} WHERE owner = $1 AND message_id = $2", scope, message_id)


@needs_pg
async def test_schema_creation_is_idempotent_and_safe_to_race(pool):
    await asyncio.gather(*(_store(pool, "s").create_schema() for _ in range(6)))


@needs_pg
async def test_a_missing_table_is_an_actionable_error(pool):
    m = await _loaded()
    message = m.prepare_event(CONTRACT, _payload())
    async with pool.acquire() as conn:
        await conn.execute("CREATE SCHEMA IF NOT EXISTS pt920_empty")
        async with conn.transaction():
            await conn.execute("SET LOCAL search_path = pt920_empty")
            with pytest.raises(OutboxSchemaError, match="create_schema"):
                await PostgresOutboxWriter("s").enqueue(conn, message)
    await pool.execute("DROP SCHEMA pt920_empty")


@needs_pg
async def test_commit_persists_business_row_and_message_together(pool, scope):
    m, business = await _loaded(), uuid.uuid4()
    writer = PostgresOutboxWriter(scope, m)
    async with pool.acquire() as conn, conn.transaction():
        await conn.execute("INSERT INTO pt920_business VALUES ($1, $2)", business, scope)
        message_id = await writer.enqueue_event(conn, CONTRACT, _payload())
    async with pool.acquire() as fresh:   # a different connection sees both
        assert await fresh.fetchval("SELECT count(*) FROM pt920_business WHERE id = $1", business) == 1
        assert await fresh.fetchval(f"SELECT count(*) FROM {ob.TABLE} WHERE owner = $1 AND message_id = $2", scope, message_id) == 1


@needs_pg
async def test_rollback_leaves_neither_the_business_row_nor_the_message(pool, scope):
    m, business = await _loaded(), uuid.uuid4()
    writer = PostgresOutboxWriter(scope, m)
    with pytest.raises(RuntimeError):
        async with pool.acquire() as conn, conn.transaction():
            await conn.execute("INSERT INTO pt920_business VALUES ($1, $2)", business, scope)
            await writer.enqueue_event(conn, CONTRACT, _payload())
            raise RuntimeError("business failure")
    assert await pool.fetchval("SELECT count(*) FROM pt920_business WHERE id = $1", business) == 0
    assert await pool.fetchval(f"SELECT count(*) FROM {ob.TABLE} WHERE owner = $1", scope) == 0


@needs_pg
async def test_an_invalid_payload_fails_the_callers_transaction(pool, scope):
    m = _messaging()
    writer = PostgresOutboxWriter(scope, m)
    business = uuid.uuid4()
    with pytest.raises(ContractValidationError):
        async with pool.acquire() as conn, conn.transaction():
            await conn.execute("INSERT INTO pt920_business VALUES ($1, $2)", business, scope)
            await writer.enqueue_event(conn, CONTRACT, {"id": "nope"})
    assert await pool.fetchval("SELECT count(*) FROM pt920_business WHERE id = $1", business) == 0


@needs_pg
async def test_enqueue_outside_a_transaction_is_refused_and_writes_nothing(pool, scope):
    m = await _loaded()
    async with pool.acquire() as conn:
        with pytest.raises(OutboxTransactionRequiredError):
            await PostgresOutboxWriter(scope, m).enqueue_event(conn, CONTRACT, _payload())
    assert await pool.fetchval(f"SELECT count(*) FROM {ob.TABLE} WHERE owner = $1", scope) == 0


@needs_pg
async def test_a_retried_identical_message_is_idempotent_and_a_different_one_conflicts(pool, scope):
    m = await _loaded()
    message = m.prepare_event(CONTRACT, _payload())
    writer = PostgresOutboxWriter(scope)
    async with pool.acquire() as conn, conn.transaction():
        assert await writer.enqueue(conn, message) is True
        assert await writer.enqueue(conn, message) is False
    other = OutboundTransportMessage(message.contract, message.body.replace(b"outbox-app", b"someone-else"), dict(message.headers))
    with pytest.raises(OutboxMessageConflictError):
        async with pool.acquire() as conn, conn.transaction():
            await writer.enqueue(conn, other)
    assert await pool.fetchval(f"SELECT count(*) FROM {ob.TABLE} WHERE owner = $1", scope) == 1


@needs_pg
async def test_the_contract_column_holds_the_name_only_like_dotnet(pool, scope):
    m = await _loaded()
    message = m.prepare_event(CONTRACT, _payload())
    async with pool.acquire() as conn, conn.transaction():
        await PostgresOutboxWriter(scope).enqueue(conn, message)
    assert await pool.fetchval(f"SELECT contract FROM {ob.TABLE} WHERE message_id = $1", uuid.UUID(message.message_id)) == CONTRACT
    [record] = await _store(pool, scope).claim(10, timedelta(seconds=30), 5)
    assert record.to_message().contract == message.contract            # the version comes back from x-contract-version


@needs_pg
async def test_stored_bytes_headers_and_id_survive_the_round_trip(pool, scope):
    m = await _loaded()
    message = m.prepare_event(CONTRACT, {"id": str(uuid.uuid4()), **{}}, correlation_id="c-ü")
    async with pool.acquire() as conn, conn.transaction():
        await PostgresOutboxWriter(scope).enqueue(conn, message)
    [record] = await _store(pool, scope).claim(10, timedelta(seconds=30), 5)
    restored = record.to_message()
    assert (restored.body, restored.headers, restored.contract, restored.message_id) == (message.body, message.headers, message.contract, message.message_id)


@needs_pg
async def test_concurrent_claims_never_overlap(pool, scope):
    await _enqueue(pool, scope, n=40)
    stores = [PostgresOutboxStore(scope, pool=pool) for _ in range(5)]
    batches = await asyncio.gather(*(s.claim(15, timedelta(seconds=30), 5) for s in stores))
    ids = [r.message_id for b in batches for r in b]
    assert len(ids) == 40 and len(set(ids)) == 40


@needs_pg
async def test_owner_scopes_are_isolated(pool, scope):
    other = scope + "-other"
    mine, theirs = await _enqueue(pool, scope), await _enqueue(pool, other)
    claimed = await _store(pool, scope).claim(10, timedelta(seconds=30), 5)
    assert [r.message_id for r in claimed] == [str(mine[0])]
    # another scope's store cannot complete, fail or purge this scope's row
    foreign = _store(pool, other)
    assert await foreign.complete(claimed[0]) is False
    assert await foreign.fail(claimed[0], "x", _opts()) is ob.FailOutcome.LOST
    assert (await _row(pool, scope, mine[0]))["state"] == "pending"
    assert (await _row(pool, other, theirs[0]))["state"] == "pending"


@needs_pg
async def test_an_expired_or_replaced_claim_cannot_change_the_row(pool, scope):
    [mid] = await _enqueue(pool, scope)
    store = _store(pool, scope)
    [old] = await store.claim(1, timedelta(milliseconds=300), 5)
    await asyncio.sleep(0.5)
    assert await store.complete(old) is False                       # expired, even though nobody replaced it
    assert await store.fail(old, "late", _opts()) is ob.FailOutcome.LOST
    [new] = await store.claim(1, timedelta(seconds=30), 5)          # abandoned work is reclaimable after the lease
    assert new.message_id == old.message_id and new.claim_token != old.claim_token and new.attempts == 2
    assert await store.complete(old) is False                       # replaced token
    assert await store.complete(new) is True
    assert (await _row(pool, scope, mid))["state"] == "sent"
    assert await store.complete(new) is False                       # already recorded


@needs_pg
async def test_a_row_that_keeps_crashing_its_dispatcher_ends_as_poison(pool, scope):
    [mid] = await _enqueue(pool, scope)
    store = _store(pool, scope)
    for _ in range(3):                                              # three claims, never a recorded result
        assert len(await store.claim(1, timedelta(milliseconds=100), 3)) == 1
        await asyncio.sleep(0.2)
    assert await store.claim(1, timedelta(seconds=30), 3) == []
    row = await _row(pool, scope, mid)
    assert row["state"] == "failed" and "Abandoned" in row["last_error"]


@needs_pg
async def test_retention_purges_only_this_scopes_sent_rows(pool, scope):
    other = scope + "-other"
    mine, theirs = await _enqueue(pool, scope, n=2), await _enqueue(pool, other)
    for s, ids in ((scope, mine), (other, theirs)):
        store = _store(pool, s)
        for r in await store.claim(10, timedelta(seconds=30), 5):
            assert await store.complete(r)
    await pool.execute(f"UPDATE {ob.TABLE} SET sent_at = now() - interval '2 days' WHERE owner = ANY($1) AND message_id = ANY($2)",
                       [scope, other], [mine[0], theirs[0]])
    assert await _store(pool, scope).purge_sent(timedelta(days=1)) == 1
    assert await pool.fetchval(f"SELECT count(*) FROM {ob.TABLE} WHERE owner = $1", scope) == 1       # the recent one stays
    assert await pool.fetchval(f"SELECT count(*) FROM {ob.TABLE} WHERE owner = $1", other) == 1       # another scope untouched


# -- dispatcher ------------------------------------------------------------------------------------------------------------
@needs_pg
async def test_dispatch_success_marks_sent_and_publishes_the_stored_message(pool, scope):
    [mid] = await _enqueue(pool, scope)
    transport = CaptureTransport()
    result = await OutboxDispatcher(_store(pool, scope), transport, _opts()).run_once()
    assert (result.claimed, result.sent) == (1, 1)
    assert transport.published[0].message_id == str(mid) and (await _row(pool, scope, mid))["state"] == "sent"
    assert (await OutboxDispatcher(_store(pool, scope), transport, _opts()).run_once()).claimed == 0


@needs_pg
async def test_failures_retry_with_a_bounded_delay_then_poison(pool, scope):
    [mid] = await _enqueue(pool, scope)
    transport = CaptureTransport()
    transport.fail = [PublishRejectedError("nack")] * 5
    store = _store(pool, scope)
    delayed = OutboxDispatcher(store, transport, _opts(max_attempts=3, retry_initial_delay=60, retry_max_delay=120))
    assert (await delayed.run_once()).retried == 1
    row = await _row(pool, scope, mid)
    assert row["state"] == "pending" and row["delayed"] and "rejected" in row["last_error"]
    assert (await delayed.run_once()).claimed == 0                  # not due yet: the delay is respected
    await pool.execute(f"UPDATE {ob.TABLE} SET next_attempt_at = now() WHERE owner = $1", scope)
    immediate = OutboxDispatcher(store, transport, _opts(max_attempts=3))
    assert (await immediate.run_once()).retried == 1
    assert (await immediate.run_once()).poisoned == 1               # the third attempt exhausted max_attempts
    row = await _row(pool, scope, mid)
    assert row["state"] == "failed" and row["attempts"] == 3
    assert (await immediate.run_once()).claimed == 0                # poison is never retried automatically
    [failed] = await store.list_failed()
    assert failed.message_id == str(mid) and failed.attempts == 3 and "nack" in failed.last_error
    assert await store.counts() == {"pending": 0, "sent": 0, "failed": 1}


@needs_pg
async def test_a_long_broker_outage_never_poisons_committed_messages(pool, scope):
    [mid] = await _enqueue(pool, scope)
    transport = CaptureTransport()
    transport.fail = [TransportUnavailableError("down")] * 6          # twice max_attempts, nothing ever left the process
    store = _store(pool, scope)
    dispatcher = OutboxDispatcher(store, transport, _opts(max_attempts=3))
    for _ in range(6):
        await pool.execute(f"UPDATE {ob.TABLE} SET next_attempt_at = now() WHERE owner = $1", scope)
        assert (await dispatcher.run_once()).retried == 1
    row = await _row(pool, scope, mid)
    assert (row["state"], row["attempts"]) == ("pending", 0)
    assert row["delayed"]                                             # even with retry_initial_delay=0 a not-sent retry waits (no tight loop)
    assert (await dispatcher.run_once()).claimed == 0
    await pool.execute(f"UPDATE {ob.TABLE} SET next_attempt_at = now() WHERE owner = $1", scope)
    assert (await dispatcher.run_once()).sent == 1                    # the broker is back: the message goes out, same id
    assert transport.published[-1].message_id == str(mid)


@needs_pg
async def test_a_missing_destination_is_charged_unlike_an_unreachable_broker(pool, scope):
    from polytransit import TransportResourceMissingError
    [mid] = await _enqueue(pool, scope)
    transport = CaptureTransport()
    transport.fail = [TransportResourceMissingError("t", "the topic does not exist")] * 3     # classified "not sent", but a configuration problem that will not clear by itself
    store = _store(pool, scope)
    dispatcher = OutboxDispatcher(store, transport, _opts(max_attempts=3))
    for _ in range(3):
        await pool.execute(f"UPDATE {ob.TABLE} SET next_attempt_at = now() WHERE owner = $1", scope)
        await dispatcher.run_once()
    assert await store.counts() == {"pending": 0, "sent": 0, "failed": 1}                      # parked after max_attempts, not retried forever
    [failed] = await store.list_failed()
    assert failed.message_id == str(mid) and failed.attempts == 3 and "not-sent" in failed.last_error


@needs_pg
async def test_a_header_with_a_nul_character_is_refused_clearly(pool, scope):
    m = await _loaded()
    message = m.prepare_event(CONTRACT, _payload())
    bad = OutboundTransportMessage(message.contract, message.body, {**message.headers, "x-note": "a\x00b"})
    with pytest.raises(ValueError, match="NUL"):
        async with pool.acquire() as conn, conn.transaction():
            await PostgresOutboxWriter(scope).enqueue(conn, bad)


@needs_pg
async def test_stop_is_safe_to_cancel_and_still_ends_the_loop(pool, scope):
    transport = CaptureTransport()
    dispatcher = OutboxDispatcher(_store(pool, scope), transport, _opts(shutdown_timeout=30))
    transport.ready = False
    await dispatcher.start()
    task = dispatcher._task
    stopper = asyncio.ensure_future(dispatcher.stop())
    await asyncio.sleep(0)
    stopper.cancel()
    await asyncio.gather(stopper, return_exceptions=True)
    await asyncio.sleep(0.2)
    assert task.done() and dispatcher._task is None and not transport.ready     # loop ended, transport stopped, nothing left running


@needs_pg
async def test_the_not_sent_delay_grows_with_the_rows_age(pool, scope):
    [mid] = await _enqueue(pool, scope)
    transport = CaptureTransport()
    transport.fail = [TransportUnavailableError("down")] * 3
    dispatcher = OutboxDispatcher(_store(pool, scope), transport, _opts(retry_initial_delay=10, retry_max_delay=1000))
    delays = []
    for age in (20, 800, 20000):                                      # seconds since the row was written
        await pool.execute(f"UPDATE {ob.TABLE} SET next_attempt_at = now(), created_at = now() - make_interval(secs => $2) WHERE owner = $1", scope, float(age))
        await dispatcher.run_once()
        delays.append(await pool.fetchval(f"SELECT extract(epoch FROM next_attempt_at - now()) FROM {ob.TABLE} WHERE owner = $1 AND message_id = $2", scope, mid))
    assert [round(d) for d in delays] == [10, 200, 1000]              # floor at the initial delay, then age/4, capped


@needs_pg
async def test_an_unknown_outcome_retries_the_same_message_id_and_bytes(pool, scope):
    [mid] = await _enqueue(pool, scope)
    transport = CaptureTransport()
    transport.fail = [PublishOutcomeUnknownError("no confirm")]
    dispatcher = OutboxDispatcher(_store(pool, scope), transport, _opts())
    assert (await dispatcher.run_once()).retried == 1
    assert "unknown" in (await _row(pool, scope, mid))["last_error"]
    assert (await dispatcher.run_once()).sent == 1
    first, second = transport.published
    assert first.message_id == second.message_id == str(mid) and first.body == second.body and first.headers == second.headers


@needs_pg
async def test_a_missing_command_endpoint_is_retried_not_lost(pool, scope):
    [mid] = await _enqueue(pool, scope, endpoint="nobody")
    transport = CaptureTransport()
    transport.fail = [EndpointNotFoundError("nobody", "no such endpoint")]
    assert (await OutboxDispatcher(_store(pool, scope), transport, _opts()).run_once()).retried == 1
    assert (await _row(pool, scope, mid))["state"] == "pending"


@needs_pg
async def test_a_command_on_a_transport_without_commands_is_poisoned_explicitly(pool, scope):
    [mid] = await _enqueue(pool, scope, endpoint="billing")
    transport = CaptureTransport(TransportCapabilities.EVENTS)
    result = await OutboxDispatcher(_store(pool, scope), transport, _opts()).run_once()
    assert (result.poisoned, result.retried) == (1, 0) and transport.published == []
    row = await _row(pool, scope, mid)
    assert row["state"] == "failed" and "COMMANDS" in row["last_error"] and "capture" in row["last_error"]


@needs_pg
async def test_cancellation_returns_unattempted_rows_and_keeps_the_in_flight_attempt(pool, scope):
    ids = await _enqueue(pool, scope, n=3)
    transport = CaptureTransport()
    transport.block = asyncio.Event()                               # the first publish never returns
    store = _store(pool, scope)
    task = asyncio.ensure_future(OutboxDispatcher(store, transport, _opts()).run_once())
    await asyncio.wait_for(transport.entered.wait(), 5)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    rows = {r["message_id"]: r for r in await pool.fetch(f"SELECT message_id, attempts, state, lease_until FROM {ob.TABLE} WHERE owner = $1", scope)}
    in_flight = rows[uuid.UUID(transport.published[0].message_id)]
    assert in_flight["attempts"] == 1                               # outcome unknown: the attempt stands
    assert sorted(r["attempts"] for r in rows.values()) == [0, 0, 1]
    assert all(r["state"] == "pending" and r["lease_until"] is None for r in rows.values())
    transport.block = None
    assert len(await store.claim(10, timedelta(seconds=30), 5)) == 3     # all recoverable at once, no lease wait


@needs_pg
async def test_the_background_loop_dispatches_and_stops_cleanly(pool, scope):
    await _enqueue(pool, scope, n=5)
    transport = CaptureTransport()
    store = _store(pool, scope)
    async with OutboxDispatcher(store, transport, _opts()):
        for _ in range(100):
            if (await store.counts())["sent"] == 5:
                break
            await asyncio.sleep(0.05)
    assert (await store.counts())["sent"] == 5 and len(transport.published) == 5


@needs_pg
async def test_a_batch_that_outlasts_half_the_lease_releases_the_rest(pool, scope):
    await _enqueue(pool, scope, n=3)

    class Slow(CaptureTransport):
        async def publish(self, message):
            await super().publish(message)
            await asyncio.sleep(0.4)

    transport = Slow()
    result = await OutboxDispatcher(_store(pool, scope), transport, _opts(lease=timedelta(seconds=0.6))).run_once()
    assert result.sent == 1 and result.released == 2 and len(transport.published) == 1
    assert (await _store(pool, scope).counts())["pending"] == 2


# -- end to end over RabbitMQ ----------------------------------------------------------------------------------------------
@needs_amqp
async def test_committed_events_reach_a_real_consumer_and_rolled_back_ones_do_not(pool, scope):
    contract = "tests.outbox-e2e-" + uuid.uuid4().hex[:8]
    got: list = []

    _register(contract)
    producer = Messaging("outbox-producer", registry_url=REGISTRY, amqp_url=AMQP)
    producer.publishes(f"{contract}:1.0")
    await producer.load_contracts()                                  # a writer process never connects to the broker

    consumer = Messaging("outbox-consumer-" + uuid.uuid4().hex[:6], amqp_url=AMQP)

    async def handler(ctx):
        got.append((ctx.message_id, ctx.payload, ctx.correlation_id))

    consumer.consumes(f"{contract}:1.0", handler, validate=False)
    writer = PostgresOutboxWriter(scope, producer)
    async with consumer:
        with pytest.raises(RuntimeError):
            async with pool.acquire() as conn, conn.transaction():
                await writer.enqueue_event(conn, contract, {"rolled": "back"})
                raise RuntimeError("rollback")
        async with pool.acquire() as conn, conn.transaction():
            message_id = await writer.enqueue_event(conn, contract, {"hello": "world"}, correlation_id="corr-e2e")

        transport = RabbitMqTransport("outbox-worker", AMQP)         # a worker that declared no message types
        async with OutboxDispatcher(_store(pool, scope), transport, _opts()):
            for _ in range(100):
                if got:
                    break
                await asyncio.sleep(0.1)
    assert len(got) == 1                                              # the rolled-back message never existed
    assert got[0][0] == message_id and got[0][1] == {"hello": "world"} and got[0][2] == "corr-e2e"
    assert (await _row(pool, scope, message_id))["state"] == "sent"


@needs_amqp
async def test_commands_reach_the_endpoint_and_a_missing_endpoint_is_retried(pool, scope):
    contract = "tests.outbox-cmd-" + uuid.uuid4().hex[:8]
    endpoint = "outbox-ep-" + uuid.uuid4().hex[:6]
    _register(contract)
    producer = Messaging("outbox-producer", registry_url=REGISTRY, amqp_url=AMQP)
    producer.sends(f"{contract}:1.0")
    await producer.load_contracts()
    writer = PostgresOutboxWriter(scope, producer)
    async with pool.acquire() as conn, conn.transaction():
        message_id = await writer.enqueue_command(conn, contract, endpoint, {"do": "it"})

    transport = RabbitMqTransport("outbox-worker", AMQP)
    await transport.start()
    try:
        dispatcher = OutboxDispatcher(_store(pool, scope), transport, _opts())
        assert (await dispatcher.run_once()).retried == 1             # no worker of the endpoint has ever started
        row = await _row(pool, scope, message_id)
        assert row["state"] == "pending" and "does not exist" in row["last_error"]

        got: list = []
        worker = Messaging(endpoint, amqp_url=AMQP)

        async def handle(ctx):
            got.append(ctx.payload)

        worker.handles(f"{contract}:1.0", handle, validate=False)
        async with worker:
            assert (await dispatcher.run_once()).sent == 1
            for _ in range(100):
                if got:
                    break
                await asyncio.sleep(0.1)
        assert got == [{"do": "it"}]
        assert (await _row(pool, scope, message_id))["state"] == "sent"
    finally:
        await transport.stop()
        conn = await aio_pika.connect_robust(AMQP)
        async with conn:
            ch = await conn.channel()
            await ch.queue_delete(topology.command_queue_name(endpoint, contract))


# -- review findings -------------------------------------------------------------------------------------------------------
class _InTransaction:
    def is_in_transaction(self) -> bool:
        return True


async def test_a_message_that_cannot_be_stored_faithfully_is_refused():
    m = await _loaded()
    message = m.prepare_event(CONTRACT, _payload())
    for odd in (OutboundTransportMessage(message.contract, message.body, message.headers, ttl_seconds=30),
                OutboundTransportMessage(message.contract, message.body, message.headers, persistent=False)):
        with pytest.raises(ValueError, match="cannot be stored"):
            await PostgresOutboxWriter("s").enqueue(_InTransaction(), odd)


async def test_the_dispatcher_waits_for_a_broker_that_is_not_up_yet():
    class Late(CaptureTransport):
        def __init__(self):
            super().__init__()
            self.ready, self.tries = False, 0

        async def start(self) -> None:
            self.tries += 1
            if self.tries < 3:
                raise StartupError("broker not up") from ConnectionError("refused")
            self.ready = True

        def is_transient(self, error) -> bool:
            return isinstance(error, ConnectionError)

    transport = Late()
    dispatcher = OutboxDispatcher(PostgresOutboxStore("s", "postgresql://unused"), transport, _opts(startup_retry_timeout=10))
    await dispatcher._start_transport()
    assert transport.tries == 3 and transport.ready

    class Broken(Late):
        stopped = False

        async def start(self) -> None:
            raise StartupError("bad credentials") from PermissionError("no")

        async def stop(self) -> None:
            self.stopped = True

    broken = Broken()
    with pytest.raises(StartupError):                                 # a non-transient failure is a configuration error: fail at once
        await OutboxDispatcher(PostgresOutboxStore("s", "postgresql://unused"), broken, _opts())._start_transport()
    assert broken.stopped                                             # and the half-started transport is closed, not leaked


@needs_pg
async def test_every_store_operation_names_the_missing_schema(pool, scope):
    m = await _loaded()
    record = None
    await _enqueue(pool, scope)
    [record] = await _store(pool, scope).claim(1, timedelta(seconds=30), 5)
    await pool.execute("CREATE SCHEMA IF NOT EXISTS pt920_empty2")

    class Empty:
        """A pool whose connections see a schema without the table."""

        async def _run(self, op, *args):
            async with pool.acquire() as c, c.transaction():
                await c.execute("SET LOCAL search_path = pt920_empty2")
                return await getattr(c, op)(*args)

        def acquire(self):
            outer = self

            class Ctx:
                async def __aenter__(self_):
                    self_.c = await pool.acquire()
                    await self_.c.execute("SET search_path = pt920_empty2")
                    return self_.c

                async def __aexit__(self_, *exc):
                    await self_.c.execute("RESET search_path")
                    await pool.release(self_.c)
            return Ctx()

        async def execute(self, *a): return await self._run("execute", *a)
        async def fetch(self, *a): return await self._run("fetch", *a)
        async def fetchrow(self, *a): return await self._run("fetchrow", *a)
        async def fetchval(self, *a): return await self._run("fetchval", *a)

    store = PostgresOutboxStore(scope, pool=Empty())
    for call in (lambda: store.complete(record), lambda: store.fail(record, "x", _opts()), lambda: store.release([record], count_attempt=False),
                 lambda: store.purge_sent(timedelta(days=1)), lambda: store.list_failed(), lambda: store.counts(),
                 lambda: store.claim(1, timedelta(seconds=30), 5)):
        with pytest.raises(OutboxSchemaError, match="create_schema"):
            await call()
    await pool.execute("DROP SCHEMA pt920_empty2")


@needs_pg
async def test_crash_loop_poison_is_logged_and_counted(pool, scope, caplog):
    await _enqueue(pool, scope)
    store = _store(pool, scope)
    for _ in range(2):
        assert len(await store.claim(1, timedelta(milliseconds=100), 2)) == 1
        await asyncio.sleep(0.2)
    dispatcher = OutboxDispatcher(store, CaptureTransport(), _opts(max_attempts=2))
    with caplog.at_level("ERROR", logger="polytransit.outbox"):
        result = await dispatcher.run_once()
    assert result.poisoned == 1 and dispatcher.stats.poisoned == 1 and store.abandoned == 1
    assert "poison" in caplog.text and scope in caplog.text


_WRITER_GRANT = "GRANT EXECUTE ON FUNCTION polytransit_outbox_enqueue_v1(text, uuid, text, text, text, jsonb, text) TO {role}"
_WORKER_GRANTS = ("GRANT EXECUTE ON FUNCTION polytransit_outbox_reap_v1(text, integer), polytransit_outbox_claim_v1(text, integer, interval, text, integer, boolean), "
                  "polytransit_outbox_complete_v1(text, uuid, text), polytransit_outbox_release_v1(text, uuid, text, boolean), "
                  "polytransit_outbox_fail_v1(text, uuid, text, boolean, boolean, integer, double precision, double precision, double precision, text), "
                  "polytransit_outbox_purge_v1(text, interval), polytransit_outbox_failed_v1(text, integer), polytransit_outbox_counts_v1(text), "
                  "polytransit_outbox_requeue_failed_v1(text, uuid), polytransit_outbox_discard_failed_v1(text, uuid) TO {role}")


async def _role(pool, role: str, *grants: str) -> None:
    """A role with no table privilege at all and only the given grants (its history on this database is wiped first)."""
    await pool.execute(f"DO $$ BEGIN IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = '{role}') THEN CREATE ROLE {role}; END IF; END $$")
    await pool.execute(f"REVOKE ALL ON TABLE {ob.TABLE} FROM {role}")
    await pool.execute(f"REVOKE ALL ON ALL FUNCTIONS IN SCHEMA public FROM {role}")
    for grant in grants:
        await pool.execute(grant.format(role=role))


@needs_pg
async def test_the_writer_role_needs_only_execute_on_the_enqueue_function(pool, scope):
    """AC-3: no SELECT, no INSERT, no sequence privilege: the SECURITY DEFINER function does the table work."""
    import asyncpg
    role = "pt954_writer"
    await _role(pool, role, _WRITER_GRANT)
    m = await _loaded()
    writer, message = PostgresOutboxWriter(scope), m.prepare_event(CONTRACT, _payload())
    async with pool.acquire() as conn, conn.transaction():
        await conn.execute(f"SET LOCAL ROLE {role}")
        assert await writer.enqueue(conn, message) is True
        assert await writer.enqueue(conn, message) is False           # an identical retry
    for sql in (f"SELECT 1 FROM {ob.TABLE}", f"INSERT INTO {ob.TABLE} (message_id, contract, headers, body) VALUES (gen_random_uuid(), 'x', '{{}}', '')"):
        async with pool.acquire() as conn, conn.transaction():
            await conn.execute(f"SET LOCAL ROLE {role}")
            with pytest.raises(asyncpg.InsufficientPrivilegeError):
                await conn.execute(sql)
    async with pool.acquire() as conn, conn.transaction():
        await conn.execute(f"SET LOCAL ROLE {role}")
        with pytest.raises(asyncpg.InsufficientPrivilegeError):         # and cannot claim: that is the dispatcher's grant
            await conn.fetch("SELECT * FROM polytransit_outbox_claim_v1($1, 1, '1 minute', 't', 5)", scope)
    assert (await _store(pool, scope).counts())["pending"] == 1


@needs_pg
async def test_the_worker_role_needs_only_execute_on_the_dispatcher_functions(scope):
    """AC-3: a store over a pool whose connections run as a role with EXECUTE grants only does every dispatcher operation."""
    import asyncpg
    role = "pt954_worker"
    admin = await asyncpg.create_pool(PG, min_size=1, max_size=2)
    try:
        await _role(admin, role, _WORKER_GRANTS)
        for _ in range(3):
            await _enqueue(admin, scope)
        worker_pool = await asyncpg.create_pool(PG, min_size=1, max_size=2, setup=lambda c: c.execute(f"SET ROLE {role}"))
        try:
            store = _store(worker_pool, scope)
            first, second, third = await store.claim(3, timedelta(seconds=30), 5)
            assert await store.complete(first) is True
            assert await store.fail(second, "boom", _opts(), permanent=True) == ob.FailOutcome.POISON
            await store.release([third], count_attempt=False)
            assert await store.counts() == {"pending": 1, "sent": 1, "failed": 1}
            assert [f.message_id for f in await store.list_failed()] == [second.message_id]
            [again] = await store.claim(1, timedelta(seconds=30), 5)
            assert again.message_id == third.message_id and again.attempts == 1       # the released claim was not charged
            assert await store.purge_sent(timedelta(0)) == 1
            with pytest.raises(asyncpg.InsufficientPrivilegeError):
                await worker_pool.fetch(f"SELECT 1 FROM {ob.TABLE}")
            with pytest.raises(asyncpg.InsufficientPrivilegeError):
                await worker_pool.execute("SELECT polytransit_outbox_enqueue_v1($1, gen_random_uuid(), 'c', NULL, NULL, '{}', 'b')", scope)
        finally:
            await worker_pool.close()
    finally:
        await admin.close()


def test_the_python_functions_are_the_migration_script():
    """The embedded functions equal docs/outbox-postgres-functions.sql, and the ADR documents every one of them."""
    sql = (ROOT / "docs" / "outbox-postgres-functions.sql").read_text()
    assert ob.FUNCTIONS == sql
    names = sorted(set(re.findall(r"CREATE OR REPLACE FUNCTION (polytransit_outbox_\w+_v1)", sql)))
    assert len(names) == 11 and all(name.endswith("_v1") for name in names)
    adr = (ROOT / "docs" / "adr" / "018-outbox-stored-functions.md").read_text()
    assert [name for name in names if name not in adr] == []


def test_the_python_module_has_no_sql_of_its_own_against_the_outbox_table():
    """AC-4: every operation goes through a function; the only table SQL is the schema and the migration, which are constants."""
    source = Path(ob.__file__).read_text()
    for constant in (ob.SCHEMA, ob.FUNCTIONS):
        source = source.replace(constant, "")
    assert re.findall(r"\b(?:FROM|INTO|UPDATE|JOIN)\s+(?:polytransit_outbox\b(?!_)|\{TABLE\})", source) == []


@needs_pg
async def test_the_functions_are_pinned_to_the_schema_that_holds_the_table(pool, scope):
    """The install finds the schema that holds the table by name, quoted even if odd, instead of using the installer's first search_path entry
    (an empty schema listed first, such as a same-named user schema, must not capture the functions), and creates the functions next to the table."""
    odd = '"PT954 Odd-Schema"'
    await pool.execute("CREATE SCHEMA IF NOT EXISTS pt954_empty")
    await pool.execute(f"CREATE SCHEMA IF NOT EXISTS {odd}")
    await pool.execute(f"DROP TABLE IF EXISTS {odd}.polytransit_outbox")
    m = await _loaded()
    message = m.prepare_event(CONTRACT, _payload())
    try:
        async with pool.acquire() as conn:
            await conn.execute("SET search_path = pt954_empty, public")
            await conn.execute(ob.FUNCTIONS)                                    # the table is in public, not in the schema listed first
            where = await conn.fetch("SELECT n.nspname, p.proconfig[1] FROM pg_proc p JOIN pg_namespace n ON n.oid = p.pronamespace "
                                     "WHERE p.proname LIKE 'polytransit_outbox_%_v1' AND n.nspname = 'pt954_empty'")
            assert where == []
            assert (await conn.fetchval("SELECT proconfig[1] FROM pg_proc WHERE proname = 'polytransit_outbox_claim_v1'")) == "search_path=public, pg_catalog, pg_temp"
            await conn.execute(f"CREATE TABLE {odd}.polytransit_outbox (LIKE public.{ob.TABLE} INCLUDING ALL)")
            await conn.execute(f"SET search_path = {odd}, public")             # now a table of an oddly named schema is the first one visible
            await conn.execute(ob.FUNCTIONS)
            await conn.execute(f"SET search_path = {odd}")
            async with conn.transaction():
                assert await PostgresOutboxWriter(scope).enqueue(conn, message) is True
            await conn.execute("RESET search_path")
        assert await pool.fetchval(f"SELECT count(*) FROM {odd}.polytransit_outbox WHERE message_id = $1", uuid.UUID(message.message_id)) == 1
        assert await pool.fetchval(f"SELECT count(*) FROM public.{ob.TABLE} WHERE message_id = $1", uuid.UUID(message.message_id)) == 0
        async with pool.acquire() as conn:                                      # a migration where the table is not visible says so
            await conn.execute("SET search_path = pt954_nowhere")
            with pytest.raises(Exception, match="apply docs/outbox-postgres.sql first"):
                await conn.execute(ob.FUNCTIONS)
    finally:
        await pool.execute("RESET search_path")
        await pool.execute(f"DROP SCHEMA {odd} CASCADE")
        await pool.execute("DROP SCHEMA pt954_empty CASCADE")
        await pool.execute(ob.FUNCTIONS)                                        # restore the public installation


@needs_pg
async def test_creating_the_schema_never_overwrites_functions_a_newer_build_installed(pool):
    """A build with an older embedded revision starts against functions a newer one installed: it leaves them alone."""
    sql = "SELECT obj_description(to_regprocedure('polytransit_outbox_enqueue_v1(text, uuid, text, text, text, jsonb, text)'), 'pg_proc')"
    comment = "COMMENT ON FUNCTION polytransit_outbox_enqueue_v1(text, uuid, text, text, text, jsonb, text) IS '{}'"
    await PostgresOutboxStore("rev-scope", pool=pool).create_schema()
    assert await pool.fetchval(sql) == f"polytransit outbox functions revision {ob.FUNCTIONS_REVISION}"
    try:
        await pool.execute(comment.format("polytransit outbox functions revision 99"))
        await PostgresOutboxStore("rev-scope", pool=pool).create_schema()
        assert await pool.fetchval(sql) == "polytransit outbox functions revision 99"
        await pool.execute(comment.format("polytransit outbox functions revision 0"))
        await PostgresOutboxStore("rev-scope", pool=pool).create_schema()        # older than this build: reinstalled
        assert await pool.fetchval(sql) == f"polytransit outbox functions revision {ob.FUNCTIONS_REVISION}"
    finally:
        await pool.execute(comment.format(f"polytransit outbox functions revision {ob.FUNCTIONS_REVISION}"))


@needs_pg
async def test_enqueue_of_an_id_committed_after_the_snapshot_asks_for_a_retry_instead_of_reporting_a_conflict(pool, scope):
    """Under REPEATABLE READ a row committed by another transaction after this one's snapshot is invisible: the function must not call that a conflict."""
    import asyncpg
    m = await _loaded()
    message = m.prepare_event(CONTRACT, _payload())
    async with pool.acquire() as a, pool.acquire() as b:
        txn = a.transaction(isolation="repeatable_read")
        await txn.start()
        try:
            await a.fetchval("SELECT 1")                          # the snapshot starts
            async with b.transaction():
                assert await PostgresOutboxWriter(scope).enqueue(b, message) is True
            with pytest.raises(asyncpg.SerializationError):
                await PostgresOutboxWriter(scope).enqueue(a, message)
        finally:
            await txn.rollback()


@needs_pg
async def test_a_database_without_the_functions_names_the_migration(pool, scope):
    """AC-6: a table without the functions (an old direct-SQL installation) gives an actionable error, for the writer and the store."""
    m = await _loaded()
    await pool.execute("CREATE SCHEMA IF NOT EXISTS pt954_nofn")
    await pool.execute("DROP TABLE IF EXISTS pt954_nofn.polytransit_outbox")
    await pool.execute(f"CREATE TABLE pt954_nofn.polytransit_outbox (LIKE public.{ob.TABLE} INCLUDING ALL)")
    try:
        async with pool.acquire() as conn:
            await conn.execute("SET search_path = pt954_nofn")
            try:
                with pytest.raises(OutboxSchemaError, match="outbox-postgres-functions.sql"):
                    async with conn.transaction():
                        await PostgresOutboxWriter(scope).enqueue(conn, m.prepare_event(CONTRACT, _payload()))

                class Pool:
                    def acquire(self):
                        class Ctx:
                            async def __aenter__(self_): return conn
                            async def __aexit__(self_, *exc): return None
                        return Ctx()

                    async def fetchval(self, *a): return await conn.fetchval(*a)
                    async def fetch(self, *a): return await conn.fetch(*a)

                with pytest.raises(OutboxSchemaError, match="outbox-postgres-functions.sql"):
                    await PostgresOutboxStore(scope, pool=Pool()).counts()
            finally:
                await conn.execute("RESET search_path")
    finally:
        await pool.execute("DROP SCHEMA pt954_nofn CASCADE")


# -- one table shared with the .NET outbox (AM-1) --------------------------------------------------------------------------
async def _insert_dotnet_row(pool, scope, message, ordering_key=None):
    """Insert a row exactly as the .NET PostgresOutboxStore does (its column list, its ordering key)."""
    await pool.execute(f"INSERT INTO {ob.TABLE} (message_id, contract, endpoint, ordering_key, headers, body, owner) VALUES ($1, $2, $3, $4, $5::jsonb, $6, $7)",
                       uuid.UUID(message.message_id), message.contract.name, message.endpoint, ordering_key, json.dumps(message.headers),
                       message.body.decode(), scope)


@needs_pg
async def test_a_worker_never_publishes_a_keyed_row_ahead_of_an_earlier_unsent_row_of_its_key(pool, scope):
    m = await _loaded()
    first, second, other = (m.prepare_event(CONTRACT, _payload()) for _ in range(3))
    await _insert_dotnet_row(pool, scope, first, "order-1")
    await _insert_dotnet_row(pool, scope, second, "order-1")
    await _insert_dotnet_row(pool, scope, other, "order-2")
    store = _store(pool, scope)
    claimed = await store.claim(10, timedelta(seconds=30), 5)
    assert {r.message_id for r in claimed} == {first.message_id, other.message_id}      # the second waits for the first
    assert await store.claim(10, timedelta(seconds=30), 5) == []
    await store.complete(next(r for r in claimed if r.message_id == first.message_id))
    assert [r.message_id for r in await store.claim(10, timedelta(seconds=30), 5)] == [second.message_id]


@needs_pg
async def test_a_poison_row_blocks_its_key_like_in_dotnet(pool, scope):
    m = await _loaded()
    first, second = m.prepare_event(CONTRACT, _payload()), m.prepare_event(CONTRACT, _payload())
    await _insert_dotnet_row(pool, scope, first, "k")
    await _insert_dotnet_row(pool, scope, second, "k")
    store = _store(pool, scope)
    [record] = await store.claim(10, timedelta(seconds=30), 5)
    assert await store.fail(record, "bad", _opts(), permanent=True) is ob.FailOutcome.POISON
    assert await store.claim(10, timedelta(seconds=30), 5) == []                          # blocked until an operator decides


@needs_pg
async def test_rows_in_one_table_stay_with_their_scope_and_ids_are_unique_table_wide(pool, scope):
    m = await _loaded()
    message = m.prepare_event(CONTRACT, _payload())
    async with pool.acquire() as conn, conn.transaction():
        await PostgresOutboxWriter(scope).enqueue(conn, message)
    with pytest.raises(OutboxMessageConflictError, match="another scope"):
        async with pool.acquire() as conn, conn.transaction():
            await PostgresOutboxWriter(scope + "-other").enqueue(conn, message)
    assert await _store(pool, scope + "-other").claim(10, timedelta(seconds=30), 5) == []


@needs_pg
async def test_two_concurrent_starts_run_one_loop(pool, scope):
    class Counting(CaptureTransport):
        def __init__(self):
            super().__init__()
            self.ready, self.starts = False, 0

        async def start(self) -> None:
            self.starts += 1
            await asyncio.sleep(0.05)
            self.ready = True

    transport = Counting()
    dispatcher = OutboxDispatcher(_store(pool, scope), transport, _opts())
    await asyncio.gather(dispatcher.start(), dispatcher.start())
    assert transport.starts == 1
    await dispatcher.stop()
    assert dispatcher._task is None and not transport.ready


@needs_pg
async def test_a_failing_purge_is_not_a_failed_dispatch_round(pool, scope, caplog):
    await _enqueue(pool, scope, n=2)
    store = _store(pool, scope)

    async def broken_purge(retention):
        raise PermissionError("permission denied for table polytransit_outbox")

    store.purge_sent = broken_purge
    transport = CaptureTransport()
    with caplog.at_level("ERROR", logger="polytransit.outbox"):
        async with OutboxDispatcher(store, transport, _opts(purge_interval=timedelta(seconds=1))) as dispatcher:
            for _ in range(100):
                if len(transport.published) == 2:
                    break
                await asyncio.sleep(0.05)
    assert len(transport.published) == 2 and dispatcher.stats.round_errors == 0 and "purging sent rows failed" in caplog.text


@needs_pg
async def test_a_database_error_while_releasing_still_returns_the_whole_batch(pool, scope):
    await _enqueue(pool, scope, n=3)
    store = _store(pool, scope)
    real, calls = store.release, []

    async def flaky(records, *, count_attempt):
        calls.append(len(records))
        if len(calls) == 1:
            raise ConnectionError("database went away")
        return await real(records, count_attempt=count_attempt)

    store.release = flaky
    dispatcher = OutboxDispatcher(store, CaptureTransport(), _opts())
    dispatcher._stopping.set()                                        # the first iteration releases the batch (and that fails once)
    with pytest.raises(ConnectionError):
        await dispatcher.run_once()
    rows = await pool.fetch(f"SELECT lease_until FROM {ob.TABLE} WHERE owner = $1", scope)
    assert len(rows) == 3 and all(r["lease_until"] is None for r in rows)   # including the first row, which was not attempted


@needs_pg
async def test_each_run_reports_only_the_rows_it_poisoned(pool, scope):
    await _enqueue(pool, scope, n=2)
    store = _store(pool, scope)
    for _ in range(2):
        assert len(await store.claim(10, timedelta(milliseconds=100), 2)) == 2
        await asyncio.sleep(0.2)
    first, second = await asyncio.gather(store.claim_counted(10, timedelta(seconds=30), 2), store.claim_counted(10, timedelta(seconds=30), 2))
    assert first[1] + second[1] == 2 and store.abandoned == 2         # no row is counted by both calls


# -- AM-2: the outbox requires registry validation -------------------------------------------------------------------------
@needs_pg
async def test_an_unvalidated_or_undeclared_contract_is_refused_before_anything_is_written(pool, scope):
    m = Messaging("outbox-app", transport=CaptureTransport())
    m.publishes(f"{CONTRACT}:1.0", validate=False)                     # declared, but skipping the registry
    m.sends(f"{CONTRACT}.cmd:1.0", validate=False)
    await m.load_contracts()
    writer, business = PostgresOutboxWriter(scope, m), uuid.uuid4()
    for call in (lambda c: writer.enqueue_event(c, CONTRACT, _payload()),
                 lambda c: writer.enqueue_command(c, f"{CONTRACT}.cmd", "billing", _payload()),
                 lambda c: writer.enqueue_event(c, "other.undeclared", {})):
        with pytest.raises(OutboxContractNotValidatedError, match="registry validation"):
            async with pool.acquire() as conn, conn.transaction():
                await conn.execute("INSERT INTO pt920_business VALUES ($1, $2) ON CONFLICT DO NOTHING", business, scope)
                await call(conn)
    assert await pool.fetchval("SELECT count(*) FROM pt920_business WHERE id = $1", business) == 0      # the caller's transaction failed
    assert await pool.fetchval(f"SELECT count(*) FROM {ob.TABLE} WHERE owner = $1", scope) == 0


@needs_pg
async def test_validated_contracts_are_accepted_for_events_and_commands(pool, scope):
    m = await _loaded(commands=True)
    assert m.is_validated(CONTRACT) and m.is_validated(f"{CONTRACT}.cmd", command=True)
    assert not m.is_validated(CONTRACT, command=True) and not m.is_validated("other.undeclared")
    assert len(await _enqueue(pool, scope, m, n=2)) == 2 and len(await _enqueue(pool, scope, m, endpoint="billing")) == 1
