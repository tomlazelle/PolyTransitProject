"""Consumer idempotency: store semantics, pipeline behaviour, and (with Postgres and RabbitMQ) end to end."""
import asyncio
import json
import os
import uuid
from datetime import timedelta
from pathlib import Path

import aio_pika
import pytest

from polytransit import (ConsumerPipeline, Contract, ContractIdentity, Disposition, InboxGuard, InboxOptions, InMemoryInboxStore,
                         Messaging, PostgresInboxStore, SchemaValidator)
from polytransit.inbox import BeginResult, SCHEMA
from conftest import CONTRACTS, ROOT

PG = os.environ.get("POLYTRANSIT_POSTGRES_URL")
AMQP = os.environ.get("POLYTRANSIT_AMQP_URL")
REGISTRY = os.environ.get("POLYTRANSIT_REGISTRY_URL")
needs_pg = pytest.mark.skipif(not PG, reason="no PostgreSQL configured")

ID = ContractIdentity.parse("orders.order-submitted:1.0")
HEADERS = {"x-messaging-protocol-version": "1"}
LEASE = timedelta(minutes=5)


def _contract() -> Contract:
    path = ROOT / "contracts" / "orders" / "order-submitted" / "1.0.json"
    if not path.exists():
        path = next(p for p in (ROOT / "contracts").rglob("*.json") if "order-submitted" in str(p) and "1.0" in str(p))
    return Contract(ID, "sha256:x", SchemaValidator(json.loads(path.read_text())))


def _body(message_id: str) -> bytes:
    return json.dumps({
        "messageId": message_id, "messageType": "orders.order-submitted", "contractVersion": "1.0",
        "timestamp": "2026-10-02T20:30:00Z", "correlationId": None, "causationId": None, "source": "s",
        "payload": {"orderId": str(uuid.uuid4()), "total": 12.5, "submittedAt": "2026-10-02T20:30:00Z"}}).encode()


def _pipeline(store, key="app.orders.order-submitted", fail=None, options=None, clock=None):
    calls = []

    async def handler(ctx):
        calls.append(ctx)
        if fail and fail[0]:
            raise RuntimeError("boom")

    guard = InboxGuard(store, options or InboxOptions(), clock) if clock else InboxGuard(store, options or InboxOptions())
    return ConsumerPipeline(_contract(), handler, 5, False, guard, key), calls


class Clock:
    def __init__(self):
        self.now = 1_000_000.0

    def __call__(self):
        return self.now


MID = str(uuid.uuid4())


async def test_a_successful_duplicate_is_acked_without_running_the_handler():
    p, calls = _pipeline(InMemoryInboxStore())
    assert (await p.handle(_body(MID), HEADERS)).disposition is Disposition.ACK
    assert (await p.handle(_body(MID), HEADERS)).disposition is Disposition.ACK
    assert len(calls) == 1


async def test_a_failed_handler_releases_the_claim_so_the_retry_runs_it_again():
    fail = [True]
    p, calls = _pipeline(InMemoryInboxStore(), fail=fail)
    assert (await p.handle(_body(MID), HEADERS)).disposition is Disposition.RETRY
    fail[0] = False
    assert (await p.handle(_body(MID), HEADERS)).disposition is Disposition.ACK
    assert len(calls) == 2


async def test_distinct_consumers_each_process_the_message_once():
    store = InMemoryInboxStore()
    a, ca = _pipeline(store, "app-a.orders.order-submitted")
    b, cb = _pipeline(store, "app-b.orders.order-submitted")
    for p in (a, b, a, b):
        await p.handle(_body(MID), HEADERS)
    assert len(ca) == 1 and len(cb) == 1


async def test_concurrent_duplicates_run_the_handler_once():
    store = InMemoryInboxStore()
    gate = asyncio.Event()
    calls = []

    async def handler(ctx):
        calls.append(1)
        await gate.wait()

    p = ConsumerPipeline(_contract(), handler, 5, False, InboxGuard(store), "c")
    tasks = [asyncio.create_task(p.handle(_body(MID), HEADERS)) for _ in range(10)]
    await asyncio.sleep(0.1)
    gate.set()
    results = await asyncio.gather(*tasks)
    assert len(calls) == 1
    assert sum(r.disposition is Disposition.ACK for r in results) == 1
    assert sum(r.disposition is Disposition.RETRY for r in results) == 9


async def test_an_expired_lease_is_taken_over():
    clock = Clock()
    store = InMemoryInboxStore(clock)
    assert await store.try_begin("c", "m", LEASE) is BeginResult.STARTED
    assert await store.try_begin("c", "m", LEASE) is BeginResult.IN_PROGRESS
    clock.now += 361
    assert await store.try_begin("c", "m", LEASE) is BeginResult.STARTED


async def test_retention_purges_old_records_and_the_duplicate_runs_again():
    clock = Clock()
    store = InMemoryInboxStore(clock)
    opts = InboxOptions(retention=timedelta(days=1), purge_interval=timedelta(minutes=1))
    p, calls = _pipeline(store, options=opts, clock=clock)
    await p.handle(_body(MID), HEADERS)
    clock.now += 12 * 3600
    await p.handle(_body(MID), HEADERS)
    assert len(calls) == 1
    clock.now += 2 * 86400
    await p.handle(_body(MID), HEADERS)
    assert len(calls) == 2


def test_the_embedded_schema_matches_the_shared_schema_file():
    def norm(s):
        return "\n".join(l.strip() for l in s.splitlines() if l.strip() and not l.strip().startswith("--"))
    assert norm((ROOT / "docs" / "inbox-postgres.sql").read_text()) == norm(SCHEMA)


# ---- PostgreSQL ------------------------------------------------------------------------------------------------------

def _consumer():
    return "app-" + uuid.uuid4().hex[:8] + ".orders.order-submitted"


@needs_pg
async def test_postgres_begin_complete_duplicate_and_independent_consumers():
    s = PostgresInboxStore(PG)
    c = _consumer()
    assert await s.try_begin(c, "m", LEASE) is BeginResult.STARTED
    assert await s.try_begin(c, "m", LEASE) is BeginResult.IN_PROGRESS
    await s.complete(c, "m")
    assert await s.try_begin(c, "m", LEASE) is BeginResult.DUPLICATE
    assert await s.try_begin(_consumer(), "m", LEASE) is BeginResult.STARTED
    await s.close()


@needs_pg
async def test_postgres_fifty_concurrent_callers_produce_one_winner():
    s = PostgresInboxStore(PG)
    c = _consumer()
    results = await asyncio.gather(*[s.try_begin(c, "m", LEASE) for _ in range(50)])
    assert results.count(BeginResult.STARTED) == 1
    await s.close()


@needs_pg
async def test_postgres_failure_restart_lease_and_retention():
    c = _consumer()
    s1 = PostgresInboxStore(PG)
    await s1.try_begin(c, "fail", LEASE)
    await s1.abandon(c, "fail")
    assert await s1.try_begin(c, "fail", LEASE) is BeginResult.STARTED
    await s1.try_begin(c, "done", LEASE)
    await s1.complete(c, "done")
    await s1.close()
    s2 = PostgresInboxStore(PG)                       # "restart": nothing carried over in memory
    assert await s2.try_begin(c, "done", LEASE) is BeginResult.DUPLICATE
    assert await s2.try_begin(c, "lease", timedelta(milliseconds=200)) is BeginResult.STARTED
    await asyncio.sleep(0.5)
    assert await s2.try_begin(c, "lease", LEASE) is BeginResult.STARTED
    assert await s2.purge(timedelta(milliseconds=100)) >= 1
    assert await s2.try_begin(c, "done", LEASE) is BeginResult.STARTED     # past retention: runs again
    await s2.close()


@needs_pg
async def test_postgres_complete_inside_the_business_transaction():
    s = PostgresInboxStore(PG)
    pool = await s._get_pool()
    c = _consumer()
    await s.try_begin(c, "rolled-back", timedelta(milliseconds=200))
    async with pool.acquire() as conn:
        tx = conn.transaction()
        await tx.start()
        await s.complete(c, "rolled-back", connection=conn)
        await tx.rollback()
    await asyncio.sleep(0.5)
    assert await s.try_begin(c, "rolled-back", LEASE) is BeginResult.STARTED
    await s.try_begin(c, "committed", LEASE)
    async with pool.acquire() as conn:
        async with conn.transaction():
            await s.complete(c, "committed", connection=conn)
    assert await s.try_begin(c, "committed", LEASE) is BeginResult.DUPLICATE
    await s.close()


@pytest.mark.skipif(not (PG and AMQP and REGISTRY), reason="needs PostgreSQL, RabbitMQ and the registry")
async def test_end_to_end_duplicate_publish_runs_the_consumer_once():
    app = "pytest-" + uuid.uuid4().hex[:8]
    calls = []

    async def handler(ctx):
        calls.append(ctx)

    store = PostgresInboxStore(PG)
    m = Messaging(app, registry_url=REGISTRY, amqp_url=AMQP, inbox=store)
    m.consumes("orders.order-submitted:1.0", handler)
    async with m:
        body = _body(str(uuid.uuid4()))
        conn = await aio_pika.connect_robust(AMQP)
        async with conn:
            ch = await conn.channel()
            ex = await ch.get_exchange("message.orders.order-submitted")
            for _ in range(2):
                await ex.publish(aio_pika.Message(body, content_type="application/json", headers={"x-messaging-protocol-version": "1"}), routing_key="")
        for _ in range(100):
            if calls:
                break
            await asyncio.sleep(0.1)
        await asyncio.sleep(1.5)
    assert len(calls) == 1
    await store.close()
