"""PT-920 / AM-1: one outbox table, two SDKs. A .NET writer feeds a Python worker, and a Python writer feeds a .NET worker.

Needs the Compose stack with the outbox profile (``docker compose --profile outbox up -d --build --wait``) and:
  POLYTRANSIT_POSTGRES_URL, POLYTRANSIT_AMQP_URL, POLYTRANSIT_REGISTRY_URL
  POLYTRANSIT_OUTBOX_WRITER_URL        the .NET Outbox.Writer sample, e.g. http://localhost:5053 (scope "orders")
  POLYTRANSIT_OUTBOX_WORKER_STOP_CMD   e.g. "docker compose --profile outbox stop outbox-worker"
  POLYTRANSIT_OUTBOX_WORKER_START_CMD  e.g. "docker compose --profile outbox up -d --wait outbox-worker"
Without them these tests are skipped, which is not evidence.
"""
import asyncio
import os
import subprocess
import uuid
from datetime import timedelta

import asyncpg
import httpx
import pytest

from conftest import ROOT
from polytransit import Messaging, OutboxDispatcher, OutboxOptions, PostgresOutboxStore, PostgresOutboxWriter, RabbitMqTransport
from polytransit import outbox as ob

PG = os.environ.get("POLYTRANSIT_POSTGRES_URL")
AMQP = os.environ.get("POLYTRANSIT_AMQP_URL")
REGISTRY = os.environ.get("POLYTRANSIT_REGISTRY_URL")
WRITER = os.environ.get("POLYTRANSIT_OUTBOX_WRITER_URL")
STOP = os.environ.get("POLYTRANSIT_OUTBOX_WORKER_STOP_CMD")
START = os.environ.get("POLYTRANSIT_OUTBOX_WORKER_START_CMD")
pytestmark = pytest.mark.skipif(not (PG and AMQP and REGISTRY and WRITER and STOP and START), reason="no .NET outbox writer/worker configured")

SCOPE = "orders"   # the scope both .NET samples are configured with


def _sh(cmd: str) -> None:
    subprocess.run(cmd, shell=True, cwd=ROOT, check=True, capture_output=True)


@pytest.fixture(autouse=True)
def _worker_is_left_running():
    """Leg one stops the shared .NET worker; whatever happens, leave it running for the rest of the session."""
    yield
    _sh(START)


@pytest.fixture
async def pool():
    p = await asyncpg.create_pool(PG, min_size=1, max_size=4)
    yield p
    await p.close()


async def _wait(predicate, seconds: float = 30.0):
    for _ in range(int(seconds * 10)):
        if predicate():
            return
        await asyncio.sleep(0.1)
    raise AssertionError("timed out waiting")


async def test_a_dotnet_writer_feeds_a_python_worker(pool):
    _sh(STOP)   # only the Python worker may publish this scope now
    got: list = []
    consumer = Messaging("xsdk-consumer-" + uuid.uuid4().hex[:6], amqp_url=AMQP)

    async def handler(ctx):
        got.append((str(ctx.message_id), ctx.payload))

    consumer.consumes("orders.order-submitted:1.0", handler, validate=False)
    async with consumer, httpx.AsyncClient(base_url=WRITER, timeout=30) as http:
        rolled = (await http.post("/orders?rollback=true", json={"total": 1})).json()
        committed = (await http.post("/orders", json={"total": 42.5})).json()
        assert rolled["committed"] is False and committed["committed"] is True
        row = await pool.fetchrow(f"SELECT message_id, ordering_key, owner, state FROM {ob.TABLE} WHERE owner = $1 AND ordering_key = $2",
                                  SCOPE, f"order-{committed['orderId']}")
        assert row is not None and row["state"] == "pending"               # a row written by the .NET store, with its ordering key

        store = PostgresOutboxStore(SCOPE, pool=pool)
        async with OutboxDispatcher(store, RabbitMqTransport("xsdk-py-worker", AMQP), OutboxOptions(poll_interval=0.1)):
            await _wait(lambda: any(p["orderId"] == committed["orderId"] for _, p in got))
    mine = [(mid, p) for mid, p in got if p["orderId"] == committed["orderId"]]
    assert mine[0][0] == str(row["message_id"]) and mine[0][1]["total"] == 42.5      # the .NET message id and payload, unchanged
    assert not any(p["orderId"] == rolled["orderId"] for _, p in got)                # the rolled-back order was never published
    assert await pool.fetchval(f"SELECT state FROM {ob.TABLE} WHERE message_id = $1", row["message_id"]) == "sent"


async def test_a_python_writer_feeds_a_dotnet_worker(pool):
    contract = "tests.outbox-xsdk-" + uuid.uuid4().hex[:8]
    got: list = []
    consumer = Messaging("xsdk-consumer-" + uuid.uuid4().hex[:6], amqp_url=AMQP)

    async def handler(ctx):
        got.append((str(ctx.message_id), ctx.payload))

    consumer.consumes(f"{contract}:1.0", handler, validate=False)
    r = httpx.post(f"{REGISTRY}/contracts", json={"name": contract, "version": "1.0", "schemaType": "json-schema", "schemaVersion": "2020-12",
                                                  "schema": {"$schema": "https://json-schema.org/draft/2020-12/schema", "type": "object"}})
    assert r.status_code in (200, 201), r.text
    producer = Messaging("xsdk-py-producer", registry_url=REGISTRY, amqp_url=AMQP)
    producer.publishes(f"{contract}:1.0")                              # the outbox requires registry validation
    await producer.load_contracts()
    _sh(START)   # the .NET worker serves scope "orders"; no Python dispatcher runs
    async with consumer:
        async with pool.acquire() as conn, conn.transaction():
            message_id = await PostgresOutboxWriter(SCOPE, producer).enqueue_event(conn, contract, {"from": "python"})
        await _wait(lambda: got, 60)
    assert got == [(str(message_id), {"from": "python"})]
    # The consumer has the message as soon as the broker confirms; the .NET worker records "sent" a moment later, so wait for it.
    state = None
    for _ in range(100):
        state = await pool.fetchval(f"SELECT state FROM {ob.TABLE} WHERE message_id = $1", message_id)
        if state == "sent":
            break
        await asyncio.sleep(0.1)
    assert state == "sent"
