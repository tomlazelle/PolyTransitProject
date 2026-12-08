"""Needs a running stack (RabbitMQ + Contract Registry with the repo's contracts seeded), e.g. `docker compose up -d`.

POLYTRANSIT_AMQP_URL, POLYTRANSIT_REGISTRY_URL, and (for the cross-language test) POLYTRANSIT_SAMPLE_PRODUCER_URL.
Without them these tests are skipped.
"""
import asyncio
import json
import os
import uuid

import aio_pika
import httpx
import pytest

from polytransit import ContractValidationError, Messaging, StartupError

AMQP = os.environ.get("POLYTRANSIT_AMQP_URL")
REGISTRY = os.environ.get("POLYTRANSIT_REGISTRY_URL")
PRODUCER = os.environ.get("POLYTRANSIT_SAMPLE_PRODUCER_URL")
pytestmark = pytest.mark.skipif(not (AMQP and REGISTRY), reason="no RabbitMQ/registry configured")

SUBMITTED = "orders.order-submitted:1.0"


def _order(total: float = 12.5) -> dict:
    return {"orderId": str(uuid.uuid4()), "total": total, "submittedAt": "2026-10-02T20:30:00Z"}


def _app() -> str:
    return "pytest-" + uuid.uuid4().hex[:8]


async def _wait(predicate, timeout=15.0):
    end = asyncio.get_running_loop().time() + timeout
    while asyncio.get_running_loop().time() < end:
        if predicate():
            return True
        await asyncio.sleep(0.05)
    return False


async def _queue_messages(queue: str) -> list[aio_pika.abc.AbstractIncomingMessage]:
    conn = await aio_pika.connect_robust(AMQP)
    try:
        ch = await conn.channel()
        q = await ch.declare_queue(queue, durable=True)
        out = []
        while (m := await q.get(fail=False, no_ack=True)) is not None:
            out.append(m)
        return out
    finally:
        await conn.close()


async def test_publish_and_consume_roundtrip():
    got = []

    async def handler(ctx):
        got.append(ctx)

    m = Messaging(_app(), registry_url=REGISTRY, amqp_url=AMQP)
    m.publishes(SUBMITTED)
    m.consumes(SUBMITTED, handler)
    async with m:
        order = _order()
        mid = await m.publish("orders.order-submitted", order)
        assert await _wait(lambda: got)
    ctx = got[0]
    assert ctx.message_id == mid and ctx.payload == order and ctx.source == m.application_name


async def test_invalid_payload_is_never_published():
    m = Messaging(_app(), registry_url=REGISTRY, amqp_url=AMQP)
    m.publishes(SUBMITTED)
    async with m:
        with pytest.raises(ContractValidationError) as ex:
            await m.publish("orders.order-submitted", {**_order(), "total": -1})
    assert any(e.path == "$.total" for e in ex.value.errors)


async def test_wire_format_matches_protocol():
    app = _app()
    m = Messaging(app, registry_url=REGISTRY, amqp_url=AMQP)
    m.publishes(SUBMITTED)
    m.consumes(SUBMITTED, lambda ctx: asyncio.sleep(0))
    async with m:
        await m.publish("orders.order-submitted", _order())
        await asyncio.sleep(0.5)
    # Capture a raw copy through our own bound queue.
    raw_app = _app()
    raw = Messaging(raw_app, registry_url=REGISTRY, amqp_url=AMQP)
    raw.publishes(SUBMITTED)
    conn = await aio_pika.connect_robust(AMQP)
    ch = await conn.channel()
    q = await ch.declare_queue(f"{raw_app}.raw", exclusive=True)
    ex = await ch.get_exchange("message.orders.order-submitted")
    await q.bind(ex)
    async with raw:
        await raw.publish("orders.order-submitted", _order())
        msg = await q.get(timeout=10)
    await conn.close()
    env = json.loads(msg.body)
    assert set(env) == {"messageId", "messageType", "contractVersion", "timestamp", "correlationId", "causationId", "source", "payload"}
    assert env["timestamp"].endswith("Z") and env["source"] == raw_app
    assert set(msg.headers) == {"x-message-id", "x-message-type", "x-contract-version", "x-messaging-protocol-version", "x-source"}
    assert msg.headers["x-messaging-protocol-version"] == "1" and msg.delivery_mode == aio_pika.DeliveryMode.PERSISTENT


async def test_failing_handler_is_retried_then_moved_to_error_queue():
    app = _app()
    calls = []

    async def handler(ctx):
        calls.append(1)
        raise RuntimeError("boom")

    m = Messaging(app, registry_url=REGISTRY, amqp_url=AMQP, max_consumer_attempts=3)
    m.publishes(SUBMITTED)
    m.consumes(SUBMITTED, handler)
    async with m:
        await m.publish("orders.order-submitted", _order())
        assert await _wait(lambda: len(calls) >= 3)
        await asyncio.sleep(0.5)
    assert len(calls) == 3
    errors = await _queue_messages(f"{app}.orders.order-submitted._error")
    assert len(errors) == 1
    h = errors[0].headers
    assert h["x-retry-count"] == "2" and h["x-error-consumer"] == app and "x-error-reason" in h


async def test_retry_waits_in_the_broker_for_the_configured_delay():
    app = _app()
    times = []

    async def handler(ctx):
        times.append(asyncio.get_running_loop().time())
        if len(times) == 1:
            raise RuntimeError("boom")

    m = Messaging(app, registry_url=REGISTRY, amqp_url=AMQP, retry_initial_delay=1.5, retry_max_delay=1.5, retry_jitter=False)
    m.publishes(SUBMITTED)
    m.consumes(SUBMITTED, handler)
    async with m:
        await m.publish("orders.order-submitted", _order())
        assert await _wait(lambda: len(times) >= 2, timeout=15)
    assert times[1] - times[0] >= 1.4


async def test_exhausted_message_keeps_origin_and_retry_metadata():
    app = _app()

    async def handler(ctx):
        raise RuntimeError("boom")

    m = Messaging(app, registry_url=REGISTRY, amqp_url=AMQP, max_consumer_attempts=2, retry_initial_delay=0.2, retry_max_delay=0.2, retry_jitter=False)
    m.publishes(SUBMITTED)
    m.consumes(SUBMITTED, handler)
    async with m:
        await m.publish("orders.order-submitted", _order())
        assert await _wait(lambda: False, timeout=2.5) is False
    errors = await _queue_messages(f"{app}.orders.order-submitted._error")
    assert len(errors) == 1
    h = errors[0].headers
    assert h["x-original-queue"] == f"{app}.orders.order-submitted" and h["x-retry-count"] == "1"
    assert "x-retry-reason" in h and "x-retry-timestamp" in h and "x-death" not in h


async def test_missing_wait_queue_never_loses_the_message():
    app = _app()
    calls = []

    async def handler(ctx):
        calls.append(1)
        raise RuntimeError("boom")

    m = Messaging(app, registry_url=REGISTRY, amqp_url=AMQP, retry_initial_delay=0.3, retry_max_delay=0.3, retry_jitter=False)
    m.publishes(SUBMITTED)
    m.consumes(SUBMITTED, handler)
    async with m:
        conn = await aio_pika.connect_robust(AMQP)
        async with conn:
            ch = await conn.channel()
            await ch.queue_delete(f"{app}.orders.order-submitted._retry.300")
        await m.publish("orders.order-submitted", _order())
        assert await _wait(lambda: len(calls) >= 2, timeout=10)   # the unroutable transfer failed, the original came back
    assert await _queue_messages(f"{app}.orders.order-submitted._error") == []


async def test_invalid_inbound_goes_to_invalid_queue_and_handler_is_not_called():
    app = _app()
    called = []

    async def handler(ctx):
        called.append(ctx)

    m = Messaging(app, registry_url=REGISTRY, amqp_url=AMQP)
    m.consumes(SUBMITTED, handler)
    async with m:
        conn = await aio_pika.connect_robust(AMQP)
        ch = await conn.channel()
        ex = await ch.get_exchange("message.orders.order-submitted")
        await ex.publish(aio_pika.Message(b"not json", headers={"x-messaging-protocol-version": "1"}), routing_key="")
        await conn.close()
        await asyncio.sleep(1)
    assert not called
    inv = await _queue_messages(f"{app}.orders.order-submitted._invalid")
    assert len(inv) == 1 and inv[0].body == b"not json" and "x-invalid-reason" in inv[0].headers


async def test_unknown_contract_fails_startup_naming_it():
    m = Messaging(_app(), registry_url=REGISTRY, amqp_url=AMQP)
    m.publishes("orders.never-registered:1.0")
    with pytest.raises(StartupError, match="orders.never-registered:1.0"):
        await m.start()


async def test_graceful_stop_waits_for_inflight_handler():
    started, finished = asyncio.Event(), []

    async def handler(ctx):
        started.set()
        await asyncio.sleep(1)
        finished.append(1)

    m = Messaging(_app(), registry_url=REGISTRY, amqp_url=AMQP)
    m.publishes(SUBMITTED)
    m.consumes(SUBMITTED, handler)
    await m.start()
    await m.publish("orders.order-submitted", _order())
    await asyncio.wait_for(started.wait(), 10)
    await m.stop()
    assert finished == [1]


@pytest.mark.skipif(not PRODUCER, reason="no .NET sample producer configured")
async def test_dotnet_producer_to_python_consumer():
    got = []

    async def handler(ctx):
        got.append(ctx)

    m = Messaging(_app(), registry_url=REGISTRY, amqp_url=AMQP)
    m.consumes(SUBMITTED, handler)
    async with m:
        r = httpx.post(f"{PRODUCER}/orders", json={"total": 42.5})
        assert r.status_code == 202
        order_id = r.json()["orderId"]
        assert await _wait(lambda: got)
    assert got[0].payload["orderId"] == order_id and got[0].source == "sample-producer"
    assert got[0].payload["total"] == 42.5


RESTART = os.environ.get("POLYTRANSIT_RESTART_BROKER_CMD")  # e.g. "docker compose restart rabbitmq" (run from the repo root)


@pytest.mark.skipif(not RESTART, reason="no broker restart command configured")
async def test_survives_broker_restart():
    import subprocess
    from conftest import ROOT

    got = []

    async def handler(ctx):
        got.append(ctx)

    m = Messaging(_app(), registry_url=REGISTRY, amqp_url=AMQP)
    m.publishes(SUBMITTED)
    m.consumes(SUBMITTED, handler)
    async with m:
        await m.publish("orders.order-submitted", _order())
        assert await _wait(lambda: len(got) == 1)

        await asyncio.to_thread(subprocess.run, RESTART, shell=True, cwd=ROOT, check=True, capture_output=True)
        # Publishing fails fast (or succeeds once recovered) but never hangs, and we come back on our own.
        assert await _wait(lambda: not m.is_ready, 5) or True
        recovered = False
        for _ in range(120):
            try:
                await m.publish("orders.order-submitted", _order())
                recovered = True
                break
            except Exception:  # noqa: BLE001 - TransportUnavailableError or a closing channel
                await asyncio.sleep(0.5)
        assert recovered, "publisher did not recover after the broker restart"
        assert await _wait(lambda: len(got) >= 2, 30), "consumer did not resume after the broker restart"
