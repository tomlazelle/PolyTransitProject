"""PT-104: what publish() promises, proven against a real broker with injected faults (docs/delivery-semantics.md).

Needs the Compose stack. POLYTRANSIT_AMQP_URL and POLYTRANSIT_REGISTRY_URL are required; optional:
  POLYTRANSIT_MGMT_URL          RabbitMQ management API, e.g. http://localhost:15672  (durability checks)
  POLYTRANSIT_PAUSE_BROKER_CMD / POLYTRANSIT_UNPAUSE_BROKER_CMD   e.g. "docker compose pause rabbitmq"  (ambiguous outcomes)
"""
import asyncio
import os
import subprocess
import uuid

import aio_pika
import httpx
import pytest

from conftest import ROOT
from polytransit import (
    Messaging, PublishOutcomeUnknownError, PublishRejectedError, TransportUnavailableError, UnroutableMessageError,
)

AMQP = os.environ.get("POLYTRANSIT_AMQP_URL")
REGISTRY = os.environ.get("POLYTRANSIT_REGISTRY_URL")
MGMT = os.environ.get("POLYTRANSIT_MGMT_URL")
PAUSE = os.environ.get("POLYTRANSIT_PAUSE_BROKER_CMD")
UNPAUSE = os.environ.get("POLYTRANSIT_UNPAUSE_BROKER_CMD")
pytestmark = pytest.mark.skipif(not (AMQP and REGISTRY), reason="no RabbitMQ/registry configured")
needs_pause = pytest.mark.skipif(not (PAUSE and UNPAUSE), reason="no broker pause command configured")

CONTRACT, VERSION = "tests.publish-semantics", "1.0"
EXCHANGE = f"message.{CONTRACT}"
SCHEMA = {"$schema": "https://json-schema.org/draft/2020-12/schema", "type": "object", "additionalProperties": False,
          "required": ["id"], "properties": {"id": {"type": "string", "format": "uuid"}}}


def _payload() -> dict:
    return {"id": str(uuid.uuid4())}


def _sh(cmd: str) -> None:
    subprocess.run(cmd, shell=True, cwd=ROOT, check=True, capture_output=True)


@pytest.fixture(autouse=True, scope="module")
def _registered():
    r = httpx.post(f"{REGISTRY}/contracts", json={"name": CONTRACT, "version": VERSION, "schemaType": "json-schema",
                                                  "schemaVersion": "2020-12", "schema": SCHEMA})
    assert r.status_code in (200, 201), r.text


@pytest.fixture
async def broker():
    """A raw connection; starts every test from an exchange nobody is bound to."""
    conn = await aio_pika.connect_robust(AMQP)
    ch = await conn.channel()
    await ch.declare_exchange(EXCHANGE, aio_pika.ExchangeType.FANOUT, durable=True)
    await ch.exchange_delete(EXCHANGE)   # also unbinds any queue left by an earlier test
    yield ch
    if PAUSE and UNPAUSE:
        try:
            _sh(UNPAUSE)
        except subprocess.CalledProcessError:
            pass
    await conn.close()


async def _producer(**options) -> Messaging:
    m = Messaging("pt104-" + uuid.uuid4().hex[:6], registry_url=REGISTRY, amqp_url=AMQP, **options)
    m.publishes(f"{CONTRACT}:{VERSION}")
    await m.start()
    return m


async def _bind(ch, name: str, **arguments):
    q = await ch.declare_queue(name + "-" + uuid.uuid4().hex[:6], durable=True, arguments=arguments or None)
    await q.bind(await ch.get_exchange(EXCHANGE))
    return q


async def _count(ch, q) -> int:
    # A raw passive declare: the robust channel's declare_queue() hands back a cached result.
    underlay = await ch.get_underlay_channel()
    return (await underlay.queue_declare(q.name, passive=True)).message_count


async def _until(predicate, timeout=15.0) -> bool:
    end = asyncio.get_running_loop().time() + timeout
    while asyncio.get_running_loop().time() < end:
        if await predicate():
            return True
        await asyncio.sleep(0.1)
    return False


async def test_a_confirmed_publish_is_a_persistent_message_in_a_durable_queue_on_a_durable_exchange(broker):
    m = await _producer()
    try:
        q = await _bind(broker, "durable")
        await m.publish(CONTRACT, _payload())
        assert await _count(broker, q) == 1
        msg = await q.get(timeout=5)
        assert msg.delivery_mode == aio_pika.DeliveryMode.PERSISTENT
        await msg.ack()
        if MGMT:
            ex = httpx.get(f"{MGMT}/api/exchanges/%2F/{EXCHANGE}", auth=("guest", "guest")).json()
            assert ex["durable"] is True and ex["type"] == "fanout"
            queue = httpx.get(f"{MGMT}/api/queues/%2F/{q.name}", auth=("guest", "guest")).json()
            assert queue["durable"] is True
    finally:
        await m.stop()


async def test_with_nobody_subscribed_a_publish_succeeds_by_default(broker):
    m = await _producer()
    try:
        await m.publish(CONTRACT, _payload())    # confirmed by the broker, then dropped: no queue is bound
    finally:
        await m.stop()


async def test_fail_on_unroutable_raises_when_nobody_is_subscribed(broker):
    m = await _producer(fail_on_unroutable=True)
    try:
        with pytest.raises(UnroutableMessageError):
            await m.publish(CONTRACT, _payload())
    finally:
        await m.stop()


async def test_fail_on_unroutable_succeeds_with_a_bound_queue_and_does_not_leak_between_publishes(broker):
    m = await _producer(fail_on_unroutable=True)
    try:
        q = await _bind(broker, "routable")
        await m.publish(CONTRACT, _payload())
        await m.publish(CONTRACT, _payload())
        assert await _count(broker, q) == 2
    finally:
        await m.stop()


async def test_a_broker_that_refuses_the_message_gives_publish_rejected_error(broker):
    m = await _producer()
    try:
        # A full queue with overflow=reject-publish makes the broker nack the next publish: a real negative acknowledgement.
        q = await _bind(broker, "full", **{"x-max-length": 1, "x-overflow": "reject-publish"})
        await m.publish(CONTRACT, _payload())
        with pytest.raises(PublishRejectedError):
            await m.publish(CONTRACT, _payload())
        assert await _count(broker, q) == 1
    finally:
        await m.stop()


@needs_pause
async def test_no_confirm_in_time_is_outcome_unknown_and_the_message_may_have_been_accepted(broker):
    m = await _producer(confirm_timeout=1.5)
    try:
        q = await _bind(broker, "timeout")
        _sh(PAUSE)
        with pytest.raises(PublishOutcomeUnknownError) as ex:
            await m.publish(CONTRACT, _payload())
        _sh(UNPAUSE)
        assert isinstance(ex.value, TransportUnavailableError)   # existing "broker unavailable" handling still applies
        # The ambiguity is real: the broker had the message after all. A retry here would create a duplicate.
        assert await _until(lambda: _is(_count(broker, q), 1)), "the 'unknown' publish should arrive once the broker is back"
    finally:
        _unpause_quietly()
        await m.stop()


@needs_pause
async def test_cancelling_while_waiting_for_the_confirm_leaves_the_outcome_unknown(broker):
    m = await _producer()
    try:
        q = await _bind(broker, "cancel")
        _sh(PAUSE)
        task = asyncio.create_task(m.publish(CONTRACT, _payload()))
        await asyncio.sleep(0.7)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        _sh(UNPAUSE)
        assert await _until(lambda: _is(_count(broker, q), 1)), "cancellation after the send does not recall the message"
    finally:
        _unpause_quietly()
        await m.stop()


async def test_cancelling_before_the_send_publishes_nothing(broker):
    m = await _producer()
    try:
        q = await _bind(broker, "precancel")
        task = asyncio.create_task(m.publish(CONTRACT, _payload()))
        task.cancel()   # cancelled before the task ever runs
        with pytest.raises(asyncio.CancelledError):
            await task
        await asyncio.sleep(0.5)
        assert await _count(broker, q) == 0
    finally:
        await m.stop()


async def test_publishing_with_the_runtime_stopped_is_definitely_not_sent(broker):
    m = await _producer()
    await m.stop()
    with pytest.raises(TransportUnavailableError) as ex:
        await m.publish(CONTRACT, _payload())
    assert not isinstance(ex.value, PublishOutcomeUnknownError)   # the safe-to-retry case


@needs_pause
async def test_retrying_after_an_unknown_outcome_can_deliver_twice_so_consumers_must_deduplicate(broker):
    m = await _producer(confirm_timeout=1.0)
    try:
        q = await _bind(broker, "duplicate")
        payload = _payload()
        _sh(PAUSE)
        with pytest.raises(PublishOutcomeUnknownError):
            await m.publish(CONTRACT, payload)
        _sh(UNPAUSE)
        await asyncio.sleep(1.5)
        first_try = await _until(lambda: _is(_count(broker, q), 1))
        await m.publish(CONTRACT, payload)    # the caller's retry
        assert first_try and await _until(lambda: _is(_count(broker, q), 2))
        ids = set()
        for _ in range(2):
            msg = await q.get(timeout=5)
            ids.add(msg.message_id)
            await msg.ack()
        assert len(ids) == 2    # each publish gets a fresh messageId: the framework does not deduplicate for you
    finally:
        _unpause_quietly()
        await m.stop()


async def _is(coro, expected) -> bool:
    return await coro == expected


def _unpause_quietly() -> None:
    if UNPAUSE:
        try:
            _sh(UNPAUSE)
        except subprocess.CalledProcessError:
            pass
