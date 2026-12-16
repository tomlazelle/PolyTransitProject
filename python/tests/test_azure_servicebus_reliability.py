"""PT-932: fault and recovery over Azure Service Bus (docs/azure-service-bus-python.md#reliability-how-settlement-maps-to-service-bus).

Against the Service Bus emulator (see test_azure_servicebus.py): every disposition mapped to its Service Bus operation, retry and defer identity, lock renewal and loss, the broker's own delivery
counting, replay identity, duplicates and the inbox, the transport's counters, and the transactional outbox dispatching through the adapter (the outbox tests also need PostgreSQL,
``POLYTRANSIT_POSTGRES_URL``). The emulator's entities lock a delivery for 5 seconds and allow 10 deliveries (conformance/servicebus/emulator-config.json).
"""
from __future__ import annotations

import asyncio
import contextlib
import json
import os
import subprocess
import uuid
from datetime import timedelta

import pytest

pytest.importorskip("azure.servicebus")

from azure.servicebus import ServiceBusMessage  # noqa: E402
from azure.servicebus.aio import ServiceBusClient  # noqa: E402

from polytransit import (  # noqa: E402
    Contract, ContractIdentity, Disposition, InboundResult, InMemoryInboxStore, Messaging, OutboxDispatcher, OutboxOptions, PostgresOutboxStore, PostgresOutboxWriter,
    PublishOutcomeUnknownError, SchemaValidator, ValidationError,
)
from polytransit.azure_servicebus import AzureServiceBusOptions, AzureServiceBusTransport  # noqa: E402
from polytransit.retry import RetrySchedule  # noqa: E402
from polytransit.transport import ConsumeSettings, ConsumerEndpoint, InboundTransportMessage, OutboundTransportMessage  # noqa: E402
from test_azure_servicebus import (  # noqa: E402
    EMULATOR, PAUSE, REAL, UNPAUSE, SCHEMA, _bus, _dead_letters, _options, _real_bus, _real_cleanup, _real_names, _real_opts, _until, emulator, next_topic, real,
)

PG = os.environ.get("POLYTRANSIT_POSTGRES_URL")
needs_pg = pytest.mark.skipif(not PG, reason="needs PostgreSQL (POLYTRANSIT_POSTGRES_URL)")


class Script:
    """A transport-level handler: ``decide(message)`` returns what the pipeline would, so each disposition is driven directly."""

    def __init__(self, decide):
        self.decide, self.seen = decide, []

    async def handle(self, message: InboundTransportMessage) -> InboundResult:
        self.seen.append(message)
        outcome = self.decide(message, len(self.seen))
        if asyncio.iscoroutine(outcome):
            outcome = await outcome
        return outcome


def _message(topic: str, text: str = "x") -> OutboundTransportMessage:
    mid = str(uuid.uuid4())
    identity = ContractIdentity.parse(f"{topic}:1.0")
    envelope = {"messageId": mid, "messageType": topic, "contractVersion": "1.0", "timestamp": "2026-01-01T00:00:00.000Z", "source": "azproducer", "payload": {"text": text}}
    return OutboundTransportMessage(identity, json.dumps(envelope).encode(), {"x-message-id": mid, "x-message-type": topic, "x-contract-version": "1.0",
                                                                          "x-messaging-protocol-version": "1", "x-source": "azproducer"})


async def _transports(topic: str, app: str, handler, *, retry=RetrySchedule(5, 0.0, 0.0, 1.0, False), **options):
    consumer = AzureServiceBusTransport(app, _options(**options))
    producer = AzureServiceBusTransport("azproducer", _options())
    producer.declare_publisher(ContractIdentity.parse(f"{topic}:1.0"))
    await consumer.start()
    await producer.start()
    await consumer.start_consuming([ConsumerEndpoint(ContractIdentity.parse(f"{topic}:1.0"), handler)], ConsumeSettings(retry, 5.0))
    return consumer, producer


async def _close(*transports: AzureServiceBusTransport) -> None:
    for t in transports:
        await t.stop()


@emulator
async def test_every_disposition_maps_to_its_service_bus_operation_with_no_silent_loss():
    topic = next_topic()

    def decide(message: InboundTransportMessage, _n: int) -> InboundResult:
        kind = json.loads(message.body)["payload"]["text"]
        count = int(message.headers.get("x-retry-count", "0"))
        if kind == "ack":
            return InboundResult(Disposition.ACK)
        if kind == "retry-once":
            return InboundResult(Disposition.RETRY, "try again") if count == 0 else InboundResult(Disposition.ACK)
        if kind == "defer-once":
            return InboundResult(Disposition.DEFER, "busy") if not message.headers.get("x-retry-reason") else InboundResult(Disposition.ACK)
        if kind == "fault":
            return InboundResult(Disposition.FAULT, "gave up")
        if kind == "invalid":
            return InboundResult(Disposition.INVALID, "bad shape", [ValidationError("$.text", "must be shorter")])
        return InboundResult(Disposition.DISCARD, "drop it")

    handler = Script(decide)
    consumer, producer = await _transports(topic, "azapp1", handler)
    sent = {kind: _message(topic, kind) for kind in ("ack", "retry-once", "defer-once", "fault", "invalid", "discard")}
    try:
        for message in sent.values():
            await producer.publish(message)
        await _until(lambda: len(handler.seen) >= 8)                      # 6 first deliveries + the retry copy + the defer copy
        await asyncio.sleep(3)                                            # nothing else arrives: no redelivery of settled messages
        stats = consumer.stats
    finally:
        await _close(consumer, producer)

    by_id: dict[str, list[InboundTransportMessage]] = {}
    for m in handler.seen:
        by_id.setdefault(m.headers["x-message-id"], []).append(m)
    for kind in ("ack", "fault", "invalid", "discard"):
        assert len(by_id[sent[kind].message_id]) == 1, kind                # settled, never redelivered
    retried = by_id[sent["retry-once"].message_id]
    assert [m.headers.get("x-retry-count", "0") for m in retried] == ["0", "1"]          # the attempt is counted; the canonical id is stable
    assert retried[1].headers["x-retry-reason"] == "try again" and "x-retry-timestamp" in retried[1].headers
    deferred = by_id[sent["defer-once"].message_id]
    assert len(deferred) == 2 and deferred[1].headers.get("x-retry-count", "0") == "0"   # a deferral spends no attempt
    assert deferred[1].headers["x-retry-reason"] == "busy"
    assert "x-target-application" not in retried[1].headers                              # routing is not shown to handlers
    assert stats.settled == {"ack": 3, "retry": 1, "defer": 1, "fault": 1, "invalid": 1, "discard": 1}, stats.settled

    parked = await _dead_letters(topic, "azapp1")
    assert sorted(m.dead_letter_reason for m in parked) == ["fault", "invalid"]          # Discard is dropped, not parked
    for m in parked:
        props = {(k.decode() if isinstance(k, bytes) else k): (v.decode() if isinstance(v, bytes) else v) for k, v in m.application_properties.items()}
        assert props["x-message-id"] == (sent["fault"] if m.dead_letter_reason == "fault" else sent["invalid"]).message_id   # identity survives parking
        assert m.dead_letter_error_description
        if m.dead_letter_reason == "invalid":
            assert "bad shape" in m.dead_letter_error_description and "must be shorter" in m.dead_letter_error_description and "x-invalid-consumer=azapp1" in m.dead_letter_error_description
        else:
            assert "gave up" in m.dead_letter_error_description and "x-error-consumer=azapp1" in m.dead_letter_error_description


@emulator
async def test_a_long_handler_keeps_its_lock_renewed_and_is_not_redelivered():
    topic = next_topic()
    handler = Script(lambda m, n: asyncio.sleep(13, InboundResult(Disposition.ACK)))        # 2.5 times the emulator's 5 second lock
    consumer, producer = await _transports(topic, "azapp1", handler, max_concurrent_calls=2)
    try:
        await producer.publish(_message(topic))
        await _until(lambda: consumer.stats.settled.get("ack") == 1, 40)
        await asyncio.sleep(2)
        stats = consumer.stats
    finally:
        await _close(consumer, producer)
    assert len(handler.seen) == 1 and stats.lock_lost == 0 and stats.abandoned == 0


@emulator
async def test_a_handler_that_outlives_its_lock_is_redelivered_with_the_same_id_and_the_lost_lock_is_counted():
    topic = next_topic()
    handler = Script(lambda m, n: asyncio.sleep(13 if n == 1 else 0, InboundResult(Disposition.ACK)))
    consumer, producer = await _transports(topic, "azapp1", handler, max_concurrent_calls=2, max_auto_lock_renewal_duration=0.0)   # renewal off
    message = _message(topic)
    try:
        await producer.publish(message)
        await _until(lambda: consumer.stats.lock_lost >= 1, 40)                  # the first handler finished after the broker took its lock back
        stats = consumer.stats
    finally:
        await _close(consumer, producer)
    assert len(handler.seen) >= 2
    assert {m.headers["x-message-id"] for m in handler.seen} == {message.message_id}      # the same message id arrives again: handlers must tolerate duplicates
    assert stats.lock_lost >= 1


@emulator
async def test_infrastructure_failures_hit_the_brokers_delivery_limit_and_the_message_is_dead_lettered_not_lost():
    topic = next_topic()

    def explode(message, n):
        raise RuntimeError("the handler's dependency is down")                  # escapes the pipeline: the delivery is abandoned, not settled by a disposition

    handler = Script(explode)
    consumer, producer = await _transports(topic, "azapp1", handler)
    message = _message(topic)
    try:
        await producer.publish(message)
        await _until(lambda: consumer.stats.abandoned >= 10, 90)                 # the emulator's max delivery count is 10; each abandon waits one second
        await asyncio.sleep(2)
        stats = consumer.stats
    finally:
        await _close(consumer, producer)
    assert len(handler.seen) == 10 and stats.abandoned == 10 and stats.settled == {}
    parked = await _dead_letters(topic, "azapp1")
    assert [m.dead_letter_reason for m in parked] == ["MaxDeliveryCountExceeded"]
    assert parked[0].application_properties.get(b"x-message-id", parked[0].application_properties.get("x-message-id")) in (message.message_id, message.message_id.encode())


@emulator
async def test_the_counters_describe_publishes_and_their_failures():
    topic = next_topic()
    producer = _bus("azproducer", topic)
    await producer.start()
    try:
        await producer.publish(topic, {"text": "x"})
        await producer.publish(topic, {"text": "y"})
        missing = _bus("azproducer2", "conf.nosuchtopic")
        await missing.start()
        try:
            with pytest.raises(Exception):
                await missing.publish("conf.nosuchtopic", {"text": "x"})
            assert missing.transport.stats.publish_failed == {"not_sent": 1} and missing.transport.stats.published == 0
        finally:
            await missing.stop()
        assert producer.transport.stats.published == 2 and producer.transport.stats.publish_failed == {}
    finally:
        await producer.stop()


@emulator
async def test_a_message_published_twice_under_one_id_is_delivered_twice_and_the_inbox_runs_the_handler_once():
    topic = next_topic()
    runs: list[str] = []

    async def handler(ctx):
        runs.append(str(ctx.message_id))

    consumer = _bus("azapp1", topic, handler, publish=False, inbox=InMemoryInboxStore())
    producer = _bus("azproducer", topic)
    seen: list[str] = []
    original = consumer.transport.stats
    await consumer.start()
    await producer.start()
    try:
        prepared = producer.prepare_event(topic, {"text": "once"})                  # what a retry after an unknown outcome publishes again: the same id
        await producer.transport.publish(prepared)
        await producer.transport.publish(prepared)
        await _until(lambda: consumer.transport.stats.settled.get("ack", 0) >= 2, 30)          # the broker delivered both; both were acknowledged
        seen.extend(runs)
    finally:
        await producer.stop()
        await consumer.stop()
    assert original.settled.get("ack") == 2 and seen == [prepared.message_id]                  # at-least-once on the wire, exactly once for the handler


async def _noop(ctx):
    return None


@emulator
async def test_a_replayed_dead_letter_keeps_its_identity_and_gets_a_full_set_of_attempts():
    topic = next_topic()
    healthy = {"on": False}
    handled: list[tuple[str, str]] = []

    async def handler(ctx):
        if not healthy["on"]:
            raise RuntimeError("bug")
        handled.append((str(ctx.message_id), ctx.headers.get("x-retry-count", "0") + "/" + ctx.headers.get("x-replay-count", "0")))

    consumer = _bus("azapp1", topic, handler, publish=False, attempts=2)
    other = _bus("azapp2", topic, _noop, publish=False)
    producer = _bus("azproducer", topic)
    for m in (consumer, other, producer):
        await m.start()
    try:
        original_id = str(await producer.publish(topic, {"text": "replay me"}))
        await _until(lambda: consumer.transport.stats.settled.get("fault") == 1, 30)
        healthy["on"] = True
        # The documented recipe (docs/azure-service-bus.md): same entity, same x-message-id, a fresh broker id, no retry or failure state, targeted at the failing application.
        async with ServiceBusClient.from_connection_string(EMULATOR) as client:
            async with client.get_subscription_receiver(topic, "azapp1", sub_queue="deadletter", max_wait_time=10) as dead:
                (parked,) = await dead.receive_messages(max_message_count=1, max_wait_time=10)
                props = {(k.decode() if isinstance(k, bytes) else k): (v.decode() if isinstance(v, bytes) else v) for k, v in parked.application_properties.items()}
                keep = {k: v for k, v in props.items() if not (k.startswith(("x-retry-", "x-error-", "x-invalid-")))}
                keep.update({"x-target-application": "azapp1", "x-replay-count": "1"})
                async with client.get_topic_sender(topic) as sender:
                    await sender.send_messages(ServiceBusMessage(b"".join(bytes(s) for s in parked.body), content_type="application/json", message_id=uuid.uuid4().hex,
                                                                 correlation_id=parked.correlation_id, application_properties=keep))
                await dead.complete_message(parked)
        await _until(lambda: len(handled) == 1, 30)
        await asyncio.sleep(2)
    finally:
        for m in (producer, other, consumer):
            await m.stop()
    assert handled == [(original_id, "0/1")]                                      # the canonical id, a full set of attempts (retry count 0), the audit count


# -- the transactional outbox dispatching through the adapter ----------------------------------------------------------
@pytest.fixture
async def pool():
    import asyncpg
    p = await asyncpg.create_pool(PG, min_size=1, max_size=4)
    yield p
    await p.close()


async def _outbox(pool, topic: str, app: str = "azoutbox"):
    """A validated producer Messaging (schema loaded directly), a scope's store and a dispatcher over a started Azure transport."""
    m = Messaging(app, transport=AzureServiceBusTransport(app, _options(operation_timeout=5.0, max_retries=0)))
    m.publishes(f"{topic}:1.0")
    m._store.add(Contract(ContractIdentity.parse(f"{topic}:1.0"), "sha256:x", SchemaValidator(SCHEMA)))
    await m.load_contracts()
    scope = "az-" + uuid.uuid4().hex[:10]
    store = PostgresOutboxStore(scope, pool=pool)
    await store.create_schema()
    await m.transport.start()
    async with pool.acquire() as conn, conn.transaction():
        mid = await PostgresOutboxWriter(scope, m).enqueue_event(conn, topic, {"text": "from the outbox"})
    options = OutboxOptions(retry_initial_delay=0, retry_max_delay=0, poll_interval=0.05, lease=timedelta(seconds=30))
    return m, store, OutboxDispatcher(store, m.transport, options), str(mid)


@emulator
@needs_pg
async def test_the_outbox_dispatcher_delivers_through_service_bus_with_the_stored_message_id(pool):
    topic = next_topic()
    got: list[tuple[str, str | None]] = []

    async def handler(ctx):
        got.append((str(ctx.message_id), ctx.correlation_id))

    consumer = _bus("azapp1", topic, handler, publish=False)
    await consumer.start()
    m, store, dispatcher, mid = await _outbox(pool, topic)
    try:
        assert (await dispatcher.run_once()).sent == 1
        await _until(lambda: len(got) == 1)
    finally:
        await m.transport.stop()
        await consumer.stop()
    assert got[0][0] == mid and await store.counts() == {"pending": 0, "sent": 1, "failed": 0}


@emulator
@needs_pg
@pytest.mark.skipif(not (PAUSE and UNPAUSE), reason="needs POLYTRANSIT_ASB_PAUSE_CMD and POLYTRANSIT_ASB_UNPAUSE_CMD")
async def test_an_unknown_outcome_leaves_the_row_pending_and_the_retry_reuses_the_message_id(pool):
    topic = next_topic()
    got: list[str] = []

    async def handler(ctx):
        got.append(str(ctx.message_id))

    consumer = _bus("azapp1", topic, handler, publish=False)
    await consumer.start()
    m, store, dispatcher, mid = await _outbox(pool, topic)
    try:
        subprocess.run(PAUSE, shell=True, check=True)
        try:
            result = await dispatcher.run_once()                                   # the broker never answers: the outcome is unknown
        finally:
            subprocess.run(UNPAUSE, shell=True, check=True)
        assert result.sent == 0 and result.retried == 1 and (await store.counts())["pending"] == 1
        deadline = asyncio.get_running_loop().time() + 90
        while (await store.counts())["sent"] == 0:                                 # the SDK reconnects; the same row goes out again under the same id
            assert asyncio.get_running_loop().time() < deadline, "the dispatcher never recovered"
            await pool.execute("UPDATE polytransit_outbox SET next_attempt_at = now() WHERE owner = $1", store.scope)
            await dispatcher.run_once()
            await asyncio.sleep(1)
        await _until(lambda: len(got) >= 1, 30)
    finally:
        await m.transport.stop()
        await consumer.stop()
    assert set(got) == {mid}                                                       # possibly twice (the first send may have landed), always the one id


@emulator
@needs_pg
async def test_a_dispatcher_that_dies_after_the_broker_accepted_a_row_publishes_it_again_under_the_same_id(pool):
    topic = next_topic()
    got: list[str] = []

    async def handler(ctx):
        got.append(str(ctx.message_id))

    consumer = _bus("azapp1", topic, handler, publish=False, inbox=InMemoryInboxStore())
    await consumer.start()
    m, store, dispatcher, mid = await _outbox(pool, topic)
    try:
        (record,) = await store.claim(10, timedelta(seconds=1), 10)               # a dispatcher claims the row ...
        await m.transport.publish(record.to_message())                              # ... the broker accepts it ...
        await asyncio.sleep(1.5)                                                   # ... and the dispatcher dies before recording "sent": the lease expires
        assert (await dispatcher.run_once()).sent == 1                             # another dispatcher publishes the row again
        await _until(lambda: consumer.transport.stats.settled.get("ack", 0) >= 2, 30)
    finally:
        await m.transport.stop()
        await consumer.stop()
    assert got == [mid]                                                            # twice on the wire with one id, once for the handler (the inbox); never lost
    assert await store.counts() == {"pending": 0, "sent": 1, "failed": 0}


# -- a real namespace (gated by POLYTRANSIT_ASB_REAL_CONNECTION_STRING; docs/live-cloud.md): retry, poison, duplicates and the outbox ----------
# Contracts are ``smoke.<stem>.<letters>`` and applications ``smoke-<stem>-<run>``; whatever a test creates it deletes in ``finally``. A broker cannot be paused on a cloud, so no
# paused-broker test is repeated here.
def _real_consumer(topic: str, app: str, handler, *, attempts: int = 5, inbox=None) -> Messaging:
    m = Messaging(app, transport=AzureServiceBusTransport(app, _real_opts()), retry_initial_delay=0.0, retry_jitter=False, max_consumer_attempts=attempts, shutdown_timeout=10.0, inbox=inbox)
    m.consumes(f"{topic}:1.0", handler, validate=False)
    return m


async def _real_subscription_dead_letters(topic: str, app: str, wait: float = 30.0) -> list:
    async with ServiceBusClient.from_connection_string(REAL) as client:
        async with client.get_subscription_receiver(topic, app, sub_queue="deadletter", max_wait_time=wait) as receiver:
            messages = await receiver.receive_messages(max_message_count=10, max_wait_time=wait)
            for message in messages:
                await receiver.complete_message(message)
            return messages


@real
async def test_real_namespace_a_handler_that_fails_twice_is_retried_under_the_original_message_id_and_then_succeeds():
    topic, app = _real_names("retry")
    seen: list[tuple[str, str]] = []
    done: list[str] = []

    async def handler(ctx):
        seen.append((str(ctx.message_id), ctx.headers.get("x-retry-count", "0")))
        if len(seen) < 3:
            raise RuntimeError("transient")
        done.append(str(ctx.message_id))

    consumer = _real_consumer(topic, app, handler)
    producer = _real_bus("smoke-producer")
    producer.publishes(f"{topic}:1.0", validate=False)
    try:
        await consumer.start()
        await producer.start()
        sent_id = str(await producer.publish(topic, {"text": "flaky"}))
        await _until(lambda: len(done) == 1, 90)
        await asyncio.sleep(3)                                                      # nothing is delivered again after the success
    finally:
        for m in (producer, consumer):
            with contextlib.suppress(Exception):
                await m.stop()
        await _real_cleanup([topic], [])
    assert seen == [(sent_id, "0"), (sent_id, "1"), (sent_id, "2")] and done == [sent_id]


@real
async def test_real_namespace_a_message_that_always_fails_is_dead_lettered_after_the_configured_attempts_with_its_original_id():
    topic, app = _real_names("poison")
    seen: list[str] = []

    async def handler(ctx):
        seen.append(ctx.headers.get("x-retry-count", "0"))
        raise RuntimeError("always")

    consumer = _real_consumer(topic, app, handler, attempts=3)
    producer = _real_bus("smoke-producer")
    producer.publishes(f"{topic}:1.0", validate=False)
    parked: list = []
    sent_id = ""
    try:
        await consumer.start()
        await producer.start()
        sent_id = str(await producer.publish(topic, {"text": "doomed"}))
        await _until(lambda: consumer.transport.stats.settled.get("fault") == 1, 90)
        parked = await _real_subscription_dead_letters(topic, app)
    finally:
        for m in (producer, consumer):
            with contextlib.suppress(Exception):
                await m.stop()
        await _real_cleanup([topic], [])
    assert seen == ["0", "1", "2"] and [m.dead_letter_reason for m in parked] == ["fault"]
    properties = {(k.decode() if isinstance(k, bytes) else k): (v.decode() if isinstance(v, bytes) else v) for k, v in parked[0].application_properties.items()}
    assert properties["x-message-id"] == sent_id                                   # the canonical id survives the retry copies (the broker's own MessageId is fresh on a copy)


@real
async def test_real_namespace_a_message_published_twice_under_one_id_runs_the_handler_once_with_an_inbox():
    topic, app = _real_names("dup")
    runs: list[str] = []

    async def handler(ctx):
        runs.append(str(ctx.message_id))

    consumer = _real_consumer(topic, app, handler, inbox=InMemoryInboxStore())
    producer = _real_bus("smoke-producer")
    producer.publishes(f"{topic}:1.0", validate=False)
    try:
        await consumer.start()
        await producer.start()
        prepared = producer.prepare_event(topic, {"text": "once"})
        await producer.transport.publish(prepared)
        await producer.transport.publish(prepared)
        await _until(lambda: consumer.transport.stats.settled.get("ack", 0) >= 2, 90)
        stats = consumer.transport.stats
    finally:
        for m in (producer, consumer):
            with contextlib.suppress(Exception):
                await m.stop()
        await _real_cleanup([topic], [])
    assert stats.settled.get("ack") == 2 and runs == [prepared.message_id]


@real
@needs_pg
async def test_real_namespace_an_outbox_row_published_before_the_dispatcher_died_goes_out_again_under_the_same_id(pool):
    topic, app = _real_names("outbox")
    got: list[str] = []

    async def handler(ctx):
        got.append(str(ctx.message_id))

    consumer = _real_consumer(topic, app, handler, inbox=InMemoryInboxStore())
    m = Messaging("smoke-outbox", transport=AzureServiceBusTransport("smoke-outbox", _real_opts()))
    m.publishes(f"{topic}:1.0")
    m._store.add(Contract(ContractIdentity.parse(f"{topic}:1.0"), "sha256:x", SchemaValidator(SCHEMA)))
    await m.load_contracts()
    scope = "az-" + uuid.uuid4().hex[:10]
    store = PostgresOutboxStore(scope, pool=pool)
    try:
        await store.create_schema()
        await consumer.start()                                                      # the consumer creates the topic and the subscription
        await m.transport.start()
        async with pool.acquire() as conn, conn.transaction():
            mid = str(await PostgresOutboxWriter(scope, m).enqueue_event(conn, topic, {"text": "from the outbox"}))
        dispatcher = OutboxDispatcher(store, m.transport, OutboxOptions(retry_initial_delay=0, retry_max_delay=0, poll_interval=0.05, lease=timedelta(seconds=30)))
        (record,) = await store.claim(10, timedelta(seconds=1), 10)               # a dispatcher claims the row ...
        await m.transport.publish(record.to_message())                              # ... the broker accepts it ...
        await asyncio.sleep(1.5)                                                   # ... and the dispatcher dies before recording "sent": the lease expires
        assert (await dispatcher.run_once()).sent == 1                             # another dispatcher publishes the row again
        await _until(lambda: consumer.transport.stats.settled.get("ack", 0) >= 2, 90)
        counts = await store.counts()
    finally:
        for x in (m.transport, consumer):
            with contextlib.suppress(Exception):
                await x.stop()
        with contextlib.suppress(Exception):
            await pool.execute("DELETE FROM polytransit_outbox WHERE owner = $1", scope)
        await _real_cleanup([topic], [])
    assert got == [mid] and counts == {"pending": 0, "sent": 1, "failed": 0}      # twice on the wire with one id, once for the handler; never lost
