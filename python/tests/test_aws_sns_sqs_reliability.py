"""PT-942: fault and recovery over AWS SNS/SQS (docs/aws-sns-sqs-python.md#reliability-how-settlement-maps-to-sqs).

Against LocalStack (see test_aws_sns_sqs.py): visibility extension and expiry, SQS's own redrive to the parking queue, replay identity, duplicates and the inbox, the transport's counters,
a paused broker, and the transactional outbox dispatching through the adapter (the outbox tests also need PostgreSQL, ``POLYTRANSIT_POSTGRES_URL``). The paused-broker tests need
``POLYTRANSIT_AWS_PAUSE_CMD`` / ``POLYTRANSIT_AWS_UNPAUSE_CMD`` (``docker pause`` / ``docker unpause`` of the LocalStack container).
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

pytest.importorskip("aioboto3")

import aioboto3  # noqa: E402

from polytransit import (  # noqa: E402
    Contract, ContractIdentity, InMemoryInboxStore, Messaging, OutboxDispatcher, OutboxOptions, PostgresOutboxStore, PostgresOutboxWriter, PublishOutcome,
    PublishOutcomeUnknownError, SchemaValidator, TransportProvisioningMode, TransportResourceMissingError, TransportUnavailableError, classify_publish_outcome,
)
from polytransit.aws_sns_sqs import HEADERS_ATTRIBUTE, PARKED_REASON_ATTRIBUTE, AwsSnsSqsTransport, parking_queue_for, queue_for, topic_for  # noqa: E402
from polytransit.pipeline import Disposition, InboundResult  # noqa: E402
from polytransit.retry import RetrySchedule  # noqa: E402
from polytransit.transport import ConsumeSettings, ConsumerEndpoint, InboundTransportMessage, OutboundTransportMessage  # noqa: E402
from test_aws_sns_sqs import (  # noqa: E402
    REAL_PREFIX, SCHEMA, _Raw, _bus, _options, _real_bus, _real_cleanup, _real_name, _real_opts, _real_region, _unique, _until, localstack, real,
)

PG = os.environ.get("POLYTRANSIT_POSTGRES_URL")
PAUSE = os.environ.get("POLYTRANSIT_AWS_PAUSE_CMD")
UNPAUSE = os.environ.get("POLYTRANSIT_AWS_UNPAUSE_CMD")
needs_pg = pytest.mark.skipif(not PG, reason="needs PostgreSQL (POLYTRANSIT_POSTGRES_URL)")
needs_pause = pytest.mark.skipif(not (PAUSE and UNPAUSE), reason="needs POLYTRANSIT_AWS_PAUSE_CMD and POLYTRANSIT_AWS_UNPAUSE_CMD")


class Script:
    """A transport-level handler: ``decide(message, n)`` returns what the pipeline would, so each outcome is driven directly."""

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
    envelope = {"messageId": mid, "messageType": topic, "contractVersion": "1.0", "timestamp": "2026-01-01T00:00:00.000Z", "source": "producer", "payload": {"text": text}}
    return OutboundTransportMessage(ContractIdentity.parse(f"{topic}:1.0"), json.dumps(envelope).encode(), {"x-message-id": mid, "x-message-type": topic, "x-contract-version": "1.0",
                                                                                                         "x-messaging-protocol-version": "1", "x-source": "producer"})


async def _transports(topic: str, app: str, handler, *, retry=RetrySchedule(5, 0.0, 0.0, 1.0, False), **options):
    consumer = AwsSnsSqsTransport(app, _options(**options))
    producer = AwsSnsSqsTransport("producer", _options())
    producer.declare_publisher(ContractIdentity.parse(f"{topic}:1.0"))
    await consumer.start()
    await producer.start()
    await consumer.start_consuming([ConsumerEndpoint(ContractIdentity.parse(f"{topic}:1.0"), handler)], ConsumeSettings(retry, 5.0))
    return consumer, producer


async def _close(*transports: AwsSnsSqsTransport) -> None:
    for t in transports:
        await t.stop()


@localstack
async def test_a_long_handler_keeps_its_message_by_extending_visibility_and_is_not_redelivered():
    topic = _unique()
    handler = Script(lambda m, n: asyncio.sleep(13, InboundResult(Disposition.ACK)))        # 2.5 times the 5 second visibility timeout
    consumer, producer = await _transports(topic, "app-a", handler, max_concurrent_calls=2)
    try:
        await producer.publish(_message(topic))
        await _until(lambda: consumer.stats.settled.get("ack") == 1, 40)
        await asyncio.sleep(6)
        stats = consumer.stats
    finally:
        await _close(consumer, producer)
    assert len(handler.seen) == 1 and stats.abandoned == 0 and stats.visibility_extended >= 2


@localstack
async def test_a_handler_that_outlives_its_visibility_is_redelivered_with_the_same_id():
    topic = _unique()
    handler = Script(lambda m, n: asyncio.sleep(13 if n == 1 else 0, InboundResult(Disposition.ACK)))
    consumer, producer = await _transports(topic, "app-a", handler, max_concurrent_calls=2, max_visibility_extension=0.0)   # extension off
    message = _message(topic)
    try:
        await producer.publish(message)
        await _until(lambda: len(handler.seen) >= 2, 40)                          # the message became visible again while the first handler still ran
        await _until(lambda: consumer.stats.settled.get("ack", 0) + consumer.stats.abandoned >= 2, 40)   # the late settlement of the first handler may find its receipt handle stale
        stats = consumer.stats
    finally:
        await _close(consumer, producer)
    assert {m.headers["x-message-id"] for m in handler.seen} == {message.message_id}      # the same id arrives again: handlers must tolerate duplicates
    assert stats.visibility_extended == 0


@localstack
async def test_infrastructure_failures_hit_the_redrive_limit_and_the_message_is_parked_not_lost():
    topic = _unique()

    def explode(message, n):
        raise RuntimeError("the handler's dependency is down")                  # escapes the pipeline: the delivery is abandoned, not settled by a disposition

    handler = Script(explode)
    consumer, producer = await _transports(topic, "app-a", handler, max_receive_count=3)
    message = _message(topic)
    try:
        await producer.publish(message)
        await _until(lambda: consumer.stats.abandoned >= 3, 60)                 # each abandon waits one second; after three receives SQS redrives it
        await asyncio.sleep(3)
        stats = consumer.stats
    finally:
        await _close(consumer, producer)
    assert len(handler.seen) == 3 and stats.abandoned == 3 and stats.settled == {}
    async with _Raw() as raw:
        (parked,) = await raw.take(parking_queue_for(queue_for("pt-", "app-a", topic)), wait=10)
    assert json.loads(parked["MessageAttributes"][HEADERS_ATTRIBUTE]["StringValue"])["x-message-id"] == message.message_id      # identity survives the redrive
    assert json.loads(parked["Body"])["messageId"] == message.message_id


@localstack
async def test_the_counters_describe_publishes_and_their_failures():
    topic = _unique()
    producer = _bus("producer", topic)
    await producer.start()
    try:
        await producer.publish(topic, {"text": "x"})
        await producer.publish(topic, {"text": "y"})
        absent = _unique()
        missing = _bus("producer2", absent, provisioning_mode=TransportProvisioningMode.VERIFY_EXISTING, verify_topics=False)
        await missing.start()
        try:
            with pytest.raises(TransportResourceMissingError):
                await missing.publish(absent, {"text": "x"})
            assert missing.transport.stats.publish_failed == {"not_sent": 1} and missing.transport.stats.published == 0
        finally:
            await missing.stop()
        assert producer.transport.stats.published == 2 and producer.transport.stats.publish_failed == {}
    finally:
        await producer.stop()


@localstack
async def test_a_message_published_twice_under_one_id_is_delivered_twice_and_the_inbox_runs_the_handler_once():
    topic = _unique()
    runs: list[str] = []

    async def handler(ctx):
        runs.append(str(ctx.message_id))

    consumer = _bus("app-a", topic, handler, publish=False, inbox=InMemoryInboxStore())
    producer = _bus("producer", topic)
    await consumer.start()
    await producer.start()
    try:
        prepared = producer.prepare_event(topic, {"text": "once"})                  # what a retry after an unknown outcome publishes again: the same id
        await producer.transport.publish(prepared)
        await producer.transport.publish(prepared)
        await _until(lambda: consumer.transport.stats.settled.get("ack", 0) >= 2, 30)          # both were delivered; both were acknowledged
        stats = consumer.transport.stats
    finally:
        await producer.stop()
        await consumer.stop()
    assert stats.settled.get("ack") == 2 and runs == [prepared.message_id]                  # at-least-once on the wire, exactly once for the handler


async def _noop(ctx):
    return None


@localstack
async def test_a_replayed_parked_message_keeps_its_identity_and_gets_a_full_set_of_attempts():
    topic = _unique()
    healthy = {"on": False}
    handled: list[tuple[str, str]] = []

    async def handler(ctx):
        if not healthy["on"]:
            raise RuntimeError("bug")
        handled.append((str(ctx.message_id), ctx.headers.get("x-retry-count", "0") + "/" + ctx.headers.get("x-replay-count", "0")))

    consumer = _bus("app-a", topic, handler, publish=False, attempts=2)
    other = _bus("app-b", topic, _noop, publish=False)
    producer = _bus("producer", topic)
    for m in (consumer, other, producer):
        await m.start()
    try:
        original_id = str(await producer.publish(topic, {"text": "replay me"}))
        await _until(lambda: consumer.transport.stats.settled.get("fault") == 1, 30)
        healthy["on"] = True
        # The documented recipe (docs/aws-sns-sqs.md): the parked body and x-message-id, no retry or failure state, back onto the failing application's own queue.
        async with _Raw() as raw:
            (parked,) = await raw.take(parking_queue_for(queue_for("pt-", "app-a", topic)), wait=10)
            headers = json.loads(parked["MessageAttributes"][HEADERS_ATTRIBUTE]["StringValue"])
            keep = {k: v for k, v in headers.items() if not k.startswith(("x-retry-", "x-error-", "x-invalid-"))}
            keep["x-replay-count"] = "1"
            url = (await raw.sqs.get_queue_url(QueueName=queue_for("pt-", "app-a", topic)))["QueueUrl"]
            await raw.sqs.send_message(QueueUrl=url, MessageBody=parked["Body"], MessageAttributes={HEADERS_ATTRIBUTE: {"DataType": "String", "StringValue": json.dumps(keep)}})
        await _until(lambda: len(handled) == 1, 30)
        await asyncio.sleep(2)
        other_stats = other.transport.stats
    finally:
        for m in (producer, other, consumer):
            await m.stop()
    assert handled == [(original_id, "0/1")]                                      # the canonical id, a full set of attempts (retry count 0), the audit count
    assert other_stats.settled == {"ack": 1}                                      # the replay went to the failing application's queue only


@localstack
@needs_pause
async def test_a_paused_broker_makes_a_publish_unknown_then_not_ready_and_recovery_follows():
    topic = _unique()
    got: list[str] = []

    async def handler(ctx):
        got.append(ctx.payload["text"])

    consumer = _bus("app-a", topic, handler, publish=False)
    producer = _bus("producer", topic, operation_timeout=3.0, max_retries=0)
    await consumer.start()
    await producer.start()
    try:
        subprocess.run(PAUSE, shell=True, check=True)
        try:
            with pytest.raises(PublishOutcomeUnknownError) as ex:
                await producer.publish(topic, {"text": "during"})
            assert classify_publish_outcome(ex.value) is PublishOutcome.UNKNOWN and not producer.transport.is_ready
            failed_while_paused = producer.transport.stats.publish_failed.get("unknown")
            assert failed_while_paused == 1
        finally:
            subprocess.run(UNPAUSE, shell=True, check=True)
        deadline = asyncio.get_running_loop().time() + 60
        while True:                                                                # the SDK reconnects by itself; the health window ends and a publish succeeds
            try:
                await producer.publish(topic, {"text": "after"})
                break
            except TransportUnavailableError:
                assert asyncio.get_running_loop().time() < deadline, "the producer never recovered"
                await asyncio.sleep(1)
        await _until(lambda: "after" in got, 60)                                   # the consumer's poller recovered too
        assert producer.transport.stats.publish_failed.get("unknown", 0) >= 1 and producer.transport.stats.published >= 1   # later retries may add failures while the SDK reconnects
    finally:
        await producer.stop()
        await consumer.stop()


# -- the transactional outbox dispatching through the adapter ----------------------------------------------------------
_scopes: list[str] = []


@pytest.fixture
async def pool():
    import asyncpg
    p = await asyncpg.create_pool(PG, min_size=1, max_size=4)
    yield p
    for scope in _scopes:   # what the test enqueued does not outlive it
        await p.execute("DELETE FROM polytransit_outbox WHERE owner = $1", scope)
    _scopes.clear()
    await p.close()


async def _outbox(pool, topic: str, app: str = "awsoutbox"):
    """A validated producer Messaging (schema loaded directly), a scope's store and a dispatcher over a started AWS transport."""
    m = Messaging(app, transport=AwsSnsSqsTransport(app, _options(operation_timeout=5.0, max_retries=0)))
    m.publishes(f"{topic}:1.0")
    m._store.add(Contract(ContractIdentity.parse(f"{topic}:1.0"), "sha256:x", SchemaValidator(SCHEMA)))
    await m.load_contracts()
    scope = "aws-" + uuid.uuid4().hex[:10]
    _scopes.append(scope)
    store = PostgresOutboxStore(scope, pool=pool)
    await store.create_schema()
    await m.transport.start()
    await m.transport.ensure_event_route(ContractIdentity.parse(f"{topic}:1.0"))   # the topic is known, so a paused broker is met by the publish itself: an unknown outcome
    async with pool.acquire() as conn, conn.transaction():
        mid = await PostgresOutboxWriter(scope, m).enqueue_event(conn, topic, {"text": "from the outbox"})
    options = OutboxOptions(retry_initial_delay=0, retry_max_delay=0, poll_interval=0.05, lease=timedelta(seconds=30))
    return m, store, OutboxDispatcher(store, m.transport, options), str(mid)


@localstack
@needs_pg
async def test_the_outbox_dispatcher_delivers_through_sns_with_the_stored_message_id(pool):
    topic = _unique()
    got: list[tuple[str, str | None]] = []

    async def handler(ctx):
        got.append((str(ctx.message_id), ctx.correlation_id))

    consumer = _bus("app-a", topic, handler, publish=False)
    await consumer.start()
    m, store, dispatcher, mid = await _outbox(pool, topic)
    try:
        assert (await dispatcher.run_once()).sent == 1
        await _until(lambda: len(got) == 1)
    finally:
        await m.transport.stop()
        await consumer.stop()
    assert got[0][0] == mid and await store.counts() == {"pending": 0, "sent": 1, "failed": 0}


@localstack
@needs_pg
@needs_pause
async def test_an_unknown_outcome_leaves_the_row_pending_and_the_retry_reuses_the_message_id(pool):
    topic = _unique()
    got: list[str] = []

    async def handler(ctx):
        got.append(str(ctx.message_id))

    consumer = _bus("app-a", topic, handler, publish=False)
    await consumer.start()
    m, store, dispatcher, mid = await _outbox(pool, topic)
    try:
        subprocess.run(PAUSE, shell=True, check=True)
        try:
            result = await dispatcher.run_once()                                   # the broker never answers: the outcome is unknown
        finally:
            subprocess.run(UNPAUSE, shell=True, check=True)
        assert result.sent == 0 and result.retried == 1 and (await store.counts())["pending"] == 1
        assert m.transport.stats.publish_failed == {"unknown": 1}                  # it was the publish that went unanswered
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


@localstack
@needs_pg
async def test_a_dispatcher_that_dies_after_the_broker_accepted_a_row_publishes_it_again_under_the_same_id(pool):
    topic = _unique()
    got: list[str] = []

    async def handler(ctx):
        got.append(str(ctx.message_id))

    consumer = _bus("app-a", topic, handler, publish=False, inbox=InMemoryInboxStore())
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


@localstack
@needs_pg
async def test_a_missing_topic_is_charged_against_the_outbox_attempts_unlike_an_unreachable_broker(pool):
    topic = _unique()
    m = Messaging("awsoutbox", transport=AwsSnsSqsTransport("awsoutbox", _options(provisioning_mode=TransportProvisioningMode.VERIFY_EXISTING, verify_topics=False)))
    m.publishes(f"{topic}:1.0")
    m._store.add(Contract(ContractIdentity.parse(f"{topic}:1.0"), "sha256:x", SchemaValidator(SCHEMA)))
    await m.load_contracts()
    scope = "aws-" + uuid.uuid4().hex[:10]
    _scopes.append(scope)
    store = PostgresOutboxStore(scope, pool=pool)
    await store.create_schema()
    await m.transport.start()
    async with pool.acquire() as conn, conn.transaction():
        await PostgresOutboxWriter(scope, m).enqueue_event(conn, topic, {"text": "nowhere"})
    dispatcher = OutboxDispatcher(store, m.transport, OutboxOptions(max_attempts=2, retry_initial_delay=0, retry_max_delay=0, poll_interval=0.05))
    try:
        await dispatcher.run_once()
        await pool.execute("UPDATE polytransit_outbox SET next_attempt_at = now() WHERE owner = $1", scope)
        await dispatcher.run_once()
    finally:
        await m.transport.stop()
    assert await store.counts() == {"pending": 0, "sent": 0, "failed": 1}          # a configuration problem exhausts its attempts and parks the row


# -- real AWS (gated by POLYTRANSIT_AWS_REAL=1; docs/live-cloud.md): retry, poison, duplicates and the outbox ---------------
# Every name carries ``ptsmoke-`` (REAL_PREFIX); whatever a test creates it deletes in ``finally``. A broker cannot be paused on a cloud, so no paused-broker test is repeated here.
async def _real_consumer(topic: str, app: str, handler, *, attempts: int = 5, inbox=None) -> Messaging:
    m = Messaging(app, transport=AwsSnsSqsTransport(app, _real_opts()), retry_initial_delay=0.0, retry_jitter=False, max_consumer_attempts=attempts, shutdown_timeout=10.0, inbox=inbox)
    m.consumes(f"{topic}:1.0", handler, validate=False)
    return m


async def _real_take_parked(queue: str, wait: float = 60.0) -> list[dict]:
    session = aioboto3.Session(region_name=_real_region())
    parked: list[dict] = []
    async with session.client("sqs") as sqs:
        url = (await sqs.get_queue_url(QueueName=parking_queue_for(queue)))["QueueUrl"]
        deadline = asyncio.get_running_loop().time() + wait
        while not parked and asyncio.get_running_loop().time() < deadline:
            parked = (await sqs.receive_message(QueueUrl=url, MaxNumberOfMessages=10, WaitTimeSeconds=5, MessageAttributeNames=["All"])).get("Messages", [])
    return parked


@real
async def test_real_aws_a_handler_that_fails_twice_is_retried_under_the_original_message_id_and_then_succeeds():
    run, topic = _real_name("retry")
    app = f"pyapp{run}"
    queue = queue_for(REAL_PREFIX, app, topic)
    seen: list[tuple[str, str]] = []
    done: list[str] = []

    async def handler(ctx):
        seen.append((str(ctx.message_id), ctx.headers.get("x-retry-count", "0")))
        if len(seen) < 3:
            raise RuntimeError("transient")
        done.append(str(ctx.message_id))

    consumer = await _real_consumer(topic, app, handler)
    producer = _real_bus("pyproducer")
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
        await _real_cleanup([queue], [topic_for(REAL_PREFIX, topic)])
    assert seen == [(sent_id, "0"), (sent_id, "1"), (sent_id, "2")] and done == [sent_id]


@real
async def test_real_aws_a_message_that_always_fails_is_parked_after_the_configured_attempts_with_its_original_id():
    run, topic = _real_name("poison")
    app = f"pyapp{run}"
    queue = queue_for(REAL_PREFIX, app, topic)
    seen: list[str] = []

    async def handler(ctx):
        seen.append(ctx.headers.get("x-retry-count", "0"))
        raise RuntimeError("always")

    consumer = await _real_consumer(topic, app, handler, attempts=3)
    producer = _real_bus("pyproducer")
    producer.publishes(f"{topic}:1.0", validate=False)
    parked: list[dict] = []
    sent_id = ""
    try:
        await consumer.start()
        await producer.start()
        sent_id = str(await producer.publish(topic, {"text": "doomed"}))
        await _until(lambda: consumer.transport.stats.settled.get("fault") == 1, 90)
        parked = await _real_take_parked(queue)
    finally:
        for m in (producer, consumer):
            with contextlib.suppress(Exception):
                await m.stop()
        await _real_cleanup([queue], [topic_for(REAL_PREFIX, topic)])
    assert seen == ["0", "1", "2"] and len(parked) == 1
    attributes = parked[0]["MessageAttributes"]
    headers = json.loads(attributes[HEADERS_ATTRIBUTE]["StringValue"])
    assert attributes[PARKED_REASON_ATTRIBUTE]["StringValue"] == "fault" and headers["x-message-id"] == sent_id and json.loads(parked[0]["Body"])["messageId"] == sent_id


@real
async def test_real_aws_a_message_published_twice_under_one_id_runs_the_handler_once_with_an_inbox():
    run, topic = _real_name("dup")
    app = f"pyapp{run}"
    queue = queue_for(REAL_PREFIX, app, topic)
    runs: list[str] = []

    async def handler(ctx):
        runs.append(str(ctx.message_id))

    consumer = await _real_consumer(topic, app, handler, inbox=InMemoryInboxStore())
    producer = _real_bus("pyproducer")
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
        await _real_cleanup([queue], [topic_for(REAL_PREFIX, topic)])
    assert stats.settled.get("ack") == 2 and runs == [prepared.message_id]


@real
@needs_pg
async def test_real_aws_an_outbox_row_published_before_the_dispatcher_died_goes_out_again_under_the_same_id(pool):
    run, topic = _real_name("outbox")
    app = f"pyapp{run}"
    queue = queue_for(REAL_PREFIX, app, topic)
    got: list[str] = []

    async def handler(ctx):
        got.append(str(ctx.message_id))

    consumer = await _real_consumer(topic, app, handler, inbox=InMemoryInboxStore())
    m = Messaging("pyoutbox", transport=AwsSnsSqsTransport("pyoutbox", _real_opts()))
    m.publishes(f"{topic}:1.0")
    m._store.add(Contract(ContractIdentity.parse(f"{topic}:1.0"), "sha256:x", SchemaValidator(SCHEMA)))
    await m.load_contracts()
    scope = "aws-" + uuid.uuid4().hex[:10]
    _scopes.append(scope)
    store = PostgresOutboxStore(scope, pool=pool)
    try:
        await store.create_schema()
        await consumer.start()                                                      # the consumer creates the topic, queue and subscription
        await m.transport.start()
        await m.transport.ensure_event_route(ContractIdentity.parse(f"{topic}:1.0"))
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
        await _real_cleanup([queue], [topic_for(REAL_PREFIX, topic)])
    assert got == [mid] and counts == {"pending": 0, "sent": 1, "failed": 0}      # twice on the wire with one id, once for the handler; never lost
