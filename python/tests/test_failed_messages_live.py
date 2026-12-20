"""Failed-message scenarios on a real Azure Service Bus namespace and a real AWS account (#295, docs/live-cloud.md, docs/failed-messages-design.md).

Azure: a faulting event and command end in the dead-letter queue with the native reason, are counted through the management API and replayed to the failing application; a broker
dead-letter (max delivery count) is described with the broker's own reason. AWS: a faulting command is parked, inspected, counted and replayed; SQS redrives a message that is
received ``max_receive_count`` times without being deleted; a controlled bad SNS subscription (no queue policy) sends its undeliverable message to the subscription dead-letter queue.
Gated by ``POLYTRANSIT_ASB_REAL_CONNECTION_STRING`` and ``POLYTRANSIT_AWS_REAL=1``; names are ``smoke.*``/``smoke-*`` (Azure) and ``ptsmoke-`` (AWS), removed in ``finally``.
"""
from __future__ import annotations

import asyncio
import contextlib
import json
import os
import time
import uuid

import pytest

from polytransit import FailureStage, Messaging, TransportProvisioningMode

AZURE = os.environ.get("POLYTRANSIT_ASB_REAL_CONNECTION_STRING")
AWS = os.environ.get("POLYTRANSIT_AWS_REAL")
azure_real = pytest.mark.skipif(not AZURE, reason="needs a disposable real namespace (POLYTRANSIT_ASB_REAL_CONNECTION_STRING)")
aws_real = pytest.mark.skipif(not AWS, reason="needs a disposable AWS account (POLYTRANSIT_AWS_REAL=1)")
PREFIX = "ptsmoke-"


def _run() -> tuple[str, str]:
    run = uuid.uuid4().hex[:8]
    return run, "".join(chr(ord("a") + int(c, 16)) for c in run)   # a contract segment may not start with a digit


async def _until(predicate, timeout: float = 60.0) -> None:
    deadline = asyncio.get_running_loop().time() + timeout
    while not predicate():
        assert asyncio.get_running_loop().time() < deadline, "timed out waiting"
        await asyncio.sleep(0.5)


async def _eventually(read, ok, timeout: float = 60.0):
    """Management counts and SQS depths lag behind a settle by a moment on a real service."""
    deadline = time.monotonic() + timeout
    while True:
        value = await read()
        if ok(value) or time.monotonic() > deadline:
            return value
        await asyncio.sleep(2)


# -- Azure Service Bus -------------------------------------------------------------------------------------------------
def _az_options(**kw):
    from polytransit.azure_servicebus import AzureServiceBusOptions
    base = dict(connection_string=AZURE, provisioning_mode=TransportProvisioningMode.CREATE_IF_MISSING, use_management_api=True, receive_wait=2.0)
    base.update(kw)
    return AzureServiceBusOptions(**base)


def _az_bus(app: str) -> Messaging:
    from polytransit.azure_servicebus import AzureServiceBusTransport
    return Messaging(app, transport=AzureServiceBusTransport(app, _az_options()), retry_initial_delay=0.0, retry_jitter=False, max_consumer_attempts=1, shutdown_timeout=10.0)


async def _az_cleanup(topics: list[str], queues: list[str]) -> None:
    from azure.servicebus.aio.management import ServiceBusAdministrationClient
    async with ServiceBusAdministrationClient.from_connection_string(AZURE) as admin:
        for topic in topics:
            with contextlib.suppress(Exception):
                await admin.delete_topic(topic)
        for queue in queues:
            with contextlib.suppress(Exception):
                await admin.delete_queue(queue)


@azure_real
async def test_real_azure_a_faulting_event_is_dead_lettered_counted_and_replayed():
    pytest.importorskip("azure.servicebus")
    from polytransit.azure_servicebus_admin import AzureFailedMessageAdmin, ReplayOptions

    run, letters = _run()
    topic, app = f"smoke.dlq.{letters}", f"smoke-dlq-{run}"
    calls: list[str] = []

    async def handler(ctx):
        calls.append(ctx.payload["text"])
        if len(calls) == 1:
            raise RuntimeError("first delivery fails")

    consumer = _az_bus(app)
    consumer.consumes(f"{topic}:1.0", handler, validate=False)
    producer = _az_bus("smoke-dlq-producer")
    producer.publishes(f"{topic}:1.0", validate=False)
    try:
        await consumer.start()
        await producer.start()
        sent = str(await producer.publish(topic, {"text": "doomed"}))
        async with AzureFailedMessageAdmin(_az_options()) as admin:
            count = await _eventually(lambda: admin.count_events(topic, app), lambda c: c.count == 1)
            assert (count.count, count.exact, count.method) == (1, True, "management-api")
            (record,) = await admin.inspect_events(topic, app)
            assert record.message_id == sent and record.native_reason == "fault" and record.failure_stage is FailureStage.CONSUMER_PROCESSING
            assert record.consumer_application == app and record.original_destination == f"{topic}/Subscriptions/{app}"
            report = await admin.replay_events(topic, app, ReplayOptions(message_ids=[sent]))
            assert report.message_ids == [sent] and report.failure is None
            await _until(lambda: len(calls) == 2)
            after = await _eventually(lambda: admin.count_events(topic, app), lambda c: c.count == 0)
            assert after.count == 0
    finally:
        for m in (producer, consumer):
            with contextlib.suppress(Exception):
                await m.stop()
        await _az_cleanup([topic], [])


@azure_real
async def test_real_azure_a_faulting_command_is_dead_lettered_and_replayed_and_a_broker_dead_letter_keeps_its_own_reason():
    pytest.importorskip("azure.servicebus")
    from azure.servicebus import ServiceBusMessage
    from azure.servicebus.aio import ServiceBusClient
    from azure.servicebus.aio.management import ServiceBusAdministrationClient

    from polytransit.azure_servicebus import command_queue_for
    from polytransit.azure_servicebus_admin import AzureFailedMessageAdmin, ReplayOptions

    run, letters = _run()
    contract, app = f"smoke.cmddlq.{letters}", f"smoke-cmddlq-{run}"
    raw_contract = f"smoke.rawdlq.{letters}"
    queue, raw_queue = command_queue_for(app, contract), command_queue_for(app, raw_contract)
    calls: list[str] = []

    async def handler(ctx):
        calls.append(ctx.payload["text"])
        if len(calls) == 1:
            raise RuntimeError("first delivery fails")

    receiver = _az_bus(app)
    receiver.handles(f"{contract}:1.0", handler, validate=False)
    sender = _az_bus("smoke-cmddlq-sender")
    sender.sends(f"{contract}:1.0", validate=False)
    try:
        await receiver.start()
        await sender.start()
        t0 = time.monotonic()
        while True:   # a just-created queue is not immediately sendable on a real namespace
            try:
                sent = str(await sender.send(contract, app, {"text": "doomed"}))
                break
            except Exception as ex:
                assert time.monotonic() - t0 < 60 and ("not found" in str(ex).lower() or "does not exist" in str(ex).lower() or "EndpointNotFound" in type(ex).__name__), repr(ex)
                await asyncio.sleep(1)
        async with AzureFailedMessageAdmin(_az_options()) as admin:
            count = await _eventually(lambda: admin.count_commands(app, contract), lambda c: c.count == 1)
            assert (count.count, count.exact, count.method) == (1, True, "management-api")
            (record,) = await admin.inspect_commands(app, contract)
            assert record.message_id == sent and record.native_reason == "fault" and record.original_destination == queue
            report = await admin.replay_commands(app, contract, ReplayOptions(message_ids=[sent]))
            assert report.message_ids == [sent] and report.failure is None
            await _until(lambda: len(calls) == 2)

            # A broker dead-letter: the queue allows one delivery, so one abandoned receive moves the message with the broker's own reason.
            async with ServiceBusAdministrationClient.from_connection_string(AZURE) as management:
                await management.create_queue(raw_queue, max_delivery_count=1)
            async with ServiceBusClient.from_connection_string(AZURE) as client:
                async with client.get_queue_sender(raw_queue) as send:
                    await send.send_messages(ServiceBusMessage(b'{"text":"raw"}', application_properties={"x-message-id": "raw-1", "x-message-type": raw_contract, "x-contract-version": "1.0"}))
                async with client.get_queue_receiver(raw_queue, max_wait_time=10) as recv:
                    (message,) = await recv.receive_messages(max_message_count=1, max_wait_time=10)
                    await recv.abandon_message(message)
            raw = await _eventually(lambda: admin.inspect_commands(app, raw_contract), lambda r: len(r) == 1)
            assert len(raw) == 1 and raw[0].native_reason == "MaxDeliveryCountExceeded" and raw[0].failure_stage is None
    finally:
        for m in (sender, receiver):
            with contextlib.suppress(Exception):
                await m.stop()
        await _az_cleanup([], [queue, raw_queue])


# -- AWS SNS/SQS -------------------------------------------------------------------------------------------------------
def _region() -> str:
    return os.environ.get("AWS_REGION") or os.environ.get("AWS_DEFAULT_REGION") or "us-east-2"


def _aws_options(**kw):
    from polytransit.aws_sns_sqs import AwsSnsSqsOptions
    base = dict(region=_region(), name_prefix=PREFIX, provisioning_mode=TransportProvisioningMode.CREATE_IF_MISSING, wait_time_seconds=2, visibility_timeout=30.0)
    base.update(kw)
    return AwsSnsSqsOptions(**base)


def _aws_bus(app: str, **options) -> Messaging:
    from polytransit.aws_sns_sqs import AwsSnsSqsTransport
    return Messaging(app, transport=AwsSnsSqsTransport(app, _aws_options(**options)), retry_initial_delay=0.0, retry_jitter=False, max_consumer_attempts=1, shutdown_timeout=10.0)


async def _aws_cleanup(sqs, sns, queues: list[str], topics: list[str]) -> None:
    for name in queues:
        with contextlib.suppress(Exception):
            await sqs.delete_queue(QueueUrl=(await sqs.get_queue_url(QueueName=name))["QueueUrl"])
    for name in topics:
        with contextlib.suppress(Exception):
            await sns.delete_topic(TopicArn=(await sns.create_topic(Name=name))["TopicArn"])


async def _depth(sqs, name: str) -> int:
    url = (await sqs.get_queue_url(QueueName=name))["QueueUrl"]
    attrs = (await sqs.get_queue_attributes(QueueUrl=url, AttributeNames=["ApproximateNumberOfMessages", "ApproximateNumberOfMessagesNotVisible"]))["Attributes"]
    return int(attrs["ApproximateNumberOfMessages"]) + int(attrs["ApproximateNumberOfMessagesNotVisible"])


@aws_real
async def test_real_aws_a_faulting_command_is_parked_counted_inspected_and_replayed():
    pytest.importorskip("aioboto3")
    import aioboto3

    from polytransit.aws_sns_sqs import command_queue_for, parking_queue_for
    from polytransit.aws_sns_sqs_admin import AwsFailedMessageAdmin, ReplayOptions

    run, letters = _run()
    contract, endpoint = f"smoke.park.{letters}", f"pyrecv{run}"
    queue = command_queue_for(PREFIX, endpoint, contract)
    calls: list[str] = []

    async def handler(ctx):
        calls.append(ctx.payload["text"])
        if len(calls) == 1:
            raise RuntimeError("first delivery fails")

    receiver = _aws_bus(endpoint)
    receiver.handles(f"{contract}:1.0", handler, validate=False)
    sender = _aws_bus("pysender")
    sender.sends(f"{contract}:1.0", validate=False)
    session = aioboto3.Session(region_name=_region())
    async with session.client("sqs") as sqs, session.client("sns") as sns:
        try:
            await receiver.start()
            await sender.start()
            t0 = time.monotonic()
            while True:
                try:
                    sent = str(await sender.send(contract, endpoint, {"text": "doomed"}))
                    break
                except Exception as ex:
                    assert time.monotonic() - t0 < 60 and "EndpointNotFound" in type(ex).__name__, repr(ex)
                    await asyncio.sleep(1)
            async with AwsFailedMessageAdmin(_aws_options()) as admin:
                count = await _eventually(lambda: admin.count_commands(endpoint, contract), lambda c: c.count == 1, 90)
                assert count.count == 1 and count.method == "sqs-approximate"
                (record,) = await _eventually(lambda: admin.inspect_commands(endpoint, contract), lambda r: len(r) == 1, 90)
                assert record.message_id == sent and record.native_reason == "fault" and record.failure_stage is FailureStage.CONSUMER_PROCESSING and record.attempts is None
                report = None
                for _ in range(30):   # the inspect received and released the message: it is invisible until its visibility timeout ends
                    report = await admin.replay_commands(endpoint, contract, ReplayOptions(message_ids=[sent]))
                    if report.message_ids:
                        break
                    await asyncio.sleep(3)
                assert report is not None and report.message_ids == [sent] and report.failure is None
                await _until(lambda: len(calls) == 2, 90)
        finally:
            for m in (sender, receiver):
                with contextlib.suppress(Exception):
                    await m.stop()
            await _aws_cleanup(sqs, sns, [queue, parking_queue_for(queue)], [])


@aws_real
async def test_real_aws_sqs_redrives_a_message_received_max_receive_count_times_and_the_admin_replays_it():
    pytest.importorskip("aioboto3")
    import aioboto3

    from polytransit.aws_sns_sqs import parking_queue_for, queue_for, topic_for
    from polytransit.aws_sns_sqs_admin import AwsFailedMessageAdmin, ReplayOptions

    run, letters = _run()
    topic, app = f"smoke.redrive.{letters}", f"pyredrive{run}"
    queue = queue_for(PREFIX, app, topic)
    parking = parking_queue_for(queue)
    calls: list[str] = []

    async def handler(ctx):
        calls.append(ctx.payload["text"])

    session = aioboto3.Session(region_name=_region())
    async with session.client("sqs") as sqs, session.client("sns") as sns:
        try:
            # Start and stop a consumer: that creates the topic, the queue (redrive after 2 receives), the parking queue and the subscription.
            bus = _aws_bus(app, max_receive_count=2)
            bus.consumes(f"{topic}:1.0", handler, validate=False)
            await bus.start()
            await bus.stop()
            url = (await sqs.get_queue_url(QueueName=queue))["QueueUrl"]
            arn = (await sns.create_topic(Name=topic_for(PREFIX, topic)))["TopicArn"]
            await sns.publish(TopicArn=arn, Message=json.dumps({"payload": {"text": "x"}}), MessageAttributes={
                "polytransit-headers": {"DataType": "String", "StringValue": json.dumps({"x-message-id": "redrive-1", "x-message-type": topic, "x-contract-version": "1.0"})}})
            for _ in range(2):   # received twice and never deleted: the third would exceed the redrive limit
                got = []
                t0 = time.monotonic()
                while not got and time.monotonic() - t0 < 60:
                    got = (await sqs.receive_message(QueueUrl=url, MaxNumberOfMessages=1, WaitTimeSeconds=5, VisibilityTimeout=1)).get("Messages", [])
                assert got, "the message never arrived"
                await asyncio.sleep(2)
            await asyncio.sleep(2)
            assert not (await sqs.receive_message(QueueUrl=url, MaxNumberOfMessages=1, WaitTimeSeconds=2, VisibilityTimeout=1)).get("Messages")   # the receive past the limit moves it
            depth = await _eventually(lambda: _depth(sqs, parking), lambda d: d == 1, 120)
            assert depth == 1
            async with AwsFailedMessageAdmin(_aws_options()) as admin:
                (record,) = await _eventually(lambda: admin.inspect_events(topic, app), lambda r: len(r) == 1, 60)
                assert record.native_reason is None and record.message_id == "redrive-1"   # a redrive carries no reason attribute
                assert record.provider == "aws-sns-sqs"
        finally:
            await _aws_cleanup(sqs, sns, [queue, parking], [topic_for(PREFIX, topic)])


@aws_real
async def test_real_aws_sns_delivers_an_undeliverable_message_to_the_subscription_dead_letter_queue():
    pytest.importorskip("aioboto3")
    import aioboto3

    from polytransit.aws_sns_sqs import queue_for, subscription_dead_letter_queue_for, topic_for
    from polytransit.aws_sns_sqs_admin import AwsFailedMessageAdmin

    run, letters = _run()
    topic, app = f"smoke.sdl.{letters}", f"pysdl{run}"
    queue = queue_for(PREFIX, app, topic)
    sdl = subscription_dead_letter_queue_for(queue)
    topic_name = topic_for(PREFIX, topic)
    session = aioboto3.Session(region_name=_region())
    async with session.client("sqs") as sqs, session.client("sns") as sns:
        try:
            arn = (await sns.create_topic(Name=topic_name))["TopicArn"]
            sdl_url = (await sqs.create_queue(QueueName=sdl))["QueueUrl"]
            sdl_arn = (await sqs.get_queue_attributes(QueueUrl=sdl_url, AttributeNames=["QueueArn"]))["Attributes"]["QueueArn"]
            # Let SNS write to the dead-letter queue (its own policy), but leave the consumer queue without any policy: SNS may not deliver to it.
            await sqs.set_queue_attributes(QueueUrl=sdl_url, Attributes={"Policy": json.dumps({"Version": "2012-10-17", "Statement": [{
                "Effect": "Allow", "Principal": {"Service": "sns.amazonaws.com"}, "Action": "sqs:SendMessage", "Resource": sdl_arn, "Condition": {"ArnEquals": {"aws:SourceArn": arn}}}]})})
            bad_url = (await sqs.create_queue(QueueName=queue))["QueueUrl"]
            bad_arn = (await sqs.get_queue_attributes(QueueUrl=bad_url, AttributeNames=["QueueArn"]))["Attributes"]["QueueArn"]
            subscription = (await sns.subscribe(TopicArn=arn, Protocol="sqs", Endpoint=bad_arn, ReturnSubscriptionArn=True,
                                                Attributes={"RawMessageDelivery": "true", "RedrivePolicy": json.dumps({"deadLetterTargetArn": sdl_arn})}))["SubscriptionArn"]
            mid = str(uuid.uuid4())
            await sns.publish(TopicArn=arn, Message='{"payload":{"text":"x"}}', MessageAttributes={
                "polytransit-headers": {"DataType": "String", "StringValue": json.dumps({"x-message-id": mid, "x-message-type": topic, "x-contract-version": "1.0"})}})
            async with AwsFailedMessageAdmin(_aws_options()) as admin:
                records = await _eventually(lambda: admin.inspect_subscription_failures(topic, app), lambda r: len(r) == 1, 180)
                assert len(records) == 1, "SNS did not move the undeliverable message to the subscription dead-letter queue"
                record = records[0]
                # A real SNS gives no reason: it adds no ERROR_CODE/ERROR_MESSAGE (an emulator does), so the record says nothing rather than inventing one.
                assert record.failure_stage is FailureStage.PUBLISH_TO_SUBSCRIPTION and record.message_id == mid and record.native_address == sdl
                assert record.native_reason is None and record.native_description is None
                assert (await admin.count_subscription_failures(topic, app)).count == 1
            with contextlib.suppress(Exception):
                await sns.unsubscribe(SubscriptionArn=subscription)
        finally:
            await _aws_cleanup(sqs, sns, [queue, sdl], [topic_name])
