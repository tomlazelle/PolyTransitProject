"""Contract notifications on a real Azure Service Bus namespace and a real AWS account (#295, docs/live-cloud.md).

They create what the emulators cannot prove: a subscription per process (needs Manage on the topic) and a queue per process with its SNS subscription.
Gated by ``POLYTRANSIT_ASB_REAL_CONNECTION_STRING`` and ``POLYTRANSIT_AWS_REAL=1``; everything a test creates it removes in ``finally``.
"""
from __future__ import annotations

import asyncio
import contextlib
import json
import os
import uuid

import pytest

from polytransit import TransportProvisioningMode

AZURE = os.environ.get("POLYTRANSIT_ASB_REAL_CONNECTION_STRING")
AWS = os.environ.get("POLYTRANSIT_AWS_REAL")
azure_real = pytest.mark.skipif(not AZURE, reason="needs a disposable real namespace (POLYTRANSIT_ASB_REAL_CONNECTION_STRING)")
aws_real = pytest.mark.skipif(not AWS, reason="needs a disposable AWS account (POLYTRANSIT_AWS_REAL=1)")


def _body() -> bytes:
    return json.dumps({"eventId": str(uuid.uuid4()), "type": "contract.published", "name": "smoke.orders.order-submitted", "version": "1.1",
                       "hash": "sha256:" + "a" * 64, "publishedAt": "2026-12-20T10:00:00Z"}).encode()


async def _until(predicate, timeout: float = 60.0) -> None:
    deadline = asyncio.get_running_loop().time() + timeout
    while not predicate():
        assert asyncio.get_running_loop().time() < deadline, "timed out waiting"
        await asyncio.sleep(0.25)


@azure_real
async def test_real_azure_every_process_gets_its_own_subscription_and_removes_it_at_stop():
    pytest.importorskip("azure.servicebus")
    from azure.core.exceptions import ResourceExistsError
    from azure.servicebus import ServiceBusMessage
    from azure.servicebus.aio import ServiceBusClient
    from azure.servicebus.aio.management import ServiceBusAdministrationClient

    from polytransit.azure_servicebus import NOTIFICATION_TOPIC, AzureServiceBusOptions, AzureServiceBusTransport

    def transport() -> AzureServiceBusTransport:
        return AzureServiceBusTransport("smoke-notify", AzureServiceBusOptions(
            connection_string=AZURE, provisioning_mode=TransportProvisioningMode.CREATE_IF_MISSING, use_management_api=True, receive_wait=2.0))

    got: dict[str, list[bytes]] = {"a": [], "b": []}
    resynced: list[int] = []
    first, second = transport(), transport()

    async def collect(key: str, body: bytes) -> None:
        got[key].append(body)

    async def resync() -> None:
        resynced.append(1)

    first.on_reconnect(resync)
    async with ServiceBusAdministrationClient.from_connection_string(AZURE) as admin:
        created = False
        try:
            await admin.create_topic(NOTIFICATION_TOPIC)   # infrastructure code creates it (the registry announces on it); a listener never does
            created = True
        except ResourceExistsError:
            pass   # somebody else owns it: use it, and leave it alone
        try:
            await first.start()
            await second.start()
            await first.start_notifications(lambda b: collect("a", b))
            await second.start_notifications(lambda b: collect("b", b))
            names = [s.name async for s in admin.list_subscriptions(NOTIFICATION_TOPIC)]
            assert len(names) >= 2 and sum(n.startswith("ntf-") for n in names) >= 2, names
            body = _body()
            async with ServiceBusClient.from_connection_string(AZURE) as client, client.get_topic_sender(NOTIFICATION_TOPIC) as sender:
                await sender.send_messages(ServiceBusMessage(body, message_id=json.loads(body)["eventId"]))
            await _until(lambda: body in got["a"] and body in got["b"])
            await _until(lambda: resynced)
        finally:
            for transport_ in (first, second):
                with contextlib.suppress(Exception):
                    await transport_.stop()
        remaining = [s.name async for s in admin.list_subscriptions(NOTIFICATION_TOPIC)]
        if created:
            with contextlib.suppress(Exception):
                await admin.delete_topic(NOTIFICATION_TOPIC)
        assert not [n for n in remaining if n.startswith("ntf-")], remaining


@aws_real
async def test_real_aws_every_process_gets_its_own_queue_and_removes_it_at_stop():
    pytest.importorskip("aioboto3")
    import aioboto3

    from polytransit.aws_sns_sqs import NOTIFICATION_TOPIC_NAME, AwsSnsSqsOptions, AwsSnsSqsTransport, notification_queue_prefix_for, topic_for

    prefix = "ptsmoke-"
    region = os.environ.get("AWS_REGION") or os.environ.get("AWS_DEFAULT_REGION") or "us-east-2"

    def transport() -> AwsSnsSqsTransport:
        return AwsSnsSqsTransport("smoke-notify", AwsSnsSqsOptions(
            region=region, name_prefix=prefix, provisioning_mode=TransportProvisioningMode.CREATE_IF_MISSING, wait_time_seconds=2))

    got: dict[str, list[bytes]] = {"a": [], "b": []}
    resynced: list[int] = []
    first, second = transport(), transport()
    session = aioboto3.Session(region_name=region)
    topic_name = topic_for(prefix, NOTIFICATION_TOPIC_NAME)
    async with session.client("sns") as sns, session.client("sqs") as sqs:
        arn = (await sns.create_topic(Name=topic_name))["TopicArn"]
        queue_prefix = notification_queue_prefix_for(prefix, "smoke-notify")
        leftover_queues, leftover_subs = ["?"], ["?"]

        async def collect(key: str, body: bytes) -> None:
            got[key].append(body)

        async def resync() -> None:
            resynced.append(1)

        first.on_reconnect(resync)
        try:
            await first.start()
            await second.start()
            await first.start_notifications(lambda b: collect("a", b))
            await second.start_notifications(lambda b: collect("b", b))
            assert len((await sqs.list_queues(QueueNamePrefix=queue_prefix)).get("QueueUrls", [])) == 2
            assert len((await sns.list_subscriptions_by_topic(TopicArn=arn)).get("Subscriptions", [])) == 2
            body = _body()
            await sns.publish(TopicArn=arn, Message=body.decode())
            await _until(lambda: body in got["a"] and body in got["b"])
            await _until(lambda: resynced)
        finally:
            for transport_ in (first, second):
                with contextlib.suppress(Exception):
                    await transport_.stop()
            for _ in range(40):   # SQS keeps listing a deleted queue for up to a minute
                leftover_queues = (await sqs.list_queues(QueueNamePrefix=queue_prefix)).get("QueueUrls", [])
                if not leftover_queues:
                    break
                await asyncio.sleep(3)
            leftover_subs = (await sns.list_subscriptions_by_topic(TopicArn=arn)).get("Subscriptions", [])
            with contextlib.suppress(Exception):
                await sns.delete_topic(TopicArn=arn)
        assert leftover_queues == [] and leftover_subs == []
