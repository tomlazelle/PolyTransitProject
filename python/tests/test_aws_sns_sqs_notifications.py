"""Contract notifications on AWS SNS/SQS (docs/contract-notifications-cloud-design.md) against LocalStack (``POLYTRANSIT_AWS_ENDPOINT_URL``).

LocalStack does not enforce IAM, so the refusal of a missing right is not exercised here; nothing runs on a real account yet (#295).
"""
from __future__ import annotations

import asyncio
import json
import os
import uuid

import pytest

pytest.importorskip("aioboto3")

import aioboto3  # noqa: E402

from polytransit import TransportCapabilities, TransportResourceMissingError  # noqa: E402
from polytransit.aws_sns_sqs import NOTIFICATION_TOPIC_NAME, AwsSnsSqsOptions, AwsSnsSqsTransport, notification_queue_prefix_for, topic_for  # noqa: E402

ENDPOINT = os.environ.get("POLYTRANSIT_AWS_ENDPOINT_URL")
localstack = pytest.mark.skipif(not ENDPOINT, reason="needs LocalStack (POLYTRANSIT_AWS_ENDPOINT_URL, localstack/localstack:4.4)")
CREDENTIALS = dict(access_key_id="test", secret_access_key="test")


def _prefix() -> str:
    return "n" + uuid.uuid4().hex[:8] + "-"   # a prefix per test: topic and queues of one test never meet those of another


def _transport(app: str, prefix: str, **kw) -> AwsSnsSqsTransport:
    options = dict(region="us-east-1", service_url=ENDPOINT, name_prefix=prefix, wait_time_seconds=1, operation_timeout=10.0, max_retries=1, **CREDENTIALS)
    options.update(kw)
    return AwsSnsSqsTransport(app, AwsSnsSqsOptions(**options))


def _body(version: str = "1.1") -> bytes:
    return json.dumps({"eventId": str(uuid.uuid4()), "type": "contract.published", "name": "orders.order-submitted", "version": version,
                       "hash": "sha256:" + "a" * 64, "publishedAt": "2026-12-20T10:00:00Z"}).encode()


class _Raw:
    async def __aenter__(self):
        session = aioboto3.Session(aws_access_key_id="test", aws_secret_access_key="test", region_name="us-east-1")
        self._sqs, self._sns = session.client("sqs", endpoint_url=ENDPOINT), session.client("sns", endpoint_url=ENDPOINT)
        self.sqs, self.sns = await self._sqs.__aenter__(), await self._sns.__aenter__()
        return self

    async def __aexit__(self, *exc):
        await self._sns.__aexit__(*exc)
        await self._sqs.__aexit__(*exc)

    async def topic(self, prefix: str) -> str:
        return (await self.sns.create_topic(Name=topic_for(prefix, NOTIFICATION_TOPIC_NAME)))["TopicArn"]

    async def queues(self, prefix: str) -> list[str]:
        return (await self.sqs.list_queues(QueueNamePrefix=prefix)).get("QueueUrls", [])

    async def subscriptions(self, arn: str) -> list[dict]:
        return (await self.sns.list_subscriptions_by_topic(TopicArn=arn)).get("Subscriptions", [])


async def _until(predicate, timeout: float = 30.0) -> None:
    deadline = asyncio.get_running_loop().time() + timeout
    while not predicate():
        assert asyncio.get_running_loop().time() < deadline, "timed out waiting"
        await asyncio.sleep(0.1)


def test_the_transport_declares_notifications_and_names_follow_the_net_adapter():
    t = AwsSnsSqsTransport("app", AwsSnsSqsOptions())
    assert TransportCapabilities.NOTIFICATIONS in t.capabilities
    assert topic_for("pt-", NOTIFICATION_TOPIC_NAME) == "pt-polytransit_pcontracts"
    assert notification_queue_prefix_for("pt-", "my.app") == "pt-my_papp__contracts__"
    with pytest.raises(ValueError):
        AwsSnsSqsOptions(notification_queue="bad name").validate()


@localstack
async def test_every_process_gets_every_announcement_on_its_own_queue_and_removes_it_at_stop():
    prefix = _prefix()
    async with _Raw() as raw:
        arn = await raw.topic(prefix)
        first, second = _transport("notifyapp", prefix), _transport("notifyapp", prefix)
        got: dict[str, list[bytes]] = {"a": [], "b": []}
        resynced: list[int] = []

        async def resync() -> None:
            resynced.append(1)

        first.on_reconnect(resync)

        async def collect(key: str, body: bytes) -> None:
            got[key].append(body)

        await first.start()
        await second.start()
        try:
            await first.start_notifications(lambda b: collect("a", b))
            await second.start_notifications(lambda b: collect("b", b))
            assert len(await raw.queues(notification_queue_prefix_for(prefix, "notifyapp"))) == 2
            assert len(await raw.subscriptions(arn)) == 2
            body = _body()
            await raw.sns.publish(TopicArn=arn, Message=body.decode())
            await _until(lambda: body in got["a"] and body in got["b"])
            await _until(lambda: resynced)
        finally:
            await first.stop()
            await second.stop()
        assert await raw.queues(notification_queue_prefix_for(prefix, "notifyapp")) == []
        assert await raw.subscriptions(arn) == []


@localstack
async def test_a_named_queue_is_listened_on_and_nothing_is_created_or_deleted():
    prefix = _prefix()
    async with _Raw() as raw:
        arn = await raw.topic(prefix)
        name = prefix + "mine"
        url = (await raw.sqs.create_queue(QueueName=name))["QueueUrl"]
        queue_arn = (await raw.sqs.get_queue_attributes(QueueUrl=url, AttributeNames=["QueueArn"]))["Attributes"]["QueueArn"]
        await raw.sqs.set_queue_attributes(QueueUrl=url, Attributes={"Policy": AwsSnsSqsTransport._queue_policy(queue_arn, arn)})
        await raw.sns.subscribe(TopicArn=arn, Protocol="sqs", Endpoint=queue_arn, Attributes={"RawMessageDelivery": "true"})
        transport, got = _transport("notifyapp", prefix, notification_queue=name), []

        async def collect(body: bytes) -> None:
            got.append(body)

        await transport.start()
        try:
            await transport.start_notifications(collect)
            body = _body()
            await raw.sns.publish(TopicArn=arn, Message=body.decode())
            await _until(lambda: body in got)
            assert await raw.queues(notification_queue_prefix_for(prefix, "notifyapp")) == []
        finally:
            await transport.stop()
        assert len(await raw.queues(name)) == 1 and len(await raw.subscriptions(arn)) == 1


@localstack
async def test_a_missing_topic_or_queue_fails_startup_naming_it():
    prefix = _prefix()
    async with _Raw():
        transport = _transport("notifyapp", prefix)
        await transport.start()
        try:
            with pytest.raises(TransportResourceMissingError, match="polytransit_pcontracts"):
                await transport.start_notifications(lambda body: asyncio.sleep(0))
        finally:
            await transport.stop()
        named = _transport("notifyapp", prefix, notification_queue=prefix + "absent")
        await named.start()
        try:
            with pytest.raises(TransportResourceMissingError, match="absent"):
                await named.start_notifications(lambda body: asyncio.sleep(0))
        finally:
            await named.stop()


@localstack
async def test_a_queue_removed_by_another_instance_is_created_again():
    prefix = _prefix()
    async with _Raw() as raw:
        arn = await raw.topic(prefix)
        transport, got = _transport("notifyapp", prefix), []

        async def collect(body: bytes) -> None:
            got.append(body)

        await transport.start()
        try:
            await transport.start_notifications(collect)
            (url,) = await raw.queues(notification_queue_prefix_for(prefix, "notifyapp"))
            await raw.sqs.delete_queue(QueueUrl=url)   # swept as abandoned by a sibling
            body = _body("1.3")

            async def announced_again() -> bool:
                await raw.sns.publish(TopicArn=arn, Message=body.decode())
                await asyncio.sleep(1.5)
                return body in got

            deadline = asyncio.get_running_loop().time() + 40
            while not await announced_again():
                assert asyncio.get_running_loop().time() < deadline, "the listener never recovered"
        finally:
            await transport.stop()


@localstack
async def test_a_named_queue_that_is_not_subscribed_fails_startup():
    prefix = _prefix()
    async with _Raw() as raw:
        await raw.topic(prefix)
        name = prefix + "lonely"
        await raw.sqs.create_queue(QueueName=name)
        transport = _transport("notifyapp", prefix, notification_queue=name)
        await transport.start()
        try:
            with pytest.raises(TransportResourceMissingError, match="not subscribed"):
                await transport.start_notifications(lambda body: asyncio.sleep(0))
        finally:
            await transport.stop()
