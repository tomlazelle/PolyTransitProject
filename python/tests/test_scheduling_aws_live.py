"""A Python scheduling client against a gateway that dispatches to AWS SNS/SQS (Gateway:Transport=awssnssqs), here on LocalStack.

    docker run -d --name localstack -p 4566:4566 -e SERVICES=sns,sqs,sts localstack/localstack:4.4
    # then the registry and the gateway (docs/scheduling-gateway.md, "Try it on AWS SNS/SQS"), and:
    POLYTRANSIT_SCHEDULING_GATEWAY_URL=http://localhost:5052 POLYTRANSIT_REGISTRY_URL=http://localhost:5050 \
      POLYTRANSIT_AWS_ENDPOINT_URL=http://localhost:4566 pytest tests/test_scheduling_aws_live.py

The test creates the topic and a subscribed queue itself (infrastructure code does that in production). Without the variables these tests are skipped.
"""
import asyncio
import json
import os
import uuid
from datetime import datetime, timedelta, timezone

import pytest

from polytransit import CancelOutcome, CreateOutcome, ScheduleStatus, Scheduler, SchedulerTransportMismatchError, create_provider

GATEWAY = os.environ.get("POLYTRANSIT_SCHEDULING_GATEWAY_URL")
REGISTRY = os.environ.get("POLYTRANSIT_REGISTRY_URL")
ENDPOINT = os.environ.get("POLYTRANSIT_AWS_ENDPOINT_URL")
TOKEN = os.environ.get("POLYTRANSIT_SCHEDULING_TOKEN")
PROVIDER = os.environ.get("POLYTRANSIT_SCHEDULING_PROVIDER", "native")
pytestmark = pytest.mark.skipif(not (GATEWAY and REGISTRY and ENDPOINT), reason="no AWS-backed scheduling gateway / registry / LocalStack configured")

CONTRACT = "orders.order-cancelled"
TOPIC = "pt-orders_porder-cancelled"
QUEUE = "pt-gwapp1__orders_porder-cancelled"


def _scheduler(expected: str = "awssnssqs") -> Scheduler:
    s = Scheduler(create_provider(PROVIDER, base_url=GATEWAY, token=TOKEN, expected_transport=expected), registry_url=REGISTRY)
    s.events(f"{CONTRACT}:1.0")
    return s


def _order() -> dict:
    return {"orderId": str(uuid.uuid4()), "reason": "payment window expired", "cancelledAt": "2031-01-01T00:00:00Z"}


def _client(service: str):
    import boto3
    return boto3.client(service, endpoint_url=ENDPOINT, region_name="us-east-1", aws_access_key_id="test", aws_secret_access_key="test")


def _provision() -> str:
    sns, sqs = _client("sns"), _client("sqs")
    topic = sns.create_topic(Name=TOPIC)["TopicArn"]
    url = sqs.create_queue(QueueName=QUEUE)["QueueUrl"]
    arn = sqs.get_queue_attributes(QueueUrl=url, AttributeNames=["QueueArn"])["Attributes"]["QueueArn"]
    sns.subscribe(TopicArn=topic, Protocol="sqs", Endpoint=arn, Attributes={"RawMessageDelivery": "true"})
    return url


def _receive(url: str, order_id: str, timeout: float):
    sqs = _client("sqs")
    import time
    end = time.monotonic() + timeout
    while time.monotonic() < end:
        for m in sqs.receive_message(QueueUrl=url, MaxNumberOfMessages=10, WaitTimeSeconds=2, MessageAttributeNames=["All"]).get("Messages", []):
            sqs.delete_message(QueueUrl=url, ReceiptHandle=m["ReceiptHandle"])
            if order_id in m["Body"]:
                return m, json.loads(m["MessageAttributes"]["polytransit-headers"]["StringValue"])
    return None


async def test_the_gateway_reports_aws_and_a_scheduled_event_arrives_with_the_scheduled_message_id() -> None:
    url = await asyncio.to_thread(_provision)
    async with _scheduler() as s:
        assert s.capabilities.cancel and s.capabilities.reschedule
        payload = _order()
        result = await s.schedule_event(CONTRACT, payload, due_at_utc=datetime.now(timezone.utc) + timedelta(seconds=3),
                                        idempotency_key=str(uuid.uuid4()), correlation_id="corr-aws")
        assert result.outcome is CreateOutcome.CREATED and result.status is ScheduleStatus.SCHEDULED
        received = await asyncio.to_thread(_receive, url, payload["orderId"], 60)
        assert received is not None
        _, headers = received
        assert headers["x-message-id"] == str(result.message_id)
        assert headers["x-correlation-id"] == "corr-aws"


async def test_a_cancel_before_the_due_time_publishes_nothing() -> None:
    url = await asyncio.to_thread(_provision)
    async with _scheduler() as s:
        payload = _order()
        result = await s.schedule_event(CONTRACT, payload, due_at_utc=datetime.now(timezone.utc) + timedelta(seconds=15))
        assert (await s.cancel(result.id)) is CancelOutcome.CANCELLED
        assert await asyncio.to_thread(_receive, url, payload["orderId"], 20) is None


async def test_a_client_expecting_another_transport_refuses_to_start() -> None:
    s = _scheduler(expected="azureservicebus")
    try:
        with pytest.raises(SchedulerTransportMismatchError):
            await s.start()
    finally:
        await s.close()
