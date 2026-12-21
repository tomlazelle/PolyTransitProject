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
REAL = os.environ.get("POLYTRANSIT_AWS_REAL") == "1"   # a real account: default credential chain, AWS_REGION, the gateway's name prefix, cleanup
PREFIX = os.environ.get("POLYTRANSIT_AWS_PREFIX", "pt-")
TOKEN = os.environ.get("POLYTRANSIT_SCHEDULING_TOKEN")
PROVIDER = os.environ.get("POLYTRANSIT_SCHEDULING_PROVIDER", "native")
pytestmark = pytest.mark.skipif(not (GATEWAY and REGISTRY and (ENDPOINT or REAL)), reason="no AWS-backed scheduling gateway / registry / LocalStack or real account configured")

CONTRACT = "orders.order-cancelled"
TOPIC = PREFIX + "orders_porder-cancelled"
QUEUE = PREFIX + "gwapp1__orders_porder-cancelled"


def _scheduler(expected: str = "awssnssqs") -> Scheduler:
    s = Scheduler(create_provider(PROVIDER, base_url=GATEWAY, token=TOKEN, expected_transport=expected), registry_url=REGISTRY)
    s.events(f"{CONTRACT}:1.0")
    return s


def _order() -> dict:
    return {"orderId": str(uuid.uuid4()), "reason": "payment window expired", "cancelledAt": "2031-01-01T00:00:00Z"}


def _client(service: str):
    import boto3
    if REAL:
        return boto3.client(service)
    return boto3.client(service, endpoint_url=ENDPOINT, region_name="us-east-1", aws_access_key_id="test", aws_secret_access_key="test")


def _provision() -> str:
    sns, sqs = _client("sns"), _client("sqs")
    topic = sns.create_topic(Name=TOPIC)["TopicArn"]
    url = sqs.create_queue(QueueName=QUEUE)["QueueUrl"]
    arn = sqs.get_queue_attributes(QueueUrl=url, AttributeNames=["QueueArn"])["Attributes"]["QueueArn"]
    if REAL:   # a real SNS may deliver to the queue only when its policy says so (LocalStack does not check)
        policy = {"Version": "2012-10-17", "Statement": [{"Effect": "Allow", "Principal": {"Service": "sns.amazonaws.com"}, "Action": "sqs:SendMessage", "Resource": arn,
                                                            "Condition": {"ArnEquals": {"aws:SourceArn": topic}}}]}
        sqs.set_queue_attributes(QueueUrl=url, Attributes={"Policy": json.dumps(policy)})
    sns.subscribe(TopicArn=topic, Protocol="sqs", Endpoint=arn, Attributes={"RawMessageDelivery": "true"})
    return url


def _cleanup() -> None:
    if not REAL:
        return
    sns, sqs = _client("sns"), _client("sqs")
    try:
        sqs.delete_queue(QueueUrl=sqs.get_queue_url(QueueName=QUEUE)["QueueUrl"])
    except Exception:   # already gone
        pass
    try:   # the topic's subscriptions go with it; the ARN is derived, create_topic would make a missing topic
        sns.delete_topic(TopicArn=f"arn:aws:sns:{os.environ['AWS_REGION']}:{_client('sts').get_caller_identity()['Account']}:{TOPIC}")
    except Exception:
        pass


@pytest.fixture(scope="module", autouse=True)
def _remove_the_entities_at_the_end():
    yield
    _cleanup()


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
