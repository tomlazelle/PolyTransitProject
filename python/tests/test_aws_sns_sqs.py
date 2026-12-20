"""PT-940: the AWS SNS/SQS Standard event transport (docs/aws-sns-sqs-python.md).

The first group needs no broker. The rest run against **LocalStack** (``docker run -p 4566:4566 -e SERVICES=sns,sqs,sts localstack/localstack:4.4``; set
``POLYTRANSIT_AWS_ENDPOINT_URL=http://localhost:4566``): the last release that starts without an account token is pinned, exactly as the .NET suite does. LocalStack has a management API, so the
suite exercises ``CREATE_IF_MISSING`` and also ``VERIFY_EXISTING`` against resources it provisioned itself.
``test_real_aws_*`` run only with ``POLYTRANSIT_AWS_REAL=1`` (a disposable account, the default credential chain, ``AWS_REGION``; docs/live-cloud.md).
"""
from __future__ import annotations

import asyncio
import contextlib
import json
import os
import time
import uuid

import pytest

pytest.importorskip("aioboto3")

import aioboto3  # noqa: E402
from botocore.exceptions import ClientError  # noqa: E402

from polytransit import (  # noqa: E402
    Contract, ContractIdentity, ContractValidationError, EndpointNotFoundError, InMemoryInboxStore, Messaging, PublishOutcome, PublishOutcomeUnknownError, PublishRejectedError, SchemaValidator, StartupError,
    TransportCapabilities, TransportProvisioningMode, TransportResourceMissingError, TransportUnavailableError, UnsupportedTransportCapabilityError, classify_publish_outcome,
    RequestFailedError, RequestFailure, RequestTimeoutError,
)
from polytransit.aws_sns_sqs import (  # noqa: E402
    HEADERS_ATTRIBUTE, PARKED_REASON_ATTRIBUTE, AwsSnsSqsOptions, AwsSnsSqsTransport, command_queue_for, escape, parking_queue_for, queue_for, reply_queue_for, reply_queue_prefix_for, topic_for,
)
from polytransit.pipeline import Disposition, InboundResult  # noqa: E402
from polytransit.retry import RetrySchedule  # noqa: E402
from polytransit.transport import ConsumeSettings, ConsumerEndpoint, InboundTransportMessage, OutboundTransportMessage  # noqa: E402
from polytransit.errors import ValidationError  # noqa: E402

ENDPOINT = os.environ.get("POLYTRANSIT_AWS_ENDPOINT_URL")
REAL = os.environ.get("POLYTRANSIT_AWS_REAL")
localstack = pytest.mark.skipif(not ENDPOINT, reason="needs LocalStack (POLYTRANSIT_AWS_ENDPOINT_URL, localstack/localstack:4.4)")
real = pytest.mark.skipif(not REAL, reason="needs a disposable AWS account (POLYTRANSIT_AWS_REAL=1)")

SCHEMA = {"$schema": "https://json-schema.org/draft/2020-12/schema", "type": "object", "required": ["text"], "properties": {"text": {"type": "string"}},
          "additionalProperties": False}
CREDENTIALS = dict(access_key_id="test", secret_access_key="test")


def _unique() -> str:
    return "conf." + "".join(chr(ord("a") + int(c, 16)) for c in uuid.uuid4().hex[:10])


def _options(**kw) -> AwsSnsSqsOptions:
    base = dict(region="us-east-1", service_url=ENDPOINT, provisioning_mode=TransportProvisioningMode.CREATE_IF_MISSING, wait_time_seconds=1, visibility_timeout=5.0,
                operation_timeout=10.0, max_retries=1, **CREDENTIALS)
    base.update(kw)
    return AwsSnsSqsOptions(**base)


def _bus(app: str, topic: str, handler=None, *, validate: bool = False, publish: bool = True, retry_delay: float = 0.0, attempts: int = 5, inbox=None, **options) -> Messaging:
    m = Messaging(app, transport=AwsSnsSqsTransport(app, _options(**options)), retry_initial_delay=retry_delay, retry_jitter=False, max_consumer_attempts=attempts,
                  shutdown_timeout=5.0, inbox=inbox)
    if publish:
        m.publishes(f"{topic}:1.0", validate=validate)
    if handler is not None:
        m.consumes(f"{topic}:1.0", handler, validate=validate)
    if validate:
        m._store.add(Contract(ContractIdentity.parse(f"{topic}:1.0"), "sha256:x", SchemaValidator(SCHEMA)))   # no registry needed: the schema is loaded directly
    return m


async def _until(predicate, timeout: float = 30.0) -> None:
    deadline = asyncio.get_running_loop().time() + timeout
    while not predicate():
        assert asyncio.get_running_loop().time() < deadline, "timed out waiting"
        await asyncio.sleep(0.1)


async def _fails_to_start(m: Messaging, kind, match: str | None = None):
    """Start ``m``, expect ``kind``, and release the transport the failed start left open (a verification failure is not a startup error the runtime cleans up itself)."""
    try:
        with pytest.raises(kind, match=match) as ex:
            await m.start()
        return ex
    finally:
        await m.stop()


class _Raw:
    """A plain SQS/SNS client of the test, independent of the transport under test."""

    async def __aenter__(self):
        session = aioboto3.Session(aws_access_key_id="test", aws_secret_access_key="test", region_name="us-east-1")
        self._sqs, self._sns = session.client("sqs", endpoint_url=ENDPOINT), session.client("sns", endpoint_url=ENDPOINT)
        self.sqs, self.sns = await self._sqs.__aenter__(), await self._sns.__aenter__()
        return self

    async def __aexit__(self, *exc):
        await self._sns.__aexit__(*exc)
        await self._sqs.__aexit__(*exc)

    async def take(self, queue: str, wait: int = 5, count: int = 10) -> list[dict]:
        url = (await self.sqs.get_queue_url(QueueName=queue))["QueueUrl"]
        out = (await self.sqs.receive_message(QueueUrl=url, MaxNumberOfMessages=count, WaitTimeSeconds=wait, MessageAttributeNames=["All"], VisibilityTimeout=0)).get("Messages", [])
        for message in out:
            await self.sqs.delete_message(QueueUrl=url, ReceiptHandle=message["ReceiptHandle"])
        return out


# -- no broker needed --------------------------------------------------------------------------------------------------
def test_names_follow_the_net_adapter():
    assert escape("orders.order_submitted/x") == "orders_porder_usubmitted_sx"
    assert topic_for("pt-", "orders.order-submitted") == "pt-orders_porder-submitted"
    assert queue_for("pt-", "billing", "orders.order-submitted") == "pt-billing__orders_porder-submitted"
    assert parking_queue_for("pt-billing__orders_porder-submitted") == "pt-billing__orders_porder-submitted__dlq"
    assert topic_for("", "a.b") == "a_pb"


def test_the_escape_is_injective():
    names = ["a.b", "a_b", "a_pb", "a/b", "a_sb", "a__b", "a.b.c", "a_p.b"]
    assert len({escape(n) for n in names}) == len(names)
    assert "__" not in "".join(escape(n) for n in ["a__b", "_", "__", "a_.b"])   # the queue separator cannot occur inside an escaped part


@pytest.mark.parametrize("call", [
    lambda: topic_for("pt-", "a b"),
    lambda: topic_for("pt-", "x" * 300),
    lambda: queue_for("pt-", "x" * 40, "y" * 40),
    lambda: queue_for("pt-", "billing", "has space"),
])
def test_a_name_that_can_never_be_an_aws_name_is_refused(call):
    with pytest.raises(ValueError, match="cannot be"):
        call()


@pytest.mark.parametrize("kw, message", [
    ({"name_prefix": "a b"}, "name_prefix"),
    ({"name_prefix": "a__"}, "name_prefix"),
    ({"region": " "}, "region"),
    ({"access_key_id": "k"}, "together"),
    ({"command_queue_owner_account_id": "abc"}, "12-digit"),
    ({"max_concurrent_calls": 0}, "max_concurrent_calls"),
    ({"wait_time_seconds": 21}, "wait_time_seconds"),
    ({"visibility_timeout": 0}, "visibility_timeout"),
    ({"max_visibility_extension": -1}, "max_visibility_extension"),
    ({"max_receive_count": 0}, "max_receive_count"),
    ({"message_retention": 10}, "message_retention"),
    ({"operation_timeout": 0}, "operation_timeout"),
    ({"max_retries": -1}, "max_retries"),
])
def test_options_that_cannot_work_fail_before_any_connection(kw, message):
    with pytest.raises(ValueError, match=message):
        AwsSnsSqsTransport("app", AwsSnsSqsOptions(**kw))


def test_the_default_mode_creates_nothing_and_credentials_come_from_the_aws_chain():
    o = AwsSnsSqsOptions()
    assert o.provisioning_mode is TransportProvisioningMode.VERIFY_EXISTING and o.access_key_id is None and o.profile is None and o.name_prefix == "pt-"


def test_capabilities_are_events_commands_and_requests_and_unsupported_ones_fail_deterministically():
    t = AwsSnsSqsTransport("app", AwsSnsSqsOptions())
    assert t.provider == "aws-sns-sqs"
    for capability in (TransportCapabilities.EVENTS, TransportCapabilities.CONSUMING, TransportCapabilities.COMMANDS, TransportCapabilities.REQUEST_REPLY,
                       TransportCapabilities.EVENT_ROUTE_PROVISIONING, TransportCapabilities.CREATES_RESOURCES, TransportCapabilities.PREPROVISIONED_RESOURCES):
        assert capability in t.capabilities
    assert TransportCapabilities.NOTIFICATIONS in t.capabilities   # a listener of their own, per process (test_aws_sns_sqs_notifications.py)
    assert TransportCapabilities.DELAYED_DELIVERY not in t.capabilities
    m = Messaging("app", transport=t)
    m.sends("scratch.do:1.0", validate=False)                                     # commands are supported now
    m.requests("a.ask:1.0", "a.answer:1.0", validate=False)                       # so are requests (docs/request-response-cloud-design.md)
    with pytest.raises(UnsupportedTransportCapabilityError) as ex:
        t.require(TransportCapabilities.DELAYED_DELIVERY)
    assert ex.value.provider == "aws-sns-sqs" and ex.value.capability is TransportCapabilities.DELAYED_DELIVERY


def test_reply_queue_names_follow_the_net_adapter():
    sid = "0123456789abcdef0123456789abcdef"
    assert reply_queue_prefix_for("pt-", "my.app") == "pt-my_papp__reply__"
    assert reply_queue_for("pt-", f"my.app._reply.{sid}") == f"pt-my_papp__reply__{sid}"
    assert reply_queue_for("", f"billing._reply.{sid}") == f"billing__reply__{sid}"
    for bad in ("", "billing._reply", f"billing._reply.{sid.upper()}", f"billing.cmd.{sid}", f"/{sid}", None, 5):
        with pytest.raises(ValueError):
            reply_queue_for("pt-", bad)
    t = AwsSnsSqsTransport("x", AwsSnsSqsOptions())
    t.validate_reply_owner("billing")
    with pytest.raises(ValueError, match="cannot be"):
        t.validate_reply_owner("x" * 45)                       # 3 + 45 + 9 + 32 is more than SQS's 80 characters


def test_the_consumer_name_is_the_one_every_sdk_keys_its_inbox_on():
    t = AwsSnsSqsTransport("billing", AwsSnsSqsOptions())
    assert t.consumer_name(ContractIdentity.parse("orders.order-submitted:1.0"), False) == "billing.orders.order-submitted"
    assert t.consumer_name(ContractIdentity.parse("orders.cancel-order:1.0"), True) == "billing.orders.cancel-order._command"


def test_command_queue_names_follow_the_net_adapter():
    assert command_queue_for("pt-", "billing", "orders.cancel-order") == "pt-billing__orders_pcancel-order__cmd"
    assert command_queue_for("pt-", "a.b", "c") != command_queue_for("pt-", "a", "b.c")        # the separator cannot occur inside an escaped part
    assert command_queue_for("pt-", "billing", "x") != queue_for("pt-", "billing", "x") and not command_queue_for("pt-", "b", "x").endswith("__dlq")
    with pytest.raises(ValueError, match="cannot be"):
        command_queue_for("pt-", "x" * 70, "c")


async def test_a_command_goes_to_the_endpoints_queue_and_never_to_sns():
    calls = []

    class Sqs:
        async def get_queue_url(self, **kw):
            calls.append(("url", kw))
            return {"QueueUrl": "http://q/cmd"}

        async def send_message(self, **kw):
            calls.append(("send", kw))

    class Sns:
        async def publish(self, **kw):
            raise AssertionError("a command must never be published to SNS")

    t = AwsSnsSqsTransport("app", AwsSnsSqsOptions(command_queue_owner_account_id="111111111111"))
    t._sns, t._sqs, t._started = Sns(), Sqs(), True
    headers = {"x-message-id": str(uuid.uuid4()), "x-message-kind": "command"}
    for _ in range(2):
        await t.publish(OutboundTransportMessage(ContractIdentity.parse("orders.cancel-order:1.0"), b"{}", headers, endpoint="billing"))
    assert [c[0] for c in calls] == ["url", "send", "send"]                                  # the URL is cached
    assert calls[0][1] == {"QueueName": "pt-billing__orders_pcancel-order__cmd", "QueueOwnerAWSAccountId": "111111111111"}
    assert calls[1][1]["QueueUrl"] == "http://q/cmd" and calls[1][1]["MessageBody"] == "{}"
    assert json.loads(calls[1][1]["MessageAttributes"][HEADERS_ATTRIBUTE]["StringValue"]) == headers


async def test_a_command_to_a_name_that_cannot_be_a_queue_is_an_unknown_endpoint():
    t = AwsSnsSqsTransport("app", AwsSnsSqsOptions())
    t._sns, t._sqs, t._started = object(), object(), True
    with pytest.raises(EndpointNotFoundError) as ex:
        await t.publish(OutboundTransportMessage(ContractIdentity.parse("a.b:1.0"), b"{}", {"x-message-id": str(uuid.uuid4())}, endpoint="x" * 70))
    assert classify_publish_outcome(ex.value) is PublishOutcome.UNROUTABLE


def _error(code: str, status: int = 400) -> ClientError:
    return ClientError({"Error": {"Code": code, "Message": code}, "ResponseMetadata": {"HTTPStatusCode": status}}, "Publish")


@pytest.mark.parametrize("failure, outcome, kind", [
    (_error("NotFound", 404), PublishOutcome.NOT_SENT, TransportResourceMissingError),
    (_error("AuthorizationError", 403), PublishOutcome.REJECTED, PublishRejectedError),
    (_error("AccessDenied", 403), PublishOutcome.REJECTED, PublishRejectedError),
    (_error("InvalidParameter"), PublishOutcome.REJECTED, PublishRejectedError),
    (_error("KMSDisabled", 400), PublishOutcome.REJECTED, PublishRejectedError),
    (_error("Throttling", 429), PublishOutcome.NOT_SENT, TransportUnavailableError),
    (_error("InternalError", 500), PublishOutcome.UNKNOWN, PublishOutcomeUnknownError),
    (TimeoutError("read timed out"), PublishOutcome.UNKNOWN, PublishOutcomeUnknownError),
    (ConnectionError("refused"), PublishOutcome.UNKNOWN, PublishOutcomeUnknownError),
])
async def test_aws_failures_map_to_the_neutral_publish_outcomes(failure, outcome, kind):
    class Sns:
        async def publish(self, **kw):
            raise failure

    t = AwsSnsSqsTransport("app", AwsSnsSqsOptions(account_id="123456789012"))
    t._sns, t._started = Sns(), True
    with pytest.raises(kind) as ex:
        await t.publish(OutboundTransportMessage(ContractIdentity.parse("a.b:1.0"), b"{}", {"x-message-id": str(uuid.uuid4())}))
    assert classify_publish_outcome(ex.value) is outcome
    assert t.stats.publish_failed == {outcome.value.replace("-", "_"): 1}
    assert (not t.is_ready) == (outcome is PublishOutcome.UNKNOWN)   # an unknown outcome is a connection problem: not ready for the problem window


async def test_a_name_that_can_never_be_a_topic_is_rejected_not_retried_as_a_missing_resource():
    t = AwsSnsSqsTransport("app", AwsSnsSqsOptions(account_id="123456789012"))
    t._sns, t._started = object(), True
    with pytest.raises(PublishRejectedError, match="cannot be") as ex:
        await t.publish(OutboundTransportMessage(ContractIdentity.parse(("a." * 140) + "a:1.0"), b"{}", {"x-message-id": str(uuid.uuid4())}))
    assert classify_publish_outcome(ex.value) is PublishOutcome.REJECTED


async def test_the_publish_carries_the_body_and_every_header_in_one_message_attribute():
    sent = []

    class Sns:
        async def publish(self, **kw):
            sent.append(kw)
            return {"MessageId": "sns-1"}

    t = AwsSnsSqsTransport("app", AwsSnsSqsOptions(account_id="123456789012"))
    t._sns, t._started = Sns(), True
    headers = {"x-message-id": str(uuid.uuid4()), "x-correlation-id": "c-1", "x-source": "app"}
    await t.publish(OutboundTransportMessage(ContractIdentity.parse("orders.placed:1.0"), b'{"payload":1}', headers))
    (call,) = sent
    assert call["TopicArn"] == "arn:aws:sns:us-east-1:123456789012:pt-orders_pplaced" and call["Message"] == '{"payload":1}'
    assert call["MessageAttributes"] == {HEADERS_ATTRIBUTE: {"DataType": "String", "StringValue": json.dumps(headers)}}
    assert t.stats.published == 1


async def test_publishing_before_start_is_not_sent():
    t = AwsSnsSqsTransport("app", AwsSnsSqsOptions())
    with pytest.raises(TransportUnavailableError):
        await t.publish(OutboundTransportMessage(ContractIdentity.parse("a.b:1.0"), b"{}", {"x-message-id": str(uuid.uuid4())}))
    assert not t.is_ready


async def test_an_unreachable_endpoint_fails_startup_with_a_transient_cause():
    t = AwsSnsSqsTransport("app", AwsSnsSqsOptions(service_url="http://127.0.0.1:1", account_id="123456789012", max_retries=0, operation_timeout=3.0, **CREDENTIALS))
    m = Messaging("app", transport=t)
    m.publishes("a.b:1.0", validate=False)
    with pytest.raises(StartupError) as ex:
        await m.start()
    assert t.is_transient(ex.value.__cause__) and not t.is_ready


async def test_an_unreachable_endpoint_fails_a_consumer_startup_with_a_transient_cause_the_runtime_retries():
    t = AwsSnsSqsTransport("app", AwsSnsSqsOptions(service_url="http://127.0.0.1:1", account_id="123456789012", max_retries=0, operation_timeout=3.0, **CREDENTIALS))
    m = Messaging("app", transport=t)
    m.consumes("a.b:1.0", lambda ctx: None, validate=False)
    with pytest.raises(StartupError) as ex:
        await m.start()
    assert t.is_transient(ex.value.__cause__) and not t.is_ready and t._sqs is None   # the failed start released its clients


async def test_a_foreign_header_attribute_without_text_does_not_stop_a_message_being_parked():
    sent = []

    class Sqs:
        async def send_message(self, **kw):
            sent.append(kw)

        async def delete_message(self, **kw):
            pass

    t = AwsSnsSqsTransport("app", AwsSnsSqsOptions())
    t._sqs = Sqs()
    original = {"Body": "x", "ReceiptHandle": "r", "MessageAttributes": {HEADERS_ATTRIBUTE: {"DataType": "Binary", "BinaryValue": b"x"}}}
    await t._park("q-url", "dlq-url", original, {}, "unrecognized", "")
    (call,) = sent
    assert HEADERS_ATTRIBUTE not in call["MessageAttributes"] and call["MessageAttributes"]["polytransit-parked-detail"]["StringValue"] == "(no detail)"


# -- against LocalStack ------------------------------------------------------------------------------------------------
@localstack
async def test_every_subscribed_application_gets_one_copy_with_the_envelope_intact():
    topic = _unique()
    got: dict[str, list] = {a: [] for a in ("app-a", "app-b", "app-c")}

    def handler_for(app):
        async def handler(ctx):
            got[app].append(ctx)
        return handler

    consumers = [_bus(app, topic, handler_for(app), publish=False) for app in got]
    producer = _bus("producer", topic)
    for m in (*consumers, producer):
        await m.start()
    try:
        await producer.publish(topic, {"text": "hello"}, correlation_id="corr-1")
        await _until(lambda: all(len(v) == 1 for v in got.values()))
        await asyncio.sleep(2)   # nobody gets a second copy
    finally:
        for m in (producer, *consumers):
            await m.stop()
    contexts = [v[0] for v in got.values()]
    assert all(len(v) == 1 for v in got.values())
    assert {c.message_id for c in contexts} == {contexts[0].message_id}                # one message, the same id everywhere
    assert all(c.payload == {"text": "hello"} and c.correlation_id == "corr-1" and c.contract == ContractIdentity.parse(f"{topic}:1.0") for c in contexts)
    assert all(c.source == "producer" for c in contexts)


@localstack
async def test_workers_of_one_application_share_the_work():
    topic = _unique()
    got: list[tuple[int, str]] = []

    def worker(n):
        async def handler(ctx):
            await asyncio.sleep(0.2)
            got.append((n, ctx.payload["text"]))
        return handler

    workers = [_bus("app-a", topic, worker(n), publish=False) for n in (1, 2, 3)]
    producer = _bus("producer", topic)
    for m in (*workers, producer):
        await m.start()
    try:
        for i in range(30):
            await producer.publish(topic, {"text": str(i)})
        await _until(lambda: len(got) >= 30)
        await asyncio.sleep(2)
    finally:
        for m in (producer, *workers):
            await m.stop()
    assert sorted(t for _, t in got) == sorted(str(i) for i in range(30))              # every message once: no duplicates, none lost
    assert len({n for n, _ in got}) > 1                                                # and more than one worker took part


@localstack
async def test_the_wire_format_is_the_one_the_net_adapter_writes_and_reads():
    topic = _unique()
    got = []

    async def handler(ctx):
        got.append(ctx)

    consumer = _bus("app-a", topic, handler, publish=False)
    observer = _bus("app-b", topic, lambda ctx: None, publish=False)   # a second application's queue, read raw below (its poller is stopped first)
    producer = _bus("producer", topic)
    await consumer.start()
    await observer.start()
    await observer.transport.stop_consuming()
    await producer.start()
    try:
        await producer.publish(topic, {"text": "from python"}, correlation_id="c-9")
        await _until(lambda: len(got) == 1)
        # What a raw receiver of another SDK sees on a second queue: the body is the canonical envelope, every header is in one message attribute.
        async with _Raw() as raw:
            (message,) = await raw.take(queue_for("pt-", "app-b", topic))
            headers = json.loads(message["MessageAttributes"][HEADERS_ATTRIBUTE]["StringValue"])
            assert headers["x-message-id"] == str(got[0].message_id) and headers["x-message-type"] == topic and headers["x-contract-version"] == "1.0"
            assert headers["x-source"] == "producer" and headers["x-correlation-id"] == "c-9"
            assert json.loads(message["Body"])["payload"] == {"text": "from python"}

            # A message written the way the .NET transport writes one (SNS Publish: the body text and the headers attribute) is consumed unchanged.
            net_id = str(uuid.uuid4())
            envelope = {"messageId": net_id, "messageType": topic, "contractVersion": "1.0", "timestamp": "2026-01-01T00:00:00.000Z", "source": "dotnet-app", "correlationId": "net-corr",
                        "payload": {"text": "from dotnet"}}
            net_headers = {"x-message-id": net_id, "x-message-type": topic, "x-contract-version": "1.0", "x-messaging-protocol-version": "1", "x-source": "dotnet-app",
                           "x-correlation-id": "net-corr"}
            arn = (await raw.sns.create_topic(Name=topic_for("pt-", topic)))["TopicArn"]
            await raw.sns.publish(TopicArn=arn, Message=json.dumps(envelope), MessageAttributes={HEADERS_ATTRIBUTE: {"DataType": "String", "StringValue": json.dumps(net_headers)}})
        await _until(lambda: len(got) == 2)
        assert str(got[1].message_id) == net_id and got[1].payload == {"text": "from dotnet"} and got[1].source == "dotnet-app" and got[1].correlation_id == "net-corr"
    finally:
        await producer.stop()
        await observer.stop()
        await consumer.stop()


@localstack
async def test_a_payload_that_breaks_the_contract_is_refused_before_anything_is_sent_and_a_bad_message_is_parked():
    topic = _unique()
    got = []

    async def handler(ctx):
        got.append(ctx)

    consumer = _bus("app-a", topic, handler, publish=False, validate=True)
    producer = _bus("producer", topic, validate=True)
    await consumer.start()
    await producer.start()
    try:
        with pytest.raises(ContractValidationError):
            await producer.publish(topic, {"unexpected": 1})
        # A producer that does not validate (or another SDK) sends a message that breaks the schema: the consumer parks it, it never reaches the handler.
        lax = _bus("lax", topic)
        await lax.start()
        try:
            await lax.publish(topic, {"unexpected": 1})
        finally:
            await lax.stop()
        await _until(lambda: consumer.transport.stats.settled.get("invalid") == 1)
    finally:
        await producer.stop()
        await consumer.stop()
    assert got == []
    async with _Raw() as raw:
        (parked,) = await raw.take(parking_queue_for(queue_for("pt-", "app-a", topic)))
    assert parked["MessageAttributes"][PARKED_REASON_ATTRIBUTE]["StringValue"] == "invalid"
    assert "validation" in parked["MessageAttributes"]["polytransit-parked-detail"]["StringValue"].lower()


@localstack
async def test_a_message_without_polytransit_headers_is_parked_never_handled_never_looped():
    topic = _unique()
    got = []

    async def handler(ctx):
        got.append(ctx)

    consumer = _bus("app-a", topic, handler, publish=False)
    await consumer.start()
    try:
        async with _Raw() as raw:
            url = (await raw.sqs.get_queue_url(QueueName=queue_for("pt-", "app-a", topic)))["QueueUrl"]
            await raw.sqs.send_message(QueueUrl=url, MessageBody="not a polytransit message")
        await _until(lambda: consumer.transport.stats.unrecognized == 1)
    finally:
        await consumer.stop()
    assert got == []
    async with _Raw() as raw:
        (parked,) = await raw.take(parking_queue_for(queue_for("pt-", "app-a", topic)))
    assert parked["Body"] == "not a polytransit message" and parked["MessageAttributes"][PARKED_REASON_ATTRIBUTE]["StringValue"] == "unrecognized"


@localstack
async def test_verify_existing_uses_what_exists_and_creates_nothing():
    topic = _unique()
    got = []

    async def handler(ctx):
        got.append(ctx.payload["text"])

    provision = _bus("app-a", topic, handler)                        # CREATE_IF_MISSING: an administrator's run
    await provision.start()
    await provision.stop()
    verify = dict(provisioning_mode=TransportProvisioningMode.VERIFY_EXISTING)
    consumer = _bus("app-a", topic, handler, publish=False, **verify)
    producer = _bus("producer", topic, **verify)
    await consumer.start()
    await producer.start()
    try:
        await producer.publish(topic, {"text": "verified"})
        await _until(lambda: got == ["verified"])
    finally:
        await producer.stop()
        await consumer.stop()


@localstack
async def test_a_missing_queue_fails_startup_naming_it_and_nothing_is_created():
    topic = _unique()
    consumer = _bus("no-such-app", topic, lambda ctx: None, publish=False, provisioning_mode=TransportProvisioningMode.VERIFY_EXISTING)
    ex = await _fails_to_start(consumer, TransportResourceMissingError)
    assert queue_for("pt-", "no-such-app", topic) in str(ex.value)
    async with _Raw() as raw:
        with pytest.raises(ClientError):
            await raw.sqs.get_queue_url(QueueName=queue_for("pt-", "no-such-app", topic))


@localstack
async def test_a_queue_that_is_not_subscribed_or_not_raw_is_named_at_startup():
    topic = _unique()
    queue = queue_for("pt-", "app-a", topic)
    async with _Raw() as raw:
        for name in (queue, parking_queue_for(queue)):
            await raw.sqs.create_queue(QueueName=name)
        arn = (await raw.sns.create_topic(Name=topic_for("pt-", topic)))["TopicArn"]
        verify = dict(provisioning_mode=TransportProvisioningMode.VERIFY_EXISTING)
        await _fails_to_start(_bus("app-a", topic, lambda ctx: None, publish=False, **verify), TransportResourceMissingError, "not subscribed")
        url = (await raw.sqs.get_queue_url(QueueName=queue))["QueueUrl"]
        queue_arn = (await raw.sqs.get_queue_attributes(QueueUrl=url, AttributeNames=["QueueArn"]))["Attributes"]["QueueArn"]
        await raw.sns.subscribe(TopicArn=arn, Protocol="sqs", Endpoint=queue_arn)                  # no raw message delivery
        await _fails_to_start(_bus("app-a", topic, lambda ctx: None, publish=False, **verify), TransportResourceMissingError, "raw message delivery")


@localstack
async def test_a_missing_topic_is_reported_not_sent_and_never_created():
    topic = _unique()
    verify = dict(provisioning_mode=TransportProvisioningMode.VERIFY_EXISTING)
    start = await _fails_to_start(_bus("producer", topic, **verify), TransportResourceMissingError, "does not exist")   # verify_topics: caught when the publisher starts
    assert classify_publish_outcome(start.value) is PublishOutcome.NOT_SENT
    producer = _bus("producer", topic, verify_topics=False, **verify)                            # not checked at startup: the first publish names it
    await producer.start()
    try:
        with pytest.raises(TransportResourceMissingError) as ex:
            await producer.publish(topic, {"text": "x"})
        assert classify_publish_outcome(ex.value) is PublishOutcome.NOT_SENT and topic_for("pt-", topic) in str(ex.value)
    finally:
        await producer.stop()
    async with _Raw() as raw:
        names = [t["TopicArn"] async for page in raw.sns.get_paginator("list_topics").paginate() for t in page["Topics"]]
    assert not any(n.endswith(":" + topic_for("pt-", topic)) for n in names)


@localstack
async def test_create_if_missing_builds_the_documented_topology_and_leaves_an_existing_queue_alone():
    topic = _unique()
    queue = queue_for("pt-", "app-a", topic)
    consumer = _bus("app-a", topic, lambda ctx: None, publish=False, visibility_timeout=7.0, max_receive_count=4)
    await consumer.start()
    await consumer.stop()
    async with _Raw() as raw:
        url = (await raw.sqs.get_queue_url(QueueName=queue))["QueueUrl"]
        attrs = (await raw.sqs.get_queue_attributes(QueueUrl=url, AttributeNames=["All"]))["Attributes"]
        assert attrs["VisibilityTimeout"] == "7"
        redrive = json.loads(attrs["RedrivePolicy"])
        assert redrive["maxReceiveCount"] == 4 and redrive["deadLetterTargetArn"].endswith(":" + parking_queue_for(queue))
        assert "polytransit-sns-to-sqs" in attrs["Policy"]
        parking = (await raw.sqs.get_queue_attributes(QueueUrl=(await raw.sqs.get_queue_url(QueueName=parking_queue_for(queue)))["QueueUrl"], AttributeNames=["MessageRetentionPeriod"]))
        assert parking["Attributes"]["MessageRetentionPeriod"] == "1209600"
        subscriptions = (await raw.sns.list_subscriptions_by_topic(TopicArn=(await raw.sns.create_topic(Name=topic_for("pt-", topic)))["TopicArn"]))["Subscriptions"]
        assert [s["Endpoint"] for s in subscriptions] == [attrs["QueueArn"]]
        assert (await raw.sns.get_subscription_attributes(SubscriptionArn=subscriptions[0]["SubscriptionArn"]))["Attributes"]["RawMessageDelivery"] == "true"
    # A second start with other settings finds everything and alters nothing.
    again = _bus("app-a", topic, lambda ctx: None, publish=False, visibility_timeout=9.0)
    await again.start()
    await again.stop()
    async with _Raw() as raw:
        assert (await raw.sqs.get_queue_attributes(QueueUrl=url, AttributeNames=["VisibilityTimeout"]))["Attributes"]["VisibilityTimeout"] == "7"


@localstack
async def test_a_failing_handler_is_retried_with_the_attempt_counted_then_succeeds():
    topic = _unique()
    attempts: list[str] = []

    async def handler(ctx):
        attempts.append(ctx.headers.get("x-retry-count", "0"))
        if len(attempts) < 3:
            raise RuntimeError("boom")

    consumer = _bus("app-a", topic, handler, publish=False)
    producer = _bus("producer", topic)
    await consumer.start()
    await producer.start()
    try:
        await producer.publish(topic, {"text": "x"})
        await _until(lambda: len(attempts) == 3)
        await asyncio.sleep(2)
    finally:
        await producer.stop()
        await consumer.stop()
    assert attempts == ["0", "1", "2"]


@localstack
async def test_a_message_that_keeps_failing_is_parked_with_the_fault_reason_only_for_that_application():
    topic = _unique()
    seen: dict[str, int] = {"app-a": 0, "app-b": 0}

    async def failing(ctx):
        seen["app-a"] += 1
        raise RuntimeError("always")

    async def healthy(ctx):
        seen["app-b"] += 1

    failing_app = _bus("app-a", topic, failing, publish=False, attempts=2)
    healthy_app = _bus("app-b", topic, healthy, publish=False)
    producer = _bus("producer", topic)
    for m in (failing_app, healthy_app, producer):
        await m.start()
    try:
        await producer.publish(topic, {"text": "x"})
        await _until(lambda: seen["app-a"] == 2 and seen["app-b"] >= 1 and failing_app.transport.stats.settled.get("fault") == 1)
        await asyncio.sleep(2)
    finally:
        for m in (producer, healthy_app, failing_app):
            await m.stop()
    assert seen == {"app-a": 2, "app-b": 1}                      # the retry copy went back to the failing application's queue only
    async with _Raw() as raw:
        (parked,) = await raw.take(parking_queue_for(queue_for("pt-", "app-a", topic)))
        assert parked["MessageAttributes"][PARKED_REASON_ATTRIBUTE]["StringValue"] == "fault"
        headers = json.loads(parked["MessageAttributes"][HEADERS_ATTRIBUTE]["StringValue"])
        assert headers["x-error-consumer"] == "app-a" and "x-error-timestamp" in headers
        assert await raw.take(parking_queue_for(queue_for("pt-", "app-b", topic)), wait=1) == []


@localstack
async def test_every_disposition_maps_to_its_sqs_operation_with_no_silent_loss():
    topic = _unique()

    def decide(message: InboundTransportMessage) -> InboundResult:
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

    class Script:
        def __init__(self):
            self.seen: list[InboundTransportMessage] = []

        async def handle(self, message: InboundTransportMessage) -> InboundResult:
            self.seen.append(message)
            return decide(message)

    handler = Script()
    identity = ContractIdentity.parse(f"{topic}:1.0")
    consumer, producer = AwsSnsSqsTransport("app-a", _options()), AwsSnsSqsTransport("producer", _options())
    producer.declare_publisher(identity)
    await consumer.start()
    await producer.start()
    await consumer.start_consuming([ConsumerEndpoint(identity, handler)], ConsumeSettings(RetrySchedule(5, 0.0, 0.0, 1.0, False), 5.0))
    sent = {}
    try:
        for kind in ("ack", "retry-once", "defer-once", "fault", "invalid", "discard"):
            mid = str(uuid.uuid4())
            envelope = {"messageId": mid, "messageType": topic, "contractVersion": "1.0", "timestamp": "2026-01-01T00:00:00.000Z", "source": "producer", "payload": {"text": kind}}
            sent[kind] = mid
            await producer.publish(OutboundTransportMessage(identity, json.dumps(envelope).encode(), {"x-message-id": mid, "x-message-type": topic, "x-contract-version": "1.0",
                                                                                                "x-messaging-protocol-version": "1", "x-source": "producer"}))
        await _until(lambda: len(handler.seen) >= 8 and sum(consumer.stats.settled.values()) >= 8)   # 6 first deliveries + the retry copy + the defer copy
        await asyncio.sleep(3)                                            # nothing else arrives: no redelivery of settled messages
        stats = consumer.stats
    finally:
        await consumer.stop()
        await producer.stop()
    by_id: dict[str, list[InboundTransportMessage]] = {}
    for m in handler.seen:
        by_id.setdefault(m.headers["x-message-id"], []).append(m)
    for kind in ("ack", "fault", "invalid", "discard"):
        assert len(by_id[sent[kind]]) == 1, kind                          # settled, never redelivered
    retried = by_id[sent["retry-once"]]
    assert [m.headers.get("x-retry-count", "0") for m in retried] == ["0", "1"]      # the attempt is counted; the canonical id is stable
    assert retried[1].headers["x-retry-reason"] == "try again" and "x-retry-timestamp" in retried[1].headers
    deferred = by_id[sent["defer-once"]]
    assert len(deferred) == 2 and deferred[1].headers.get("x-retry-count", "0") == "0" and deferred[1].headers["x-retry-reason"] == "busy"   # a deferral spends no attempt
    assert stats.settled == {"ack": 3, "retry": 1, "defer": 1, "fault": 1, "invalid": 1, "discard": 1}, stats.settled
    async with _Raw() as raw:
        parked = await raw.take(parking_queue_for(queue_for("pt-", "app-a", topic)))
    assert sorted(m["MessageAttributes"][PARKED_REASON_ATTRIBUTE]["StringValue"] for m in parked) == ["fault", "invalid"]   # Discard is dropped, not parked
    invalid = next(m for m in parked if m["MessageAttributes"][PARKED_REASON_ATTRIBUTE]["StringValue"] == "invalid")
    assert json.loads(json.loads(invalid["MessageAttributes"][HEADERS_ATTRIBUTE]["StringValue"])["x-invalid-errors"]) == [{"path": "$.text", "message": "must be shorter"}]


@localstack
async def test_a_stop_during_a_handler_gives_the_message_back_for_another_worker():
    topic = _unique()
    started, finished = asyncio.Event(), []

    async def slow(ctx):
        started.set()
        await asyncio.sleep(60)

    async def quick(ctx):
        finished.append(ctx.payload["text"])

    first = _bus("app-a", topic, slow, publish=False, visibility_timeout=60.0)
    producer = _bus("producer", topic)
    await first.start()
    await producer.start()
    try:
        await producer.publish(topic, {"text": "survives"})
        await asyncio.wait_for(started.wait(), 20)
        first.transport._shutdown_timeout = 1.0
        await first.stop()                         # the handler outlives the shutdown timeout and is cancelled: the message is released, not lost
        second = _bus("app-a", topic, quick, publish=False, visibility_timeout=60.0)
        await second.start()
        try:
            await _until(lambda: finished == ["survives"], 20)   # well inside the 60 s visibility timeout: it was released, not waited out
        finally:
            await second.stop()
    finally:
        await producer.stop()


@localstack
async def test_a_slow_handler_keeps_its_message_by_extending_the_visibility_timeout():
    topic = _unique()
    handled = []

    async def slow(ctx):
        await asyncio.sleep(9)                     # longer than the 4 s visibility timeout
        handled.append(ctx.payload["text"])

    consumer = _bus("app-a", topic, slow, publish=False, visibility_timeout=4.0, max_concurrent_calls=2)
    twin = _bus("app-a", topic, slow, publish=False, visibility_timeout=4.0)
    producer = _bus("producer", topic)
    for m in (consumer, twin, producer):
        await m.start()
    try:
        await producer.publish(topic, {"text": "once"})
        await _until(lambda: handled, 30)
        await asyncio.sleep(6)
    finally:
        for m in (producer, twin, consumer):
            await m.stop()
    assert handled == ["once"]                      # not delivered a second time to the other worker
    assert consumer.transport.stats.visibility_extended + twin.transport.stats.visibility_extended >= 2


# -- real AWS (gated; docs/live-cloud.md) -------------------------------------------------------------------------------
# Every name carries the prefix ``ptsmoke-``: the account's IAM policy and the workflow's sweep only cover ``ptsmoke-*``. Whatever a test creates it deletes in ``finally``.
# -- request / response (docs/request-response-cloud-design.md), against LocalStack ---------------------------------------
def _req_bus(app: str, contract: str, *, ask: bool = False, answer=None, **options) -> Messaging:
    m = Messaging(app, transport=AwsSnsSqsTransport(app, _options(**options)), retry_initial_delay=0.0, retry_jitter=False, max_consumer_attempts=1, shutdown_timeout=5.0)
    if ask:
        m.requests(f"{contract}:1.0", f"{contract}.answer:1.0", validate=False)
    if answer is not None:
        m.responds(f"{contract}:1.0", f"{contract}.answer:1.0", answer, validate=False)
    return m


def _sqs():
    return aioboto3.Session(aws_access_key_id="test", aws_secret_access_key="test", region_name="us-east-1").client("sqs", endpoint_url=ENDPOINT)


async def _reply_queues(app: str) -> list[str]:
    async with _sqs() as sqs:
        return (await sqs.list_queues(QueueNamePrefix=reply_queue_prefix_for("pt-", app))).get("QueueUrls", [])


async def _double(ctx):
    if ctx.payload.get("reject"):
        raise RequestFailure("not-allowed", "nope")
    return {"doubled": ctx.payload["n"] * 2}


@localstack
async def test_a_request_gets_its_answer_and_the_reply_queue_lives_only_while_the_process_runs():
    contract, server, caller_app = _unique(), "rsp" + uuid.uuid4().hex[:8], "cal" + uuid.uuid4().hex[:8]
    responder, caller = _req_bus(server, contract, answer=_double), _req_bus(caller_app, contract, ask=True)
    await responder.start()
    await caller.start()
    try:
        assert await _reply_queues(caller_app) == []                                           # nothing yet: no request, no queue, no polling
        assert await caller.request(contract, server, {"n": 21}, correlation_id="c-ask", timeout=20) == {"doubled": 42}
        (url,) = await _reply_queues(caller_app)
        async with _sqs() as sqs:
            assert (await sqs.get_queue_attributes(QueueUrl=url, AttributeNames=["MessageRetentionPeriod"]))["Attributes"]["MessageRetentionPeriod"] == "60"
            assert (await sqs.list_queue_tags(QueueUrl=url))["Tags"]["polytransit:owner"] == caller_app
        with pytest.raises(RequestFailedError) as failed:                                      # a deliberate rejection is not retried
            await caller.request(contract, server, {"n": 1, "reject": True}, timeout=20)
        assert failed.value.code == "not-allowed"
        answers = await asyncio.gather(*(caller.request(contract, server, {"n": n}, timeout=30) for n in range(1, 11)))
        assert answers == [{"doubled": n * 2} for n in range(1, 11)]
        with pytest.raises(EndpointNotFoundError):                                             # an endpoint nobody provisioned: reported, never created, nothing awaited
            await caller.request(contract, "nobody-home", {"n": 1}, timeout=5)
        assert caller._pending == {} and caller._transport._pending_replies == {}
    finally:
        await caller.stop()
        await responder.stop()
    assert await _reply_queues(caller_app) == []                                               # deleted at a graceful stop


@localstack
async def test_a_timeout_releases_the_request_a_late_answer_is_dropped_and_a_stopped_caller_is_not_an_error():
    contract, server, caller_app = _unique(), "rsp" + uuid.uuid4().hex[:8], "cal" + uuid.uuid4().hex[:8]
    release = asyncio.Event()

    async def slow(ctx):
        await release.wait()
        return {"doubled": 0}

    responder, caller = _req_bus(server, contract, answer=slow), _req_bus(caller_app, contract, ask=True)
    await responder.start()
    await caller.start()
    try:
        with pytest.raises(RequestTimeoutError):
            await caller.request(contract, server, {"n": 1}, timeout=1)
        assert caller._pending == {}
        release.set()
        await asyncio.sleep(3)                                                                 # the late answer lands in the queue (or is dropped) and nothing breaks
        assert caller._pending == {}
        release.clear()
        pending = asyncio.ensure_future(caller.request(contract, server, {"n": 2}, timeout=30))
        await asyncio.sleep(2)
        pending.cancel()
        await caller.stop()                                                                    # the caller goes away; its queue with it
        release.set()
        await asyncio.sleep(3)
        assert responder.is_ready                                                              # the answer to a queue that no longer exists was dropped, not raised
    finally:
        release.set()
        await asyncio.gather(caller.stop(), responder.stop(), return_exceptions=True)


@localstack
async def test_a_sibling_starting_never_takes_a_live_queue_and_a_deleted_queue_is_created_again():
    contract, server, caller_app = _unique(), "rsp" + uuid.uuid4().hex[:8], "cal" + uuid.uuid4().hex[:8]
    responder, first, second = _req_bus(server, contract, answer=_double), _req_bus(caller_app, contract, ask=True), _req_bus(caller_app, contract, ask=True)
    await responder.start()
    await first.start()
    try:
        assert await first.request(contract, server, {"n": 1}, timeout=20) == {"doubled": 2}
        await second.start()                                                                   # same application: its start sweeps abandoned queues, but the first one's is fresh
        assert await second.request(contract, server, {"n": 3}, timeout=20) == {"doubled": 6}
        assert len(await _reply_queues(caller_app)) == 2
        assert await first.request(contract, server, {"n": 4}, timeout=20) == {"doubled": 8}
        async with _sqs() as sqs:
            for url in await _reply_queues(caller_app):                                        # taken from under both
                await sqs.delete_queue(QueueUrl=url)
        answered = None
        for _ in range(3):
            try:
                answered = await first.request(contract, server, {"n": 5}, timeout=6)
                break
            except RequestTimeoutError:
                pass                                                                           # a reply sent while the queue was missing is lost; the next request finds it created again
        assert answered == {"doubled": 10}
    finally:
        await asyncio.gather(first.stop(), second.stop(), responder.stop(), return_exceptions=True)


@localstack
async def test_requests_cross_sdks_a_net_style_requester_gets_a_python_answer_and_a_python_requester_gets_a_net_style_answer():
    contract, server, caller_app = _unique(), "rsp" + uuid.uuid4().hex[:8], "cal" + uuid.uuid4().hex[:8]
    queue = command_queue_for("pt-", server, contract)

    def wire(message_id: str, kind: str, extra: dict[str, str], payload: dict, name: str) -> tuple[str, dict[str, str]]:
        envelope = {"messageId": message_id, "messageType": name, "contractVersion": "1.0", "timestamp": "2026-01-01T00:00:00.000Z", "source": "dotnet-app",
                    "correlationId": "net-corr", "payload": payload, **({"causationId": extra["x-in-reply-to"]} if "x-in-reply-to" in extra else {})}
        headers = {"x-message-id": message_id, "x-message-type": name, "x-contract-version": "1.0", "x-messaging-protocol-version": "1", "x-source": "dotnet-app",
                   "x-correlation-id": "net-corr", "x-message-kind": kind, **extra}
        return json.dumps(envelope), headers

    async def read(sqs, url: str, wait: int = 15) -> tuple[dict, dict]:
        deadline = time.monotonic() + wait
        while time.monotonic() < deadline:
            messages = (await sqs.receive_message(QueueUrl=url, MaxNumberOfMessages=1, WaitTimeSeconds=2, MessageAttributeNames=["All"])).get("Messages", [])
            if messages:
                await sqs.delete_message(QueueUrl=url, ReceiptHandle=messages[0]["ReceiptHandle"])
                return json.loads(messages[0]["MessageAttributes"][HEADERS_ATTRIBUTE]["StringValue"]), json.loads(messages[0]["Body"])
        raise AssertionError("nothing arrived")

    # A request written the way the .NET requester writes one (to its own per-process reply queue), answered by Python.
    responder = _req_bus(server, contract, answer=_double)
    await responder.start()
    session, request_id = uuid.uuid4().hex, str(uuid.uuid4())
    reply_name = f"pt-{escape(caller_app)}__reply__{session}"
    try:
        async with _sqs() as sqs:
            reply_url = (await sqs.create_queue(QueueName=reply_name, Attributes={"MessageRetentionPeriod": "60"}))["QueueUrl"]
            expires = time.strftime("%Y-%m-%dT%H:%M:%S", time.gmtime(time.time() + 60)) + ".000Z"
            body, headers = wire(request_id, "request", {"x-endpoint": server, "x-reply-to": f"{caller_app}._reply.{session}", "x-expires-at": expires}, {"n": 21}, contract)
            await sqs.send_message(QueueUrl=(await sqs.get_queue_url(QueueName=queue))["QueueUrl"], MessageBody=body,
                                   MessageAttributes={HEADERS_ATTRIBUTE: {"DataType": "String", "StringValue": json.dumps(headers)}})
            reply_headers, envelope = await read(sqs, reply_url)
            await sqs.delete_queue(QueueUrl=reply_url)
        assert reply_headers["x-message-kind"] == "response" and reply_headers["x-in-reply-to"] == request_id and reply_headers["x-reply-status"] == "ok"
        assert reply_headers["x-message-type"] == f"{contract}.answer" and envelope["payload"] == {"doubled": 42} and envelope["causationId"] == request_id
        assert envelope["correlationId"] == "net-corr"
    finally:
        await responder.stop()

    # A request written by Python, answered the way the .NET responder answers: a message in the caller's reply queue.
    caller = _req_bus(caller_app, contract, ask=True)
    await caller.start()
    try:
        task = asyncio.ensure_future(caller.request(contract, server, {"n": 4}, timeout=40))
        async with _sqs() as sqs:
            request_url = None
            for _ in range(20):
                with contextlib.suppress(ClientError):
                    request_url = (await sqs.get_queue_url(QueueName=queue))["QueueUrl"]
                    break
                await asyncio.sleep(0.5)
            if request_url is None:                                                            # the responder's queue was deleted with its stop: the endpoint is gone
                with pytest.raises(EndpointNotFoundError):
                    await task
                request_url = (await sqs.create_queue(QueueName=queue))["QueueUrl"]
                task = asyncio.ensure_future(caller.request(contract, server, {"n": 4}, timeout=40))
            props, envelope = await read(sqs, request_url)
            assert props["x-message-kind"] == "request" and props["x-endpoint"] == server and props["x-expires-at"].endswith("Z")
            assert props["x-reply-to"].startswith(f"{caller_app}._reply.") and envelope["payload"] == {"n": 4}
            reply_to = props["x-reply-to"]
            reply_id = str(uuid.uuid4())
            body, headers = wire(reply_id, "response", {"x-in-reply-to": props["x-message-id"], "x-reply-status": "ok"}, {"doubled": 8}, f"{contract}.answer")
            await sqs.send_message(QueueUrl=(await sqs.get_queue_url(QueueName=reply_queue_for("pt-", reply_to)))["QueueUrl"], MessageBody=body,
                                   MessageAttributes={HEADERS_ATTRIBUTE: {"DataType": "String", "StringValue": json.dumps(headers)}})
            await sqs.delete_queue(QueueUrl=request_url)
        assert await task == {"doubled": 8}
    finally:
        await caller.stop()


REAL_PREFIX = "ptsmoke-"


def _real_region() -> str:
    return os.environ.get("AWS_REGION") or os.environ.get("AWS_DEFAULT_REGION") or "us-east-1"


def _real_name(stem: str) -> tuple[str, str]:
    """A fresh run id and a contract name valid under the adapter's name rules and length limits (queue names must fit 80 characters with ``ptsmoke-`` and ``__cmd``/``__dlq``)."""
    run = uuid.uuid4().hex[:8]
    return run, f"smoke.{stem}." + "".join(chr(ord("a") + int(c, 16)) for c in run)


def _real_opts(**kw) -> AwsSnsSqsOptions:
    base = dict(region=_real_region(), name_prefix=REAL_PREFIX, provisioning_mode=TransportProvisioningMode.CREATE_IF_MISSING, wait_time_seconds=2, visibility_timeout=30.0)
    base.update(kw)
    return AwsSnsSqsOptions(**base)


def _real_bus(app: str, *, attempts: int = 5, **options) -> Messaging:
    return Messaging(app, transport=AwsSnsSqsTransport(app, _real_opts(**options)), retry_initial_delay=0.0, retry_jitter=False, max_consumer_attempts=attempts, shutdown_timeout=10.0)


async def _real_cleanup(queues: list[str], topics: list[str]) -> None:
    """Delete the named queues (and their ``__dlq`` parking queues) and topics; a name that does not exist, or one that fails, never hides the test's own result or stops the rest."""
    session = aioboto3.Session(region_name=_real_region())
    async with session.client("sns") as sns, session.client("sqs") as sqs:
        for name in queues:
            for n in (name, parking_queue_for(name)):
                with contextlib.suppress(Exception):
                    await sqs.delete_queue(QueueUrl=(await sqs.get_queue_url(QueueName=n))["QueueUrl"])
        for name in topics:
            with contextlib.suppress(Exception):
                await sns.delete_topic(TopicArn=(await sns.create_topic(Name=name))["TopicArn"])      # create_topic is idempotent: it returns the ARN of an existing topic


@real
async def test_real_aws_create_if_missing_then_events_flow_between_independent_subscribers():
    """CREATE_IF_MISSING against a real account (the default credential chain): topic, queues and subscriptions are created and events fan out. Cleaning up is the test's job."""
    run, topic = _real_name("events")
    apps = [f"pyapp{run}a", f"pyapp{run}b"]
    got: dict[str, list] = {a: [] for a in apps}

    def handler_for(app):
        async def handler(ctx):
            got[app].append(ctx.payload["text"])
        return handler

    consumers = []
    for app in apps:
        m = _real_bus(app)
        m.consumes(f"{topic}:1.0", handler_for(app), validate=False)
        consumers.append(m)
    producer = _real_bus("pyproducer")
    producer.publishes(f"{topic}:1.0", validate=False)
    try:
        for m in (*consumers, producer):
            await m.start()
        await producer.publish(topic, {"text": "real"})
        await _until(lambda: all(v == ["real"] for v in got.values()), 90)
    finally:
        for m in (producer, *consumers):
            with contextlib.suppress(Exception):
                await m.stop()
        await _real_cleanup([queue_for(REAL_PREFIX, app, topic) for app in apps], [topic_for(REAL_PREFIX, topic)])


@real
async def test_real_aws_a_command_is_unroutable_before_the_receiver_starts_and_handled_after():
    """The receiving application creates its command queue; a sender never does. Before it starts the send is ``EndpointNotFoundError``, afterwards the command is handled."""
    run, contract = _real_name("cmd")
    endpoint = f"pyrecv{run}"
    queue = command_queue_for(REAL_PREFIX, endpoint, contract)
    got: list = []

    async def handler(ctx):
        got.append(ctx.payload["text"])

    sender = _real_bus("pysender")
    sender.sends(f"{contract}:1.0", validate=False)
    receiver = _real_bus(endpoint)
    receiver.handles(f"{contract}:1.0", handler, validate=False)
    try:
        await sender.start()
        with pytest.raises(EndpointNotFoundError) as ex:
            await sender.send(contract, endpoint, {"text": "early"})
        assert classify_publish_outcome(ex.value) is PublishOutcome.UNROUTABLE and queue in str(ex.value)
        await receiver.start()
        t0 = time.monotonic()
        while True:   # a just-created SQS queue is not visible to every request at once
            try:
                await sender.send(contract, endpoint, {"text": "real"})
                break
            except EndpointNotFoundError:
                assert time.monotonic() - t0 < 60, "the queue the receiver created was not found by the sender within 60 s"
                await asyncio.sleep(1)
        print(f"command accepted {time.monotonic() - t0:.1f}s after the receiver started")
        await _until(lambda: got == ["real"], 90)
    finally:
        for m in (sender, receiver):
            with contextlib.suppress(Exception):
                await m.stop()
        await _real_cleanup([queue], [])


@real
async def test_real_aws_a_command_that_always_fails_is_parked_with_its_original_message_id():
    """A handler that always raises, with one attempt allowed, ends in the command queue's parking queue under the message id the sender used."""
    run, contract = _real_name("park")
    endpoint = f"pyrecv{run}"
    queue = command_queue_for(REAL_PREFIX, endpoint, contract)
    tries: list[int] = []

    async def handler(ctx):
        tries.append(1)
        raise RuntimeError("always")

    sender = _real_bus("pysender")
    sender.sends(f"{contract}:1.0", validate=False)
    receiver = _real_bus(endpoint, attempts=1)
    receiver.handles(f"{contract}:1.0", handler, validate=False)
    parked, sent_id = [], ""
    try:
        await receiver.start()
        await sender.start()
        sent_id = str(await sender.send(contract, endpoint, {"text": "doomed"}))
        await _until(lambda: tries and receiver.transport.stats.settled.get("fault") == 1, 90)
        session = aioboto3.Session(region_name=_real_region())
        async with session.client("sqs") as sqs:
            url = (await sqs.get_queue_url(QueueName=parking_queue_for(queue)))["QueueUrl"]
            deadline = asyncio.get_running_loop().time() + 60
            while not parked and asyncio.get_running_loop().time() < deadline:
                parked = (await sqs.receive_message(QueueUrl=url, MaxNumberOfMessages=1, WaitTimeSeconds=5, MessageAttributeNames=["All"])).get("Messages", [])
    finally:
        for m in (sender, receiver):
            with contextlib.suppress(Exception):
                await m.stop()
        await _real_cleanup([queue], [])
    assert len(tries) == 1 and len(parked) == 1
    attributes = parked[0]["MessageAttributes"]
    assert attributes[PARKED_REASON_ATTRIBUTE]["StringValue"] == "fault"
    headers = json.loads(attributes[HEADERS_ATTRIBUTE]["StringValue"])
    assert headers["x-message-id"] == sent_id and json.loads(parked[0]["Body"])["messageId"] == sent_id and headers["x-error-consumer"] == endpoint


# -- commands (PT-941), against LocalStack ------------------------------------------------------------------------------
def _cmd_bus(app: str, contract: str, handler=None, *, sender: bool = True, attempts: int = 5, inbox=None, **options) -> Messaging:
    m = Messaging(app, transport=AwsSnsSqsTransport(app, _options(**options)), retry_initial_delay=0.0, retry_jitter=False, max_consumer_attempts=attempts,
                  shutdown_timeout=5.0, inbox=inbox)
    if sender:
        m.sends(f"{contract}:1.0", validate=False)
    if handler is not None:
        m.handles(f"{contract}:1.0", handler, validate=False)
    return m


@localstack
async def test_a_command_reaches_one_worker_of_the_endpoint_and_is_never_fanned_out_as_an_event():
    contract = _unique()
    got: list[tuple[str, str]] = []
    events = []
    others = []

    def worker(n):
        async def handler(ctx):
            await asyncio.sleep(0.2)
            got.append((n, ctx.payload["text"]))
        return handler

    async def event_handler(ctx):
        events.append(ctx)

    async def other_handler(ctx):
        others.append(ctx)

    workers = [_cmd_bus("billing", contract, worker(n), sender=False) for n in ("w1", "w2", "w3")]
    bystander = _cmd_bus("other", contract, other_handler, sender=False)         # another endpoint's handler of the same contract: its own queue
    sender = _cmd_bus("producer", contract)
    watcher = _bus("watcher", contract, event_handler, publish=False)             # a subscribed event consumer of the same name: must see nothing
    for m in (*workers, bystander, sender, watcher):
        await m.start()
    try:
        for i in range(20):
            await sender.send(contract, "billing", {"text": str(i)})
        await _until(lambda: len(got) >= 20)
        await asyncio.sleep(2)
    finally:
        for m in (sender, watcher, bystander, *workers):
            await m.stop()
    assert sorted(t for _, t in got) == sorted(str(i) for i in range(20))        # each command exactly once, none lost
    assert len({n for n, _ in got}) > 1 and events == [] and others == []        # shared by workers, never an event, never another endpoint's


@localstack
async def test_a_command_keeps_its_identity_headers_and_the_wire_shape_of_the_net_adapter():
    contract = _unique()
    got = []

    async def handler(ctx):
        got.append(ctx)

    consumer = _cmd_bus("billing", contract, handler, sender=False)
    sender = _cmd_bus("producer", contract)
    await consumer.start()
    await sender.start()
    try:
        await sender.send(contract, "billing", {"text": "go"}, correlation_id="c-5")
        await _until(lambda: len(got) == 1)
        ctx = got[0]
        assert ctx.payload == {"text": "go"} and ctx.correlation_id == "c-5" and ctx.source == "producer" and ctx.headers["x-message-kind"] == "command"
        assert ctx.headers["x-endpoint"] == "billing"
        # A command written the way the .NET transport writes one (a plain SQS SendMessage with the headers attribute) is handled unchanged.
        net_id = str(uuid.uuid4())
        envelope = {"messageId": net_id, "messageType": contract, "contractVersion": "1.0", "timestamp": "2026-01-01T00:00:00.000Z", "source": "dotnet-app", "correlationId": "net-corr",
                    "payload": {"text": "from dotnet"}}
        headers = {"x-message-id": net_id, "x-message-type": contract, "x-contract-version": "1.0", "x-messaging-protocol-version": "1", "x-source": "dotnet-app",
                   "x-correlation-id": "net-corr", "x-message-kind": "command", "x-endpoint": "billing"}
        async with _Raw() as raw:
            url = (await raw.sqs.get_queue_url(QueueName=command_queue_for("pt-", "billing", contract)))["QueueUrl"]
            await raw.sqs.send_message(QueueUrl=url, MessageBody=json.dumps(envelope), MessageAttributes={HEADERS_ATTRIBUTE: {"DataType": "String", "StringValue": json.dumps(headers)}})
        await _until(lambda: len(got) == 2)
        assert str(got[1].message_id) == net_id and got[1].payload == {"text": "from dotnet"} and got[1].source == "dotnet-app"
    finally:
        await sender.stop()
        await consumer.stop()


@localstack
async def test_a_command_to_a_missing_endpoint_is_unroutable_never_created_and_never_sent_as_an_event():
    contract = _unique()
    watcher_events = []

    async def on_event(ctx):
        watcher_events.append(ctx)

    watcher = _bus("watcher", contract, on_event, publish=False)
    sender = _cmd_bus("producer", contract, provisioning_mode=TransportProvisioningMode.CREATE_IF_MISSING)
    await watcher.start()
    await sender.start()
    try:
        with pytest.raises(EndpointNotFoundError) as ex:
            await sender.send(contract, "no-such-endpoint", {"text": "x"})
        assert classify_publish_outcome(ex.value) is PublishOutcome.UNROUTABLE and command_queue_for("pt-", "no-such-endpoint", contract) in str(ex.value)
        await asyncio.sleep(2)
    finally:
        await sender.stop()
        await watcher.stop()
    assert watcher_events == []                                                   # a failed command is not an event
    async with _Raw() as raw:
        with pytest.raises(ClientError):                                          # a sender never creates the queue, even with CREATE_IF_MISSING
            await raw.sqs.get_queue_url(QueueName=command_queue_for("pt-", "no-such-endpoint", contract))


@localstack
async def test_a_command_handler_whose_queue_is_missing_fails_startup_naming_the_queue():
    contract = _unique()
    verify = dict(provisioning_mode=TransportProvisioningMode.VERIFY_EXISTING)
    ex = await _fails_to_start(_cmd_bus("billing", contract, lambda ctx: None, sender=False, **verify), TransportResourceMissingError)
    assert command_queue_for("pt-", "billing", contract) in str(ex.value)
    provision = _cmd_bus("billing", contract, lambda ctx: None, sender=False)    # CREATE_IF_MISSING by the receiving application
    await provision.start()
    await provision.stop()
    found = _cmd_bus("billing", contract, lambda ctx: None, sender=False, **verify)
    await found.start()                                                           # and now the verifying one finds it, and a sender with only VERIFY_EXISTING reaches it
    await found.stop()


@localstack
async def test_a_duplicate_command_delivery_is_suppressed_by_the_inbox_and_acceptance_is_not_handling():
    contract = _unique()
    handled = []

    async def handler(ctx):
        handled.append(ctx.payload["text"])

    provision = _cmd_bus("billing", contract, handler, sender=False, inbox=InMemoryInboxStore())
    sender = _cmd_bus("producer", contract)
    await provision.start()
    await provision.stop()                                                        # the queue exists, no worker runs
    await sender.start()
    try:
        await sender.send(contract, "billing", {"text": "waits"})                 # accepted by SQS although nobody is handling
        assert handled == []
        mid = str(uuid.uuid4())
        envelope = {"messageId": mid, "messageType": contract, "contractVersion": "1.0", "timestamp": "2026-01-01T00:00:00.000Z", "source": "producer", "payload": {"text": "twice"}}
        headers = {"x-message-id": mid, "x-message-type": contract, "x-contract-version": "1.0", "x-messaging-protocol-version": "1", "x-source": "producer",
                   "x-message-kind": "command", "x-endpoint": "billing"}
        async with _Raw() as raw:                                                 # the same message id delivered twice, as SQS Standard may
            url = (await raw.sqs.get_queue_url(QueueName=command_queue_for("pt-", "billing", contract)))["QueueUrl"]
            for _ in range(2):
                await raw.sqs.send_message(QueueUrl=url, MessageBody=json.dumps(envelope), MessageAttributes={HEADERS_ATTRIBUTE: {"DataType": "String", "StringValue": json.dumps(headers)}})
        consumer = _cmd_bus("billing", contract, handler, sender=False, inbox=InMemoryInboxStore())
        await consumer.start()
        try:
            await _until(lambda: sorted(handled) == ["twice", "waits"])
            await asyncio.sleep(2)
        finally:
            await consumer.stop()
    finally:
        await sender.stop()
    assert sorted(handled) == ["twice", "waits"]                                  # "twice" ran once


async def test_a_failed_queue_lookup_is_not_sent_not_unknown():
    class Sqs:
        async def get_queue_url(self, **kw):
            raise _error("ServiceUnavailable", 503)

    t = AwsSnsSqsTransport("app", AwsSnsSqsOptions())
    t._sns, t._sqs, t._started = object(), Sqs(), True
    with pytest.raises(TransportUnavailableError) as ex:
        await t.publish(OutboundTransportMessage(ContractIdentity.parse("a.b:1.0"), b"{}", {"x-message-id": str(uuid.uuid4())}, endpoint="billing"))
    assert classify_publish_outcome(ex.value) is PublishOutcome.NOT_SENT and t._last_problem == 0.0   # nothing was sent: no connection problem noted
