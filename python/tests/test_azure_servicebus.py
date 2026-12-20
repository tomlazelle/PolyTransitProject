"""PT-930: the Azure Service Bus event transport (docs/azure-service-bus-python.md).

The first group needs no broker. The rest run against the Service Bus **emulator** (``docker compose -f docker-compose.servicebus.yml up -d --wait``,
``POLYTRANSIT_ASB_CONNECTION_STRING``): its entities come from ``conformance/servicebus/emulator-config.json`` (topics ``conf.az00``..; subscriptions ``azapp1``..``azapp4``
with the target rule), so the adapter runs ``VERIFY_EXISTING`` without the management API, exactly how a production namespace managed by infrastructure code is used.
``test_real_namespace_*`` run only with ``POLYTRANSIT_ASB_REAL_CONNECTION_STRING`` (a disposable Standard-tier namespace with Manage rights; docs/live-cloud.md).
"""
from __future__ import annotations

import asyncio
import contextlib
import itertools
import json
import os
import subprocess
import time
import uuid
from datetime import timedelta

import pytest

pytest.importorskip("azure.servicebus")

from azure.servicebus import ServiceBusMessage  # noqa: E402
from azure.servicebus.aio import ServiceBusClient  # noqa: E402

from polytransit import (  # noqa: E402
    Contract, ContractIdentity, ContractValidationError, Messaging, PublishOutcome, PublishOutcomeUnknownError, PublishRejectedError, SchemaValidator, EndpointNotFoundError, InMemoryInboxStore,
    StartupError, TransportCapabilities, RequestFailedError, RequestFailure, RequestTimeoutError, TransportUnavailableError, TransportProvisioningMode, TransportResourceMissingError, UnsupportedTransportCapabilityError, classify_publish_outcome,
)
from polytransit.azure_servicebus import (  # noqa: E402
    AzureServiceBusOptions, AzureServiceBusTransport, command_queue_for, reply_queue_for, reply_target_for, subscription_for, target_filter, topic_for,
)
from polytransit.transport import OutboundTransportMessage  # noqa: E402

EMULATOR = os.environ.get("POLYTRANSIT_ASB_CONNECTION_STRING")
REAL = os.environ.get("POLYTRANSIT_ASB_REAL_CONNECTION_STRING")
PAUSE = os.environ.get("POLYTRANSIT_ASB_PAUSE_CMD")
UNPAUSE = os.environ.get("POLYTRANSIT_ASB_UNPAUSE_CMD")
emulator = pytest.mark.skipif(not EMULATOR, reason="needs the Service Bus emulator (POLYTRANSIT_ASB_CONNECTION_STRING, docker-compose.servicebus.yml)")
real = pytest.mark.skipif(not REAL, reason="needs a disposable real namespace (POLYTRANSIT_ASB_REAL_CONNECTION_STRING)")

SCHEMA = {"$schema": "https://json-schema.org/draft/2020-12/schema", "type": "object", "required": ["text"], "properties": {"text": {"type": "string"}},
          "additionalProperties": False}
APPS = ["azapp1", "azapp2", "azapp3", "azapp4"]   # the subscriptions the emulator configuration creates on every topic
_topics = itertools.count()


def next_topic() -> str:
    n = next(_topics)
    assert n < 40, "the emulator configuration has 40 topics; add more to conformance/servicebus/emulator-config.json"
    return f"conf.az{n:02d}"


def _options(**kw) -> AzureServiceBusOptions:
    base = dict(connection_string=EMULATOR, use_management_api=False, receive_wait=1.0, operation_timeout=10.0, max_retries=1)
    base.update(kw)
    return AzureServiceBusOptions(**base)


def _bus(app: str, topic: str, handler=None, *, validate: bool = False, publish: bool = True, retry_delay: float = 0.0, attempts: int = 5, inbox=None, **options) -> Messaging:
    m = Messaging(app, transport=AzureServiceBusTransport(app, _options(**options)), retry_initial_delay=retry_delay, retry_jitter=False, max_consumer_attempts=attempts,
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


async def _dead_letters(topic: str, app: str, wait: float = 10.0) -> list:
    async with ServiceBusClient.from_connection_string(EMULATOR) as client:
        async with client.get_subscription_receiver(topic, app, sub_queue="deadletter", max_wait_time=wait) as receiver:
            messages = await receiver.receive_messages(max_message_count=10, max_wait_time=wait)
            for message in messages:
                await receiver.complete_message(message)
            return messages


# -- no broker needed --------------------------------------------------------------------------------------------------
def test_entity_names_follow_the_net_adapter():
    assert topic_for("orders.order-submitted") == "orders.order-submitted"
    assert subscription_for("billing") == "billing"
    assert target_filter("billing") == "[x-target-application] IS NULL OR [x-target-application] = 'billing'"
    assert target_filter("o'brien") == "[x-target-application] IS NULL OR [x-target-application] = 'o''brien'"


@pytest.mark.parametrize("name", ["", "-a", "a-", "a b", "a" * 261, "a/"])
def test_a_contract_name_that_cannot_be_a_topic_is_named_in_the_error(name):
    with pytest.raises(ValueError, match="topic name"):
        topic_for(name)


@pytest.mark.parametrize("name", ["", "a/b", "-a", "a" * 51, "a b"])
def test_an_application_name_that_cannot_be_a_subscription_is_named_in_the_error(name):
    with pytest.raises(ValueError, match="subscription name"):
        subscription_for(name)


@pytest.mark.parametrize("kw, message", [
    ({}, "exactly one"),
    ({"connection_string": "x", "fully_qualified_namespace": "y"}, "exactly one"),
    ({"fully_qualified_namespace": "ns.servicebus.windows.net"}, "needs a credential"),
    ({"connection_string": "x", "credential": object()}, "only used with"),
    ({"connection_string": "x", "provisioning_mode": TransportProvisioningMode.CREATE_IF_MISSING, "use_management_api": False}, "needs the management API"),
    ({"connection_string": "x", "max_concurrent_calls": 0}, "max_concurrent_calls"),
    ({"connection_string": "x", "prefetch_count": -1}, "prefetch_count"),
    ({"connection_string": "x", "lock_duration": 1}, "lock_duration"),
    ({"connection_string": "x", "max_delivery_count": 0}, "max_delivery_count"),
    ({"connection_string": "x", "operation_timeout": 0}, "operation_timeout"),
    ({"connection_string": "x", "max_retries": -1}, "max_retries"),
])
def test_options_that_cannot_work_fail_before_any_connection(kw, message):
    with pytest.raises(ValueError, match=message):
        AzureServiceBusTransport("app", AzureServiceBusOptions(**kw))


def test_the_default_mode_creates_nothing():
    assert AzureServiceBusOptions(connection_string="x").provisioning_mode is TransportProvisioningMode.VERIFY_EXISTING


def test_capabilities_are_events_commands_and_requests_and_notifications_fail_when_declared():
    t = AzureServiceBusTransport("app", AzureServiceBusOptions(connection_string="x"))
    assert t.provider == "azure-service-bus"
    for capability in (TransportCapabilities.EVENTS, TransportCapabilities.CONSUMING, TransportCapabilities.COMMANDS, TransportCapabilities.REQUEST_REPLY,
                       TransportCapabilities.EVENT_ROUTE_PROVISIONING, TransportCapabilities.CREATES_RESOURCES, TransportCapabilities.PREPROVISIONED_RESOURCES):
        assert capability in t.capabilities
    assert TransportCapabilities.NOTIFICATIONS in t.capabilities   # a listener of their own, per process (test_azure_servicebus_notifications.py)
    for capability in (TransportCapabilities.DELAYED_DELIVERY, TransportCapabilities.UNROUTABLE_DETECTION):
        assert capability not in t.capabilities
    m = Messaging("app", transport=t)
    m.sends("scratch.do:1.0", validate=False)                                     # commands are supported now
    m.requests("a.ask:1.0", "a.answer:1.0", validate=False)                       # so are requests (docs/request-response-cloud-design.md)


def test_reply_queue_names_follow_the_net_adapter():
    assert reply_queue_for("azapp1") == "azapp1._reply"
    sid = "0123456789abcdef0123456789abcdef"
    assert reply_target_for(f"azapp1._reply.{sid}") == ("azapp1._reply", sid)
    assert reply_target_for(f"my.app-1._reply.{sid}") == ("my.app-1._reply", sid)
    for bad in ("", "azapp1._reply", "azapp1._reply.ABCDEF0123456789ABCDEF0123456789", f"azapp1.cmd.{sid}", f"amq.x._reply.{sid}", f"/{sid}", None, 5):
        with pytest.raises(ValueError):
            reply_target_for(bad)
    for application in ("", "-a", "a b", "a" * 300):
        with pytest.raises(ValueError, match="reply queue"):
            AzureServiceBusTransport("x", AzureServiceBusOptions(connection_string="x")).validate_reply_owner(application)


def test_command_queue_names_follow_the_net_adapter():
    assert command_queue_for("billing", "orders.cancel-order") == "billing/orders.cancel-order._command"
    assert command_queue_for("a.b", "c") != command_queue_for("a", "b.c")        # an endpoint cannot contain '/', so two pairs never share a queue
    with pytest.raises(ValueError, match="queue name"):
        command_queue_for("x" * 300, "c")


def test_without_the_management_api_the_transport_does_not_claim_to_create_resources():
    t = AzureServiceBusTransport("app", AzureServiceBusOptions(connection_string="x", use_management_api=False))
    assert TransportCapabilities.CREATES_RESOURCES not in t.capabilities


def test_the_consumer_name_is_the_one_every_sdk_keys_its_inbox_on():
    t = AzureServiceBusTransport("billing", AzureServiceBusOptions(connection_string="x"))
    assert t.consumer_name(ContractIdentity.parse("orders.order-submitted:1.0"), False) == "billing.orders.order-submitted"
    assert t.consumer_name(ContractIdentity.parse("orders.cancel-order:1.0"), True) == "billing.orders.cancel-order._command"


def test_a_missing_resource_is_not_sent_and_a_rejection_is_not():
    assert classify_publish_outcome(TransportResourceMissingError("t")) is PublishOutcome.NOT_SENT
    assert classify_publish_outcome(PublishRejectedError("x")) is PublishOutcome.REJECTED
    assert classify_publish_outcome(PublishOutcomeUnknownError("x")) is PublishOutcome.UNKNOWN


async def test_a_name_that_can_never_be_a_topic_is_rejected_not_retried_as_a_missing_resource():
    t = AzureServiceBusTransport("app", AzureServiceBusOptions(connection_string="x"))
    t._client, t._started = object(), True   # started, no broker needed: the name is refused before anything is sent
    message = OutboundTransportMessage(ContractIdentity.parse(("a." * 130) + "a:1.0"), b"{}", {"x-message-id": str(uuid.uuid4())})
    with pytest.raises(PublishRejectedError, match="topic name") as ex:
        await t.publish(message)
    assert classify_publish_outcome(ex.value) is PublishOutcome.REJECTED


class _FakeAdmin:
    """A management client whose topic operations are refused for lack of rights (a Send-only identity)."""

    def __init__(self, status: int = 403):
        from azure.core.exceptions import HttpResponseError
        self.error = HttpResponseError(message="forbidden")
        self.error.status_code = status
        self.deleted: list[tuple] = []
        self.rule_error: Exception | None = None

    async def get_topic(self, name):
        raise self.error

    async def create_topic(self, name):
        raise self.error

    async def create_subscription(self, *a, **kw):
        return None

    async def create_rule(self, *a, **kw):
        if self.rule_error:
            raise self.rule_error

    async def delete_rule(self, *a, **kw):
        return None

    async def delete_subscription(self, *a):
        self.deleted.append(a)


async def test_a_send_only_publisher_is_not_stopped_by_the_topic_check():
    t = AzureServiceBusTransport("app", AzureServiceBusOptions(connection_string="x"))
    t._client, t._admin = object(), _FakeAdmin()
    await t.ensure_event_route(ContractIdentity.parse("a.b:1.0"))          # cannot verify: carries on, the first publish names a missing topic


class _AuthRefusingSender:
    """A sender whose link the service refuses the way a real namespace refuses a missing entity: as an authentication error."""

    async def send_messages(self, *a, **kw):
        from azure.servicebus.exceptions import ServiceBusAuthenticationError
        raise ServiceBusAuthenticationError(message="Error condition: amqp:client-error")

    async def close(self):
        return None


class _ExistenceAdmin:
    """Answers the existence check: missing (ResourceNotFoundError), present, or failing."""

    def __init__(self, answer):
        self.answer = answer

    async def _ask(self, name):
        from azure.core.exceptions import ResourceNotFoundError
        if self.answer == "missing":
            raise ResourceNotFoundError("gone")
        if self.answer == "hang":
            await asyncio.sleep(60)
        if self.answer == "error":
            raise RuntimeError("management is down")
        return object()

    get_queue = _ask
    get_topic = _ask


async def _auth_refused_publish(answer, *, command: bool, admin: bool = True):
    t = AzureServiceBusTransport("app", AzureServiceBusOptions(connection_string="x", operation_timeout=0.2))
    t._client, t._started = object(), True
    t._admin = _ExistenceAdmin(answer) if admin else None
    key = ("q:" if command else "t:") + ("app/a.b._command" if command else "a.b")
    t._senders[key] = _AuthRefusingSender()
    message = OutboundTransportMessage(ContractIdentity.parse("a.b:1.0"), b"{}", {"x-message-id": str(uuid.uuid4())}, "app" if command else None)
    await t.publish(message)


async def test_an_auth_error_for_a_missing_command_queue_is_endpoint_not_found_when_the_management_api_confirms():
    with pytest.raises(EndpointNotFoundError):
        await _auth_refused_publish("missing", command=True)


async def test_an_auth_error_for_a_missing_topic_is_resource_missing_when_the_management_api_confirms():
    with pytest.raises(TransportResourceMissingError):
        await _auth_refused_publish("missing", command=False)


@pytest.mark.parametrize("answer,admin", [("present", True), ("error", True), ("hang", True), ("present", False)])
async def test_an_auth_error_stays_a_refusal_when_the_entity_exists_or_cannot_be_checked(answer, admin):
    for command in (True, False):
        with pytest.raises(PublishRejectedError):
            await _auth_refused_publish(answer, command=command, admin=admin)


async def test_create_if_missing_without_manage_rights_names_the_problem():
    t = AzureServiceBusTransport("app", AzureServiceBusOptions(connection_string="x", provisioning_mode=TransportProvisioningMode.CREATE_IF_MISSING))
    t._client, t._admin = object(), _FakeAdmin()
    with pytest.raises(TransportResourceMissingError, match="Manage"):
        await t.ensure_event_route(ContractIdentity.parse("a.b:1.0"))


async def test_a_subscription_whose_rule_could_not_be_created_is_removed_so_the_next_start_retries():
    t = AzureServiceBusTransport("app", AzureServiceBusOptions(connection_string="x", provisioning_mode=TransportProvisioningMode.CREATE_IF_MISSING))
    admin = _FakeAdmin()
    admin.rule_error = RuntimeError("503")
    admin.create_topic = lambda name: _done()
    t._client, t._admin = object(), admin
    with pytest.raises(RuntimeError):
        await t._ensure_subscription("a.b", "app")
    assert admin.deleted == [("a.b", "app")]


async def _done():
    return None


async def test_a_time_to_live_becomes_the_message_time_to_live():
    sent = []

    class Sender:
        async def send_messages(self, message, timeout=None):
            sent.append(message)

    t = AzureServiceBusTransport("app", AzureServiceBusOptions(connection_string="x"))
    t._client, t._started = object(), True
    t._senders["t:a.b"] = Sender()
    await t.publish(OutboundTransportMessage(ContractIdentity.parse("a.b:1.0"), b"{}", {"x-message-id": str(uuid.uuid4())}, ttl_seconds=30))
    assert sent[0].time_to_live.total_seconds() == 30


async def test_publishing_before_start_is_not_sent():
    t = AzureServiceBusTransport("app", AzureServiceBusOptions(connection_string="x"))
    message = OutboundTransportMessage(ContractIdentity.parse("a.b:1.0"), b"{}", {"x-message-id": str(uuid.uuid4())})
    with pytest.raises(TransportUnavailableError):
        await t.publish(message)
    assert not t.is_ready


async def test_an_unreachable_namespace_fails_a_consumer_startup_with_a_transient_cause_and_a_publish_is_unknown():
    cs = "Endpoint=sb://127.0.0.1:1;SharedAccessKeyName=k;SharedAccessKey=v;UseDevelopmentEmulator=true;"
    t = AzureServiceBusTransport("app", AzureServiceBusOptions(connection_string=cs, use_management_api=False, max_retries=0, operation_timeout=3.0))
    m = Messaging("app", transport=t)
    m.consumes("a.b:1.0", lambda ctx: None, validate=False)
    with pytest.raises(StartupError) as ex:
        await m.start()
    assert t.is_transient(ex.value.__cause__) and not t.is_ready
    p = Messaging("app", transport=AzureServiceBusTransport("app", AzureServiceBusOptions(connection_string=cs, use_management_api=False, max_retries=0, operation_timeout=3.0)))
    p.publishes("a.b:1.0", validate=False)
    await p.start()                                      # the SDK connects on first use: a publisher starts, and its first publish says what happened
    try:
        with pytest.raises(PublishOutcomeUnknownError):
            await p.publish("a.b", {"text": "x"})
        assert not p.transport.is_ready
    finally:
        await p.stop()


# -- against the emulator ----------------------------------------------------------------------------------------------
@emulator
async def test_every_subscribed_application_gets_one_copy_with_the_envelope_intact():
    topic = next_topic()
    got: dict[str, list] = {a: [] for a in APPS[:3]}

    def handler_for(app):
        async def handler(ctx):
            got[app].append(ctx)
        return handler

    consumers = [_bus(app, topic, handler_for(app), publish=False) for app in got]
    producer = _bus("azproducer", topic)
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
    assert all(c.source == "azproducer" for c in contexts)


@emulator
async def test_workers_of_one_application_share_the_work():
    topic = next_topic()
    got: list[tuple[int, str]] = []

    def worker(n):
        async def handler(ctx):
            await asyncio.sleep(0.05)
            got.append((n, ctx.payload["text"]))
        return handler

    workers = [_bus("azapp1", topic, worker(n), publish=False) for n in (1, 2, 3)]
    producer = _bus("azproducer", topic)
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


@emulator
async def test_the_wire_format_is_the_one_the_net_adapter_writes_and_reads():
    topic = next_topic()
    got = []

    async def handler(ctx):
        got.append(ctx)

    consumer = _bus("azapp1", topic, handler, publish=False)
    producer = _bus("azproducer", topic)
    await consumer.start()
    await producer.start()
    try:
        await producer.publish(topic, {"text": "from python"}, correlation_id="c-9")
        await _until(lambda: len(got) == 1)
        # What a raw receiver of another SDK sees on a second subscription: the broker id, content type, correlation id and every header as an application property.
        async with ServiceBusClient.from_connection_string(EMULATOR) as client:
            async with client.get_subscription_receiver(topic, "azapp2", max_wait_time=10) as receiver:
                (raw,) = await receiver.receive_messages(max_message_count=1, max_wait_time=10)
                await receiver.complete_message(raw)
        props = {(k.decode() if isinstance(k, bytes) else k): (v.decode() if isinstance(v, bytes) else v) for k, v in raw.application_properties.items()}
        assert raw.message_id == props["x-message-id"] == str(got[0].message_id)
        assert raw.content_type == "application/json" and raw.correlation_id == "c-9"
        assert props["x-message-type"] == topic and props["x-contract-version"] == "1.0" and props["x-source"] == "azproducer" and props["x-correlation-id"] == "c-9"
        assert json.loads(b"".join(bytes(s) for s in raw.body))["payload"] == {"text": "from python"}

        # A message written the way the .NET transport writes one (broker id = x-message-id, every header an application property) is consumed unchanged.
        net_id = str(uuid.uuid4())
        envelope = {"messageId": net_id, "messageType": topic, "contractVersion": "1.0", "timestamp": "2026-01-01T00:00:00.000Z", "source": "dotnet-app", "correlationId": "net-corr",
                    "payload": {"text": "from dotnet"}}
        headers = {"x-message-id": net_id, "x-message-type": topic, "x-contract-version": "1.0", "x-messaging-protocol-version": "1", "x-source": "dotnet-app",
                   "x-correlation-id": "net-corr"}
        async with ServiceBusClient.from_connection_string(EMULATOR) as client:
            async with client.get_topic_sender(topic) as sender:
                await sender.send_messages(ServiceBusMessage(json.dumps(envelope), content_type="application/json", message_id=net_id, correlation_id="net-corr",
                                                             application_properties=headers))
        await _until(lambda: len(got) == 2)
        assert str(got[1].message_id) == net_id and got[1].payload == {"text": "from dotnet"} and got[1].source == "dotnet-app" and got[1].correlation_id == "net-corr"
    finally:
        await producer.stop()
        await consumer.stop()


@emulator
async def test_a_payload_that_breaks_the_contract_is_refused_before_anything_is_sent_and_a_bad_message_is_dead_lettered():
    topic = next_topic()
    got = []

    async def handler(ctx):
        got.append(ctx)

    consumer = _bus("azapp1", topic, handler, publish=False, validate=True)
    producer = _bus("azproducer", topic, validate=True)
    await consumer.start()
    await producer.start()
    try:
        with pytest.raises(ContractValidationError):
            await producer.publish(topic, {"unexpected": 1})
        # A producer that does not validate (or another SDK) sends a message that breaks the schema: the consumer parks it, it never reaches the handler.
        lax = _bus("azlax", topic)
        await lax.start()
        try:
            await lax.publish(topic, {"unexpected": 1})
        finally:
            await lax.stop()
        await asyncio.sleep(4)
    finally:
        await producer.stop()
        await consumer.stop()
    assert got == []
    parked = await _dead_letters(topic, "azapp1")
    assert [m.dead_letter_reason for m in parked] == ["invalid"]
    assert "validation" in (parked[0].dead_letter_error_description or "").lower()


@emulator
async def test_a_missing_subscription_fails_startup_naming_it_and_nothing_is_created():
    topic = next_topic()
    consumer = _bus("no-such-app", topic, lambda ctx: None, publish=False)
    with pytest.raises(TransportResourceMissingError) as ex:
        await consumer.start()
    assert f"{topic}/no-such-app" in str(ex.value) and "polytransit-target" in str(ex.value)


@emulator
async def test_a_missing_topic_is_reported_not_sent_and_never_created():
    topic = "conf.nosuchtopic"
    producer = _bus("azproducer", topic)
    await producer.start()
    try:
        with pytest.raises(TransportResourceMissingError) as ex:
            await producer.publish(topic, {"text": "x"})
        assert classify_publish_outcome(ex.value) is PublishOutcome.NOT_SENT and topic in str(ex.value)
    finally:
        await producer.stop()


@emulator
async def test_a_failing_handler_is_retried_with_the_attempt_counted_then_succeeds():
    topic = next_topic()
    attempts: list[str] = []

    async def handler(ctx):
        attempts.append(ctx.headers.get("x-retry-count", "0"))
        if len(attempts) < 3:
            raise RuntimeError("boom")

    consumer = _bus("azapp1", topic, handler, publish=False)
    producer = _bus("azproducer", topic)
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


@emulator
async def test_a_message_that_keeps_failing_is_dead_lettered_with_the_fault_reason_only_for_that_application():
    topic = next_topic()
    seen: dict[str, int] = {"azapp1": 0, "azapp2": 0}

    async def failing(ctx):
        seen["azapp1"] += 1
        raise RuntimeError("always")

    async def healthy(ctx):
        seen["azapp2"] += 1

    failing_app = _bus("azapp1", topic, failing, publish=False, attempts=2)
    healthy_app = _bus("azapp2", topic, healthy, publish=False)
    producer = _bus("azproducer", topic)
    for m in (failing_app, healthy_app, producer):
        await m.start()
    try:
        await producer.publish(topic, {"text": "x"})
        await _until(lambda: seen["azapp1"] == 2 and seen["azapp2"] >= 1)
        await asyncio.sleep(2)
    finally:
        for m in (producer, healthy_app, failing_app):
            await m.stop()
    assert seen == {"azapp1": 2, "azapp2": 1}                    # the retry copy was addressed to the failing application only
    parked = await _dead_letters(topic, "azapp1")
    assert [m.dead_letter_reason for m in parked] == ["fault"]
    assert await _dead_letters(topic, "azapp2", wait=3) == []


_commands = itertools.count()


def next_command() -> str:
    n = next(_commands)
    assert n < 8, "the emulator configuration has 8 command queues; add more to conformance/servicebus/emulator-config.json"
    return f"conf.cmd{n}"


def _cmd_bus(app: str, contract: str, handler=None, *, sender: bool = True, attempts: int = 5, inbox=None, **options) -> Messaging:
    m = Messaging(app, transport=AzureServiceBusTransport(app, _options(**options)), retry_initial_delay=0.0, retry_jitter=False, max_consumer_attempts=attempts,
                  shutdown_timeout=5.0, inbox=inbox)
    if sender:
        m.sends(f"{contract}:1.0", validate=False)
    if handler is not None:
        m.handles(f"{contract}:1.0", handler, validate=False)
    return m


async def _raw_queue(queue: str, *, dead_letter: bool = False, wait: float = 10.0, connection_string: str | None = None) -> list:
    async with ServiceBusClient.from_connection_string(connection_string or EMULATOR) as client:
        async with client.get_queue_receiver(queue, sub_queue="deadletter" if dead_letter else None, max_wait_time=wait) as receiver:
            messages = await receiver.receive_messages(max_message_count=10, max_wait_time=wait)
            for message in messages:
                await receiver.complete_message(message)
            return messages


@emulator
async def test_a_command_reaches_one_worker_of_the_endpoint_and_is_never_fanned_out_as_an_event():
    contract = next_command()
    got: list[tuple[int, str]] = []

    def worker(n):
        async def handler(ctx):
            await asyncio.sleep(0.05)
            got.append((n, ctx.payload["text"]))
        return handler

    workers = [_cmd_bus("azapp1", contract, worker(n), sender=False) for n in (1, 2, 3)]
    sender = _cmd_bus("azproducer", contract)
    for m in (*workers, sender):
        await m.start()
    try:
        for i in range(20):
            await sender.send(contract, "azapp1", {"text": str(i)}, correlation_id="c-cmd")
        await _until(lambda: len(got) >= 20)
        await asyncio.sleep(2)
    finally:
        for m in (sender, *workers):
            await m.stop()
    assert sorted(t for _, t in got) == sorted(str(i) for i in range(20))        # each command once: competing workers, no duplicates, none lost
    assert len({n for n, _ in got}) > 1


@emulator
async def test_a_command_keeps_its_identity_headers_and_the_wire_shape_of_the_net_adapter():
    contract = next_command()
    queue = command_queue_for("azapp1", contract)
    sender = _cmd_bus("azproducer", contract)
    await sender.start()
    try:
        # Accepted means the broker holds it, whether or not a worker is running: nothing handles it yet.
        sent_id = await sender.send(contract, "azapp1", {"text": "wait for me"}, correlation_id="c-7")
    finally:
        await sender.stop()
    async with ServiceBusClient.from_connection_string(EMULATOR) as client:
        async with client.get_queue_receiver(queue, max_wait_time=10) as receiver:
            (raw,) = await receiver.receive_messages(max_message_count=1, max_wait_time=10)
            props = {(k.decode() if isinstance(k, bytes) else k): (v.decode() if isinstance(v, bytes) else v) for k, v in raw.application_properties.items()}
            body = b"".join(bytes(s) for s in raw.body)
            await receiver.abandon_message(raw)                                    # put it back: a worker may still take it
    assert raw.message_id == props["x-message-id"] == str(sent_id) and raw.content_type == "application/json" and raw.correlation_id == "c-7"
    assert props["x-message-kind"] == "command" and props["x-endpoint"] == "azapp1" and props["x-message-type"] == contract and props["x-source"] == "azproducer"

    got = []

    async def handler(ctx):
        got.append(ctx)

    worker = _cmd_bus("azapp1", contract, handler, sender=False)
    await worker.start()
    try:
        await _until(lambda: len(got) == 1)                                        # handled later, by a worker that started after the send
        # A command written the way the .NET transport writes one is handled unchanged.
        net_id = str(uuid.uuid4())
        envelope = {**json.loads(body), "messageId": net_id, "source": "dotnet-app", "correlationId": "net-corr"}
        headers = {**props, "x-message-id": net_id, "x-source": "dotnet-app", "x-correlation-id": "net-corr"}
        async with ServiceBusClient.from_connection_string(EMULATOR) as client:
            async with client.get_queue_sender(queue) as raw_sender:
                await raw_sender.send_messages(ServiceBusMessage(json.dumps(envelope), content_type="application/json", message_id=net_id, correlation_id="net-corr",
                                                                 application_properties=headers))
        await _until(lambda: len(got) == 2)
    finally:
        await worker.stop()
    assert str(got[0].message_id) == str(sent_id) and got[0].correlation_id == "c-7" and got[0].payload == {"text": "wait for me"}
    assert str(got[1].message_id) == net_id and got[1].source == "dotnet-app" and got[1].correlation_id == "net-corr"


# -- request / response (docs/request-response-cloud-design.md) -------------------------------------------------------
# azapp2 asks, azapp1 answers: the emulator has the session-enabled queues azapp1._reply and azapp2._reply, and the command queues azapp1/conf.cmd5..7._command left
# by the command tests (each used once here, so a fresh emulator per run).
_REQ = {"n": 21}


def _req_bus(app: str, contract: str, *, ask: bool = False, answer=None, timeout_retries: int = 1, **options) -> Messaging:
    m = Messaging(app, transport=AzureServiceBusTransport(app, _options(**options)), retry_initial_delay=0.0, retry_jitter=False, max_consumer_attempts=timeout_retries,
                  shutdown_timeout=5.0)
    if ask:
        m.requests(f"{contract}:1.0", f"{contract}.answer:1.0", validate=False)
    if answer is not None:
        m.responds(f"{contract}:1.0", f"{contract}.answer:1.0", answer, validate=False)
    return m


async def _raw_reply_session(session_id: str, wait: float = 10.0) -> list:
    async with ServiceBusClient.from_connection_string(EMULATOR) as client:
        async with client.get_queue_receiver("azapp2._reply", session_id=session_id, max_wait_time=wait) as receiver:
            messages = await receiver.receive_messages(max_message_count=10, max_wait_time=wait)
            for message in messages:
                await receiver.complete_message(message)
            return messages


@emulator
async def test_a_request_gets_its_answer_only_the_asking_process_hears_it_and_a_stopped_caller_is_not_an_error():
    contract = next_command()
    seen = []

    async def answer(ctx):
        seen.append(ctx)
        if ctx.payload.get("reject"):
            raise RequestFailure("not-allowed", "nope")
        return {"doubled": ctx.payload["n"] * 2}

    responder = _req_bus("azapp1", contract, answer=answer)
    asker, twin = _req_bus("azapp2", contract, ask=True), _req_bus("azapp2", contract, ask=True)
    await responder.start()
    await asker.start()
    await twin.start()
    try:
        assert await asker.request(contract, "azapp1", {"n": 21}, correlation_id="c-ask", timeout=15) == {"doubled": 42}
        h = seen[0].headers
        assert h["x-message-kind"] == "request" and h["x-endpoint"] == "azapp1" and h["x-expires-at"].endswith("Z") and seen[0].correlation_id == "c-ask"
        assert h["x-reply-to"].startswith("azapp2._reply.") and h["x-reply-to"] == asker._reply_queue and asker._reply_queue != twin._reply_queue
        with pytest.raises(RequestFailedError) as failed:
            await asker.request(contract, "azapp1", {"n": 1, "reject": True}, timeout=15)
        assert failed.value.code == "not-allowed" and len(seen) == 2                      # a deliberate rejection is not retried
        # two processes of one application each ask at the same time: each gets its own answers
        mine = await asyncio.gather(*(asker.request(contract, "azapp1", {"n": n}, timeout=20) for n in range(1, 6)),
                                    *(twin.request(contract, "azapp1", {"n": n}, timeout=20) for n in range(11, 16)))
        assert mine == [{"doubled": n * 2} for n in [*range(1, 6), *range(11, 16)]]
        # the caller stops while the responder is still working: the answer is left in a session nobody holds and expires; the responder is not harmed
        release = asyncio.Event()

        async def slow(ctx):
            await release.wait()
            return {"doubled": 0}

        await responder.stop()
        responder = _req_bus("azapp1", contract, answer=slow)
        await responder.start()
        gone_session = twin._reply_queue.rsplit(".", 1)[1]
        pending = asyncio.ensure_future(twin.request(contract, "azapp1", {"n": 1}, timeout=30))
        await asyncio.sleep(1)
        pending.cancel()
        await twin.stop()
        release.set()
        await asyncio.sleep(2)
        assert responder.is_ready
        orphan = await _raw_reply_session(gone_session, wait=3)
        assert len(orphan) == 1 and orphan[0].application_properties[b"x-message-kind"] == b"response"
    finally:
        await asyncio.gather(responder.stop(), asker.stop(), twin.stop(), return_exceptions=True)


@emulator
async def test_a_request_that_times_out_is_released_and_its_late_answer_is_dropped():
    contract = next_command()
    release = asyncio.Event()

    async def slow(ctx):
        await release.wait()
        return {"doubled": 0}

    responder, asker = _req_bus("azapp1", contract, answer=slow), _req_bus("azapp2", contract, ask=True)
    await responder.start()
    await asker.start()
    try:
        with pytest.raises(RequestTimeoutError):
            await asker.request(contract, "azapp1", _REQ, timeout=1)
        assert asker._pending == {}
        release.set()
        await asyncio.sleep(2)                                                          # the late answer arrives and is dropped
        assert asker._pending == {}
        with pytest.raises(EndpointNotFoundError):                                      # an endpoint nobody provisioned: reported, never created
            await asker.request(contract, "nobody", _REQ, timeout=5)
        assert await asker.request(contract, "azapp1", _REQ, timeout=15) == {"doubled": 0}   # still usable
    finally:
        release.set()
        await asyncio.gather(responder.stop(), asker.stop(), return_exceptions=True)


def _raw_wire(contract: str, message_id: str, kind: str, extra: dict[str, str], payload: dict, name: str, source: str) -> tuple[bytes, dict[str, str]]:
    """What the .NET transport writes for a request or a response: the envelope as the body and every header as an application property."""
    envelope = {"messageId": message_id, "messageType": name, "contractVersion": "1.0", "timestamp": "2026-01-01T00:00:00.000Z", "source": source,
                "correlationId": "net-corr", "payload": payload, **({"causationId": extra["x-in-reply-to"]} if "x-in-reply-to" in extra else {})}
    headers = {"x-message-id": message_id, "x-message-type": name, "x-contract-version": "1.0", "x-messaging-protocol-version": "1", "x-source": source,
               "x-correlation-id": "net-corr", "x-message-kind": kind, **extra}
    return json.dumps(envelope).encode(), headers


@emulator
async def test_requests_cross_sdks_a_net_style_requester_gets_a_python_answer_and_a_python_requester_gets_a_net_style_answer():
    contract = next_command()
    queue = command_queue_for("azapp1", contract)

    # A request written the way the .NET requester writes one, answered by Python.
    async def answer(ctx):
        return {"doubled": ctx.payload["n"] * 2}

    responder = _req_bus("azapp1", contract, answer=answer)
    await responder.start()
    session, request_id = uuid.uuid4().hex, str(uuid.uuid4())
    try:
        expires = time.strftime("%Y-%m-%dT%H:%M:%S", time.gmtime(time.time() + 60)) + ".000Z"
        body, headers = _raw_wire(contract, request_id, "request", {"x-endpoint": "azapp1", "x-reply-to": f"azapp2._reply.{session}", "x-expires-at": expires}, {"n": 21}, contract, "dotnet-app")
        async with ServiceBusClient.from_connection_string(EMULATOR) as client:
            async with client.get_queue_sender(queue) as sender:
                await sender.send_messages(ServiceBusMessage(body, content_type="application/json", message_id=request_id, correlation_id="net-corr", application_properties=headers,
                                                             time_to_live=timedelta(seconds=60)))
        (reply,) = await _raw_reply_session(session)
        props = {(k.decode() if isinstance(k, bytes) else k): (v.decode() if isinstance(v, bytes) else v) for k, v in reply.application_properties.items()}
        assert props["x-message-kind"] == "response" and props["x-in-reply-to"] == request_id and props["x-reply-status"] == "ok" and props["x-message-type"] == f"{contract}.answer"
        assert reply.session_id == session and reply.content_type == "application/json" and reply.message_id == props["x-message-id"]
        envelope = json.loads(b"".join(bytes(s) for s in reply.body))
        assert envelope["payload"] == {"doubled": 42} and envelope["causationId"] == request_id and envelope["correlationId"] == "net-corr"
    finally:
        await responder.stop()

    # A request written by Python, answered the way the .NET responder answers: the reply is a message in the caller's session.
    asker = _req_bus("azapp2", contract, ask=True)
    await asker.start()
    try:
        task = asyncio.ensure_future(asker.request(contract, "azapp1", {"n": 4}, timeout=30))
        async with ServiceBusClient.from_connection_string(EMULATOR) as client:
            async with client.get_queue_receiver(queue, max_wait_time=15) as receiver:
                (raw,) = await receiver.receive_messages(max_message_count=1, max_wait_time=15)
                await receiver.complete_message(raw)
            props = {(k.decode() if isinstance(k, bytes) else k): (v.decode() if isinstance(v, bytes) else v) for k, v in raw.application_properties.items()}
            assert props["x-message-kind"] == "request" and props["x-endpoint"] == "azapp1" and props["x-reply-to"].startswith("azapp2._reply.") and props["x-expires-at"].endswith("Z")
            assert raw.time_to_live <= timedelta(seconds=30) and raw.message_id == props["x-message-id"]
            reply_id = str(uuid.uuid4())
            body, headers = _raw_wire(contract, reply_id, "response", {"x-in-reply-to": props["x-message-id"], "x-reply-status": "ok"}, {"doubled": 8}, f"{contract}.answer", "dotnet-app")
            async with client.get_queue_sender(command_reply := "azapp2._reply") as sender:
                await sender.send_messages(ServiceBusMessage(body, content_type="application/json", message_id=reply_id, session_id=props["x-reply-to"].rsplit(".", 1)[1],
                                                             application_properties=headers, time_to_live=timedelta(minutes=1)))
        assert command_reply == "azapp2._reply"
        assert await task == {"doubled": 8}
    finally:
        await asker.stop()



@emulator
async def test_a_command_to_a_missing_endpoint_is_reported_unroutable_never_created_and_never_sent_as_an_event():
    topic = next_topic()                                                          # an EVENT topic with this contract name exists, with a subscriber
    seen = []

    async def subscriber(ctx):
        seen.append(ctx)

    listener = _bus("azapp1", topic, subscriber, publish=False)
    sender = _cmd_bus("azproducer", topic)
    await listener.start()
    await sender.start()
    try:
        with pytest.raises(EndpointNotFoundError) as ex:
            await sender.send(topic, "azapp1", {"text": "x"})                    # but no command queue azapp1/<contract>._command
        assert classify_publish_outcome(ex.value) is PublishOutcome.UNROUTABLE and ex.value.endpoint == "azapp1"
        with pytest.raises(EndpointNotFoundError):
            await sender.send(topic, "typo-endpoint", {"text": "x"})
        await asyncio.sleep(3)
    finally:
        await sender.stop()
        await listener.stop()
    assert seen == []                                                             # the event subscribers never saw the command


@emulator
async def test_a_command_handler_whose_queue_is_missing_fails_startup_naming_the_queue():
    contract = "conf.nosuchcommand"
    worker = _cmd_bus("azapp1", contract, lambda ctx: None, sender=False)
    with pytest.raises(TransportResourceMissingError) as ex:
        await worker.start()
    assert command_queue_for("azapp1", contract) in str(ex.value)


@emulator
async def test_a_duplicate_command_delivery_is_suppressed_by_the_inbox():
    contract = next_command()
    runs = []

    async def handler(ctx):
        runs.append(ctx.payload["text"])

    worker = _cmd_bus("azapp1", contract, handler, sender=False, inbox=InMemoryInboxStore())
    sender = _cmd_bus("azproducer", contract)
    await worker.start()
    await sender.start()
    try:
        # The same message id arrives twice (a publisher retry after an unknown outcome, or a redelivery): the broker delivers both, the handler runs once.
        prepared = sender.prepare_command(contract, "azapp1", {"text": "once"})
        await sender.transport.publish(prepared)
        await sender.transport.publish(prepared)
        await _until(lambda: len(runs) >= 1)
        await asyncio.sleep(3)
    finally:
        await sender.stop()
        await worker.stop()
    assert runs == ["once"]


@emulator
async def test_a_failing_command_is_retried_on_the_queue_then_dead_lettered_with_the_fault_reason():
    contract = next_command()
    attempts = []

    async def failing(ctx):
        attempts.append(ctx.headers.get("x-retry-count", "0"))
        raise RuntimeError("always")

    worker = _cmd_bus("azapp1", contract, failing, sender=False, attempts=3)
    sender = _cmd_bus("azproducer", contract)
    await worker.start()
    await sender.start()
    try:
        await sender.send(contract, "azapp1", {"text": "x"})
        await _until(lambda: len(attempts) == 3)
        await asyncio.sleep(2)
    finally:
        await sender.stop()
        await worker.stop()
    assert attempts == ["0", "1", "2"]                                           # copies went back onto the queue, not to anyone else
    parked = await _raw_queue(command_queue_for("azapp1", contract), dead_letter=True)
    assert [m.dead_letter_reason for m in parked] == ["fault"]


@emulator
async def test_a_stop_during_a_handler_gives_the_message_back_for_another_worker():
    topic = next_topic()
    started, finished = asyncio.Event(), []

    async def slow(ctx):
        started.set()
        await asyncio.sleep(60)

    async def quick(ctx):
        finished.append(ctx.payload["text"])

    first = _bus("azapp1", topic, slow, publish=False)
    producer = _bus("azproducer", topic)
    await first.start()
    await producer.start()
    try:
        await producer.publish(topic, {"text": "survives"})
        await asyncio.wait_for(started.wait(), 20)
        first._shutdown_timeout = 1.0
        await first.stop()                         # the handler outlives the shutdown timeout and is cancelled: the message is abandoned, not lost
        second = _bus("azapp1", topic, quick, publish=False)
        await second.start()
        try:
            await _until(lambda: finished == ["survives"], 30)
        finally:
            await second.stop()
    finally:
        await producer.stop()


@emulator
@pytest.mark.skipif(not (PAUSE and UNPAUSE), reason="needs POLYTRANSIT_ASB_PAUSE_CMD and POLYTRANSIT_ASB_UNPAUSE_CMD (docker pause of the emulator)")
async def test_a_broker_outage_is_an_unknown_publish_outcome_and_health_recovers():
    topic = next_topic()
    got = []

    async def handler(ctx):
        got.append(ctx.payload["text"])

    consumer = _bus("azapp1", topic, handler, publish=False)
    producer = _bus("azproducer", topic, operation_timeout=5.0, max_retries=0)
    await consumer.start()
    await producer.start()
    try:
        await producer.publish(topic, {"text": "before"})
        await _until(lambda: got == ["before"])
        assert producer.transport.is_ready
        subprocess.run(PAUSE, shell=True, check=True)
        try:
            with pytest.raises(PublishOutcomeUnknownError) as ex:
                await producer.publish(topic, {"text": "during"})
            assert classify_publish_outcome(ex.value) is PublishOutcome.UNKNOWN
            assert not producer.transport.is_ready                     # a connection problem is reported by the health check
        finally:
            subprocess.run(UNPAUSE, shell=True, check=True)
        deadline = asyncio.get_running_loop().time() + 60
        while True:                                                    # the SDK reconnects by itself; the same publish then succeeds
            try:
                await producer.publish(topic, {"text": "after"})
                break
            except (PublishOutcomeUnknownError, TransportUnavailableError):   # unknown while the SDK reconnects, not-sent while the health window is open
                assert asyncio.get_running_loop().time() < deadline, "the producer never recovered"
                await asyncio.sleep(1)
        await _until(lambda: "after" in got, 60)
    finally:
        await producer.stop()
        await consumer.stop()


# -- a real namespace (gated; docs/live-cloud.md) ----------------------------------------------------------------------
# Contract names start ``smoke.`` (a topic is named after its contract) and application names ``smoke-`` (a command queue is ``<app>/<contract>._command``): the workflow's
# sweep removes leftovers by those prefixes. Whatever a test creates it deletes in ``finally``.
def _real_names(stem: str) -> tuple[str, str]:
    run = uuid.uuid4().hex[:8]
    letters = "".join(chr(ord("a") + int(c, 16)) for c in run)   # a contract segment may not start with a digit
    return f"smoke.{stem}.{letters}", f"smoke-{stem}-{run}"


def _real_opts(**kw) -> AzureServiceBusOptions:
    base = dict(connection_string=REAL, provisioning_mode=TransportProvisioningMode.CREATE_IF_MISSING, use_management_api=True, receive_wait=2.0)
    base.update(kw)
    return AzureServiceBusOptions(**base)


def _real_bus(app: str, *, attempts: int = 5) -> Messaging:
    return Messaging(app, transport=AzureServiceBusTransport(app, _real_opts()), retry_initial_delay=0.0, retry_jitter=False, max_consumer_attempts=attempts, shutdown_timeout=10.0)


async def _real_cleanup(topics: list[str], queues: list[str]) -> None:
    """Delete the named topics (and with them their subscriptions) and queues; a missing entity, or a failure, never hides the test's own result or stops the rest."""
    from azure.servicebus.aio.management import ServiceBusAdministrationClient
    async with ServiceBusAdministrationClient.from_connection_string(REAL) as admin:
        for topic in topics:
            with contextlib.suppress(Exception):
                await admin.delete_topic(topic)
        for queue in queues:
            with contextlib.suppress(Exception):
                await admin.delete_queue(queue)


@real
async def test_real_namespace_create_if_missing_then_events_flow_and_stay_unaltered():
    """CREATE_IF_MISSING against a real namespace: the topic and the subscription (with the target rule) are created, events flow, and cleaning up is the test's job."""
    from azure.servicebus.aio.management import ServiceBusAdministrationClient
    topic, app = _real_names("events")
    got = []

    async def handler(ctx):
        got.append(ctx.payload["text"])

    consumer = Messaging(app, transport=AzureServiceBusTransport(app, _real_opts()))
    consumer.consumes(f"{topic}:1.0", handler, validate=False)
    consumer.handles(f"{topic}.cmd:1.0", handler, validate=False)
    producer = Messaging("smoke-producer", transport=AzureServiceBusTransport("smoke-producer", _real_opts()))
    producer.publishes(f"{topic}:1.0", validate=False)
    producer.sends(f"{topic}.cmd:1.0", validate=False)
    try:
        await consumer.start()
        await producer.start()
        await producer.publish(topic, {"text": "real"})
        await _until(lambda: got == ["real"], 60)
        await producer.send(f"{topic}.cmd", app, {"text": "real-command"})
        await _until(lambda: got == ["real", "real-command"], 60)
        async with ServiceBusAdministrationClient.from_connection_string(REAL) as admin:
            rules = [r.name async for r in admin.list_rules(topic, app)]
        assert rules == ["polytransit-target"]                        # the default match-everything rule was replaced
        await producer.stop()
        await consumer.stop()
        await consumer.start()                                        # a second start finds everything and alters nothing
    finally:
        for m in (producer, consumer):
            with contextlib.suppress(Exception):
                await m.stop()
        await _real_cleanup([topic], [command_queue_for(app, f"{topic}.cmd")])


@real
async def test_real_namespace_a_command_is_unroutable_before_the_receiver_starts_and_handled_after():
    """The receiving application creates its command queue; a sender never does. Before it starts the send is ``EndpointNotFoundError``, afterwards the command is handled."""
    contract, app = _real_names("cmd")
    queue = command_queue_for(app, contract)
    got = []

    async def handler(ctx):
        got.append(ctx.payload["text"])

    sender = _real_bus("smoke-sender")
    sender.sends(f"{contract}:1.0", validate=False)
    receiver = _real_bus(app)
    receiver.handles(f"{contract}:1.0", handler, validate=False)
    try:
        await sender.start()
        with pytest.raises(EndpointNotFoundError) as ex:
            await sender.send(contract, app, {"text": "early"})
        assert classify_publish_outcome(ex.value) is PublishOutcome.UNROUTABLE and ex.value.endpoint == app
        await receiver.start()
        t0 = time.monotonic()
        while True:   # a real namespace needs a moment before a just-created queue is found by a sender
            try:
                await sender.send(contract, app, {"text": "real"})
                break
            except EndpointNotFoundError:
                assert time.monotonic() - t0 < 60, "the queue the receiver created was not found by the sender within 60 s"
                await asyncio.sleep(1)
        print(f"command accepted {time.monotonic() - t0:.1f}s after the receiver started")
        await _until(lambda: got == ["real"], 60)
    finally:
        for m in (sender, receiver):
            with contextlib.suppress(Exception):
                await m.stop()
        await _real_cleanup([], [queue])


@real
async def test_real_namespace_a_command_that_always_fails_is_dead_lettered_with_its_original_message_id():
    """A handler that always raises, with one attempt allowed, ends in the command queue's dead-letter queue under the message id the sender used."""
    contract, app = _real_names("park")
    queue = command_queue_for(app, contract)
    tries: list[int] = []

    async def handler(ctx):
        tries.append(1)
        raise RuntimeError("always")

    sender = _real_bus("smoke-sender")
    sender.sends(f"{contract}:1.0", validate=False)
    receiver = _real_bus(app, attempts=1)
    receiver.handles(f"{contract}:1.0", handler, validate=False)
    parked, sent_id = [], ""
    try:
        await receiver.start()
        await sender.start()
        sent_id = str(await sender.send(contract, app, {"text": "doomed"}))
        await _until(lambda: tries and receiver.transport.stats.settled.get("fault") == 1, 60)
        parked = await _raw_queue(queue, dead_letter=True, wait=20.0, connection_string=REAL)
    finally:
        for m in (sender, receiver):
            with contextlib.suppress(Exception):
                await m.stop()
        await _real_cleanup([], [queue])
    assert len(tries) == 1 and [m.dead_letter_reason for m in parked] == ["fault"] and [m.message_id for m in parked] == [sent_id]
