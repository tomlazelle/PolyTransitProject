"""PT-304: correlation, causation and OpenTelemetry spans (docs/observability.md). Unit tests need no broker; the live ones need the Compose stack."""
import asyncio
import json
import os
import uuid

import aio_pika
import httpx
import pytest
from opentelemetry import trace
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import SimpleSpanProcessor
from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter
from opentelemetry.trace import SpanKind, StatusCode

from conftest import CONFORMANCE, ROOT
from polytransit import ConsumerPipeline, Contract, ContractIdentity, Disposition, Messaging, SchemaValidator, current_message
from polytransit import telemetry

SECRET = "S3CR3T-card-4111111111111111"
VECTORS = CONFORMANCE / "tracing"
EXPORTER = InMemorySpanExporter()
_provider = TracerProvider()
_provider.add_span_processor(SimpleSpanProcessor(EXPORTER))
CALLER = _provider.get_tracer("tests.caller")


@pytest.fixture(autouse=True)
def spans(monkeypatch):
    """The provider is local to these tests (a global one would add trace headers to every other test's publishes)."""
    monkeypatch.setattr(telemetry, "_tracer", lambda: _provider.get_tracer("polytransit"))
    EXPORTER.clear()
    yield EXPORTER


def _contract() -> Contract:
    schema = json.loads((ROOT / "contracts/orders/order-submitted/1.0.json").read_text())
    return Contract(ContractIdentity.parse("orders.order-submitted:1.0"), "sha256:x", SchemaValidator(schema))


def _body(message_id=None, payload=None, correlation=None, causation=None) -> bytes:
    return json.dumps({
        "messageId": str(message_id or uuid.uuid4()), "messageType": "orders.order-submitted", "contractVersion": "1.0",
        "timestamp": "2026-10-02T20:30:00Z", "source": "s", "correlationId": correlation, "causationId": causation,
        "payload": payload if payload is not None else {"orderId": str(uuid.uuid4()), "total": 1.5, "submittedAt": "2026-10-02T20:30:00Z"},
    }).encode()


def _by_kind(spans, kind):
    found = [s for s in spans.get_finished_spans() if s.kind == kind and s.instrumentation_scope.name == "polytransit"]
    assert len(found) == 1, [s.name for s in spans.get_finished_spans()]
    return found[0]


def _everything(span) -> list[str]:
    """Every string a span could leak: name, attributes, status description, events."""
    out = [span.name, span.status.description or ""]
    out += [str(v) for v in (span.attributes or {}).values()]
    for e in span.events:
        out.append(e.name)
        out += [str(v) for v in (e.attributes or {}).values()]
    return out


def _assert_no_secret(spans):
    for s in spans.get_finished_spans():
        assert not any("S3CR3T" in v or "4111" in v for v in _everything(s)), s.name


# -- conformance ----------------------------------------------------------------------------------------------------------
TRACEPARENT = json.loads((VECTORS / "traceparent.json").read_text())["cases"]
CORRELATION = json.loads((VECTORS / "correlation.json").read_text())["cases"]


@pytest.mark.parametrize("case", TRACEPARENT, ids=lambda c: c["name"])
async def test_traceparent_vector(case, spans):
    seen = []

    async def handler(ctx):
        seen.append(trace.get_current_span().get_span_context())

    headers = {"x-messaging-protocol-version": "1"}
    if case["header"] is not None:
        headers["traceparent"] = case["header"]
    result = await ConsumerPipeline(_contract(), handler).handle(_body(), headers)

    assert result.disposition is Disposition.ACK and seen   # an unreadable header never fails delivery
    if case["valid"]:
        # The handler runs inside the trace of the remote parent (an unsampled parent is propagated but not recorded).
        assert format(seen[0].trace_id, "032x") == case["traceId"]
        assert bool(seen[0].trace_flags.sampled) == case["sampled"]
        if case["sampled"]:
            assert format(_by_kind(spans, SpanKind.CONSUMER).parent.span_id, "016x") == case["parentId"]
    else:
        assert _by_kind(spans, SpanKind.CONSUMER).parent is None   # a new trace


@pytest.mark.parametrize("case", CORRELATION, ids=lambda c: c["name"])
def test_correlation_vector(case):
    inbound = None
    if case["inbound"] is not None:
        inbound = telemetry.CurrentMessage(uuid.UUID(case["inbound"]["messageId"]), case["inbound"]["correlationId"])
    explicit = case["explicit"]
    got = telemetry.resolve_correlation(inbound, explicit.get("correlationId"), explicit.get("causationId"))
    assert got == (case["expect"]["correlationId"], case["expect"]["causationId"])


# -- consuming ------------------------------------------------------------------------------------------------------------
async def test_receive_and_handler_spans_continue_the_trace_and_describe_the_delivery(spans):
    seen = []

    async def handler(ctx):
        seen.append((trace.get_current_span().get_span_context(), current_message()))

    with CALLER.start_as_current_span("request") as root:
        carrier: dict[str, str] = {}
        telemetry._Propagator().inject(carrier)
    mid = uuid.uuid4()
    headers = {"x-messaging-protocol-version": "1", "traceparent": carrier["traceparent"], "x-retry-count": "2"}
    result = await ConsumerPipeline(_contract(), handler, consumer_key="app.orders.order-submitted").handle(
        _body(mid, correlation="order-42", causation="c-0"), headers)
    assert result.disposition is Disposition.ACK

    process, handle = _by_kind(spans, SpanKind.CONSUMER), _by_kind(spans, SpanKind.INTERNAL)
    assert process.context.trace_id == root.get_span_context().trace_id
    assert process.parent.span_id == root.get_span_context().span_id
    assert handle.parent.span_id == process.context.span_id
    assert (process.name, handle.name) == ("orders.order-submitted process", "orders.order-submitted handle")
    a = process.attributes
    assert a["messaging.system"] == "rabbitmq" and a["messaging.operation.type"] == "process"
    assert a["messaging.destination.name"] == "app.orders.order-submitted"
    assert a["messaging.message.id"] == str(mid) and a["messaging.message.conversation_id"] == "order-42"
    assert a["polytransit.message.causation_id"] == "c-0" and a["polytransit.delivery.attempt"] == 3
    assert a["polytransit.contract.name"] == "orders.order-submitted" and a["polytransit.contract.version"] == "1.0"
    assert a["polytransit.outcome"] == "ack" and process.status.status_code is StatusCode.UNSET
    ctx, current = seen[0]
    assert ctx.span_id == handle.context.span_id   # the handler runs inside its own span
    assert current is not None and current.message_id == mid and current.correlation_id == "order-42"
    assert current_message() is None               # nothing ambient afterwards


async def test_handler_failure_records_the_exception_type_only(spans):
    async def handler(ctx):
        raise ValueError(f"could not charge {SECRET}")

    result = await ConsumerPipeline(_contract(), handler).handle(
        _body(payload={"orderId": str(uuid.uuid4()), "total": 1.5, "submittedAt": "2026-10-02T20:30:00Z"}),
        {"x-messaging-protocol-version": "1"})
    assert result.disposition is Disposition.RETRY

    handle, process = _by_kind(spans, SpanKind.INTERNAL), _by_kind(spans, SpanKind.CONSUMER)
    assert handle.status.status_code is StatusCode.ERROR and handle.attributes["error.type"] == "builtins.ValueError"
    assert process.status.status_code is StatusCode.ERROR and process.attributes["polytransit.outcome"] == "retry"
    assert not handle.events   # no recorded exception, which would carry its message and stack
    _assert_no_secret(spans)


async def test_invalid_message_gets_a_receive_span_and_no_payload_leaks(spans):
    called = []

    async def handler(ctx):
        called.append(ctx)

    result = await ConsumerPipeline(_contract(), handler).handle(
        _body(payload={"orderId": SECRET, "total": "nope", "submittedAt": 4111111111111111}), {"x-messaging-protocol-version": "1"})
    assert result.disposition is Disposition.INVALID and not called

    process = _by_kind(spans, SpanKind.CONSUMER)
    assert process.attributes["polytransit.outcome"] == "invalid" and process.status.status_code is StatusCode.ERROR
    assert not [s for s in spans.get_finished_spans() if s.kind == SpanKind.INTERNAL]
    _assert_no_secret(spans)


async def test_unreadable_body_still_gets_a_receive_span(spans):
    result = await ConsumerPipeline(_contract(), lambda c: None).handle(b"not json", {"x-messaging-protocol-version": "1"})
    assert result.disposition is Disposition.INVALID
    assert _by_kind(spans, SpanKind.CONSUMER).name == "process"


async def test_tracing_switched_off_makes_no_span_and_ignores_the_header(spans):
    called = []

    async def handler(ctx):
        called.append(ctx)

    headers = {"x-messaging-protocol-version": "1", "traceparent": "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"}
    result = await ConsumerPipeline(_contract(), handler, tracing=False).handle(_body(), headers)
    assert result.disposition is Disposition.ACK and called
    assert not spans.get_finished_spans()


async def test_without_opentelemetry_installed_messaging_works(spans, monkeypatch):
    monkeypatch.setattr(telemetry, "_trace", None)
    called = []

    async def handler(ctx):
        called.append(ctx)

    result = await ConsumerPipeline(_contract(), handler).handle(
        _body(), {"x-messaging-protocol-version": "1", "traceparent": "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"})
    assert result.disposition is Disposition.ACK and called and not spans.get_finished_spans()
    headers: dict[str, str] = {}
    telemetry.inject(True, headers)
    assert headers == {}


async def test_a_broken_tracer_cannot_break_consuming(spans, monkeypatch):
    def boom():
        raise RuntimeError("tracing bug")

    monkeypatch.setattr(telemetry, "_tracer", boom)
    called = []

    async def handler(ctx):
        called.append(ctx)

    result = await ConsumerPipeline(_contract(), handler).handle(_body(), {"x-messaging-protocol-version": "1"})
    assert result.disposition is Disposition.ACK and called


def test_inject_writes_only_trace_context_headers(spans):
    with CALLER.start_as_current_span("request") as root:
        root.get_span_context()
        headers = {"keep": "me"}
        telemetry.inject(True, headers)
    assert set(headers) == {"keep", "traceparent"}
    assert headers["traceparent"].split("-")[1] == format(root.get_span_context().trace_id, "032x")


def test_inject_without_an_active_trace_adds_nothing(spans):
    headers: dict[str, str] = {}
    telemetry.inject(True, headers)
    assert headers == {}


def test_inject_off_adds_nothing(spans):
    with CALLER.start_as_current_span("request"):
        headers: dict[str, str] = {}
        telemetry.inject(False, headers)
    assert headers == {}


# -- live: needs the Compose stack ----------------------------------------------------------------------------------------
AMQP = os.environ.get("POLYTRANSIT_AMQP_URL")
REGISTRY = os.environ.get("POLYTRANSIT_REGISTRY_URL")
live = pytest.mark.skipif(not (AMQP and REGISTRY), reason="no RabbitMQ/registry configured")
SCHEMA = {"$schema": "https://json-schema.org/draft/2020-12/schema", "type": "object", "additionalProperties": False,
          "required": ["id"], "properties": {"id": {"type": "string", "format": "uuid"}}}
A, B = "tests.trace-a", "tests.trace-b"


@pytest.fixture(scope="module")
def registered():
    if not (AMQP and REGISTRY):
        return
    for name in (A, B):
        r = httpx.post(f"{REGISTRY}/contracts", json={"name": name, "version": "1.0", "schemaType": "json-schema",
                                                      "schemaVersion": "2020-12", "schema": SCHEMA})
        assert r.status_code in (200, 201), r.text


async def _raw_queue(ch, exchange: str):
    q = await ch.declare_queue("", exclusive=True)
    await q.bind(await ch.declare_exchange(exchange, aio_pika.ExchangeType.FANOUT, durable=True))
    return q


async def _next(q, timeout=15.0):
    end = asyncio.get_event_loop().time() + timeout
    while asyncio.get_event_loop().time() < end:
        m = await q.get(fail=False)
        if m is not None:
            await m.ack()
            return m
        await asyncio.sleep(0.1)
    raise AssertionError("no message arrived")


@live
async def test_publish_writes_traceparent_and_a_workflow_is_one_trace(registered, spans):
    conn = await aio_pika.connect_robust(AMQP)
    ch = await conn.channel()
    out = await _raw_queue(ch, f"message.{B}")
    done = asyncio.Event()

    app = Messaging("trace-" + uuid.uuid4().hex[:6], registry_url=REGISTRY, amqp_url=AMQP)
    app.publishes(f"{B}:1.0")
    inbound = {}

    async def relay(ctx):
        inbound["id"], inbound["current"] = ctx.message_id, current_message()
        await app.publish(B, {"id": str(uuid.uuid4())})   # no ids passed: they come from the message being handled
        done.set()

    app.consumes(f"{A}:1.0", relay)
    producer = Messaging("trace-p-" + uuid.uuid4().hex[:6], registry_url=REGISTRY, amqp_url=AMQP)
    producer.publishes(f"{A}:1.0")
    try:
        async with app, producer:
            raw_in = await _raw_queue(ch, f"message.{A}")
            with CALLER.start_as_current_span("request") as root:
                first_id = await producer.publish(A, {"id": str(uuid.uuid4())}, correlation_id="order-42")
            await asyncio.wait_for(done.wait(), 15)
            in_msg, out_msg = await _next(raw_in), await _next(out)
    finally:
        await conn.close()

    trace_id = format(root.get_span_context().trace_id, "032x")
    assert in_msg.headers["traceparent"].split("-")[1] == trace_id          # the first hop carries the caller's trace
    assert out_msg.headers["traceparent"].split("-")[1] == trace_id         # and so does the one published from the handler
    assert in_msg.headers["x-correlation-id"] == "order-42"
    envelope = json.loads(out_msg.body)
    assert envelope["correlationId"] == "order-42" and envelope["causationId"] == str(first_id)
    assert out_msg.headers["x-correlation-id"] == "order-42" and out_msg.headers["x-causation-id"] == str(first_id)
    assert inbound["current"].correlation_id == "order-42"

    mine = [s for s in spans.get_finished_spans() if s.instrumentation_scope.name == "polytransit"]
    assert {format(s.context.trace_id, "032x") for s in mine} == {trace_id}
    names = sorted(s.name for s in mine)
    assert names == sorted([f"{A} publish", f"{A} process", f"{A} handle", f"{B} publish"])
    publish_b = next(s for s in mine if s.name == f"{B} publish")
    handle = next(s for s in mine if s.name == f"{A} handle")
    assert publish_b.parent.span_id == handle.context.span_id
    # The trace id is never the correlation id.
    assert envelope["correlationId"] != trace_id


@live
async def test_publish_with_no_trace_adds_exactly_the_protocol_headers(registered, monkeypatch):
    monkeypatch.setattr(telemetry, "_trace", None)   # as if opentelemetry were not installed
    conn = await aio_pika.connect_robust(AMQP)
    ch = await conn.channel()
    q = await _raw_queue(ch, f"message.{A}")
    producer = Messaging("trace-p-" + uuid.uuid4().hex[:6], registry_url=REGISTRY, amqp_url=AMQP)
    producer.publishes(f"{A}:1.0")
    try:
        async with producer:
            await producer.publish(A, {"id": str(uuid.uuid4())})
            m = await _next(q)
    finally:
        await conn.close()
    assert set(m.headers) == {"x-message-id", "x-message-type", "x-contract-version", "x-messaging-protocol-version", "x-source"}
    assert json.loads(m.body)["correlationId"] is None


@pytest.mark.parametrize("provider, process, publish_event", [
    ("rabbitmq", "rabbitmq", "rabbitmq"), ("azure-service-bus", "servicebus", "servicebus"), ("aws-sns-sqs", "aws_sqs", "aws_sns"),
    ("memory", "memory", "memory"), ("unknown", "_OTHER", "_OTHER"), (None, "_OTHER", "_OTHER"),
])
def test_messaging_system_comes_from_the_transport_provider(spans, provider, process, publish_event):
    system = telemetry.messaging_system(provider)
    assert system == process
    with telemetry.publish_span(True, "orders.order-submitted", "1.0", "dest", system=system):
        pass
    with telemetry.publish_span(True, "orders.cancel-order", "1.0", "dest", command=True, system=system):
        pass
    with telemetry.process_span(True, {}, system):
        pass
    by_name = {s.name: s.attributes["messaging.system"] for s in spans.get_finished_spans()}
    assert by_name == {"orders.order-submitted publish": publish_event, "orders.cancel-order send": process, "process": process}


class _Named:
    def event_destination(self, name):
        return f"pt-{name}"

    def command_destination(self, endpoint, name):
        return f"pt-{endpoint}__{name}__cmd"


class _Refusing:
    def event_destination(self, name):
        raise ValueError("bad name")


def test_destination_is_the_entity_the_transport_names():
    assert telemetry.destination(_Named(), "orders") == "pt-orders"
    assert telemetry.destination(_Named(), "orders", "shop") == "pt-shop__orders__cmd"


def test_destination_falls_back_to_the_rabbitmq_names():
    assert telemetry.destination(object(), "orders") == "message.orders"
    assert telemetry.destination(object(), "orders", "shop") == "shop.orders._command"
    assert telemetry.destination(_Refusing(), "orders") == "message.orders"


def test_cloud_transports_name_their_real_entities():
    pytest.importorskip("aioboto3")
    pytest.importorskip("azure.servicebus")
    from polytransit.aws_sns_sqs import AwsSnsSqsOptions, AwsSnsSqsTransport
    from polytransit.azure_servicebus import AzureServiceBusOptions, AzureServiceBusTransport
    aws = AwsSnsSqsTransport("shop", AwsSnsSqsOptions())
    assert aws.event_destination("orders.order-submitted") == "pt-orders_porder-submitted"
    assert aws.command_destination("billing", "orders.pay") == "pt-billing__orders_ppay__cmd"
    az = AzureServiceBusTransport("shop", AzureServiceBusOptions(connection_string="Endpoint=sb://x/;SharedAccessKeyName=a;SharedAccessKey=b"))
    assert az.event_destination("orders.order-submitted") == "orders.order-submitted"
    assert az.command_destination("billing", "orders.pay") == "billing/orders.pay._command"
