"""Correlation / causation and OpenTelemetry spans (docs/observability.md).

Spans are optional: with ``opentelemetry-api`` missing, or no tracer provider configured, everything here is a cheap no-op and
messaging behaves exactly as before. Spans carry identifiers and outcomes only: never the payload, never exception messages,
never validation messages. A fault in the tracing layer never reaches publish or consume.
"""
from __future__ import annotations

import contextlib
import contextvars
import re
from collections.abc import Iterator, Mapping, MutableMapping
from dataclasses import dataclass
from typing import Any
from uuid import UUID

try:  # pragma: no cover - exercised by both configurations in the tests
    from opentelemetry import trace as _trace
    from opentelemetry.context import Context as _Context
    from opentelemetry.trace import SpanKind as _SpanKind, Status as _Status, StatusCode as _StatusCode
    from opentelemetry.trace.propagation.tracecontext import TraceContextTextMapPropagator as _Propagator
    _TRACER_NAME = "polytransit"
except ImportError:  # the optional extra "otel" is not installed
    _trace = None  # type: ignore[assignment]

H_TRACEPARENT = "traceparent"
H_TRACESTATE = "tracestate"

# Attribute names (stable across SDKs).
SYSTEM = "messaging.system"
OPERATION_TYPE = "messaging.operation.type"
DESTINATION_NAME = "messaging.destination.name"
MESSAGE_ID = "messaging.message.id"
CONVERSATION_ID = "messaging.message.conversation_id"
CONTRACT_NAME = "polytransit.contract.name"
CONTRACT_VERSION = "polytransit.contract.version"
CAUSATION_ID = "polytransit.message.causation_id"
ATTEMPT = "polytransit.delivery.attempt"
OUTCOME = "polytransit.outcome"
ERROR_TYPE = "error.type"


# -- correlation and causation -----------------------------------------------------------------------------------------------
@dataclass(frozen=True)
class CurrentMessage:
    """The message being handled in this logical flow of control."""

    message_id: UUID
    correlation_id: str | None = None
    causation_id: str | None = None


_current: contextvars.ContextVar[CurrentMessage | None] = contextvars.ContextVar("polytransit_current_message", default=None)


def current_message() -> CurrentMessage | None:
    """The message being handled, or ``None`` outside a handler. Follows ``await`` and tasks created from the handler."""
    return _current.get()


@contextlib.contextmanager
def message_scope(message: CurrentMessage) -> Iterator[None]:
    token = _current.set(message)
    try:
        yield
    finally:
        _current.reset(token)


def resolve_correlation(inbound: CurrentMessage | None, correlation_id: str | None,
                        causation_id: str | None) -> tuple[str | None, str | None]:
    """Explicit values win; inside a handler the inbound message supplies the rest; empty strings mean "not set"."""
    correlation, causation = correlation_id or None, causation_id or None
    if inbound is None:
        return correlation, causation
    inbound_id = str(inbound.message_id).lower()
    return correlation or inbound.correlation_id or inbound_id, causation or inbound_id


# -- W3C trace context -------------------------------------------------------------------------------------------------------
_TRACEPARENT = re.compile(r"([0-9a-f]{2})-([0-9a-f]{32})-([0-9a-f]{16})-([0-9a-f]{2})(-.*)?", re.DOTALL)


def valid_traceparent(value: str | None) -> bool:
    """The W3C grammar. Version 00 is exactly four fields; a later version may add fields after the flags."""
    if not value:
        return False
    m = _TRACEPARENT.fullmatch(value)
    if m is None:
        return False
    version, trace_id, parent_id, _flags, extra = m.groups()
    if version == "ff" or set(trace_id) == {"0"} or set(parent_id) == {"0"}:
        return False
    return not (version == "00" and extra is not None) and (extra is None or extra.startswith("-"))


def available() -> bool:
    return _trace is not None


def _tracer() -> Any:
    return _trace.get_tracer(_TRACER_NAME)


def _safe(fn: Any, *args: Any, **kwargs: Any) -> None:
    try:
        fn(*args, **kwargs)
    except Exception:  # noqa: BLE001 - tracing must never break messaging
        pass


def _attr(span: Any, key: str, value: Any) -> None:
    if span is not None and value is not None:
        _safe(span.set_attribute, key, value)


def fail(span: Any, ex: BaseException | str) -> None:
    """Marks the span failed. Only the exception *type* is recorded: its message can quote the data that caused it."""
    if span is None:
        return
    _attr(span, ERROR_TYPE, ex if isinstance(ex, str) else f"{type(ex).__module__}.{type(ex).__qualname__}")
    _safe(span.set_status, _Status(_StatusCode.ERROR))


@contextlib.contextmanager
def _span(name: str, kind: Any, context: Any = None) -> Iterator[Any]:
    try:
        cm = _tracer().start_as_current_span(name, context=context, kind=kind, record_exception=False,
                                             set_status_on_exception=False)
        span = cm.__enter__()
    except Exception:  # noqa: BLE001
        yield None
        return
    try:
        yield span
    except BaseException as ex:
        fail(span, ex)
        raise
    finally:
        _safe(cm.__exit__, None, None, None)


_SYSTEMS = {"rabbitmq": "rabbitmq", "azure-service-bus": "servicebus", "aws-sns-sqs": "aws_sqs"}


def messaging_system(provider: str | None) -> str:
    """The OpenTelemetry ``messaging.system`` value for a transport's ``provider``: ``rabbitmq``, ``servicebus`` or ``aws_sqs``.
    Another provider reports its own name; one that has none, ``_OTHER``."""
    return _SYSTEMS.get(provider or "", provider if provider and provider != "unknown" else "_OTHER")


def destination(transport: Any, contract_name: str, endpoint: str | None = None) -> str:
    """The ``messaging.destination.name`` of a publish: the entity the transport really uses (``event_destination`` / ``command_destination``), else the RabbitMQ
    name. A name the transport refuses falls back too: the publish reports that itself."""
    try:
        if endpoint is None:
            names = getattr(transport, "event_destination", None)
            if names is not None:
                return str(names(contract_name))
        else:
            names = getattr(transport, "command_destination", None)
            if names is not None:
                return str(names(endpoint, contract_name))
    except Exception:  # noqa: BLE001
        pass
    from . import topology
    return topology.exchange_name(contract_name) if endpoint is None else topology.command_queue_name(endpoint, contract_name)


def publish_span(enabled: bool, name: str, version: str, destination: str, command: bool = False,
                 system: str = "rabbitmq") -> contextlib.AbstractContextManager[Any]:
    if not enabled or _trace is None:
        return contextlib.nullcontext(None)
    return _publish(name, version, destination, command, system)


@contextlib.contextmanager
def _publish(name: str, version: str, destination: str, command: bool, system: str) -> Iterator[Any]:
    with _span(f"{name} {'send' if command else 'publish'}", _SpanKind.PRODUCER) as span:
        # On AWS an event goes to an SNS topic and a command straight to an SQS queue.
        _attr(span, SYSTEM, "aws_sns" if system == "aws_sqs" and not command else system)
        _attr(span, OPERATION_TYPE, "send")
        _attr(span, DESTINATION_NAME, destination)
        _attr(span, CONTRACT_NAME, name)
        _attr(span, CONTRACT_VERSION, version)
        yield span


def describe_publish(span: Any, message_id: UUID, correlation_id: str | None, causation_id: str | None) -> None:
    _attr(span, MESSAGE_ID, str(message_id))
    _attr(span, CONVERSATION_ID, correlation_id or None)
    _attr(span, CAUSATION_ID, causation_id or None)


def inject(enabled: bool, headers: MutableMapping[str, str]) -> None:
    """Writes the current span's context (the publish span, or the caller's when no provider is configured) as ``traceparent``."""
    if not enabled or _trace is None:
        return
    try:
        carrier: dict[str, str] = {}
        _Propagator().inject(carrier)
        for key in (H_TRACEPARENT, H_TRACESTATE):
            if carrier.get(key):
                headers[key] = carrier[key]
    except Exception:  # noqa: BLE001
        pass


def process_span(enabled: bool, headers: Mapping[str, str], system: str = "rabbitmq") -> contextlib.AbstractContextManager[Any]:
    if not enabled or _trace is None:
        return contextlib.nullcontext(None)
    return _process(headers, system)


@contextlib.contextmanager
def _process(headers: Mapping[str, str], system: str) -> Iterator[Any]:
    parent: Any = _Context()   # an absent or unreadable header starts a new trace, never inherits what is ambient
    try:
        if valid_traceparent(headers.get(H_TRACEPARENT)):
            carrier = {H_TRACEPARENT: headers[H_TRACEPARENT]}
            if headers.get(H_TRACESTATE):
                carrier[H_TRACESTATE] = headers[H_TRACESTATE]
            parent = _Propagator().extract(carrier, _Context())
    except Exception:  # noqa: BLE001
        parent = _Context()
    with _span("process", _SpanKind.CONSUMER, parent) as span:
        _attr(span, SYSTEM, system)
        _attr(span, OPERATION_TYPE, "process")
        yield span


def describe_process(span: Any, name: str, version: str, queue: str, message_id: UUID, correlation_id: str | None,
                     causation_id: str | None, attempt: int) -> None:
    if span is None:
        return
    _safe(span.update_name, f"{name} process")
    if queue:
        _attr(span, DESTINATION_NAME, queue)
    _attr(span, CONTRACT_NAME, name)
    _attr(span, CONTRACT_VERSION, version)
    _attr(span, MESSAGE_ID, str(message_id))
    _attr(span, CONVERSATION_ID, correlation_id or None)
    _attr(span, CAUSATION_ID, causation_id or None)
    _attr(span, ATTEMPT, attempt)


def set_outcome(span: Any, disposition: str) -> None:
    if span is None:
        return
    _attr(span, OUTCOME, disposition)
    if disposition not in ("ack", "defer"):
        fail(span, disposition)


def handler_span(enabled: bool, name: str, version: str) -> contextlib.AbstractContextManager[Any]:
    if not enabled or _trace is None:
        return contextlib.nullcontext(None)
    return _handler(name, version)


@contextlib.contextmanager
def _handler(name: str, version: str) -> Iterator[Any]:
    with _span(f"{name} handle", _SpanKind.INTERNAL) as span:
        _attr(span, CONTRACT_NAME, name)
        _attr(span, CONTRACT_VERSION, version)
        yield span
