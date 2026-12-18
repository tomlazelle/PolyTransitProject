"""The normalized failed-message record every transport reports (docs/failed-messages-design.md), the same shape as the .NET ``FailedMessageRecord``.

Absent means *the broker does not give this*, never a default: a field a message does not carry is ``None``. The body is only present when it was explicitly asked for.
The Azure Service Bus and AWS SNS/SQS adapters produce these in their own modules (``polytransit.azure_servicebus``, ``polytransit.aws_sns_sqs``); this module imports no cloud SDK.
"""
from __future__ import annotations

import enum
from dataclasses import dataclass


class FailureStage(enum.Enum):
    """Where in the delivery a message failed. ``None`` on a record means the broker moved the message without telling PolyTransit why."""

    PUBLISH_TO_SUBSCRIPTION = "publish-to-subscription"   #: the broker could not deliver it to a subscription
    CONSUMER_PROCESSING = "consumer-processing"           #: consumer processing failed and its attempts were exhausted
    VALIDATION = "validation"                             #: the message broke its contract
    FORWARDING = "forwarding"                             #: the broker moved it between entities (a transfer dead-letter queue)


@dataclass(frozen=True)
class FailedMessageRecord:
    message_id: str | None
    contract: str | None
    contract_version: str | None
    source_application: str | None
    consumer_application: str | None
    original_destination: str
    failure_stage: FailureStage | None
    provider: str
    native_address: str
    first_failed_at: str | None
    last_failed_at: str | None
    attempts: int | None
    native_reason: str | None
    native_description: str | None
    diagnostics: str | None
    correlation_id: str | None
    causation_id: str | None
    traceparent: str | None
    replay_count: int
    last_replayed_at: str | None
    replayed_from: str | None
    payload_retrievable: bool
    size_bytes: int
    payload: str | None = None


@dataclass(frozen=True)
class FailedMessageCount:
    """How many failed messages an entity holds. ``exact`` is False when counting stopped at a scan limit (or the broker only estimates), so the true number is at least ``count``
    for a scan limit and approximate otherwise; ``method`` says where the number came from (``management-api``, ``peek``, ``sqs-approximate``)."""

    count: int
    exact: bool
    method: str


def parse_int(text: str | None) -> int | None:
    """A non-negative integer written with ASCII digits, else ``None`` (a header a foreign writer garbled is unknown, not an error)."""
    return int(text) if text is not None and text.isascii() and text.isdigit() else None


def invalid_diagnostics(raw: str | None, show_payload: bool) -> str | None:
    """The validation text can quote payload values, so unless the payload was asked for only the failing paths are shown."""
    import json

    if raw is None or show_payload:
        return raw
    try:
        errors = json.loads(raw)
    except ValueError:
        return None
    if not isinstance(errors, list):
        return None
    return json.dumps([{"path": e["path"]} for e in errors if isinstance(e, dict) and isinstance(e.get("path"), str)], separators=(",", ":"))


__all__ = ["FailureStage", "FailedMessageRecord", "FailedMessageCount", "invalid_diagnostics", "parse_int"]
