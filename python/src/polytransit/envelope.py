from __future__ import annotations

import json
import uuid
from dataclasses import dataclass
from datetime import datetime
from typing import Any

from .contracts import ContractIdentity
from .errors import ValidationError

PROTOCOL_VERSION = "1"

H_MESSAGE_ID = "x-message-id"
H_MESSAGE_TYPE = "x-message-type"
H_CONTRACT_VERSION = "x-contract-version"
H_PROTOCOL = "x-messaging-protocol-version"
H_CORRELATION_ID = "x-correlation-id"
H_CAUSATION_ID = "x-causation-id"
H_SOURCE = "x-source"
H_MESSAGE_KIND = "x-message-kind"   # "command" on a command, absent on events (docs/commands.md)
H_ENDPOINT = "x-endpoint"
H_REPLY_TO = "x-reply-to"
H_EXPIRES_AT = "x-expires-at"
H_IN_REPLY_TO = "x-in-reply-to"
H_REPLY_STATUS = "x-reply-status"
ERROR_RESPONSE_TYPE = "polytransit.error-response"
H_RETRY_COUNT = "x-retry-count"
H_RETRY_REASON = "x-retry-reason"
H_RETRY_TIMESTAMP = "x-retry-timestamp"
H_ORIGINAL_QUEUE = "x-original-queue"
H_ERROR_REASON = "x-error-reason"
H_ERROR_TIMESTAMP = "x-error-timestamp"
H_ERROR_CONSUMER = "x-error-consumer"
H_INVALID_REASON = "x-invalid-reason"
H_INVALID_ERRORS = "x-invalid-errors"
H_INVALID_TIMESTAMP = "x-invalid-timestamp"
H_INVALID_CONSUMER = "x-invalid-consumer"
H_REPLAY_COUNT = "x-replay-count"
H_REPLAYED_AT = "x-replayed-at"
H_REPLAYED_FROM = "x-replayed-from"


@dataclass(frozen=True)
class Envelope:
    message_id: uuid.UUID
    contract: ContractIdentity
    timestamp: datetime
    correlation_id: str | None
    causation_id: str | None
    source: str
    payload: Any


@dataclass(frozen=True)
class EnvelopeResult:
    envelope: Envelope | None
    reason: str | None = None
    errors: list[ValidationError] | None = None


def _reject_constant(name: str) -> Any:
    raise ValueError(f"invalid JSON constant {name}")


def read_envelope(body: bytes, headers: dict[str, str]) -> EnvelopeResult:
    """Reads protocol v1 tolerantly: unknown extra fields are ignored (protocol section 2.1)."""
    protocol = headers.get(H_PROTOCOL)
    if protocol is None:
        return _fail("Protocol failure: missing protocol version header.", H_PROTOCOL, "header is required")
    if protocol != PROTOCOL_VERSION:
        return _fail(f"Protocol failure: unsupported messaging protocol version '{protocol}'.", H_PROTOCOL,
                     f"expected {PROTOCOL_VERSION}")
    try:
        root = json.loads(body.decode("utf-8"), parse_constant=_reject_constant)
    except (ValueError, UnicodeDecodeError) as ex:
        return _fail("Protocol failure: body is not valid JSON.", "$", str(ex))
    if not isinstance(root, dict):
        return _fail("Protocol failure: envelope must be a JSON object.", "$", "expected object")

    errors: list[ValidationError] = []

    def required(name: str) -> str | None:
        if name not in root:
            errors.append(ValidationError(f"$.{name}", "required property missing"))
            return None
        v = root[name]
        if not isinstance(v, str) or not v.strip():
            errors.append(ValidationError(f"$.{name}", "expected non-empty string"))
            return None
        return v

    def optional(name: str) -> str | None:
        v = root.get(name)
        if v is None:
            return None
        if isinstance(v, str):
            return v
        errors.append(ValidationError(f"$.{name}", "expected string or null"))
        return None

    message_id: uuid.UUID | None = None
    raw_id = required("messageId")
    if raw_id is not None:
        try:
            message_id = uuid.UUID(raw_id)
        except ValueError:
            errors.append(ValidationError("$.messageId", "expected UUID"))
    mtype, version = required("messageType"), required("contractVersion")
    timestamp: datetime | None = None
    raw_ts = required("timestamp")
    if raw_ts is not None:
        try:
            timestamp = datetime.fromisoformat(raw_ts)
        except ValueError:
            errors.append(ValidationError("$.timestamp", "expected ISO-8601 date-time"))
    source = required("source")
    correlation, causation = optional("correlationId"), optional("causationId")
    if "payload" not in root:
        errors.append(ValidationError("$.payload", "required property missing"))

    contract: ContractIdentity | None = None
    if mtype is not None and version is not None:
        try:
            contract = ContractIdentity(mtype, version)
        except ValueError as ex:
            errors.append(ValidationError("$.messageType", str(ex)))

    if errors or message_id is None or timestamp is None or contract is None or source is None:
        return EnvelopeResult(None, "Protocol failure: malformed envelope.", errors)
    return EnvelopeResult(Envelope(message_id, contract, timestamp, correlation, causation, source, root["payload"]))


def _fail(reason: str, path: str, message: str) -> EnvelopeResult:
    return EnvelopeResult(None, reason, [ValidationError(path, message)])


def utc_now() -> str:
    """The current UTC instant in the wire format (RFC 3339, milliseconds, ``Z``)."""
    from datetime import timezone
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")
