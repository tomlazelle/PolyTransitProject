from __future__ import annotations

import enum
import logging
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field
from datetime import datetime
from typing import Any
from uuid import UUID

from .contracts import Contract, ContractIdentity
from .envelope import H_RETRY_COUNT, read_envelope
from .errors import ValidationError

log = logging.getLogger("polytransit.consumer")


class Disposition(enum.Enum):
    ACK = "ack"
    INVALID = "invalid"
    RETRY = "retry"
    DISCARD = "discard"
    FAULT = "fault"


@dataclass(frozen=True)
class InboundResult:
    disposition: Disposition
    reason: str | None = None
    errors: list[ValidationError] = field(default_factory=list)


@dataclass(frozen=True)
class MessageContext:
    """What a handler receives. ``payload`` is the validated JSON payload (dict/list/...)."""

    payload: Any
    message_id: UUID
    contract: ContractIdentity
    timestamp: datetime
    source: str
    correlation_id: str | None = None
    causation_id: str | None = None


Handler = Callable[[MessageContext], Awaitable[None]]


def read_retry_count(headers: dict[str, str]) -> int:
    try:
        n = int(headers.get(H_RETRY_COUNT, "0"))
    except ValueError:
        return 0
    return n if n >= 0 else 0


class ConsumerPipeline:
    """Protocol -> envelope -> contract identity -> payload validation -> handler (protocol section 6)."""

    def __init__(self, contract: Contract, handler: Handler, max_attempts: int = 5, discard_on_failure: bool = False):
        self.contract, self.handler = contract, handler
        self.max_attempts, self.discard_on_failure = max_attempts, discard_on_failure

    async def handle(self, body: bytes, headers: dict[str, str]) -> InboundResult:
        read = read_envelope(body, headers)
        if read.envelope is None:
            return self._invalid(read.reason or "invalid envelope", read.errors, None)
        env = read.envelope
        if env.contract != self.contract.identity:
            return self._invalid(f"Unknown contract {env.contract}; this consumer handles {self.contract.identity}.", None, env.message_id)
        errors = self.contract.validator.validate(env.payload)
        if errors:
            return self._invalid(f"Payload failed validation against {self.contract.identity}.", errors, env.message_id)

        ctx = MessageContext(env.payload, env.message_id, env.contract, env.timestamp, env.source,
                             env.correlation_id, env.causation_id)
        try:
            await self.handler(ctx)
            return InboundResult(Disposition.ACK)
        except Exception as ex:  # noqa: BLE001 - any handler failure is a consumer failure
            attempt = read_retry_count(headers) + 1
            if self.discard_on_failure:
                disposition = Disposition.DISCARD
            else:
                disposition = Disposition.FAULT if attempt >= self.max_attempts else Disposition.RETRY
            log.error("Consumer failed for message %s (%s), attempt %d of %d: %s", env.message_id, env.contract,
                      attempt, self.max_attempts, disposition.value, exc_info=ex)
            return InboundResult(disposition, f"Consumer threw {type(ex).__name__} on attempt {attempt}.")

    def _invalid(self, reason: str, errors: list[ValidationError] | None, message_id: UUID | None) -> InboundResult:
        log.warning("Invalid message received for %s (message %s): %s", self.contract.identity, message_id or "unknown", reason)
        return InboundResult(Disposition.INVALID, reason, errors or [ValidationError("$", reason)])
