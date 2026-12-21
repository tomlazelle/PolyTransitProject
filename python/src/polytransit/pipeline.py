from __future__ import annotations

import asyncio
import enum
import logging
from collections.abc import Awaitable, Callable, Mapping
from dataclasses import dataclass, field
from datetime import datetime
from typing import Any, Protocol
from uuid import UUID

from .contracts import Contract, ContractIdentity
from .envelope import H_RETRY_COUNT, read_envelope
from .errors import InvalidMessageError, ValidationError
from .inbox import BeginResult, InboxGuard
from . import telemetry

log = logging.getLogger("polytransit.consumer")


class Disposition(enum.Enum):
    ACK = "ack"
    INVALID = "invalid"
    RETRY = "retry"
    DISCARD = "discard"
    DEFER = "defer"      # another worker holds the message: wait and redeliver without counting an attempt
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
    headers: Mapping[str, str] = field(default_factory=dict)   # the transport headers of the inbound message


Handler = Callable[[MessageContext], Awaitable[None]]


class AcceptedVersions(Protocol):
    """Other versions of the consumed contract this consumer was explicitly configured to accept (docs/contract-refresh.md)."""

    def lookup(self, identity: ContractIdentity) -> Contract | None:
        """The loaded contract, or None."""

    def is_configured(self, identity: ContractIdentity) -> bool:
        """True when ``identity`` was configured but may not be loaded yet."""

    def nudge(self, identity: ContractIdentity) -> None:
        """Ask for a background refresh of a configured contract that is not loaded."""


def read_retry_count(headers: dict[str, str]) -> int:
    try:
        n = int(headers.get(H_RETRY_COUNT, "0"))
    except ValueError:
        return 0
    return n if n >= 0 else 0


class ConsumerPipeline:
    """Protocol -> envelope -> contract identity -> payload validation -> handler (protocol section 6)."""

    def __init__(self, contract: Contract, handler: Handler, max_attempts: int = 5, discard_on_failure: bool = False,
                 inbox: InboxGuard | None = None, consumer_key: str = "",
                 accepted: AcceptedVersions | None = None, tracing: bool = True, messaging_system: str = "rabbitmq"):
        self.contract, self.handler, self.accepted = contract, handler, accepted
        self.tracing, self.messaging_system = tracing, messaging_system
        self.inbox, self.consumer_key = inbox, consumer_key
        self.max_attempts, self.discard_on_failure = max_attempts, discard_on_failure

    async def handle(self, body: bytes, headers: dict[str, str]) -> InboundResult:
        with telemetry.process_span(self.tracing, headers, self.messaging_system) as span:
            result = await self._handle(body, headers, span)
            telemetry.set_outcome(span, result.disposition.value)
            return result

    async def _handle(self, body: bytes, headers: dict[str, str], span: Any) -> InboundResult:
        read = read_envelope(body, headers)
        if read.envelope is None:
            return self._invalid(read.reason or "invalid envelope", read.errors, None)
        env = read.envelope
        telemetry.describe_process(span, env.contract.name, env.contract.version, self.consumer_key, env.message_id,
                                   env.correlation_id, env.causation_id, read_retry_count(headers) + 1)
        contract = self.contract
        if env.contract != contract.identity:
            contract = self.accepted.lookup(env.contract) if self.accepted is not None else None
            if contract is None:
                if self.accepted is not None and self.accepted.is_configured(env.contract):
                    # Expected but not loaded yet: not the sender's fault, so it must not be dropped as invalid. It is retried
                    # (and ends in the error queue, not lost, if the contract never arrives).
                    self.accepted.nudge(env.contract)
                    log.warning("Contract %s is configured but not loaded yet; message %s will be retried", env.contract, env.message_id)
                    reason = f"Contract {env.contract} is not loaded yet."
                    attempt = read_retry_count(headers) + 1
                    return InboundResult(Disposition.FAULT if attempt >= self.max_attempts else Disposition.RETRY, reason)
                return self._invalid(f"Unknown contract {env.contract}; this consumer handles {self.contract.identity}.", None, env.message_id)
        errors = contract.validator.validate(env.payload)
        if errors:
            return self._invalid(f"Payload failed validation against {contract.identity}.", errors, env.message_id)

        ctx = MessageContext(env.payload, env.message_id, env.contract, env.timestamp, env.source,
                             env.correlation_id, env.causation_id, headers)
        token: str | None = None
        message_key = str(env.message_id).lower()   # one spelling per message id
        try:
            if self.inbox is not None:
                await self.inbox.purge_if_due()
                self.inbox.register(self.consumer_key)
                claim = await self.inbox.store.try_begin(self.consumer_key, message_key, self.inbox.options.lease)
                if claim.result is BeginResult.DUPLICATE:
                    log.info("Message %s (%s) was already processed by %s; acknowledged without running the handler",
                             env.message_id, env.contract, self.consumer_key)
                    return InboundResult(Disposition.ACK)
                if claim.result is BeginResult.IN_PROGRESS:
                    # Another worker holds it. Look again later without spending an attempt: a crashed worker's lease can outlast
                    # the whole retry budget, and the message must not reach the error queue for that.
                    return InboundResult(Disposition.DEFER, "Being processed by another worker.")
                token = claim.token
            with telemetry.message_scope(telemetry.CurrentMessage(env.message_id, env.correlation_id, env.causation_id)), \
                    telemetry.handler_span(self.tracing, env.contract.name, env.contract.version):
                await self.handler(ctx)
            if token is not None:
                await self.inbox.store.complete(self.consumer_key, message_key)   # type: ignore[union-attr]
            return InboundResult(Disposition.ACK)
        except asyncio.CancelledError:
            if token is not None:   # shutting down mid-handler: do not block the redelivery until the lease runs out
                await self._release(message_key, token)
            raise
        except InvalidMessageError as ex:   # the message is unusable and always will be: no retries
            if token is not None:
                await self._release(message_key, token)
            return self._invalid(str(ex), None, env.message_id)
        except Exception as ex:  # noqa: BLE001 - any handler failure is a consumer failure
            if token is not None:
                await self._release(message_key, token)
            attempt = read_retry_count(headers) + 1
            if self.discard_on_failure:
                disposition = Disposition.DISCARD
            else:
                disposition = Disposition.FAULT if attempt >= self.max_attempts else Disposition.RETRY
            log.error("Consumer failed for message %s (%s), attempt %d of %d: %s", env.message_id, env.contract,
                      attempt, self.max_attempts, disposition.value, exc_info=ex)
            return InboundResult(disposition, f"Consumer threw {type(ex).__name__} on attempt {attempt}.")

    async def _release(self, message_key: str, token: str) -> None:
        try:
            await asyncio.shield(self.inbox.store.abandon(self.consumer_key, message_key, token))   # type: ignore[union-attr]
        except Exception:  # noqa: BLE001 - the claim then expires with its lease
            log.warning("Could not release the inbox claim for %s; it expires with the lease", message_key)

    def _invalid(self, reason: str, errors: list[ValidationError] | None, message_id: UUID | None) -> InboundResult:
        log.warning("Invalid message received for %s (message %s): %s", self.contract.identity, message_id or "unknown", reason)
        return InboundResult(Disposition.INVALID, reason, errors or [ValidationError("$", reason)])
