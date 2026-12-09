from __future__ import annotations

from dataclasses import dataclass


@dataclass(frozen=True)
class ValidationError:
    path: str
    message: str


class PolyTransitError(Exception):
    """Base class for all SDK errors."""


class ContractValidationError(PolyTransitError):
    """A payload did not satisfy its contract; nothing was published."""

    def __init__(self, contract: str, errors: list[ValidationError]):
        self.contract = contract
        self.errors = errors
        super().__init__(
            f"Payload failed validation against {contract}: "
            + "; ".join(f"{e.path}: {e.message}" for e in errors)
        )


class StartupError(PolyTransitError):
    """Startup failed (missing contract, registry or broker unavailable, invalid schema)."""


class TransportUnavailableError(PolyTransitError):
    """The broker is not reachable right now."""


# What publish() can tell you (docs/delivery-semantics.md). Returning normally means the broker CONFIRMED the message:
# it holds it durably. That is not the same as a consumer having processed it.
#
#   returns                         confirmed
#   ContractValidationError         not sent (payload failed the contract)
#   TransportUnavailableError       not sent (broker connection is down); safe to retry, no duplicate risk
#   PublishRejectedError            sent, broker refused it (nack); not confirmed
#   UnroutableMessageError          confirmed, but no queue was bound (only with fail_on_unroutable=True)
#   PublishOutcomeUnknownError      sent, but no confirm arrived (timeout / connection lost); may or may not exist
#   asyncio.CancelledError          before the send: not sent. While waiting for the confirm: outcome unknown.


class PublishRejectedError(PolyTransitError):
    """The broker negatively acknowledged the message (it could not take responsibility for it)."""


class UnroutableMessageError(PolyTransitError):
    """The broker confirmed the message but routed it to no queue (nobody is subscribed), and fail_on_unroutable is on."""


class EndpointNotFoundError(UnroutableMessageError):
    """A command was sent to an endpoint whose command queue does not exist (no worker of that application has ever started).
    Always raised for commands; nothing was delivered (docs/commands.md)."""

    def __init__(self, endpoint: str, message: str):
        super().__init__(message)
        self.endpoint = endpoint


class PublishOutcomeUnknownError(TransportUnavailableError):
    """The message was sent but the broker's answer never arrived. It may or may not be on the broker.

    Retrying can produce a duplicate, so consumers must tolerate redelivery (deduplicate on the envelope's messageId).
    Derives from TransportUnavailableError so existing handling for an unavailable broker keeps working.
    """
