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


class TopologyConflictError(StartupError):
    """A queue already exists with settings that differ from what the SDK declares. The SDK never deletes or alters a queue (docs/topology.md)."""

    def __init__(self, queue: str, requested: str, detail: str = "", wait_queue: bool = False):
        self.queue, self.requested = queue, requested
        suffix = f" ({detail})" if detail else ""
        if wait_queue:
            msg = (f"Retry wait queue '{queue}' already exists with different settings than PolyTransit declares{suffix}. PolyTransit never deletes or "
                   "changes an existing queue; once the wait queue is empty, delete it yourself and restart (see docs/topology.md).")
        else:
            msg = (f"Queue '{queue}' already exists with settings that differ from what the configured '{requested}' queue policy declares (a different queue type or other arguments){suffix}. PolyTransit never "
                   "deletes or changes an existing queue. Either configure the queue type it already has, or migrate the queue yourself (create a new "
                   "queue, shovel the messages across, then delete the old one); see docs/topology.md.")
        super().__init__(msg)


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


class InvalidMessageError(PolyTransitError):
    """Raised by a handler wrapper when the message itself is unusable and would fail identically on every attempt: it goes straight to
    the invalid queue instead of through the retry schedule."""


class RequestTimeoutError(PolyTransitError):
    """No response arrived within the timeout. Says nothing about whether the handler ran (docs/request-response.md)."""


class RequestFailedError(PolyTransitError):
    """The responder answered with an error: ``code`` is ``handler-failed``, ``invalid-request`` or an application code."""

    def __init__(self, code: str, message: str):
        super().__init__(f"Request failed ({code}): {message}")
        self.code, self.reason = code, message


class InvalidResponseError(PolyTransitError):
    """A reply for this request arrived but is not a valid response (not well formed, wrong contract, or failed its schema)."""


_CODE = __import__("re").compile(r"[a-z][a-z0-9-]{0,63}")
RESERVED_CODES = ("handler-failed", "invalid-request")


class RequestFailure(PolyTransitError):
    """Raise from a request handler to reject the request on purpose: the caller gets a failed response with this ``code`` and
    ``message`` at once, and nothing is retried. ``code`` is lower-case words joined by '-'; ``handler-failed`` and ``invalid-request`` are reserved."""

    def __init__(self, code: str, message: str = ""):
        if not _CODE.fullmatch(code or "") or code in RESERVED_CODES:
            raise ValueError(f"'{code}' is not a usable failure code: lower-case letters, digits and '-', starting with a letter, up to 64; "
                             f"{' and '.join(RESERVED_CODES)} are reserved.")
        if len(message) > 1024:   # Unicode code points, in every SDK (a UTF-16 count would disagree on non-BMP text)
            raise ValueError("message is longer than 1024 characters")
        super().__init__(message or code)
        self.code, self.reason = code, message or code
