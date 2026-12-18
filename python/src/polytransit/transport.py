"""The provider-neutral transport contract (PT-925, docs/transports.md, ADR 015).

``Messaging`` owns everything that is the same on every broker: contract loading and validation, the canonical envelope, correlation and
trace headers, the stable message id, retry policy, the inbox and handler dispatch. A *transport* owns what differs: connecting, declaring
or verifying resources, publishing with the broker's confirmation, delivering messages and settling them. RabbitMQ is the first adapter
(:class:`polytransit.rabbitmq.RabbitMqTransport`); another broker implements these interfaces without touching the core.

A transport declares what it can do in :attr:`MessageTransport.capabilities`. Using something it lacks fails deterministically with
:class:`UnsupportedTransportCapabilityError` (at declaration or startup where possible, otherwise at the call); nothing is emulated.
"""
from __future__ import annotations

import enum
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from typing import Protocol, runtime_checkable

from .contracts import ContractIdentity
from .errors import (
    EndpointNotFoundError, PolyTransitError, PublishOutcomeUnknownError, PublishRejectedError, TransportUnavailableError, UnroutableMessageError,
)
from .pipeline import InboundResult
from .retry import RetrySchedule


class TransportCapabilities(enum.Flag):
    """What an adapter can do. A transport reports exactly what it honours, no more."""

    NONE = 0
    EVENTS = enum.auto()                      #: publish an event to every consuming application
    CONSUMING = enum.auto()                   #: deliver messages to handlers (see :class:`ConsumerTransport`)
    COMMANDS = enum.auto()                    #: point-to-point commands to a named endpoint
    REQUEST_REPLY = enum.auto()               #: reply addresses and replies (see :class:`RequestTransport`)
    EVENT_ROUTE_PROVISIONING = enum.auto()    #: create or verify the route of a published event (see :class:`EventRouteTransport`)
    UNROUTABLE_DETECTION = enum.auto()        #: an event nobody can receive can be reported
    CREATES_RESOURCES = enum.auto()           #: can create the broker resources it needs
    PREPROVISIONED_RESOURCES = enum.auto()    #: can run against resources an administrator created
    DELAYED_DELIVERY = enum.auto()            #: native scheduled delivery (not used for retry delays)
    NOTIFICATIONS = enum.auto()               #: registry "contract published" notifications (see :class:`NotificationTransport`)
    FAILED_MESSAGE_INSPECT = enum.auto()      #: list failed messages as normalized records without removing them (docs/failed-messages-design.md)
    FAILED_MESSAGE_COUNT = enum.auto()        #: count failed messages per entity
    FAILED_MESSAGE_REPLAY = enum.auto()       #: re-enqueue failed messages to their source and settle the originals after the copy is accepted


class PublishOutcome(enum.Enum):
    """The neutral meaning of a publish result, the same for every provider (docs/transports.md)."""

    ACCEPTED = "accepted"       #: the broker took responsibility; not that anyone processed it
    NOT_SENT = "not-sent"       #: nothing left this process (invalid state, broker unreachable): safe to retry
    REJECTED = "rejected"       #: the broker refused it
    UNROUTABLE = "unroutable"   #: accepted but nowhere to deliver (only where detectable)
    UNKNOWN = "unknown"         #: no answer arrived; it may exist, so a retry may duplicate


def classify_publish_outcome(error: BaseException | None) -> PublishOutcome:
    """Map what :meth:`MessageTransport.publish` raised (or ``None`` for a normal return) onto the neutral outcome."""
    if error is None:
        return PublishOutcome.ACCEPTED
    if isinstance(error, PublishOutcomeUnknownError):          # a subclass of TransportUnavailableError: test it first
        return PublishOutcome.UNKNOWN
    if isinstance(error, UnroutableMessageError):              # includes EndpointNotFoundError
        return PublishOutcome.UNROUTABLE
    if isinstance(error, PublishRejectedError):
        return PublishOutcome.REJECTED
    if isinstance(error, TransportResourceMissingError):       # the destination does not exist: nothing was sent
        return PublishOutcome.NOT_SENT
    if isinstance(error, TransportUnavailableError):
        return PublishOutcome.NOT_SENT
    raise error


class UnsupportedTransportCapabilityError(PolyTransitError):
    """The configured transport lacks a capability the application asked for. Never degraded: a command is not published as an event."""

    def __init__(self, provider: str, capability: TransportCapabilities, detail: str = ""):
        self.provider, self.capability = provider, capability
        name = capability.name or str(capability)
        super().__init__(f"The '{provider}' transport does not support {name}." + (f" {detail}" if detail else ""))


class TransportResourceMissingError(PolyTransitError):
    """A resource a pre-provisioned adapter needs does not exist (nothing is created in verify-only mode)."""

    def __init__(self, resource: str, detail: str = ""):
        self.resource = resource
        super().__init__(f"The transport resource '{resource}' does not exist." + (f" {detail}" if detail else ""))


class TransportProvisioningMode(enum.Enum):
    CREATE_IF_MISSING = "create-if-missing"   #: create what is missing; an incompatible existing resource is a conflict, never altered
    VERIFY_EXISTING = "verify-existing"       #: create nothing; fail at startup naming what is missing


@dataclass(frozen=True)
class OutboundTransportMessage:
    """A prepared message: the canonical envelope bytes and its headers. The transport never rewrites either.

    ``endpoint`` is set for a command (the receiving application's name); events leave it ``None``. ``ttl_seconds`` bounds how long the
    broker may keep it (requests); ``persistent`` is false for replies, which are worthless once their caller is gone.
    """

    contract: ContractIdentity
    body: bytes
    headers: dict[str, str]
    endpoint: str | None = None
    ttl_seconds: float | None = None
    persistent: bool = True

    @property
    def message_id(self) -> str:
        from .envelope import H_MESSAGE_ID
        return self.headers[H_MESSAGE_ID]


@dataclass(frozen=True)
class InboundTransportMessage:
    """What the transport hands the core: the body and the headers as text. Settling is the transport's own business (it holds the delivery)."""

    body: bytes
    headers: dict[str, str]
    message_id: str | None = None


@runtime_checkable
class InboundHandler(Protocol):
    """The core's side of a delivery. It returns what the consumer pipeline decided; the transport settles the delivery accordingly."""

    async def handle(self, message: InboundTransportMessage) -> InboundResult: ...


@runtime_checkable
class InboundFailureNotifier(Protocol):
    """Optional on a handler: told after a delivery was settled as invalid, faulted or discarded (used to answer a failed request)."""

    async def notify_failure(self, message: InboundTransportMessage, result: InboundResult) -> None: ...


@dataclass(frozen=True)
class ConsumerEndpoint:
    """One contract a transport delivers: events for every application, or commands for this one (``command=True``)."""

    contract: ContractIdentity
    handler: InboundHandler
    command: bool = False


@dataclass(frozen=True)
class ConsumeSettings:
    """How consuming behaves, independent of the broker: the retry policy and the bounded shutdown (the adapter maps them onto its own mechanisms)."""

    retry: RetrySchedule
    shutdown_timeout: float = 30.0


class MessageTransport:
    """Lifecycle and publishing every adapter has. Subclass it and add the interfaces below for what it can do."""

    #: The adapter's name, for diagnostics and the unsupported-capability error ("rabbitmq", "azure-service-bus", ...).
    provider: str = "unknown"
    capabilities: TransportCapabilities = TransportCapabilities.NONE

    @property
    def is_ready(self) -> bool:
        """Whether the connection is usable right now (a health check; false before start and while recovering)."""
        raise NotImplementedError

    def declare_publisher(self, contract: ContractIdentity) -> None:
        """Called before :meth:`start` for each event contract this application publishes (so start can create or verify its route)."""

    async def start(self) -> None:
        """Connect and declare or verify what publishing needs. Raises :class:`~polytransit.errors.StartupError`; its ``__cause__`` is the
        underlying error, which :meth:`is_transient` classifies for the startup retry window."""
        raise NotImplementedError

    async def stop(self) -> None:
        """Release everything. Idempotent."""
        raise NotImplementedError

    def is_transient(self, error: BaseException) -> bool:
        """Whether ``error`` (a startup failure's cause) is worth retrying within ``startup_retry_timeout``."""
        return False

    async def publish(self, message: OutboundTransportMessage) -> None:
        """Send ``message`` and return once the broker took responsibility for it.

        Raises (the neutral outcomes, see :func:`classify_publish_outcome`): :class:`TransportUnavailableError` (not sent),
        :class:`PublishRejectedError`, :class:`UnroutableMessageError` or :class:`EndpointNotFoundError` (a command to a missing endpoint),
        :class:`PublishOutcomeUnknownError`. A command (``message.endpoint`` set) on a transport without ``COMMANDS`` raises
        :class:`UnsupportedTransportCapabilityError`.
        """
        raise NotImplementedError

    def require(self, capability: TransportCapabilities, detail: str = "") -> None:
        """Raise :class:`UnsupportedTransportCapabilityError` unless this transport has ``capability``."""
        if capability not in self.capabilities:
            raise UnsupportedTransportCapabilityError(self.provider, capability, detail)


@runtime_checkable
class ConsumerTransport(Protocol):
    """Delivers messages to handlers and settles them according to what the handler's pipeline returned (settling is separate from dispatch)."""

    def consumer_name(self, contract: ContractIdentity, command: bool) -> str:
        """The consumer's identity on this broker (a queue or subscription name). The inbox keys duplicate suppression on it."""

    async def start_consuming(self, endpoints: list[ConsumerEndpoint], settings: ConsumeSettings) -> None:
        """Provision or verify every endpoint's resources first (a conflict fails before any handler can run), then start delivering."""

    async def stop_consuming(self) -> None:
        """Stop taking deliveries, let in-flight handlers finish within ``settings.shutdown_timeout``, then cancel the rest (their messages are redelivered)."""


@runtime_checkable
class EventRouteTransport(Protocol):
    """Creates or verifies the route of an event this application publishes, on demand (idempotent)."""

    async def ensure_event_route(self, contract: ContractIdentity) -> None: ...


@runtime_checkable
class RequestTransport(Protocol):
    """What request/response needs: an address for replies and a way to answer."""

    def validate_reply_owner(self, application_name: str) -> None:
        """Raise ``ValueError`` when ``application_name`` cannot own a reply address on this transport."""

    def is_valid_reply_address(self, address: object) -> bool: ...

    async def start_reply_consumer(self, on_reply: Callable[[InboundTransportMessage], Awaitable[None]]) -> str:
        """Create this instance's private reply address, deliver what arrives on it to ``on_reply``, and return the address."""

    async def publish_reply(self, reply_to: str, message: OutboundTransportMessage) -> None:
        """Send a reply to ``reply_to``; a vanished caller is not an error."""


@runtime_checkable
class NotificationTransport(Protocol):
    """Registry "contract published" notifications (docs/contract-notifications.md): best effort, every running instance hears each one."""

    async def start_notifications(self, on_notification: Callable[[bytes], Awaitable[None]]) -> None: ...

    def on_reconnect(self, callback: Callable[[], Awaitable[None]]) -> None:
        """Call ``callback`` after the broker connection is re-established (notifications may have been missed meanwhile)."""


__all__ = [
    "TransportCapabilities", "PublishOutcome", "classify_publish_outcome", "UnsupportedTransportCapabilityError", "TransportResourceMissingError",
    "TransportProvisioningMode", "OutboundTransportMessage", "InboundTransportMessage", "InboundHandler", "InboundFailureNotifier", "ConsumerEndpoint",
    "ConsumeSettings", "MessageTransport", "ConsumerTransport", "EventRouteTransport", "RequestTransport", "NotificationTransport",
    "EndpointNotFoundError",
]
