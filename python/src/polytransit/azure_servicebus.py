"""The Azure Service Bus transport adapter (PT-930, docs/azure-service-bus-python.md, ADR 016).

Events over Service Bus topics and subscriptions and point-to-point commands over queues (PT-931), with the same wire
format and entity names as the .NET adapter (``PolyTransit.AzureServiceBus``): one **topic per event contract** (named exactly like the contract) and one **subscription per consuming
application** on it (named exactly like the application). Workers of one application compete on that application's subscription; two
applications each get their own copy. A Python producer and a .NET consumer (or the reverse) exchange real messages.

This module needs the optional ``azure`` extra (``pip install "polytransit[azure]"``); importing ``polytransit`` itself never loads it, so a
RabbitMQ-only application pulls in no Azure SDK. Request/response (docs/request-response-cloud-design.md) uses one session-enabled reply queue per
application, one session per process. Registry notifications (docs/contract-notifications-cloud-design.md) are heard on the topic ``polytransit.contracts`` through a
subscription of their own per process. Native scheduling is not supported and fails deterministically (:class:`~polytransit.transport.UnsupportedTransportCapabilityError`).

>>> from polytransit.azure_servicebus import AzureServiceBusOptions, AzureServiceBusTransport
>>> transport = AzureServiceBusTransport("billing", AzureServiceBusOptions(connection_string="Endpoint=sb://...;..."))
>>> m = Messaging("billing", transport=transport, registry_url="http://registry")
"""
from __future__ import annotations

import asyncio
import contextlib
import json
import logging
import re
import time
import uuid
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from typing import Any, Awaitable, Callable, NoReturn

try:
    from azure.core.exceptions import ClientAuthenticationError, HttpResponseError, ResourceExistsError, ResourceNotFoundError
    from azure.servicebus import ServiceBusMessage, ServiceBusReceivedMessage, ServiceBusReceiveMode
    from azure.servicebus import exceptions as _sb
    from azure.servicebus.aio import AutoLockRenewer, ServiceBusClient, ServiceBusReceiver, ServiceBusSender
    from azure.servicebus.aio.management import ServiceBusAdministrationClient
    from azure.servicebus.management import SqlRuleFilter
except ImportError as _ex:   # pragma: no cover - exercised only without the extra
    raise ImportError('The Azure Service Bus transport needs the optional dependencies: pip install "polytransit[azure]"') from _ex

from . import topology
from .contracts import ContractIdentity
from .envelope import (
    H_CORRELATION_ID, H_ERROR_CONSUMER, H_EXPIRES_AT, H_MESSAGE_KIND, H_ERROR_TIMESTAMP, H_INVALID_CONSUMER, H_INVALID_ERRORS, H_INVALID_TIMESTAMP, H_RETRY_COUNT, H_RETRY_REASON,
    H_RETRY_TIMESTAMP, utc_now,
)
from .errors import (
    EndpointNotFoundError, PublishOutcomeUnknownError, PublishRejectedError, StartupError, TransportUnavailableError,
)
from .pipeline import Disposition, InboundResult, read_retry_count
from .retry import RetrySchedule
from .transport import (
    ConsumeSettings, ConsumerEndpoint, InboundFailureNotifier, InboundTransportMessage, MessageTransport, OutboundTransportMessage, TransportCapabilities,
    TransportProvisioningMode, TransportResourceMissingError, classify_publish_outcome,
)

log = logging.getLogger("polytransit")

PROVIDER = "azure-service-bus"
MAX_TOPIC_LENGTH = 260
MAX_SUBSCRIPTION_LENGTH = 50
#: Addresses a redelivered copy to one application's subscription (a subscription rule uses it; the transport also enforces it on receive).
TARGET_APPLICATION_PROPERTY = "x-target-application"
TARGET_RULE_NAME = "polytransit-target"
COMMAND_QUEUE_SUFFIX = "._command"
#: The registry announces published contracts on this topic (the .NET registry and adapters use the same name).
NOTIFICATION_TOPIC = "polytransit.contracts"
NOTIFICATION_RESYNC_DELAY = 5.0
NOTIFICATION_MIN_RESYNC_INTERVAL = 60.0
#: Seconds after a connection problem during which the transport reports itself not ready (the SDK reconnects by itself and gives no positive signal; a publish in the window is "not sent", safe to retry).
PROBLEM_WINDOW = 10.0

_TOPIC = re.compile(r"^[A-Za-z0-9]([A-Za-z0-9._/-]*[A-Za-z0-9])?\Z")
_SUBSCRIPTION = re.compile(r"^[A-Za-z0-9]([A-Za-z0-9._-]*[A-Za-z0-9])?\Z")
#: The longest dead-letter description kept (Service Bus limits it; the SDK cannot attach custom properties when dead-lettering).
_DESCRIPTION_LIMIT = 4096


def topic_for(contract_name: str) -> str:
    """The topic of an event contract: its name (letters, digits, ``. _ - /``, at most 260 characters, starting and ending with a letter or digit).
    Raises ``ValueError`` for a name that can never be a topic (a configuration error, not a missing resource)."""
    if len(contract_name) > MAX_TOPIC_LENGTH or not _TOPIC.match(contract_name):
        raise ValueError(f"The contract name '{contract_name}' cannot be a Service Bus topic name (letters, digits, '.', '_', '-', '/', "
                         f"at most {MAX_TOPIC_LENGTH} characters, starting and ending with a letter or digit).")
    return contract_name


def subscription_for(application_name: str) -> str:
    """The subscription of a consuming application: its name (letters, digits, ``. _ -``, at most 50 characters, starting and ending with a letter or digit).
    Raises ``ValueError`` for a name that can never be a subscription."""
    if len(application_name) > MAX_SUBSCRIPTION_LENGTH or not _SUBSCRIPTION.match(application_name):
        raise ValueError(f"The application name '{application_name}' cannot be a Service Bus subscription name (letters, digits, '.', '_', '-', "
                         f"at most {MAX_SUBSCRIPTION_LENGTH} characters, starting and ending with a letter or digit). Shorten the application name.")
    return application_name


def command_queue_for(endpoint: str, contract_name: str) -> str:
    """The queue of commands of ``contract_name`` for ``endpoint``: ``<endpoint>/<contract>._command`` (the .NET name; ``/`` cannot occur in an endpoint, so two
    pairs never share a queue). Raises ``ValueError`` for names that can never be a queue."""
    name = f"{endpoint}/{contract_name}{COMMAND_QUEUE_SUFFIX}"
    if len(name) > MAX_TOPIC_LENGTH or not _TOPIC.match(name):
        raise ValueError(f"The endpoint '{endpoint}' and contract '{contract_name}' cannot be a Service Bus queue name (letters, digits, '.', '_', '-', '/', "
                         f"at most {MAX_TOPIC_LENGTH} characters, starting and ending with a letter or digit).")
    return name


REPLY_QUEUE_SUFFIX = "._reply"
#: A reply to a caller that is gone expires unread after this long when the response carries no ``x-expires-at`` (a live caller gets it in milliseconds).
REPLY_TTL_SECONDS = 60.0


def reply_queue_for(application_name: str) -> str:
    """The session-enabled reply queue of an application: ``<application>._reply``. Raises ``ValueError`` for a name that can never own one."""
    name = f"{application_name}{REPLY_QUEUE_SUFFIX}"
    if len(name) > MAX_TOPIC_LENGTH or not _TOPIC.match(name) or not topology.valid_reply_address(topology.reply_queue_name(application_name, "0" * 32)):
        raise ValueError(f"The application '{application_name}' cannot own a Service Bus reply queue (letters, digits, '.', '_', '-', at most {MAX_TOPIC_LENGTH} "
                         "characters, starting and ending with a letter or digit).")
    return name


def reply_target_for(address: str) -> tuple[str, str]:
    """The queue and session a validated reply address names (``<application>._reply.<32 hex>``). The broker entity is derived from the address, so a hostile
    ``x-reply-to`` can name nothing but the reply queue of an application."""
    if not topology.valid_reply_address(address):
        raise ValueError(f"'{address}' is not a valid reply address.")
    split = len(address) - 33   # '.' + 32 hex
    return reply_queue_for(address[:split - len(REPLY_QUEUE_SUFFIX)]), address[split + 1:]


def target_filter(application_name: str) -> str:
    """The SQL filter of the target rule: untargeted messages and copies addressed to this application."""
    return f"[{TARGET_APPLICATION_PROPERTY}] IS NULL OR [{TARGET_APPLICATION_PROPERTY}] = '{application_name.replace(chr(39), chr(39) * 2)}'"


@dataclass
class TransportStats:
    """Counters the transport keeps (the .NET adapter's meter ``PolyTransit.AzureServiceBus``, as plain numbers): read ``transport.stats``, or export them yourself."""

    published: int = 0
    publish_failed: dict[str, int] = field(default_factory=dict)   #: by neutral outcome: ``not_sent``, ``rejected``, ``unknown``, ``unroutable``
    settled: dict[str, int] = field(default_factory=dict)          #: by disposition: ``ack``, ``retry``, ``defer``, ``fault``, ``invalid``, ``discard``
    abandoned: int = 0                                             #: deliveries the broker accepted back (after a failure or a shutdown; a lost lock cannot be abandoned and counts in ``lock_lost``)
    lock_lost: int = 0                                             #: settlements the broker refused because the lock had expired

    def _failed(self, outcome: str) -> None:
        self.publish_failed[outcome] = self.publish_failed.get(outcome, 0) + 1


@dataclass
class AzureServiceBusOptions:
    """Configuration of the Azure Service Bus transport (docs/azure-service-bus-python.md). Mirrors the .NET ``AzureServiceBusOptions``.

    Set ``connection_string`` (a shared access key, or the development emulator) **or** ``fully_qualified_namespace`` with a ``credential``
    (an async ``azure.identity.aio`` credential such as ``DefaultAzureCredential()``: managed identity or Microsoft Entra ID).
    """

    connection_string: str | None = None
    fully_qualified_namespace: str | None = None
    credential: Any = None
    #: ``VERIFY_EXISTING`` (default): create nothing, fail at startup naming anything missing; needs Send and Listen only.
    #: ``CREATE_IF_MISSING``: create missing topics and subscriptions (idempotent, never altered afterwards); needs Manage.
    provisioning_mode: TransportProvisioningMode = TransportProvisioningMode.VERIFY_EXISTING
    #: Use the management API to create resources and to check a topic at startup. The development emulator has none: set False there.
    use_management_api: bool = True
    #: Messages one subscription may handle at once.
    max_concurrent_calls: int = 1
    #: Messages fetched ahead per receiver. 0 disables prefetch (best for long handlers: a prefetched message's lock is already running).
    prefetch_count: int = 0
    #: Seconds the message lock is renewed while a handler runs; a handler still running after this loses its lock and the message is delivered again.
    max_auto_lock_renewal_duration: float = 300.0
    #: Lock duration of subscriptions this transport creates (the SDK renews it while a handler runs).
    lock_duration: float = 60.0
    #: Deliveries before the broker dead-letters a message, on subscriptions this transport creates (infrastructure failures; handler results are settled explicitly).
    max_delivery_count: int = 10
    #: Seconds one send may take; past it the outcome is unknown.
    operation_timeout: float = 30.0
    #: Retries of a broker operation inside the SDK before the failure is reported.
    max_retries: int = 3
    #: Seconds a receiver waits for a message before polling again (also the longest a stop waits for an idle receiver).
    receive_wait: float = 5.0
    #: Registry notifications: the name of an existing subscription on the topic ``polytransit.contracts`` to listen on (Listen is enough, nothing is created). Without it
    #: every process creates its own ``ntf-<32 hex>`` subscription (needs ``CREATE_IF_MISSING`` and Manage on the topic), deleted at stop, removed by the broker after an hour idle.
    notification_subscription: str | None = None

    def validate(self) -> None:
        """Raise ``ValueError`` for settings that cannot work. Called when the transport is built, before any connection."""
        has_cs, has_ns = bool(self.connection_string and self.connection_string.strip()), bool(self.fully_qualified_namespace and self.fully_qualified_namespace.strip())
        if has_cs == has_ns:
            raise ValueError("Set either connection_string or fully_qualified_namespace with a credential (exactly one).")
        if has_ns and self.credential is None:
            raise ValueError("fully_qualified_namespace needs a credential (for example azure.identity.aio.DefaultAzureCredential()).")
        if has_cs and self.credential is not None:
            raise ValueError("credential is only used with fully_qualified_namespace; do not set it together with connection_string.")
        if self.provisioning_mode is TransportProvisioningMode.CREATE_IF_MISSING and not self.use_management_api:
            raise ValueError("CREATE_IF_MISSING needs the management API (use_management_api=True); with no management API (the emulator) use VERIFY_EXISTING.")
        if self.max_concurrent_calls < 1:
            raise ValueError("max_concurrent_calls must be at least 1.")
        if self.prefetch_count < 0:
            raise ValueError("prefetch_count must not be negative.")
        if self.max_auto_lock_renewal_duration < 0:
            raise ValueError("max_auto_lock_renewal_duration must not be negative.")
        if not 5 <= self.lock_duration <= 300:
            raise ValueError("lock_duration must be between 5 seconds and 5 minutes (Service Bus limit).")
        if self.max_delivery_count < 1:
            raise ValueError("max_delivery_count must be at least 1.")
        if self.operation_timeout <= 0:
            raise ValueError("operation_timeout must be positive.")
        if self.max_retries < 0:
            raise ValueError("max_retries must not be negative.")
        if self.receive_wait <= 0:
            raise ValueError("receive_wait must be positive.")
        if self.notification_subscription is not None:
            subscription_for(self.notification_subscription)   # raises ValueError for a name that can never be a subscription


def _headers(properties: Any) -> dict[str, str]:
    """The application properties as text (the AMQP layer returns bytes keys and values)."""
    out: dict[str, str] = {}
    for key, value in (properties or {}).items():
        if value is None:
            continue
        k = key.decode("utf-8", "replace") if isinstance(key, (bytes, bytearray)) else str(key)
        out[k] = value.decode("utf-8", "replace") if isinstance(value, (bytes, bytearray)) else str(value)
    return out


def _body(message: ServiceBusReceivedMessage) -> bytes:
    return b"".join(bytes(section) for section in message.body)


class AzureServiceBusTransport(MessageTransport):
    """Events and commands over Azure Service Bus. Pass it as ``Messaging(..., transport=...)``; it serves one application (its subscription name)."""

    provider = PROVIDER

    def event_destination(self, contract_name: str) -> str:
        return topic_for(contract_name)

    def command_destination(self, endpoint: str, contract_name: str) -> str:
        return command_queue_for(endpoint, contract_name)

    def __init__(self, application_name: str, options: AzureServiceBusOptions):
        options.validate()
        if not application_name or not application_name.strip():
            raise ValueError("application_name is required")
        self.application_name = application_name
        self._options = options
        self.capabilities = (TransportCapabilities.EVENTS | TransportCapabilities.CONSUMING | TransportCapabilities.COMMANDS | TransportCapabilities.REQUEST_REPLY
                             | TransportCapabilities.EVENT_ROUTE_PROVISIONING | TransportCapabilities.NOTIFICATIONS
                             | TransportCapabilities.PREPROVISIONED_RESOURCES | TransportCapabilities.FAILED_MESSAGE_INSPECT | TransportCapabilities.FAILED_MESSAGE_COUNT
                             | TransportCapabilities.FAILED_MESSAGE_REPLAY
                             | (TransportCapabilities.CREATES_RESOURCES if options.use_management_api else TransportCapabilities.NONE))
        self._publishes: list[ContractIdentity] = []
        self._client: ServiceBusClient | None = None
        self._admin: ServiceBusAdministrationClient | None = None
        self._credential_owned = False
        self._senders: dict[str, ServiceBusSender] = {}
        self._send_locks: dict[str, asyncio.Lock] = {}     # one send at a time per sender
        self._topics: set[str] = set()
        self._renewer: AutoLockRenewer | None = None
        self._workers: list[asyncio.Task[None]] = []
        self._reply_task: asyncio.Task[None] | None = None
        self._reply_stop = asyncio.Event()
        self._notify_task: asyncio.Task[None] | None = None
        self._notify_stop = asyncio.Event()
        self._notify_subscription: str | None = None      # the subscription this process created (and deletes), if any
        self._reconnect_callbacks: list[Callable[[], Awaitable[None]]] = []
        self._last_resync = 0.0
        self._resync_task: asyncio.Task[None] | None = None
        self._retry = RetrySchedule(5, 0.0, 0.0, 1.0, False)
        self._stopping = asyncio.Event()
        self._last_problem = 0.0   # time.monotonic() of the last connection problem; 0 = none
        self._started = False
        self.stats = TransportStats()
        self._shutdown_timeout = 30.0   # from Messaging(shutdown_timeout=...), set when consuming starts

    # -- lifecycle ------------------------------------------------------------------------------------------
    @property
    def is_ready(self) -> bool:
        """False before start, after stop, when a receiver has died, and for 10 seconds after the last connection problem a sender or receiver reported."""
        if not self._started or self._client is None:
            return False
        if any(w.done() for w in self._workers):
            return False
        return self._last_problem == 0.0 or time.monotonic() - self._last_problem > PROBLEM_WINDOW

    def _note_problem(self) -> None:
        self._last_problem = time.monotonic()

    def declare_publisher(self, contract: ContractIdentity) -> None:
        if contract not in self._publishes:
            self._publishes.append(contract)

    @staticmethod
    def is_unreachable(error: BaseException) -> bool:
        """A failure that says the namespace could not be reached right now (a startup may retry it)."""
        return isinstance(error, (_sb.ServiceBusConnectionError, _sb.ServiceBusCommunicationError, _sb.OperationTimeoutError, _sb.ServiceBusServerBusyError,
                                  ConnectionError, OSError, TimeoutError, asyncio.TimeoutError))

    def is_transient(self, error: BaseException) -> bool:
        return self.is_unreachable(error)

    async def start(self) -> None:
        await self._dispose_clients()   # a retried start must not leak the previous attempt's client
        self._stopping = asyncio.Event()
        opts = self._options
        identifier = f"polytransit-{self.application_name}"
        try:
            if opts.connection_string:
                self._client = ServiceBusClient.from_connection_string(opts.connection_string, retry_total=opts.max_retries, retry_mode="exponential", client_identifier=identifier)
                if opts.use_management_api:
                    self._admin = ServiceBusAdministrationClient.from_connection_string(opts.connection_string)
            else:
                self._client = ServiceBusClient(opts.fully_qualified_namespace, opts.credential, retry_total=opts.max_retries, retry_mode="exponential", client_identifier=identifier)
                if opts.use_management_api:
                    self._admin = ServiceBusAdministrationClient(opts.fully_qualified_namespace, opts.credential)
            self._renewer = AutoLockRenewer(max_lock_renewal_duration=opts.max_auto_lock_renewal_duration)
            # A publisher declares its topics when it starts, as the RabbitMQ transport declares its exchanges.
            for identity in self._publishes:
                await self.ensure_event_route(identity)
        except (TransportResourceMissingError, ValueError):
            await self._dispose_clients()   # startup failed: do not keep a half-started client (a retry starts again)
            raise
        except Exception as ex:  # noqa: BLE001
            await self._dispose_clients()
            raise StartupError(f"Azure Service Bus unavailable: {ex}") from ex
        self._started = True

    async def _dispose_clients(self) -> None:
        self._started = False
        await self._stop_reply_consumer()
        await self._stop_notifications()
        senders, self._senders = list(self._senders.values()), {}
        self._send_locks.clear()
        self._topics.clear()
        renewer, self._renewer = self._renewer, None
        admin, self._admin = self._admin, None
        client, self._client = self._client, None
        for closer in [*(s.close for s in senders), *(x.close for x in (renewer, admin, client) if x is not None)]:
            with contextlib.suppress(Exception):
                await closer()

    # -- notifications --------------------------------------------------------------------------------------
    def on_reconnect(self, callback: Callable[[], Awaitable[None]]) -> None:
        """Run ``callback`` when notifications may have been missed: after the listener starts and after a receive problem (at most once a minute)."""
        if callback not in self._reconnect_callbacks:
            self._reconnect_callbacks.append(callback)

    def _schedule_resync(self, recovered: bool = False) -> None:
        if not self._reconnect_callbacks or self._notify_stop.is_set() or (self._resync_task is not None and not self._resync_task.done()):
            return
        if not recovered and self._last_resync and time.monotonic() - self._last_resync < NOTIFICATION_MIN_RESYNC_INTERVAL:   # a recovery always reconciles
            return
        self._resync_task = asyncio.create_task(self._resync(), name="asb:notification-resync")

    async def _resync(self) -> None:
        stop = self._notify_stop
        with contextlib.suppress(asyncio.TimeoutError):
            await asyncio.wait_for(stop.wait(), NOTIFICATION_RESYNC_DELAY)
        if stop.is_set():
            return
        self._last_resync = time.monotonic()
        for callback in list(self._reconnect_callbacks):
            try:
                await callback()
            except asyncio.CancelledError:
                raise
            except Exception:  # noqa: BLE001
                log.exception("Reconciling contracts after a notification listener problem failed")

    async def start_notifications(self, on_notification: Callable[[bytes], Awaitable[None]]) -> None:
        """Listen for the registry's contract-published notifications on this process's own subscription of the topic ``polytransit.contracts``."""
        if self._client is None or not self._started:
            raise StartupError("The Azure Service Bus transport has not been started.")
        await self._stop_notifications()   # a second start replaces the first
        self._notify_stop = asyncio.Event()
        self._last_resync = 0.0
        try:
            subscription = await self._open_notification_subscription()
        except (TransportResourceMissingError, StartupError):
            raise
        except Exception as ex:  # noqa: BLE001
            await self._stop_notifications()
            if self.is_unreachable(ex):
                raise StartupError(f"Azure Service Bus unavailable: {ex}") from ex
            raise
        self._notify_task = asyncio.create_task(self._notification_loop(subscription, on_notification), name=f"asb:notifications#{subscription}")
        log.info("Listening for contract notifications on %s/%s", NOTIFICATION_TOPIC, subscription)
        self._schedule_resync()   # anything announced while no listener existed is repaired by reconciling now

    async def _open_notification_subscription(self) -> str:
        """Create (or take the configured) subscription and prove it can be read, so a missing entity or right fails startup naming it."""
        opts, topic = self._options, NOTIFICATION_TOPIC
        if opts.notification_subscription:
            subscription = opts.notification_subscription
        else:
            if opts.provisioning_mode is not TransportProvisioningMode.CREATE_IF_MISSING or self._admin is None:
                raise TransportResourceMissingError(
                    topic, "Contract notifications on Azure Service Bus need a subscription of their own per process: use provisioning_mode CREATE_IF_MISSING with the management API "
                           f"(Manage on the topic '{topic}'), or name an existing subscription in notification_subscription (created by your infrastructure code).")
            subscription = "ntf-" + uuid.uuid4().hex
            try:
                await self._admin.create_subscription(topic, subscription, auto_delete_on_idle=timedelta(hours=1), default_message_time_to_live=timedelta(minutes=10),
                                                      lock_duration=timedelta(seconds=30), max_delivery_count=3, dead_lettering_on_message_expiration=False,
                                                      user_metadata=self.application_name)
            except ResourceNotFoundError as ex:
                raise TransportResourceMissingError(topic, f"The Service Bus topic '{topic}' does not exist; create it in your infrastructure code (the registry announces on it, "
                                                           "applications listen on it).") from ex
            except (ClientAuthenticationError, HttpResponseError) as ex:
                if isinstance(ex, ClientAuthenticationError) or ex.status_code in (401, 403):
                    raise TransportResourceMissingError(topic, f"Not authorized to create a notification subscription on '{topic}': the identity needs Manage on that topic "
                                                               "(or name an existing subscription in notification_subscription).") from ex
                raise
            self._notify_subscription = subscription
        assert self._client is not None
        try:
            async with self._client.get_subscription_receiver(topic, subscription) as probe:
                await probe.peek_messages(max_message_count=1)
        except BaseException as ex:
            await self._delete_notification_subscription()
            if isinstance(ex, _sb.MessagingEntityNotFoundError):
                raise TransportResourceMissingError(f"{topic}/{subscription}", f"The Service Bus subscription '{subscription}' on topic '{topic}' does not exist.") from ex
            if isinstance(ex, (_sb.ServiceBusAuthorizationError, _sb.ServiceBusAuthenticationError)):
                raise TransportResourceMissingError(f"{topic}/{subscription}", f"Not authorized to listen on subscription '{subscription}' of topic '{topic}': "
                                                                               "the identity needs Listen (Azure Service Bus Data Receiver).") from ex
            if isinstance(ex, (_sb.ServiceBusConnectionError, _sb.ServiceBusCommunicationError, _sb.ServiceBusServerBusyError, ConnectionError)):
                raise StartupError(f"Azure Service Bus unavailable: {ex}") from ex
            if isinstance(ex, (_sb.OperationTimeoutError, _sb.ServiceBusError)):
                # The emulator reports a missing subscription as a timeout, so a timeout is reported as missing or unreachable; the operator must know which entity.
                raise TransportResourceMissingError(f"{topic}/{subscription}", f"Could not read the notification subscription '{subscription}' on topic '{topic}' ({ex}). "
                                                                               "It may not exist, the identity may lack Listen, or the namespace may be unreachable.") from ex
            raise
        return subscription

    async def _delete_notification_subscription(self) -> None:
        created, self._notify_subscription = self._notify_subscription, None
        if created is None or self._admin is None:
            return
        try:
            await asyncio.shield(self._admin.delete_subscription(NOTIFICATION_TOPIC, created))
        except Exception as ex:  # noqa: BLE001
            log.warning("Could not delete the notification subscription %s (the broker removes it after an hour idle): %s", created, ex)

    async def _stop_notifications(self) -> None:
        self._notify_stop.set()
        tasks = [t for t in (self._notify_task, self._resync_task) if t is not None]
        self._notify_task = self._resync_task = None
        if tasks:
            _, pending = await asyncio.wait(tasks, timeout=self._options.receive_wait + 5)
            for task in pending:
                task.cancel()
            if pending:
                await asyncio.wait(pending, timeout=5)
        await self._delete_notification_subscription()

    async def _notification_loop(self, subscription: str, on_notification: Callable[[bytes], Awaitable[None]]) -> None:
        """Receives announcements until stopped. Best effort: they are received and deleted, never retried. A broken receiver is reopened after a growing pause; a subscription
        the broker removed (idle for an hour) is created again, or the process would stay deaf."""
        stop, failures = self._notify_stop, 0
        while not stop.is_set():
            try:
                client = self._client
                if client is None:
                    return
                receiver = client.get_subscription_receiver(NOTIFICATION_TOPIC, subscription, receive_mode=ServiceBusReceiveMode.RECEIVE_AND_DELETE, max_wait_time=self._options.receive_wait)
                async with receiver:
                    while not stop.is_set():
                        batch = await receiver.receive_messages(max_message_count=10, max_wait_time=self._options.receive_wait)
                        if failures:
                            failures = 0
                            self._schedule_resync(recovered=True)   # the receive works again: repair what the outage swallowed
                        for message in batch:
                            try:
                                await on_notification(_body(message))
                            except asyncio.CancelledError:
                                raise
                            except Exception:  # noqa: BLE001
                                log.warning("A contract notification could not be processed", exc_info=True)
            except asyncio.CancelledError:
                raise
            except Exception as ex:  # noqa: BLE001
                failures += 1
                log.warning("Contract notification listener problem on %s/%s: %s", NOTIFICATION_TOPIC, subscription, ex)
                self._schedule_resync()
                if isinstance(ex, _sb.MessagingEntityNotFoundError) and not self._options.notification_subscription:
                    self._notify_subscription = None   # already gone: nothing to delete
                    try:
                        subscription = await self._open_notification_subscription()
                        log.warning("The notification subscription disappeared; listening on the new one %s", subscription)
                        failures = 0
                        continue
                    except asyncio.CancelledError:
                        raise
                    except Exception as again:  # noqa: BLE001
                        log.error("Could not recreate the notification subscription: %s", again)
                with contextlib.suppress(asyncio.TimeoutError):
                    await asyncio.wait_for(stop.wait(), min(60.0, 2.0 * 2 ** min(failures, 5)))

    async def stop(self) -> None:
        await self.stop_consuming()
        await self._dispose_clients()

    # -- provisioning ---------------------------------------------------------------------------------------
    @staticmethod
    def _unauthorized(resource: str, action: str, ex: BaseException) -> TransportResourceMissingError:
        return TransportResourceMissingError(resource, f"Not authorized to {action} '{resource}'. CREATE_IF_MISSING needs Manage rights; VERIFY_EXISTING needs Send and "
                                                       f"Listen (and Manage only to check topics through the management API). ({ex})")

    async def ensure_event_route(self, contract: ContractIdentity) -> None:
        """Create (CREATE_IF_MISSING) or verify (VERIFY_EXISTING, with the management API) the topic of an event contract. Idempotent."""
        if self._client is None:
            raise TransportUnavailableError("The transport is not started.")
        topic = topic_for(contract.name)
        if topic in self._topics:
            return
        if self._admin is not None:
            try:
                if self._options.provisioning_mode is TransportProvisioningMode.CREATE_IF_MISSING:
                    with contextlib.suppress(ResourceExistsError):
                        await self._admin.create_topic(topic)
                        log.info("Topology created: topic %s", topic)
                else:
                    try:
                        await self._admin.get_topic(topic)
                    except ResourceNotFoundError as ex:
                        raise TransportResourceMissingError(topic, f"The Service Bus topic '{topic}' does not exist. Create it (and a subscription per consuming "
                                                                   "application), or set provisioning_mode to CREATE_IF_MISSING.") from ex
            except (ClientAuthenticationError, HttpResponseError) as ex:
                if not isinstance(ex, ClientAuthenticationError) and ex.status_code not in (401, 403):
                    raise
                if self._options.provisioning_mode is TransportProvisioningMode.CREATE_IF_MISSING:
                    raise self._unauthorized(topic, "create", ex) from ex
                # A Send-only identity cannot look at the topic through the management API; the publish itself will name a missing topic.
                log.warning("Not authorized to check that topic '%s' exists (Manage rights, or use_management_api=False); the first publish will report it if it is missing", topic)
        self._topics.add(topic)

    async def _ensure_subscription(self, topic: str, subscription: str) -> None:
        opts = self._options
        if opts.provisioning_mode is TransportProvisioningMode.CREATE_IF_MISSING:
            assert self._admin is not None
            try:
                with contextlib.suppress(ResourceExistsError):
                    await self._admin.create_topic(topic)
                    log.info("Topology created: topic %s", topic)
                try:
                    await self._admin.create_subscription(topic, subscription, lock_duration=timedelta(seconds=opts.lock_duration), max_delivery_count=opts.max_delivery_count)
                except ResourceExistsError:
                    return   # never altered afterwards
                try:
                    # The target rule replaces the default match-everything rule: untargeted events and redelivery copies addressed to this application only.
                    await self._admin.create_rule(topic, subscription, TARGET_RULE_NAME, filter=SqlRuleFilter(target_filter(self.application_name)))
                    with contextlib.suppress(ResourceNotFoundError):
                        await self._admin.delete_rule(topic, subscription, "$Default")
                except BaseException:
                    # Never leave a subscription we created without its rule: the next start would find it and, never altering it, keep it that way.
                    with contextlib.suppress(Exception):
                        await asyncio.shield(self._admin.delete_subscription(topic, subscription))
                    raise
                log.info("Topology created: subscription %s/%s", topic, subscription)
            except (ClientAuthenticationError, HttpResponseError) as ex:
                if isinstance(ex, ClientAuthenticationError) or ex.status_code in (401, 403):
                    raise self._unauthorized(f"{topic}/{subscription}", "create", ex) from ex
                raise
            return
        # VERIFY_EXISTING: a read-only look at the subscription on the data plane (Listen is enough); nothing is created.
        assert self._client is not None
        try:
            async with self._client.get_subscription_receiver(topic, subscription) as probe:
                await probe.peek_messages(max_message_count=1)
        except _sb.MessagingEntityNotFoundError as ex:
            raise TransportResourceMissingError(
                f"{topic}/{subscription}", f"The Service Bus subscription '{subscription}' on topic '{topic}' does not exist. Create it (with the '{TARGET_RULE_NAME}' rule "
                                           "from docs/azure-service-bus.md), or set provisioning_mode to CREATE_IF_MISSING.") from ex
        except (_sb.ServiceBusAuthorizationError, _sb.ServiceBusAuthenticationError) as ex:
            raise self._unauthorized(f"{topic}/{subscription}", "listen on", ex) from ex

    async def _ensure_queue(self, queue: str, *, reply: bool = False) -> None:
        opts = self._options
        if opts.provisioning_mode is TransportProvisioningMode.CREATE_IF_MISSING:
            assert self._admin is not None
            try:
                if reply:
                    # The longest request lives one hour; a reply to a caller that is gone expires unread, never dead-lettered (nobody would look).
                    await self._admin.create_queue(queue, lock_duration=timedelta(seconds=opts.lock_duration), max_delivery_count=1, requires_session=True,
                                                   default_message_time_to_live=timedelta(hours=1), dead_lettering_on_message_expiration=False)
                else:
                    await self._admin.create_queue(queue, lock_duration=timedelta(seconds=opts.lock_duration), max_delivery_count=opts.max_delivery_count)
                log.info("Topology created: queue %s", queue)
            except ResourceExistsError:
                pass   # never altered afterwards
            except (ClientAuthenticationError, HttpResponseError) as ex:
                if isinstance(ex, ClientAuthenticationError) or ex.status_code in (401, 403):
                    raise self._unauthorized(queue, "create", ex) from ex
                raise
            if reply:
                await self._verify_reply_queue(queue)   # an existing queue is never altered, so one without sessions must fail now, not at the first timeout
            return
        if reply:
            await self._verify_reply_queue(queue)
            return
        # VERIFY_EXISTING: a read-only look at the queue on the data plane (Listen is enough); nothing is created.
        assert self._client is not None
        try:
            async with self._client.get_queue_receiver(queue) as probe:
                await probe.peek_messages(max_message_count=1)
        except _sb.MessagingEntityNotFoundError as ex:
            raise TransportResourceMissingError(queue, f"The Service Bus queue '{queue}' does not exist. Create it, or set provisioning_mode to CREATE_IF_MISSING.") from ex
        except (_sb.ServiceBusAuthorizationError, _sb.ServiceBusAuthenticationError) as ex:
            raise self._unauthorized(queue, "listen on", ex) from ex

    async def _verify_reply_queue(self, queue: str) -> None:
        """Checks that the reply queue exists and requires sessions, on the data plane (Listen is enough): a session is opened on a random id. A queue without
        sessions refuses it, so a misconfigured queue fails startup instead of timing out every request."""
        assert self._client is not None

        def missing(what: str) -> str:
            return f"The Service Bus reply queue '{queue}' {what}. Create it with requires_session=True, or set provisioning_mode to CREATE_IF_MISSING."

        try:
            async with self._client.get_queue_receiver(queue, session_id=uuid.uuid4().hex, max_wait_time=1) as probe:
                await probe.receive_messages(max_message_count=1, max_wait_time=1)
        except _sb.MessagingEntityNotFoundError as ex:
            raise TransportResourceMissingError(queue, missing("does not exist")) from ex
        except (_sb.ServiceBusAuthorizationError, _sb.ServiceBusAuthenticationError) as ex:
            raise self._unauthorized(queue, "listen on", ex) from ex
        except (_sb.ServiceBusConnectionError, _sb.ServiceBusCommunicationError, _sb.OperationTimeoutError, _sb.ServiceBusServerBusyError):
            raise
        except _sb.ServiceBusError as ex:
            if "session" not in str(ex).lower():   # anything but "a sessionful receiver cannot be created on an entity that does not require sessions": not a verdict on the queue
                raise
            raise TransportResourceMissingError(queue, missing(f"could not be opened as a session queue ({ex})")) from ex

    # -- publishing -----------------------------------------------------------------------------------------
    def _sender(self, entity: str, queue: bool = False) -> ServiceBusSender:
        assert self._client is not None
        key = ("q:" if queue else "t:") + entity
        sender = self._senders.get(key)
        if sender is None:
            sender = self._senders[key] = self._client.get_queue_sender(entity) if queue else self._client.get_topic_sender(entity)
        return sender

    async def _send(self, entity: str, queue: bool, message: ServiceBusMessage) -> None:
        """Send on the shared sender of ``entity``, one at a time: the SDK's sender breaks its link (and every other send on it fails) when sends overlap."""
        key = ("q:" if queue else "t:") + entity
        sender = self._sender(entity, queue)
        async with self._send_locks.setdefault(key, asyncio.Lock()):
            await sender.send_messages(message, timeout=self._options.operation_timeout)

    async def _raise_missing(self, endpoint: str | None, topic: str, cause: BaseException) -> NoReturn:
        """A send went to a queue or topic that does not exist: a command is unroutable (never created by a sender), an event is not sent. The cached sender is discarded so an entity created later is found."""
        if endpoint is not None:
            await self._drop_sender("q:" + topic)
            raise EndpointNotFoundError(endpoint, f"Service Bus has no queue '{topic}': the endpoint '{endpoint}' does not exist for this contract (no worker of it "
                                                  "has provisioned it), so the command was not sent.") from cause
        await self._drop_sender("t:" + topic)
        raise TransportResourceMissingError(topic, f"The Service Bus topic '{topic}' does not exist. Create it, or set provisioning_mode to CREATE_IF_MISSING.") from cause

    async def _entity_missing(self, name: str, *, queue: bool) -> bool:
        """True only when the management API confirms the queue or topic does not exist; False when it exists, cannot be asked in time, or the answer is unclear."""
        if self._admin is None:
            return False
        try:
            await asyncio.wait_for(self._admin.get_queue(name) if queue else self._admin.get_topic(name), timeout=self._options.operation_timeout)
        except ResourceNotFoundError:
            return True
        except Exception:   # no rights to ask, a timeout, a network problem: keep the original classification
            return False
        return False

    async def _drop_sender(self, key: str) -> None:
        """Forget a sender whose entity was not found (so one created later is found) and close its link."""
        sender = self._senders.pop(key, None)
        if sender is not None:
            with contextlib.suppress(Exception):
                await sender.close()

    async def publish(self, message: OutboundTransportMessage) -> None:
        try:
            await self._publish(message)
        except (asyncio.CancelledError, GeneratorExit):
            raise
        except Exception as ex:
            try:
                self.stats._failed(classify_publish_outcome(ex).value.replace("-", "_"))
            except Exception:  # noqa: BLE001 - not a publish outcome (a bug): nothing to count
                pass
            raise

    async def _publish(self, message: OutboundTransportMessage) -> None:
        if self._client is None or not self._started:
            raise TransportUnavailableError("Cannot publish: the transport is not started (or was stopped).")
        endpoint = message.endpoint
        try:
            topic = topic_for(message.contract.name) if endpoint is None else command_queue_for(endpoint, message.contract.name)
        except ValueError as ex:   # it can never be sent: refused at once, not retried as if a resource were missing
            raise PublishRejectedError(str(ex)) from ex
        headers = dict(message.headers)
        sb = ServiceBusMessage(message.body, content_type="application/json", message_id=message.message_id, correlation_id=headers.get(H_CORRELATION_ID),
                               application_properties=dict(headers),
                               time_to_live=timedelta(seconds=message.ttl_seconds) if message.ttl_seconds else None)   # persistent=False has no Service Bus meaning: always durable
        try:
            # CancelledError is deliberately not caught: before the send it means "not sent", after it "outcome unknown".
            await self._send(topic, endpoint is not None, sb)
            self._last_problem = 0.0
            self.stats.published += 1
        except _sb.MessagingEntityNotFoundError as ex:
            await self._raise_missing(endpoint, topic, ex)
        except (_sb.ServiceBusAuthorizationError, _sb.ServiceBusAuthenticationError) as ex:
            # A real namespace reports a send to an entity that does not exist as an authentication error (amqp:client-error), where the emulator says "not found".
            # With the management API, ask whether the entity exists before calling the error a refusal.
            if await self._entity_missing(topic, queue=endpoint is not None):
                await self._raise_missing(endpoint, topic, ex)
            raise PublishRejectedError(f"Not authorized to send to '{topic}': {ex}") from ex
        except (_sb.MessageSizeExceededError, _sb.MessagingEntityDisabledError) as ex:
            raise PublishRejectedError(f"Service Bus refused the message for '{topic}': {ex}") from ex
        except (_sb.ServiceBusServerBusyError, _sb.ServiceBusQuotaExceededError) as ex:   # transient: clears when the load or the backlog drains
            raise TransportUnavailableError(f"Service Bus did not accept the message for '{topic}' ({ex}); try again later.") from ex
        except _sb.ServiceBusError as ex:   # a timeout or a communication problem: the message may or may not have been accepted
            self._note_problem()
            raise PublishOutcomeUnknownError(f"Service Bus did not confirm the message for '{topic}' ({ex}). It may or may not have been accepted.") from ex
        except (TimeoutError, asyncio.TimeoutError, ConnectionError, OSError) as ex:
            self._note_problem()
            raise PublishOutcomeUnknownError(f"The Service Bus connection failed before the message for '{topic}' was confirmed ({ex}). It may or may not have been accepted.") from ex

    # -- request / response (docs/request-response-cloud-design.md) -----------------------------------------
    def validate_reply_owner(self, application_name: str) -> None:
        reply_queue_for(application_name)

    def is_valid_reply_address(self, address: object) -> bool:
        return topology.valid_reply_address(address)

    async def start_reply_consumer(self, on_reply: Callable[[InboundTransportMessage], Awaitable[None]]) -> str:
        """Open this process's session (new at every start) on the application's reply queue and return its address ``<application>._reply.<session>``."""
        if self._client is None or not self._started:
            raise StartupError("The Azure Service Bus transport has not been started.")
        queue = reply_queue_for(self.application_name)
        try:
            await self._ensure_queue(queue, reply=True)
        except TransportResourceMissingError:
            raise
        except Exception as ex:  # noqa: BLE001
            raise StartupError(f"Azure Service Bus unavailable: {ex}") from ex
        await self._stop_reply_consumer()   # a second start replaces the first, it never leaks it
        session = uuid.uuid4().hex
        self._reply_stop = asyncio.Event()
        self._reply_task = asyncio.create_task(self._reply_loop(queue, session, on_reply), name=f"asb:{queue}#{session}")
        address = topology.reply_queue_name(self.application_name, session)
        log.info("Reply queue %s session %s ready", queue, address)
        return address

    async def _stop_reply_consumer(self) -> None:
        task, self._reply_task = self._reply_task, None
        self._reply_stop.set()
        if task is None:
            return
        _, pending = await asyncio.wait([task], timeout=self._options.receive_wait + 5)
        for t in pending:
            t.cancel()
        if pending:
            await asyncio.wait(pending, timeout=5)

    async def _reply_loop(self, queue: str, session: str, on_reply: Callable[[InboundTransportMessage], Awaitable[None]]) -> None:
        """Receives this process's replies until the transport stops. A reply is never retried (a lost reply is a timeout), so they are received and deleted; a session
        that cannot be held or renewed is opened again after a pause."""
        stop = self._reply_stop
        while not stop.is_set():
            try:
                client = self._client
                if client is None:
                    return
                receiver = client.get_queue_receiver(queue, session_id=session, receive_mode=ServiceBusReceiveMode.RECEIVE_AND_DELETE, max_wait_time=self._options.receive_wait,
                                                     prefetch_count=self._options.prefetch_count)
                async with receiver:
                    renewed = time.monotonic()
                    window = 0.0   # the session lock lasts as long as the queue's lock duration (unknown for an existing queue: learned from the first lock)
                    while not stop.is_set():
                        batch = await receiver.receive_messages(max_message_count=10, max_wait_time=self._options.receive_wait)
                        for message in batch:
                            try:
                                await on_reply(InboundTransportMessage(_body(message), _headers(message.application_properties), message.message_id))
                            except asyncio.CancelledError:
                                raise
                            except Exception:  # noqa: BLE001
                                log.warning("Could not process a reply from %s", queue, exc_info=True)
                        locked_until = receiver.session.locked_until_utc
                        if window == 0.0 and locked_until is not None:
                            window = max(1.0, (locked_until - datetime.now(timezone.utc)).total_seconds())
                        if window and time.monotonic() - renewed > window / 3:
                            await receiver.session.renew_lock()
                            renewed = time.monotonic()
            except asyncio.CancelledError:
                raise
            except Exception as ex:  # noqa: BLE001 - the SDK reconnects by itself; back off so a broken namespace is not a hot loop
                if isinstance(ex, (_sb.MessagingEntityNotFoundError, _sb.ServiceBusAuthorizationError, _sb.ServiceBusAuthenticationError)):
                    log.error("Cannot receive replies from %s: %s", queue, ex)
                else:
                    log.warning("Service Bus error on reply queue %s: %s", queue, ex)
                with contextlib.suppress(asyncio.TimeoutError):
                    await asyncio.wait_for(stop.wait(), 1.0)

    async def publish_reply(self, reply_to: str, message: OutboundTransportMessage) -> None:
        """Send a reply into the caller's session. A reply to a queue that does not exist, nobody is waiting for: dropped and logged, never created here."""
        if self._client is None or not self._started:
            raise TransportUnavailableError("Cannot reply: the transport is not started (or was stopped).")
        queue, session = reply_target_for(reply_to)
        headers = dict(message.headers)
        # A live caller receives a reply in milliseconds; the TTL only bounds one to a caller that is gone. A response carries no x-expires-at today, so one minute
        # applies; when present it bounds the reply (1 second to 1 hour).
        ttl = REPLY_TTL_SECONDS
        try:
            expires = headers.get(H_EXPIRES_AT)
            if expires:
                ttl = (datetime.fromisoformat(expires.replace("Z", "+00:00")) - datetime.now(timezone.utc)).total_seconds()
        except ValueError:
            pass
        ttl = min(max(ttl, 1.0), 3600.0)
        sb = ServiceBusMessage(message.body, content_type="application/json", message_id=message.message_id, correlation_id=headers.get(H_CORRELATION_ID),
                               application_properties=headers, session_id=session, time_to_live=timedelta(seconds=ttl))
        try:
            await self._send(queue, True, sb)
            self._last_problem = 0.0
        except (asyncio.CancelledError, GeneratorExit):
            raise
        except _sb.MessagingEntityNotFoundError:
            await self._drop_reply_queue(reply_to, queue)
        except (_sb.ServiceBusAuthorizationError, _sb.ServiceBusAuthenticationError) as ex:
            # A real namespace reports a send to a queue that does not exist as an authentication error.
            if await self._entity_missing(queue, queue=True):
                await self._drop_reply_queue(reply_to, queue)
                return
            raise PublishRejectedError(f"Not authorized to send to '{queue}': {ex}") from ex
        except (_sb.MessageSizeExceededError, _sb.MessagingEntityDisabledError) as ex:
            raise PublishRejectedError(f"Service Bus refused the reply for '{queue}': {ex}") from ex
        except (_sb.ServiceBusServerBusyError, _sb.ServiceBusQuotaExceededError) as ex:
            raise TransportUnavailableError(f"Service Bus did not accept the reply for '{queue}' ({ex}); try again later.") from ex
        except _sb.ServiceBusError as ex:
            self._note_problem()
            raise PublishOutcomeUnknownError(f"Service Bus did not confirm the reply for '{queue}' ({ex}).") from ex
        except (TimeoutError, asyncio.TimeoutError, ConnectionError, OSError) as ex:
            self._note_problem()
            raise PublishOutcomeUnknownError(f"The Service Bus connection failed before the reply for '{queue}' was confirmed ({ex}).") from ex

    async def _drop_reply_queue(self, reply_to: str, queue: str) -> None:
        await self._drop_sender("q:" + queue)
        log.warning("Dropped a reply to %s: the reply queue %s does not exist", reply_to, queue)

    # -- consuming ------------------------------------------------------------------------------------------
    def consumer_name(self, contract: ContractIdentity, command: bool) -> str:
        """The consumer's identity (what the inbox keys on), the same as every SDK: ``<application>.<contract>`` for an event, ``<application>.<contract>._command`` for a command."""
        return topology.command_queue_name(self.application_name, contract.name) if command else f"{self.application_name}.{contract.name}"

    async def start_consuming(self, endpoints: list[ConsumerEndpoint], settings: ConsumeSettings) -> None:
        if self._client is None or not self._started:
            raise StartupError("The Azure Service Bus transport has not been started.")
        self._retry = settings.retry
        self._shutdown_timeout = settings.shutdown_timeout
        # A command-only application needs no subscription name.
        subscription = subscription_for(self.application_name) if any(not e.command for e in endpoints) else None
        entities = [(e, command_queue_for(self.application_name, e.contract.name) if e.command else topic_for(e.contract.name)) for e in endpoints]
        try:
            # Phase 1 verifies or creates every queue and subscription, so a missing one fails startup before any handler runs; phase 2 starts receiving.
            for endpoint, entity in entities:
                if endpoint.command:
                    await self._ensure_queue(entity)
                else:
                    assert subscription is not None
                    await self._ensure_subscription(entity, subscription)
        except TransportResourceMissingError:
            raise
        except Exception as ex:  # noqa: BLE001
            raise StartupError(f"Azure Service Bus unavailable: {ex}") from ex
        for endpoint, entity in entities:
            sub = None if endpoint.command else subscription
            for index in range(self._options.max_concurrent_calls):
                self._workers.append(asyncio.create_task(self._receive_loop(endpoint, entity, sub), name=f"asb:{entity}/{sub or ''}#{index}"))
            if endpoint.command:
                log.info("Command consumer started on queue %s for contract %s", entity, endpoint.contract)
            else:
                log.info("Consumer started on %s/%s for contract %s", entity, subscription, endpoint.contract)

    async def stop_consuming(self) -> None:
        """Stop taking deliveries, let in-flight handlers finish within the shutdown timeout, then cancel the rest (their messages are delivered again)."""
        self._stopping.set()
        workers, self._workers = self._workers, []
        if not workers:
            return
        _, pending = await asyncio.wait(workers, timeout=self._shutdown_timeout + self._options.receive_wait)
        for task in pending:
            task.cancel()   # the handler is cancelled and the message abandoned: another worker gets it now
        if pending:
            log.warning("Shutdown timeout: cancelled %d in-flight handler(s)", len(pending))
            await asyncio.wait(pending, timeout=10)
        for task in workers:
            if task.done() and not task.cancelled() and task.exception() is not None:
                log.debug("A receiver stopped with an error: %s", task.exception())

    async def _receive_loop(self, endpoint: ConsumerEndpoint, topic: str, subscription: str | None) -> None:
        """One receiver. It lives until the transport stops: a receiver that cannot open, or fails, is recreated after a pause."""
        while not self._stopping.is_set():
            try:
                client = self._client
                if client is None:
                    return
                settings = dict(max_wait_time=self._options.receive_wait, prefetch_count=self._options.prefetch_count, auto_lock_renewer=self._renewer)
                receiver = client.get_queue_receiver(topic, **settings) if subscription is None else client.get_subscription_receiver(topic, subscription, **settings)
                async with receiver:
                    while not self._stopping.is_set():
                        batch = await receiver.receive_messages(max_message_count=1, max_wait_time=self._options.receive_wait)
                        if batch:
                            self._last_problem = 0.0
                        for message in batch:
                            await self._on_message(receiver, message, endpoint, topic, subscription)
            except asyncio.CancelledError:
                raise
            except Exception as ex:  # noqa: BLE001 - the SDK reconnects by itself; back off so a broken namespace is not a hot loop
                self._note_problem()   # permanent problems (a deleted subscription, a lost role) are unhealthy too
                if isinstance(ex, (_sb.MessagingEntityNotFoundError, _sb.ServiceBusAuthorizationError, _sb.ServiceBusAuthenticationError)):
                    log.error("Cannot receive from %s: %s", _label(topic, subscription), ex)
                else:
                    log.warning("Service Bus receive error on %s: %s", _label(topic, subscription), ex)
                await self._pause(1.0)

    async def _pause(self, seconds: float) -> None:
        with contextlib.suppress(asyncio.TimeoutError):
            await asyncio.wait_for(self._stopping.wait(), seconds)

    async def _on_message(self, receiver: ServiceBusReceiver, message: ServiceBusReceivedMessage, endpoint: ConsumerEndpoint, topic: str, subscription: str | None) -> None:
        headers = _headers(message.application_properties)
        try:
            # A redelivery copy addressed to another application (the subscription rule normally keeps these out): not ours, drop our copy.
            target = headers.pop(TARGET_APPLICATION_PROPERTY, None)   # routing only: never shown to the handler
            if subscription is not None and target is not None and target != self.application_name:   # a command queue belongs to one endpoint already
                await receiver.complete_message(message)
                return
            inbound = InboundTransportMessage(_body(message), headers, headers.get("x-message-id") or message.message_id)
            result = await endpoint.handler.handle(inbound)
            await self._settle(receiver, message, headers, result, topic, subscription is None)
            self.stats.settled[result.disposition.value] = self.stats.settled.get(result.disposition.value, 0) + 1   # only a settlement the broker accepted
            if result.disposition in (Disposition.INVALID, Disposition.FAULT, Disposition.DISCARD) and isinstance(endpoint.handler, InboundFailureNotifier):
                try:
                    await endpoint.handler.notify_failure(inbound, result)
                except Exception:  # noqa: BLE001
                    log.warning("Could not notify the handler of a failed delivery", exc_info=True)
        except asyncio.CancelledError:
            # Shutdown timeout elapsed mid-handler: give the message back so another instance gets it now, not when the lock expires.
            await self._abandon(receiver, message)
            raise
        except Exception as ex:  # noqa: BLE001
            # Includes a lost lock or connection mid-flight: the broker delivers it again. Pause so a broken dependency cannot cause a hot redelivery loop.
            if isinstance(ex, (_sb.MessageLockLostError, _sb.AutoLockRenewFailed, _sb.AutoLockRenewTimeout)):
                self.stats.lock_lost += 1
                log.warning("The lock on a message from %s was lost; it will be delivered again", _label(topic, subscription))
            else:
                log.exception("Failed to complete a delivery from %s; it will be delivered again", _label(topic, subscription))
            await self._abandon(receiver, message)
            await self._pause(1.0)   # after the abandon, so a shutdown that cancels the pause has already given the message back

    async def _abandon(self, receiver: ServiceBusReceiver, message: ServiceBusReceivedMessage) -> None:
        try:
            await asyncio.shield(receiver.abandon_message(message))
            self.stats.abandoned += 1
        except Exception:  # noqa: BLE001
            log.debug("Could not abandon a delivery (its lock is probably lost); the broker delivers it again")

    async def _settle(self, receiver: ServiceBusReceiver, message: ServiceBusReceivedMessage, headers: dict[str, str], result: InboundResult, topic: str, queue: bool = False) -> None:
        match result.disposition:
            case Disposition.ACK | Disposition.DISCARD:
                await receiver.complete_message(message)
            case Disposition.RETRY:
                # Wait in the broker, not here: a copy addressed to this application's subscription is scheduled for the delay, then the original is completed.
                failed = read_retry_count(headers) + 1
                await self._redeliver(topic, queue, message, headers, {H_RETRY_COUNT: str(failed), H_RETRY_REASON: result.reason or "consumer failed",
                                                                H_RETRY_TIMESTAMP: utc_now()}, self._retry.delay_ms(failed) / 1000)
                await receiver.complete_message(message)
            case Disposition.DEFER:
                delay = self._retry.delay_ms(max(1, read_retry_count(headers))) / 1000
                await self._redeliver(topic, queue, message, headers, {H_RETRY_REASON: result.reason or "deferred"}, delay if delay > 0 else 1.0)
                await receiver.complete_message(message)
            case Disposition.INVALID:
                errors = json.dumps([{"path": e.path, "message": e.message} for e in result.errors], ensure_ascii=False)
                await receiver.dead_letter_message(message, reason="invalid", error_description=_description(result.reason or "invalid message", H_INVALID_ERRORS, errors,
                                                                                                          H_INVALID_TIMESTAMP, utc_now(), H_INVALID_CONSUMER, self.application_name))
                log.warning("Invalid message dead-lettered on %s: %s", _label(topic, None if queue else self.application_name), result.reason)
            case Disposition.FAULT:
                await receiver.dead_letter_message(message, reason="fault", error_description=_description(result.reason or "consumer failed", H_ERROR_TIMESTAMP, utc_now(),
                                                                                                        H_ERROR_CONSUMER, self.application_name))
                log.error("Message dead-lettered on %s after repeated consumer failures: %s", _label(topic, None if queue else self.application_name), result.reason)

    async def _redeliver(self, topic: str, queue: bool, original: ServiceBusReceivedMessage, headers: dict[str, str], extra: dict[str, str], delay: float) -> None:
        """A copy of the delivery, addressed to this application's subscription only, becoming visible after ``delay`` seconds."""
        # A fresh broker message id: a topic with duplicate detection would drop a copy that reused the original's. The PolyTransit id stays in x-message-id.
        properties = {**headers, **extra}
        if not queue:
            properties[TARGET_APPLICATION_PROPERTY] = self.application_name   # a command queue belongs to one endpoint already
        copy = ServiceBusMessage(_body(original), content_type=original.content_type, message_id=uuid.uuid4().hex, correlation_id=original.correlation_id,
                                 application_properties=properties)
        if headers.get(H_MESSAGE_KIND) == "request" and original.expires_at_utc is not None:   # a request keeps its deadline across a retry
            copy.time_to_live = timedelta(seconds=max(1.0, (original.expires_at_utc - datetime.now(timezone.utc)).total_seconds()))
        sender = self._sender(topic, queue)
        async with self._send_locks.setdefault(("q:" if queue else "t:") + topic, asyncio.Lock()):
            if delay <= 0:
                await sender.send_messages(copy)
            else:
                await sender.schedule_messages(copy, datetime.now(timezone.utc) + timedelta(seconds=delay))


def _label(entity: str, subscription: str | None) -> str:
    """The entity in a log line: ``topic/subscription`` for an event, the queue name for a command."""
    return entity if subscription is None else f"{entity}/{subscription}"


def _description(reason: str, *pairs: str) -> str:
    """The dead-letter description: the reason, then the diagnostics (``key=value``). The Python SDK cannot attach custom properties when dead-lettering."""
    text = reason + "".join(f"; {pairs[i]}={pairs[i + 1]}" for i in range(0, len(pairs), 2))
    return text if len(text) <= _DESCRIPTION_LIMIT else text[:_DESCRIPTION_LIMIT - 1] + "…"


__all__ = ["AzureServiceBusOptions", "AzureServiceBusTransport", "TransportStats", "topic_for", "subscription_for", "command_queue_for", "reply_queue_for", "reply_target_for", "target_filter", "TARGET_APPLICATION_PROPERTY", "TARGET_RULE_NAME"]
