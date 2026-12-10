from __future__ import annotations

import asyncio
import json
import logging
import random
import uuid
from datetime import datetime, timedelta, timezone
from collections.abc import Awaitable, Callable
from typing import Any

import aio_pika
import aiormq
import httpx
from aiormq.abc import DeliveredMessage
from aio_pika.abc import AbstractIncomingMessage

from . import telemetry, topology
from .contracts import Contract, ContractIdentity, SchemaValidator
from .envelope import (
    H_CONTRACT_VERSION, H_ERROR_CONSUMER, H_ERROR_REASON, H_ERROR_TIMESTAMP, H_INVALID_CONSUMER, H_INVALID_ERRORS,
    H_INVALID_REASON, H_INVALID_TIMESTAMP, H_MESSAGE_ID, H_MESSAGE_TYPE, H_ORIGINAL_QUEUE, H_PROTOCOL, H_RETRY_COUNT, H_RETRY_REASON, H_RETRY_TIMESTAMP, H_SOURCE,
    PROTOCOL_VERSION, H_ENDPOINT, H_MESSAGE_KIND, H_REPLY_TO, H_EXPIRES_AT, H_IN_REPLY_TO, H_REPLY_STATUS, ERROR_RESPONSE_TYPE,
)
from .errors import (
    ContractValidationError, EndpointNotFoundError, InvalidMessageError, InvalidResponseError, PublishOutcomeUnknownError, PublishRejectedError, RequestFailedError,
    RequestFailure, RequestTimeoutError, StartupError, TopologyConflictError, TransportUnavailableError, UnroutableMessageError,
)
from .pipeline import ConsumerPipeline, Disposition, Handler, MessageContext, read_retry_count
from .refresh import ContractStore, RefreshOutcome, RefreshResult
from .registry import RegistryClient, RegistryToken
from . import notifications as _notifications
from .inbox import InboxGuard, InboxOptions, InboxStore
from .retry import RetrySchedule

log = logging.getLogger("polytransit")

_TRANSIENT = (aiormq.exceptions.AMQPConnectionError, ConnectionError, OSError, asyncio.TimeoutError, httpx.TransportError)


def _utc_now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")


_CLOCK_TOLERANCE = 5   # seconds: x-expires-at is on the caller's clock


def _expired(expires_at: str | None) -> bool:
    """Whether an ``x-expires-at`` instant has passed; a missing or malformed value never expires a request."""
    if not expires_at:
        return False
    try:
        return datetime.strptime(expires_at, "%Y-%m-%dT%H:%M:%S.%fZ").replace(tzinfo=timezone.utc) + timedelta(seconds=_CLOCK_TOLERANCE) < datetime.now(timezone.utc)
    except ValueError:
        return False


def _normalize_headers(raw: Any) -> dict[str, str]:
    out: dict[str, str] = {}
    for k, v in (raw or {}).items():
        if v is None:
            continue
        out[str(k)] = v.decode("utf-8", "replace") if isinstance(v, (bytes, bytearray)) else str(v)
    return out


class _Accepted:
    """The extra versions one consumer accepts, read from the shared store."""

    def __init__(self, store: ContractStore, identities: list[ContractIdentity], nudge: Any):
        self._store, self._identities, self._nudge = store, set(identities), nudge

    def lookup(self, identity: ContractIdentity) -> Contract | None:
        return self._store.get(identity) if identity in self._identities else None

    def is_configured(self, identity: ContractIdentity) -> bool:
        return identity in self._identities

    def nudge(self, identity: ContractIdentity) -> None:
        self._nudge(identity)


class Messaging:
    """One application's connection to the framework.

    >>> m = Messaging("py-app", registry_url="http://localhost:5050", amqp_url="amqp://guest:guest@localhost/")
    >>> m.publishes("orders.order-submitted:1.0")
    >>> m.consumes("orders.order-submitted:1.0", handler)
    >>> async with m:
    ...     await m.publish("orders.order-submitted", {...})
    """

    def __init__(
        self,
        application_name: str,
        *,
        amqp_url: str,
        registry_url: str | None = None,
        registry_token: RegistryToken = None,
        prefetch: int = 16,
        queue_type: str = "classic",
        contract_queue_types: dict[str, str] | None = None,
        max_consumer_attempts: int = 5,
        discard_on_failure: bool = False,
        startup_retry_timeout: float = 0.0,
        shutdown_timeout: float = 30.0,
        confirm_timeout: float = 30.0,
        fail_on_unroutable: bool = False,
        retry_initial_delay: float = 1.0,
        retry_max_delay: float = 60.0,
        retry_backoff_factor: float = 2.0,
        retry_jitter: bool = True,
        inbox: InboxStore | None = None,
        inbox_options: InboxOptions | None = None,
        contract_refresh_interval: float = 0.0,
        refresh_on_notification: bool = False,
        tracing: bool = True,
    ):
        if not application_name or not application_name.strip():
            raise ValueError("application_name is required")
        self.application_name = application_name
        self._registry_url, self._amqp_url = registry_url, amqp_url
        self._registry_token = registry_token
        # Queue policy (docs/topology.md): the type of the consumer, invalid and error queues; retry wait queues are always quorum.
        if not topology.valid_prefetch(prefetch):
            raise ValueError(f"prefetch must be an integer from 1 to 65535, not {prefetch!r}")
        self._warned_overrides = False
        self._queue_type, self._contract_queue_types = queue_type, dict(contract_queue_types or {})
        for where, value in [("queue_type", queue_type), *((f"contract_queue_types[{c!r}]", t) for c, t in self._contract_queue_types.items())]:
            if not topology.valid_queue_type(value):
                raise ValueError(f"{where} {value!r} is not supported; use 'classic' or 'quorum'")
        for contract in self._contract_queue_types:
            if not isinstance(contract, str) or contract != contract.lower():
                raise ValueError(f"contract_queue_types key {contract!r} must be the lower-case contract name")
        self._prefetch, self._max_attempts, self._discard = prefetch, max_consumer_attempts, discard_on_failure
        self._startup_retry, self._shutdown_timeout = startup_retry_timeout, shutdown_timeout
        # Delay before each retry, waited out inside the broker (docs/adr/001): initial * factor^(n-1), capped, optional jitter.
        # retry_initial_delay=0 redelivers immediately.
        self._schedule = RetrySchedule(max_consumer_attempts, retry_initial_delay, retry_max_delay, retry_backoff_factor, retry_jitter)
        # confirm_timeout: how long publish() waits for the broker's confirm before the outcome is "unknown".
        # fail_on_unroutable: raise UnroutableMessageError when no queue is bound to the contract's exchange. Off by default:
        # with publish/subscribe, having no subscriber yet is normal and the broker silently drops the message.
        self._confirm_timeout, self._fail_on_unroutable = confirm_timeout, fail_on_unroutable
        # Opt-in duplicate suppression by message id (docs/idempotency.md).
        self._inbox = InboxGuard(inbox, inbox_options) if inbox is not None else None
        # tracing=False: no spans, no traceparent written, an incoming one ignored. Correlation ids still work (docs/observability.md).
        self._tracing = tracing
        # Contracts declared WITHOUT validate=False: loaded from the registry and enforced. Everything else runs unvalidated.
        self._strict: set[ContractIdentity] = set()
        self._publishes: dict[str, ContractIdentity] = {}
        self._consumes: list[tuple[ContractIdentity, Handler]] = []
        self._sends: dict[str, ContractIdentity] = {}
        self._commands: list[tuple[ContractIdentity, Handler]] = []
        self._requests: dict[str, tuple[ContractIdentity, ContractIdentity]] = {}   # request name -> (request, response)
        self._pending: dict[str, tuple[asyncio.Future[Any], ContractIdentity]] = {}   # request message id -> the caller waiting for its response
        self._reply_queue: str | None = None
        self._reply_consumer: tuple[aio_pika.abc.AbstractQueue, str] | None = None
        self._responders: dict[str, ContractIdentity] = {}   # request name -> response contract
        self._store = ContractStore()
        # Extra versions a consumer was explicitly configured to accept, by contract name (docs/contract-refresh.md).
        self._accepts: dict[str, list[ContractIdentity]] = {}
        # contract_refresh_interval: seconds between reconciling every configured contract with the registry; 0 turns it off.
        # refresh_on_notification: refresh a configured contract when the registry announces it (needs notifications).
        if contract_refresh_interval < 0:
            raise ValueError("contract_refresh_interval cannot be negative")
        self._refresh_interval, self._refresh_on_notification = contract_refresh_interval, refresh_on_notification
        self._refresh_task: asyncio.Task[None] | None = None
        self._nudges: set[asyncio.Task[Any]] = set()
        self._refresh_registry: RegistryClient | None = None
        self._connection: aio_pika.abc.AbstractRobustConnection | None = None
        self._channel: aio_pika.abc.AbstractRobustChannel | None = None
        self._consumer_tags: list[tuple[aio_pika.abc.AbstractQueue, str]] = []
        self._inflight: set[asyncio.Task[None]] = set()
        self._ready = False
        self._notify_handler: _notifications.NotificationHandler | None = None
        self._notify_resync: _notifications.ResyncHandler | None = None
        self._deduper = _notifications.NotificationDeduper()
        self._notify_consumer: tuple[aio_pika.abc.AbstractQueue, str] | None = None

    # -- declaration ----------------------------------------------------------------------------------------
    def _note(self, validate: bool, *identities: ContractIdentity) -> None:
        if validate:
            self._strict.update(identities)

    def publishes(self, contract: str, *, validate: bool = True) -> None:
        """Declare an event contract this application publishes. ``validate=False`` publishes it with no registered schema and no
        validation (docs: Contract Lifecycle); by default the contract must be registered first and startup fails if it is not."""
        identity = ContractIdentity.parse(contract)
        existing = self._publishes.get(identity.name)
        if existing and existing != identity:
            raise ValueError(f"{identity.name} is already registered for publishing as version {existing.version}.")
        self._publishes[identity.name] = identity
        self._note(validate, identity)

    def consumes(self, contract: str, handler: Handler, *, accept_versions: tuple[str, ...] | list[str] = (), validate: bool = True) -> None:
        """Consume ``name:version``. ``accept_versions`` lists other versions of the same contract the handler also accepts, e.g.
        ``["1.1"]``: they are loaded from the registry when they exist, and picked up later (refresh, notification) when they do not
        yet. A version that is not listed is rejected. You are asserting that the handler reads those versions' payloads.
        ``validate=False`` consumes without a registered schema: nothing is validated (the payload must still be JSON)."""
        identity = ContractIdentity.parse(contract)
        if any(i.name == identity.name for i, _ in self._consumes):
            raise ValueError(f"{identity.name} already has a consumer in this application.")
        if any(i.name == identity.name for i, _ in self._commands):
            raise ValueError(f"{identity.name} is already handled as a command in this application; use one.")
        if not validate and accept_versions:
            raise ValueError("accept_versions cannot be combined with validate=False: an unvalidated contract has no registry versions.")
        extra = [ContractIdentity(identity.name, v) for v in accept_versions]
        if any(e == identity for e in extra):
            raise ValueError(f"{identity} is already the consumed version; accept_versions lists the other versions.")
        self._consumes.append((identity, handler))
        self._accepts[identity.name] = list(dict.fromkeys(extra))
        self._note(validate, identity, *extra)

    def sends(self, contract: str, *, validate: bool = True) -> None:
        """Declare a contract this application sends as a command to a named endpoint with :meth:`send` (docs/commands.md)."""
        identity = ContractIdentity.parse(contract)
        existing = self._sends.get(identity.name)
        if existing and existing != identity:
            raise ValueError(f"{identity.name} is already registered for sending as version {existing.version}.")
        self._sends[identity.name] = identity
        self._note(validate, identity)

    def handles(self, contract: str, handler: Handler, *, validate: bool = True) -> None:
        """Handle ``name:version`` commands addressed to this application. Workers sharing ``application_name`` compete: each command is
        processed by one of them. A contract is an event consumer or a command handler in one application, not both."""
        identity = ContractIdentity.parse(contract)
        if not topology.valid_endpoint(self.application_name):
            raise ValueError(f"application_name '{self.application_name}' is not a valid endpoint name: use 1-128 ASCII letters, "
                             "digits, '.', '_' or '-', starting with a letter or digit.")
        if any(i.name == identity.name for i, _ in self._commands):
            raise ValueError(f"{identity.name} already has a command handler in this application.")
        if any(i.name == identity.name for i, _ in self._consumes):
            raise ValueError(f"{identity.name} is already consumed as an event in this application; use one.")
        self._commands.append((identity, handler))
        self._note(validate, identity)

    def requests(self, request_contract: str, response_contract: str, *, validate: bool = True) -> None:
        """Declare a request this application asks with :meth:`request`, and the response contract it expects back (docs/request-response.md)."""
        req, resp = ContractIdentity.parse(request_contract), ContractIdentity.parse(response_contract)
        if not topology.valid_reply_address(topology.reply_queue_name(self.application_name, "0" * 32)):
            raise ValueError(f"application_name '{self.application_name}' cannot own a reply queue: it must be a valid endpoint name.")
        if req.name == resp.name:
            raise ValueError("A request and its response must be different contracts.")
        existing = self._requests.get(req.name)
        if existing and existing != (req, resp):
            raise ValueError(f"{req.name} is already registered as a request with different contracts.")
        self._requests[req.name] = (req, resp)
        self._note(validate, req, resp)

    def responds(self, request_contract: str, response_contract: str, handler: Callable[[MessageContext], Awaitable[Any]], *, validate: bool = True) -> None:
        """Answer ``request_contract`` requests addressed to this application: ``handler`` returns the response payload (validated against
        ``response_contract`` before it is sent). Raise :class:`RequestFailure` to reject on purpose. Workers sharing ``application_name`` compete."""
        req, resp = ContractIdentity.parse(request_contract), ContractIdentity.parse(response_contract)
        if req.name == resp.name:
            raise ValueError("A request and its response must be different contracts.")
        self.handles(request_contract, self._responder(resp, handler), validate=validate)
        self._responders[req.name] = resp
        self._note(validate, resp)

    def _request_contracts(self) -> list[ContractIdentity]:
        return [i for pair in self._requests.values() for i in pair] + list(self._responders.values())

    def _wanted(self) -> list[ContractIdentity]:
        """The contracts that come from the registry (and so can be refreshed): everything declared without ``validate=False``."""
        return [i for i in self._declared() if i in self._strict]

    def _declared(self) -> list[ContractIdentity]:
        found = {*self._publishes.values(), *self._sends.values(), *(i for i, _ in self._consumes), *(i for i, _ in self._commands),
                 *(a for v in self._accepts.values() for a in v), *self._request_contracts()}
        return sorted(found, key=str)

    async def refresh_contract(self, contract: str, *, expected_hash: str | None = None) -> RefreshResult:
        """Fetch ``name:version`` from the registry now and add it to the loaded contracts (docs/contract-refresh.md).

        Only a contract this application is configured for can be refreshed; anything else raises ``ValueError``, so an unknown
        version stays rejected. The outcome says what happened and never raises for a registry problem: on any failure what is
        loaded is exactly as before. A loaded version is never changed; different content in the registry is a ``conflict``."""
        identity = ContractIdentity.parse(contract)
        if identity not in self._wanted():
            hint = " It is declared validate=False, so it has no registry version to refresh." if identity in self._declared() else ""
            raise ValueError(f"{identity} is not configured for this application (publishes, consumes or accept_versions).{hint}")
        return await self._store.refresh(identity, self._refresh_client().get, expected_hash)

    async def reconcile_contracts(self) -> list[RefreshResult]:
        """Check every configured contract against the registry: load the missing ones, flag any that differ from what is loaded.
        Run on a timer (``contract_refresh_interval``) and after a broker reconnect; call it yourself for a forced refresh."""
        if not self._wanted():
            return []                       # nothing comes from the registry (everything is validate=False): no registry needed
        get = self._refresh_client().get
        return list(await asyncio.gather(*(self._store.refresh(i, get) for i in self._wanted())))

    def _refresh_client(self) -> RegistryClient:
        """One registry client for all refreshes. A shared fetch outlives any single waiter, so no waiter may own (or close) it:
        it is closed with the transport."""
        if self._refresh_registry is None:
            if not self._registry_url:
                raise ValueError("registry_url is required to refresh contracts.")
            self._refresh_registry = RegistryClient(self._registry_url, token=self._registry_token)
        return self._refresh_registry

    @property
    def refresh_stats(self) -> dict[str, int]:
        """Refresh outcomes counted since start, by outcome name (``loaded``, ``unchanged``, ``conflict``, ...)."""
        return dict(self._store.stats)

    def on_contract_published(
        self, handler: _notifications.NotificationHandler, on_resync: _notifications.ResyncHandler | None = None
    ) -> None:
        """Hear "contract published" notifications from the registry (docs/contract-notifications.md); call before ``start()``.

        Each running instance receives every notification. They are hints, never schema bytes: fetch the authoritative contract from
        the registry. Duplicates and malformed bodies are dropped; delayed, reordered or lost ones are possible, so ``on_resync`` is
        awaited after every broker reconnect for you to reconcile with the registry.
        """
        self._notify_handler, self._notify_resync = handler, on_resync

    @property
    def is_ready(self) -> bool:
        return self._ready and self._connection is not None and not self._connection.is_closed

    # -- lifecycle ------------------------------------------------------------------------------------------
    async def start(self) -> None:
        deadline = asyncio.get_running_loop().time() + self._startup_retry
        delay = 0.5
        while True:
            try:
                await self._start_once()
                return
            except StartupError as ex:
                if not isinstance(ex.__cause__, _TRANSIENT) or asyncio.get_running_loop().time() >= deadline:
                    await self._close_transport()
                    raise
                wait = min(delay, 10.0) * (0.5 + random.random())
                log.warning("Startup dependency unavailable (%s); retrying in %.1fs", ex, wait)
                await self._close_transport()
                await asyncio.sleep(wait)
                delay *= 2

    async def _start_once(self) -> None:
        wanted = self._declared()
        required = {*self._publishes.values(), *self._sends.values(), *(i for i, _ in self._consumes),
                    *(i for i, _ in self._commands), *self._request_contracts()}   # a failure to load these fails startup
        registry = RegistryClient(self._registry_url, token=self._registry_token) if self._registry_url else None
        problems: list[str] = []
        transient: BaseException | None = None
        try:
            for identity in wanted:
                if identity in self._store:
                    continue
                if identity not in self._strict:
                    # Declared validate=False: no registry request, no schema. The pipeline still checks protocol and envelope.
                    log.warning("Contract %s is used without validation: it has no registered schema, so its messages are not checked", identity)
                    self._store.add(Contract(identity, "", SchemaValidator({})))
                    continue
                if registry is None:
                    problems.append(f"Contract {identity} needs a registry to validate against: pass registry_url, or declare it validate=False.")
                    continue
                if identity not in required and any(identity in extra for extra in self._accepts.values()):
                    # An extra accepted version may legitimately not exist yet: load it if it does, pick it up later if not.
                    result = await self._store.refresh(identity, self._refresh_client().get)
                    if result.outcome in (RefreshOutcome.REJECTED, RefreshOutcome.INVALID_SCHEMA, RefreshOutcome.CONFLICT):
                        problems.append(f"Accepted contract {identity} cannot be used: {result.reason}")
                    continue
                try:
                    body = await registry.get(identity)
                    self._store.add(Contract(identity, body["hash"], SchemaValidator(body["schema"])))
                except StartupError as ex:
                    problems.append(str(ex))
                    transient = transient or (ex.__cause__ if isinstance(ex.__cause__, _TRANSIENT) else None)
                except ValueError as ex:
                    problems.append(f"Contract {identity} has an invalid schema: {ex}")
        finally:
            if registry is not None:
                await registry.aclose()
        if problems:
            err = StartupError("Messaging startup failed:\n  - " + "\n  - ".join(problems))
            err.__cause__ = transient
            raise err

        try:
            self._connection = await aio_pika.connect_robust(self._amqp_url, timeout=15)
            self._channel = await self._connection.channel(publisher_confirms=True)
            await self._channel.set_qos(prefetch_count=self._prefetch)
            for identity in self._publishes.values():
                await self._channel.declare_exchange(topology.exchange_name(identity.name), aio_pika.ExchangeType.FANOUT, durable=True)
            self._warn_unused_queue_overrides()
            # Declare every queue first, then start consuming: a conflicting queue fails startup before any handler can run.
            declared = []
            for command, group in ((False, self._consumes), (True, self._commands)):
                for identity, handler in group:
                    declared.append((identity, handler, await self._declare_consumer(identity, command)))
            for identity, handler, queues in declared:
                await self._start_consumer(identity, handler, queues)
            if self._requests:
                await self._start_reply_consumer()
            if self._notify_handler is not None or self._refresh_on_notification:
                await self._start_notifications()
        except _TRANSIENT as ex:
            raise StartupError(f"RabbitMQ unavailable: {ex}") from ex
        self._ready = True
        if self._refresh_interval > 0 and (self._refresh_task is None or self._refresh_task.done()):
            self._refresh_task = asyncio.ensure_future(self._reconcile_loop())
        log.info("Messaging runtime ready (%d contract(s))", len(self._store.items))

    async def _start_notifications(self) -> None:
        assert self._channel is not None and self._connection is not None
        exchange = await self._channel.declare_exchange(_notifications.EXCHANGE_NAME, aio_pika.ExchangeType.FANOUT, durable=True)
        # Exclusive and auto-delete: this instance's own copy of every notification (no competing consumers), gone when it is.
        queue = await self._channel.declare_queue(
            f"{self.application_name}.contract-events.{uuid.uuid4().hex}", durable=False, exclusive=True, auto_delete=True)
        await queue.bind(exchange, routing_key="")
        tag = await queue.consume(self._on_notification, no_ack=True)   # best effort: nothing is redelivered
        self._notify_consumer = (queue, tag)
        if self._notify_resync is not None or self._refresh_on_notification:
            self._connection.reconnect_callbacks.add(self._after_reconnect)

    async def _after_reconnect(self, *_: object) -> None:
        try:
            if self._refresh_on_notification:
                await self.reconcile_contracts()   # notifications may have been missed while disconnected
            if self._notify_resync is not None:
                await self._notify_resync()
        except Exception:  # noqa: BLE001
            log.exception("Reconciling contracts after a reconnect failed")

    async def _reconcile_loop(self) -> None:
        while True:
            await asyncio.sleep(self._refresh_interval)
            try:
                await self.reconcile_contracts()
            except asyncio.CancelledError:
                raise
            except Exception:  # noqa: BLE001 - the next tick tries again
                log.exception("Periodic contract reconcile failed")

    async def _on_hint(self, event: _notifications.ContractPublished) -> None:
        """A notification names a contract: refresh it only if this application is configured for it. The notification is a hint."""
        try:
            identity = ContractIdentity(event.name, event.version)
        except ValueError:
            return
        if identity in self._wanted():
            await self.refresh_contract(str(identity), expected_hash=event.hash)

    def _nudge(self, identity: ContractIdentity) -> None:
        """Background refresh for a configured contract that a message needed and did not find. Deduplicated by the store."""
        if self._store.is_refreshing(identity):
            return
        task = asyncio.ensure_future(self._nudge_now(identity))
        self._nudges.add(task)
        task.add_done_callback(self._nudges.discard)

    async def _nudge_now(self, identity: ContractIdentity) -> None:
        try:
            await self.refresh_contract(str(identity))
        except Exception:  # noqa: BLE001
            log.exception("Background refresh of %s failed", identity)

    async def _on_notification(self, message: AbstractIncomingMessage) -> None:
        task = asyncio.current_task()
        if task is not None:
            self._inflight.add(task)   # stop() waits for a running handler, like any consumer
        try:
            await self.process_notification(message.body)
        finally:
            if task is not None:
                self._inflight.discard(task)

    async def process_notification(self, body: bytes) -> None:
        """Handle one received body: parse, drop malformed and duplicates, call the handler. Public so tests can feed bodies."""
        result, event, error = _notifications.parse_notification(body)
        if result == "invalid":
            log.warning("Ignored a malformed contract notification: %s", error)
            return
        if result == "ignored" or event is None or (self._notify_handler is None and not self._refresh_on_notification):
            return
        if not self._deduper.try_add(event.event_id):
            return
        if self._refresh_on_notification:
            try:
                await self._on_hint(event)
            except Exception:  # noqa: BLE001
                log.exception("Refreshing %s:%s after a notification failed", event.name, event.version)
        if self._notify_handler is None:
            return
        try:
            await self._notify_handler(event)
        except Exception:  # noqa: BLE001 - a failing handler must not break the listener
            log.exception("The contract notification handler failed for %s:%s", event.name, event.version)

    async def _declare_queue(self, name: str, queue_type: str, arguments: dict | None = None, wait_queue: bool = False):
        """Declares a durable queue. A mismatch with an existing queue is a 406 from the broker, reported as TopologyConflictError; nothing is deleted or altered."""
        assert self._channel is not None
        try:
            return await self._channel.declare_queue(name, durable=True, arguments=arguments or topology.queue_arguments(queue_type) or None)
        except aio_pika.exceptions.ChannelPreconditionFailed as ex:
            raise TopologyConflictError(name, queue_type, str(ex), wait_queue=wait_queue) from ex

    def _warn_unused_queue_overrides(self) -> None:
        if self._warned_overrides:
            return
        self._warned_overrides = True
        used = {i.name for i, _ in self._consumes} | {i.name for i, _ in self._commands}
        for contract in self._contract_queue_types.keys() - used:
            log.warning("contract_queue_types has an entry for %r, which this application does not consume; the default queue type applies to its queues", contract)

    async def _declare_consumer(self, identity: ContractIdentity, command: bool) -> tuple[str, dict]:
        assert self._channel is not None
        # A command handler consumes its own queue, bound to nothing: it never sees events of the same contract (docs/commands.md).
        queue_name = (topology.command_queue_name(self.application_name, identity.name) if command
                      else topology.queue_name(self.application_name, identity.name))
        queues = {}
        queue_type = self._contract_queue_types.get(identity.name, self._queue_type)
        for q in (queue_name, topology.invalid_queue_name(queue_name), topology.error_queue_name(queue_name)):
            queues[q] = await self._declare_queue(q, queue_type)
        if not command:
            exchange = await self._channel.declare_exchange(topology.exchange_name(identity.name), aio_pika.ExchangeType.FANOUT, durable=True)
            await queues[queue_name].bind(exchange, routing_key="")
        for delay_ms in self._schedule.tiers():   # one uniform-TTL wait queue per delay; expiry dead-letters back to the consumer queue
            await self._declare_queue(topology.retry_queue_name(queue_name, delay_ms), "quorum", {
                "x-queue-type": "quorum", "x-dead-letter-strategy": "at-least-once", "x-overflow": "reject-publish",
                "x-message-ttl": delay_ms, "x-dead-letter-exchange": "", "x-dead-letter-routing-key": queue_name}, wait_queue=True)
        return queue_name, queues

    async def _start_consumer(self, identity: ContractIdentity, handler: Handler, declared: tuple[str, dict]) -> None:
        queue_name, queues = declared
        pipeline = ConsumerPipeline(self._store.items[identity], handler, self._max_attempts, self._discard, self._inbox, queue_name,
                                    accepted=_Accepted(self._store, self._accepts.get(identity.name, []), self._nudge) if self._accepts.get(identity.name) else None,
                                    tracing=self._tracing)

        async def on_message(message: AbstractIncomingMessage) -> None:
            task = asyncio.current_task()
            assert task is not None
            self._inflight.add(task)
            try:
                await self._process(message, pipeline, queue_name)
            finally:
                self._inflight.discard(task)

        tag = await queues[queue_name].consume(on_message, no_ack=False)
        self._consumer_tags.append((queues[queue_name], tag))

    async def _process(self, message: AbstractIncomingMessage, pipeline: ConsumerPipeline, queue_name: str) -> None:
        headers = _normalize_headers(message.headers)
        result = await pipeline.handle(message.body, headers)
        failure_code: str | None = None   # set when a request reached its final failure: the caller is told after the settle
        try:
            match result.disposition:
                case Disposition.ACK:
                    await message.ack()
                case Disposition.INVALID:
                    await self._republish(topology.invalid_queue_name(queue_name), message, {
                        H_INVALID_REASON: result.reason or "invalid message",
                        H_INVALID_ERRORS: json.dumps([{"path": e.path, "message": e.message} for e in result.errors], ensure_ascii=False),
                        H_INVALID_TIMESTAMP: _utc_now(),
                        H_INVALID_CONSUMER: self.application_name,
                    }, queue_name)
                    await message.ack()
                    failure_code = "invalid-request"
                case Disposition.RETRY:
                    failed = read_retry_count(headers) + 1
                    delay_ms = self._schedule.delay_ms(failed)
                    await self._republish(queue_name if delay_ms == 0 else topology.retry_queue_name(queue_name, delay_ms),
                                          message, {
                        H_RETRY_COUNT: str(failed),
                        H_RETRY_REASON: result.reason or "consumer failed",
                        H_RETRY_TIMESTAMP: _utc_now(),
                    }, queue_name)
                    await message.ack()
                case Disposition.DEFER:
                    # Look again later without spending an attempt: same x-retry-count, parked in a wait queue.
                    delay_ms = self._schedule.delay_ms(max(1, read_retry_count(headers)))
                    parked = delay_ms > 0 and delay_ms in self._schedule.tiers()
                    if not parked:
                        await asyncio.sleep(1.0)   # no wait queue to use: pause here instead
                    await self._republish(topology.retry_queue_name(queue_name, delay_ms) if parked else queue_name, message,
                                          {H_RETRY_REASON: result.reason or "deferred"}, queue_name)
                    await message.ack()
                case Disposition.FAULT:
                    await self._republish(topology.error_queue_name(queue_name), message, {
                        H_ERROR_REASON: result.reason or "consumer failed",
                        H_ERROR_TIMESTAMP: _utc_now(),
                        H_ERROR_CONSUMER: self.application_name,
                    }, queue_name)
                    await message.ack()
                    failure_code = "handler-failed"
                case Disposition.DISCARD:
                    await message.reject(requeue=False)
                    failure_code = "handler-failed"
        except Exception:  # noqa: BLE001 - never lose a message: give it back to the broker
            log.exception("Could not settle message; requeueing")
            await asyncio.sleep(1.0)   # avoid a hot redelivery loop when the retry/error queue is broken
            try:
                await message.nack(requeue=True)
            except Exception:  # noqa: BLE001 - connection is gone; the broker redelivers on its own
                pass
            return
        if failure_code is not None and headers.get(H_MESSAGE_KIND) == "request":
            await self._reply_failure(headers, failure_code)

    async def _republish(self, queue: str, original: AbstractIncomingMessage, extra: dict[str, str], original_queue: str) -> None:
        """Confirmed, mandatory copy via the default exchange: a missing target queue fails (original is requeued), never drops.
        The broker's own x-death bookkeeping is dropped; x-retry-* replaces it."""
        assert self._channel is not None
        headers = {k: v for k, v in (original.headers or {}).items() if k != "x-death" and not k.startswith("x-first-death-")}
        headers[H_ORIGINAL_QUEUE] = original_queue
        headers.update(extra)
        result = await self._channel.default_exchange.publish(
            aio_pika.Message(original.body, content_type=original.content_type, message_id=original.message_id,
                             delivery_mode=aio_pika.DeliveryMode.PERSISTENT, headers=headers),
            routing_key=queue, mandatory=True)
        if isinstance(result, DeliveredMessage):   # a basic.return instead of a plain ack: the queue does not exist
            raise RuntimeError(f"queue '{queue}' does not exist (message returned)")

    async def _close_transport(self) -> None:
        self._ready = False
        client, self._refresh_registry = self._refresh_registry, None
        if client is not None:
            await self._store.wait_idle()   # a running shared fetch finishes before its transport closes
            await client.aclose()
        for fut, _ in self._pending.values():   # nobody can answer any more: fail the callers instead of leaving them to time out
            if not fut.done():
                fut.set_exception(TransportUnavailableError("Messaging stopped, or the broker connection was closed, while waiting for a response."))
        self._pending.clear()
        self._reply_queue, self._reply_consumer = None, None
        conn, self._connection, self._channel = self._connection, None, None
        if conn is not None:
            try:
                await conn.close()
            except Exception:  # noqa: BLE001
                pass

    async def stop(self) -> None:
        """Stop taking deliveries, let in-flight handlers finish (bounded), then close."""
        self._ready = False
        if self._refresh_task is not None:
            self._refresh_task.cancel()
            await asyncio.gather(self._refresh_task, return_exceptions=True)
            self._refresh_task = None
        for queue, tag in self._consumer_tags:
            try:
                await queue.cancel(tag)
            except Exception:  # noqa: BLE001
                pass
        self._consumer_tags.clear()
        if self._notify_consumer is not None:
            try:
                await self._notify_consumer[0].cancel(self._notify_consumer[1])
            except Exception:  # noqa: BLE001
                pass
            self._notify_consumer = None
        if self._inflight:
            _, pending = await asyncio.wait(set(self._inflight), timeout=self._shutdown_timeout)
            for t in pending:
                t.cancel()  # message stays unacknowledged and is redelivered
            if pending:
                log.warning("Shutdown timeout: cancelled %d in-flight handler(s)", len(pending))
        await self._close_transport()
        log.info("Messaging runtime stopped")

    async def __aenter__(self) -> "Messaging":
        await self.start()
        return self

    async def __aexit__(self, *exc: object) -> None:
        await self.stop()

    # -- publishing -----------------------------------------------------------------------------------------
    # -- request / response (docs/request-response.md) ------------------------------------------------------
    async def request(self, contract_name: str, endpoint: str, payload: Any, *, timeout: float = 30.0,
                      correlation_id: str | None = None, causation_id: str | None = None) -> Any:
        """Send ``payload`` as a request to ``endpoint`` and return the response payload (validated against the response contract).

        Raises :class:`RequestTimeoutError` when nothing arrives within ``timeout`` seconds (the handler may still have run),
        :class:`RequestFailedError` when the responder answered with an error, :class:`InvalidResponseError` when the answer does not
        satisfy the response contract, and everything :meth:`send` raises. Cancelling the awaiting task abandons the request; there is
        no recall, so it may still be processed. Every exit releases the pending entry."""
        if not topology.valid_endpoint(endpoint):
            raise ValueError(f"{endpoint!r} is not a valid endpoint name: use 1-128 ASCII letters, digits, '.', '_' or '-', "
                             "starting with a letter or digit.")
        if not (0 < timeout <= 3600):
            raise ValueError("timeout must be greater than 0 and at most 3600 seconds")
        pair = self._requests.get(contract_name)
        if pair is None:
            raise ValueError(f"{contract_name} is not declared as a request. Call requests('{contract_name}:<version>', '<response>:<version>').")
        if not self.is_ready or self._channel is None or self._reply_queue is None:
            raise TransportUnavailableError("Cannot request: messaging is not ready (not started, or the broker connection is down).")
        identity, _ = pair
        message_id = uuid.uuid4()
        key = str(message_id)
        fut: asyncio.Future[Any] = asyncio.get_running_loop().create_future()
        self._pending[key] = (fut, pair[1])   # registered before the send: a fast reply cannot beat it
        loop = asyncio.get_running_loop()
        deadline = loop.time() + timeout
        try:
            queue = topology.command_queue_name(endpoint, identity.name)
            expires = datetime.now(timezone.utc).timestamp() + timeout
            expires_at = datetime.fromtimestamp(expires, timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")
            with telemetry.publish_span(self._tracing, identity.name, identity.version, queue, command=True) as span:
                await self._publish(identity, payload, correlation_id, causation_id, span, endpoint, message_id=message_id,
                                    extra_headers={H_MESSAGE_KIND: "request", H_REPLY_TO: self._reply_queue, H_EXPIRES_AT: expires_at},
                                    ttl_seconds=timeout)
            try:
                return await asyncio.wait_for(fut, max(0.0, deadline - loop.time()))
            except (asyncio.TimeoutError, TimeoutError) as ex:
                raise RequestTimeoutError(f"No response for {identity} from endpoint '{endpoint}' within {timeout:g}s. "
                                          "The request may still be processed.") from ex
        finally:
            self._pending.pop(key, None)

    async def _start_reply_consumer(self) -> None:
        assert self._channel is not None
        name = topology.reply_queue_name(self.application_name, uuid.uuid4().hex)
        queue = await self._channel.declare_queue(name, durable=False, exclusive=True, auto_delete=True)
        tag = await queue.consume(self._on_reply, no_ack=True)
        self._reply_queue, self._reply_consumer = name, (queue, tag)

    async def _on_reply(self, message: AbstractIncomingMessage) -> None:
        headers = _normalize_headers(message.headers)
        request_id = (headers.get(H_IN_REPLY_TO) or "").lower()
        entry = self._pending.get(request_id)
        if entry is None or entry[0].done():
            log.debug("Dropped a response for request %s: not waiting for it (late, duplicate or unknown)", request_id or "?")
            return
        fut, expected = entry
        try:
            fut.set_result(self._read_reply(expected, headers, message.body))
        except (InvalidResponseError, RequestFailedError) as ex:
            fut.set_exception(ex)

    def _read_reply(self, expected: ContractIdentity, headers: dict[str, str], body: bytes) -> Any:
        try:
            env = json.loads(body)
            payload, message_type = env["payload"], env["messageType"]
        except (ValueError, KeyError, TypeError) as ex:
            raise InvalidResponseError("The reply is not a well-formed envelope.") from ex
        if headers.get(H_REPLY_STATUS) == "error":
            if message_type != ERROR_RESPONSE_TYPE or not isinstance(payload, dict):
                raise InvalidResponseError("The error reply is not a polytransit.error-response.")
            code, text = payload.get("code"), payload.get("message")
            if not isinstance(code, str) or not isinstance(text, str) or not topology.valid_failure_code(code) or len(text) > 1024:
                raise InvalidResponseError("The error reply has a malformed code or message.")
            raise RequestFailedError(code, text)
        if headers.get(H_REPLY_STATUS) != "ok":
            raise InvalidResponseError("The reply has no valid x-reply-status.")
        if message_type != expected.name:
            raise InvalidResponseError(f"Expected a response of contract {expected.name}, got '{message_type}'.")
        errors = self._store.items[expected].validator.validate(payload)
        if errors:
            raise InvalidResponseError(f"The response failed validation against {expected} ({len(errors)} error(s)).")
        return payload

    def _responder(self, resp: ContractIdentity, handler: Callable[[MessageContext], Awaitable[Any]]) -> Handler:
        async def respond(ctx: MessageContext) -> None:
            reply_to = ctx.headers.get(H_REPLY_TO)
            if ctx.headers.get(H_MESSAGE_KIND) != "request" or not topology.valid_reply_address(reply_to):
                raise InvalidMessageError("A request handler received a message without a valid reply address (sent with send() instead of request()?).")
            if _expired(ctx.headers.get(H_EXPIRES_AT)):
                log.warning("Skipped request %s: its caller stopped waiting (or caller and responder clocks differ by more than %ss)", ctx.message_id, _CLOCK_TOLERANCE)
                return
            correlation = ctx.correlation_id or str(ctx.message_id).lower()
            try:
                result = await handler(ctx)
            except RequestFailure as failure:
                await self._publish_reply(reply_to, ctx.message_id, correlation, None, {"code": failure.code, "message": failure.reason})
                return
            wire = json.loads(json.dumps(result, ensure_ascii=False, separators=(",", ":"), allow_nan=False))
            errors = self._store.items[resp].validator.validate(wire)
            if errors:
                raise ContractValidationError(str(resp), errors)   # a handler that answers badly has failed: retried, then the caller is told
            await self._publish_reply(reply_to, ctx.message_id, correlation, resp, wire)
        return respond

    async def _reply_failure(self, headers: dict[str, str], code: str) -> None:
        """Tell the caller its request ended in the invalid / error queue. Best effort: the request is already settled."""
        reply_to, request_id = headers.get(H_REPLY_TO), headers.get(H_MESSAGE_ID)
        if not topology.valid_reply_address(reply_to) or not request_id:
            return
        text = ("The request did not satisfy its contract." if code == "invalid-request"
                else "The request could not be processed.")
        try:
            await self._publish_reply(reply_to, request_id, headers.get("x-correlation-id") or request_id.lower(), None,
                                      {"code": code, "message": text})
        except Exception:  # noqa: BLE001
            log.warning("Could not send the %s response for request %s", code, request_id, exc_info=True)

    async def _publish_reply(self, reply_to: str, request_id: Any, correlation: str, response: ContractIdentity | None, payload: Any) -> None:
        if self._channel is None or self._channel.is_closed:
            raise TransportUnavailableError("Cannot reply: the broker channel is closed (recovering).")
        message_id = uuid.uuid4()
        request_id = str(request_id).lower()
        name, version = (response.name, response.version) if response else (ERROR_RESPONSE_TYPE, "1.0")
        envelope = {"messageId": str(message_id), "messageType": name, "contractVersion": version, "timestamp": _utc_now(),
                    "correlationId": correlation, "causationId": request_id, "source": self.application_name, "payload": payload}
        headers = {H_MESSAGE_ID: str(message_id), H_MESSAGE_TYPE: name, H_CONTRACT_VERSION: version, H_PROTOCOL: PROTOCOL_VERSION,
                   H_SOURCE: self.application_name, "x-correlation-id": correlation, "x-causation-id": request_id,
                   H_MESSAGE_KIND: "response", H_IN_REPLY_TO: request_id, H_REPLY_STATUS: "ok" if response else "error"}
        telemetry.inject(self._tracing, headers)
        message = aio_pika.Message(json.dumps(envelope, ensure_ascii=False, separators=(",", ":")).encode("utf-8"),
                                   content_type="application/json", message_id=str(message_id),
                                   delivery_mode=aio_pika.DeliveryMode.NOT_PERSISTENT, headers=headers)
        result = await self._channel.default_exchange.publish(message, routing_key=reply_to, mandatory=True, timeout=self._confirm_timeout)
        if isinstance(result, DeliveredMessage):   # returned: the caller is gone; there is nobody to tell
            log.info("Dropped the response to request %s: its caller's reply queue no longer exists", request_id)

    async def publish(self, contract_name: str, payload: Any, *, correlation_id: str | None = None,
                      causation_id: str | None = None) -> uuid.UUID:
        """Validate ``payload`` locally against the contract, wrap in the envelope and publish with a broker confirm."""
        if not self.is_ready or self._channel is None:
            raise TransportUnavailableError("Cannot publish: messaging is not ready (not started, or the broker connection is down).")
        identity = self._publishes.get(contract_name)
        if identity is None:
            raise ValueError(f"{contract_name} is not declared for publishing. Call publishes('{contract_name}:<version>').")
        with telemetry.publish_span(self._tracing, identity.name, identity.version, topology.exchange_name(identity.name)) as span:
            return await self._publish(identity, payload, correlation_id, causation_id, span)

    async def send(self, contract_name: str, endpoint: str, payload: Any, *, correlation_id: str | None = None,
                   causation_id: str | None = None) -> uuid.UUID:
        """Send ``payload`` as a command to the logical ``endpoint`` (the receiving application's name): exactly one of its workers
        processes it. Validated locally like :meth:`publish`; raises :class:`EndpointNotFoundError` when the endpoint does not exist
        (docs/commands.md). Every other outcome is publish's."""
        if not topology.valid_endpoint(endpoint):
            raise ValueError(f"{endpoint!r} is not a valid endpoint name: use 1-128 ASCII letters, digits, '.', '_' or '-', "
                             "starting with a letter or digit.")
        if not self.is_ready or self._channel is None:
            raise TransportUnavailableError("Cannot send: messaging is not ready (not started, or the broker connection is down).")
        identity = self._sends.get(contract_name)
        if identity is None:
            raise ValueError(f"{contract_name} is not declared for sending. Call sends('{contract_name}:<version>').")
        queue = topology.command_queue_name(endpoint, identity.name)
        with telemetry.publish_span(self._tracing, identity.name, identity.version, queue, command=True) as span:
            return await self._publish(identity, payload, correlation_id, causation_id, span, endpoint)

    async def _publish(self, identity: ContractIdentity, payload: Any, correlation_id: str | None, causation_id: str | None,
                       span: Any, endpoint: str | None = None, *, message_id: uuid.UUID | None = None,
                       extra_headers: dict[str, str] | None = None, ttl_seconds: float | None = None) -> uuid.UUID:
        contract = self._store.items[identity]

        # Validate exactly the JSON that will be sent.
        payload_json = json.dumps(payload, ensure_ascii=False, separators=(",", ":"), allow_nan=False)
        errors = contract.validator.validate(json.loads(payload_json))
        if errors:
            log.warning("Contract validation failed for %s (%d error(s)); message not published", identity, len(errors))
            raise ContractValidationError(str(identity), errors)

        message_id = message_id or uuid.uuid4()
        correlation_id, causation_id = telemetry.resolve_correlation(telemetry.current_message(), correlation_id, causation_id)
        telemetry.describe_publish(span, message_id, correlation_id, causation_id)
        envelope = {
            "messageId": str(message_id), "messageType": identity.name, "contractVersion": identity.version,
            "timestamp": _utc_now(), "correlationId": correlation_id, "causationId": causation_id,
            "source": self.application_name, "payload": json.loads(payload_json),
        }
        headers = {H_MESSAGE_ID: str(message_id), H_MESSAGE_TYPE: identity.name, H_CONTRACT_VERSION: identity.version,
                   H_PROTOCOL: PROTOCOL_VERSION, H_SOURCE: self.application_name}
        if correlation_id:
            headers["x-correlation-id"] = correlation_id
        if causation_id:
            headers["x-causation-id"] = causation_id
        if endpoint is not None:
            headers[H_MESSAGE_KIND] = "command"
            headers[H_ENDPOINT] = endpoint
        if extra_headers:
            headers.update(extra_headers)
        telemetry.inject(self._tracing, headers)
        body = json.dumps(envelope, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
        message = aio_pika.Message(body, content_type="application/json", message_id=str(message_id),
                                   delivery_mode=aio_pika.DeliveryMode.PERSISTENT, headers=headers, expiration=ttl_seconds)
        try:
            # A command goes to the default exchange, which routes by queue name; mandatory makes a missing queue come back.
            exchange = (self._channel.default_exchange if endpoint is not None
                        else await self._channel.get_exchange(topology.exchange_name(identity.name), ensure=False))
        except Exception as ex:  # noqa: BLE001 - nothing has been sent yet
            raise TransportUnavailableError(f"Publish failed before sending: {ex}") from ex
        if self._channel.is_closed:
            raise TransportUnavailableError("Cannot publish: the broker channel is closed (recovering); the message was not sent.")
        try:
            # CancelledError is deliberately not caught: before the send it means "not sent", after it "outcome unknown".
            result = await exchange.publish(
                message, routing_key=topology.command_queue_name(endpoint, identity.name) if endpoint is not None else "",
                mandatory=self._fail_on_unroutable or endpoint is not None, timeout=self._confirm_timeout)
        except aiormq.exceptions.PublishError as ex:
            if endpoint is not None:
                raise EndpointNotFoundError(endpoint, f"RabbitMQ returned the command for {identity}: endpoint '{endpoint}' does not exist "
                                                      "(no worker of it has ever started), so it was not delivered.") from ex
            raise UnroutableMessageError(f"RabbitMQ accepted the message for {identity} but no queue is bound to its exchange "
                                         "(nobody is subscribed), so it was dropped.") from ex
        except aiormq.exceptions.DeliveryError as ex:
            raise PublishRejectedError(f"RabbitMQ rejected the message for {identity} (negative acknowledgement).") from ex
        except (asyncio.TimeoutError, TimeoutError) as ex:
            raise PublishOutcomeUnknownError(f"RabbitMQ did not confirm the message for {identity} within "
                                             f"{self._confirm_timeout:g}s. It may or may not have been accepted.") from ex
        except aiormq.exceptions.ChannelInvalidStateError as ex:
            raise TransportUnavailableError(f"Publish failed before sending: {ex}") from ex
        except (aiormq.exceptions.AMQPError, ConnectionError, OSError) as ex:
            raise PublishOutcomeUnknownError(f"The broker connection failed before the message for {identity} was confirmed: {ex}. "
                                             "It may or may not have been accepted.") from ex
        if (self._fail_on_unroutable or endpoint is not None) and isinstance(result, DeliveredMessage):   # a basic.return instead of a plain ack
            if endpoint is not None:
                raise EndpointNotFoundError(endpoint, f"RabbitMQ returned the command for {identity}: endpoint '{endpoint}' does not exist "
                                                      "(no worker of it has ever started), so it was not delivered.")
            raise UnroutableMessageError(f"RabbitMQ accepted the message for {identity} but no queue is bound to its exchange "
                                         "(nobody is subscribed), so it was dropped.")
        log.info("Published message %s for contract %s", message_id, identity)
        return message_id
