from __future__ import annotations

import asyncio
import json
import logging
import random
import uuid
from datetime import datetime, timezone
from typing import Any

import aio_pika
import aiormq
import httpx
from aiormq.abc import DeliveredMessage
from aio_pika.abc import AbstractIncomingMessage

from . import topology
from .contracts import Contract, ContractIdentity, SchemaValidator
from .envelope import (
    H_CONTRACT_VERSION, H_ERROR_CONSUMER, H_ERROR_REASON, H_ERROR_TIMESTAMP, H_INVALID_CONSUMER, H_INVALID_ERRORS,
    H_INVALID_REASON, H_INVALID_TIMESTAMP, H_MESSAGE_ID, H_MESSAGE_TYPE, H_ORIGINAL_QUEUE, H_PROTOCOL, H_RETRY_COUNT, H_RETRY_REASON, H_RETRY_TIMESTAMP, H_SOURCE,
    PROTOCOL_VERSION,
)
from .errors import (
    ContractValidationError, PublishOutcomeUnknownError, PublishRejectedError, StartupError, TransportUnavailableError,
    UnroutableMessageError,
)
from .pipeline import ConsumerPipeline, Disposition, Handler, read_retry_count
from .registry import RegistryClient, RegistryToken
from . import notifications as _notifications
from .inbox import InboxGuard, InboxOptions, InboxStore
from .retry import RetrySchedule

log = logging.getLogger("polytransit")

_TRANSIENT = (aiormq.exceptions.AMQPConnectionError, ConnectionError, OSError, asyncio.TimeoutError, httpx.TransportError)


def _utc_now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")


def _normalize_headers(raw: Any) -> dict[str, str]:
    out: dict[str, str] = {}
    for k, v in (raw or {}).items():
        if v is None:
            continue
        out[str(k)] = v.decode("utf-8", "replace") if isinstance(v, (bytes, bytearray)) else str(v)
    return out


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
        registry_url: str,
        amqp_url: str,
        registry_token: RegistryToken = None,
        prefetch: int = 16,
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
    ):
        if not application_name or not application_name.strip():
            raise ValueError("application_name is required")
        self.application_name = application_name
        self._registry_url, self._amqp_url = registry_url, amqp_url
        self._registry_token = registry_token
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
        self._publishes: dict[str, ContractIdentity] = {}
        self._consumes: list[tuple[ContractIdentity, Handler]] = []
        self._contracts: dict[ContractIdentity, Contract] = {}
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
    def publishes(self, contract: str) -> None:
        identity = ContractIdentity.parse(contract)
        existing = self._publishes.get(identity.name)
        if existing and existing != identity:
            raise ValueError(f"{identity.name} is already registered for publishing as version {existing.version}.")
        self._publishes[identity.name] = identity

    def consumes(self, contract: str, handler: Handler) -> None:
        identity = ContractIdentity.parse(contract)
        if any(i.name == identity.name for i, _ in self._consumes):
            raise ValueError(f"{identity.name} already has a consumer in this application.")
        self._consumes.append((identity, handler))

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
        wanted = {i for i in self._publishes.values()} | {i for i, _ in self._consumes}
        registry = RegistryClient(self._registry_url, token=self._registry_token)
        problems: list[str] = []
        transient: BaseException | None = None
        try:
            for identity in sorted(wanted, key=str):
                if identity in self._contracts:
                    continue
                try:
                    body = await registry.get(identity)
                    self._contracts[identity] = Contract(identity, body["hash"], SchemaValidator(body["schema"]))
                except StartupError as ex:
                    problems.append(str(ex))
                    transient = transient or (ex.__cause__ if isinstance(ex.__cause__, _TRANSIENT) else None)
                except ValueError as ex:
                    problems.append(f"Contract {identity} has an invalid schema: {ex}")
        finally:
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
            for identity, handler in self._consumes:
                await self._start_consumer(identity, handler)
            if self._notify_handler is not None:
                await self._start_notifications()
        except _TRANSIENT as ex:
            raise StartupError(f"RabbitMQ unavailable: {ex}") from ex
        self._ready = True
        log.info("Messaging runtime ready (%d contract(s))", len(self._contracts))

    async def _start_notifications(self) -> None:
        assert self._channel is not None and self._connection is not None
        exchange = await self._channel.declare_exchange(_notifications.EXCHANGE_NAME, aio_pika.ExchangeType.FANOUT, durable=True)
        # Exclusive and auto-delete: this instance's own copy of every notification (no competing consumers), gone when it is.
        queue = await self._channel.declare_queue(
            f"{self.application_name}.contract-events.{uuid.uuid4().hex}", durable=False, exclusive=True, auto_delete=True)
        await queue.bind(exchange, routing_key="")
        tag = await queue.consume(self._on_notification, no_ack=True)   # best effort: nothing is redelivered
        self._notify_consumer = (queue, tag)
        if self._notify_resync is not None:
            self._connection.reconnect_callbacks.add(self._after_reconnect)

    async def _after_reconnect(self, *_: object) -> None:
        if self._notify_resync is None:
            return
        try:
            await self._notify_resync()
        except Exception:  # noqa: BLE001
            log.exception("Reconciling contracts after a reconnect failed")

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
        if result == "ignored" or event is None or self._notify_handler is None:
            return
        if not self._deduper.try_add(event.event_id):
            return
        try:
            await self._notify_handler(event)
        except Exception:  # noqa: BLE001 - a failing handler must not break the listener
            log.exception("The contract notification handler failed for %s:%s", event.name, event.version)

    async def _start_consumer(self, identity: ContractIdentity, handler: Handler) -> None:
        assert self._channel is not None
        queue_name = topology.queue_name(self.application_name, identity.name)
        exchange = await self._channel.declare_exchange(topology.exchange_name(identity.name), aio_pika.ExchangeType.FANOUT, durable=True)
        queues = {}
        for q in (queue_name, topology.invalid_queue_name(queue_name), topology.error_queue_name(queue_name)):
            queues[q] = await self._channel.declare_queue(q, durable=True)
        await queues[queue_name].bind(exchange, routing_key="")
        for delay_ms in self._schedule.tiers():   # one uniform-TTL wait queue per delay; expiry dead-letters back to the consumer queue
            await self._channel.declare_queue(topology.retry_queue_name(queue_name, delay_ms), durable=True, arguments={
                "x-queue-type": "quorum", "x-dead-letter-strategy": "at-least-once", "x-overflow": "reject-publish",
                "x-message-ttl": delay_ms, "x-dead-letter-exchange": "", "x-dead-letter-routing-key": queue_name})
        pipeline = ConsumerPipeline(self._contracts[identity], handler, self._max_attempts, self._discard, self._inbox, queue_name)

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
                case Disposition.DISCARD:
                    await message.reject(requeue=False)
        except Exception:  # noqa: BLE001 - never lose a message: give it back to the broker
            log.exception("Could not settle message; requeueing")
            await asyncio.sleep(1.0)   # avoid a hot redelivery loop when the retry/error queue is broken
            try:
                await message.nack(requeue=True)
            except Exception:  # noqa: BLE001 - connection is gone; the broker redelivers on its own
                pass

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
        conn, self._connection, self._channel = self._connection, None, None
        if conn is not None:
            try:
                await conn.close()
            except Exception:  # noqa: BLE001
                pass

    async def stop(self) -> None:
        """Stop taking deliveries, let in-flight handlers finish (bounded), then close."""
        self._ready = False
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
    async def publish(self, contract_name: str, payload: Any, *, correlation_id: str | None = None,
                      causation_id: str | None = None) -> uuid.UUID:
        """Validate ``payload`` locally against the contract, wrap in the envelope and publish with a broker confirm."""
        if not self.is_ready or self._channel is None:
            raise TransportUnavailableError("Cannot publish: messaging is not ready (not started, or the broker connection is down).")
        identity = self._publishes.get(contract_name)
        if identity is None:
            raise ValueError(f"{contract_name} is not declared for publishing. Call publishes('{contract_name}:<version>').")
        contract = self._contracts[identity]

        # Validate exactly the JSON that will be sent.
        payload_json = json.dumps(payload, ensure_ascii=False, separators=(",", ":"), allow_nan=False)
        errors = contract.validator.validate(json.loads(payload_json))
        if errors:
            log.warning("Contract validation failed for %s (%d error(s)); message not published", identity, len(errors))
            raise ContractValidationError(str(identity), errors)

        message_id = uuid.uuid4()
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
        body = json.dumps(envelope, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
        message = aio_pika.Message(body, content_type="application/json", message_id=str(message_id),
                                   delivery_mode=aio_pika.DeliveryMode.PERSISTENT, headers=headers)
        try:
            exchange = await self._channel.get_exchange(topology.exchange_name(identity.name), ensure=False)
        except Exception as ex:  # noqa: BLE001 - nothing has been sent yet
            raise TransportUnavailableError(f"Publish failed before sending: {ex}") from ex
        if self._channel.is_closed:
            raise TransportUnavailableError("Cannot publish: the broker channel is closed (recovering); the message was not sent.")
        try:
            # CancelledError is deliberately not caught: before the send it means "not sent", after it "outcome unknown".
            result = await exchange.publish(message, routing_key="", mandatory=self._fail_on_unroutable,
                                            timeout=self._confirm_timeout)
        except aiormq.exceptions.PublishError as ex:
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
        if self._fail_on_unroutable and isinstance(result, DeliveredMessage):   # a basic.return instead of a plain ack
            raise UnroutableMessageError(f"RabbitMQ accepted the message for {identity} but no queue is bound to its exchange "
                                         "(nobody is subscribed), so it was dropped.")
        log.info("Published message %s for contract %s", message_id, identity)
        return message_id
