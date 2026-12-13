"""The RabbitMQ transport adapter (PT-925): everything about AMQP that used to live in ``Messaging``.

Topology (exchanges, consumer, invalid, error and delay queues), confirmed publishing and its error mapping, consuming and settlement,
reply queues and registry notifications are here; contract validation, the envelope and handler dispatch stay in the core
(:mod:`polytransit.client`). The wire format and queue names are unchanged (docs/protocol.md).
"""
from __future__ import annotations

import asyncio
import json
import logging
import uuid
from collections.abc import Awaitable, Callable

import aio_pika
import aiormq
from aio_pika.abc import AbstractIncomingMessage
from aiormq.abc import DeliveredMessage

from . import notifications as _notifications
from . import topology
from .contracts import ContractIdentity
from .envelope import (
    H_ERROR_CONSUMER, H_ERROR_REASON, H_ERROR_TIMESTAMP, H_INVALID_CONSUMER, H_INVALID_ERRORS, H_INVALID_REASON, H_INVALID_TIMESTAMP, H_ORIGINAL_QUEUE,
    H_RETRY_COUNT, H_RETRY_REASON, H_RETRY_TIMESTAMP, utc_now,
)
from .errors import (
    EndpointNotFoundError, PublishOutcomeUnknownError, PublishRejectedError, StartupError, TopologyConflictError, TransportUnavailableError,
    UnroutableMessageError,
)
from .pipeline import Disposition, InboundResult, read_retry_count
from .transport import (
    ConsumeSettings, ConsumerEndpoint, InboundFailureNotifier, InboundTransportMessage, MessageTransport, OutboundTransportMessage, TransportCapabilities,
)

log = logging.getLogger("polytransit")

_TRANSIENT = (aiormq.exceptions.AMQPConnectionError, ConnectionError, OSError, asyncio.TimeoutError)


def normalize_headers(raw: object) -> dict[str, str]:
    out: dict[str, str] = {}
    for k, v in (raw or {}).items():   # type: ignore[attr-defined]
        if v is None:
            continue
        out[str(k)] = v.decode("utf-8", "replace") if isinstance(v, (bytes, bytearray)) else str(v)
    return out


class RabbitMqTransport(MessageTransport):
    """The default (and first) transport. ``Messaging(..., amqp_url=...)`` builds one for you; construct it yourself to pass it as ``transport=``."""

    provider = "rabbitmq"

    def __init__(
        self,
        application_name: str,
        amqp_url: str,
        *,
        prefetch: int = 16,
        queue_type: str = "classic",
        contract_queue_types: dict[str, str] | None = None,
        confirm_timeout: float = 30.0,
        fail_on_unroutable: bool = False,
        shutdown_timeout: float = 30.0,
    ):
        self.application_name = application_name
        self._amqp_url = amqp_url
        # Queue policy (docs/topology.md): the type of the consumer, invalid and error queues; retry wait queues are always quorum.
        if not topology.valid_prefetch(prefetch):
            raise ValueError(f"prefetch must be an integer from 1 to 65535, not {prefetch!r}")
        self._queue_type, self._contract_queue_types = queue_type, dict(contract_queue_types or {})
        for where, value in [("queue_type", queue_type), *((f"contract_queue_types[{c!r}]", t) for c, t in self._contract_queue_types.items())]:
            if not topology.valid_queue_type(value):
                raise ValueError(f"{where} {value!r} is not supported; use 'classic' or 'quorum'")
        for contract in self._contract_queue_types:
            if not isinstance(contract, str) or contract != contract.lower():
                raise ValueError(f"contract_queue_types key {contract!r} must be the lower-case contract name")
        self._prefetch = prefetch
        # confirm_timeout: how long publish() waits for the broker's confirm before the outcome is "unknown".
        # fail_on_unroutable: report an event nobody is subscribed to. Off by default: with publish/subscribe, having no subscriber yet is
        # normal and the broker silently drops the message.
        self._confirm_timeout, self._fail_on_unroutable = confirm_timeout, fail_on_unroutable
        self.capabilities = (
            TransportCapabilities.EVENTS | TransportCapabilities.CONSUMING | TransportCapabilities.COMMANDS | TransportCapabilities.REQUEST_REPLY
            | TransportCapabilities.EVENT_ROUTE_PROVISIONING | TransportCapabilities.CREATES_RESOURCES | TransportCapabilities.NOTIFICATIONS
            | (TransportCapabilities.UNROUTABLE_DETECTION if fail_on_unroutable else TransportCapabilities.NONE))
        self._publishes: list[ContractIdentity] = []
        self._warned_overrides = False
        self._connection: aio_pika.abc.AbstractRobustConnection | None = None
        self._channel: aio_pika.abc.AbstractRobustChannel | None = None
        self._consumer_tags: list[tuple[aio_pika.abc.AbstractQueue, str]] = []
        self._inflight: set[asyncio.Task[None]] = set()
        self._shutdown_timeout = shutdown_timeout
        self._reply_consumer: tuple[aio_pika.abc.AbstractQueue, str] | None = None
        self._notify_consumer: tuple[aio_pika.abc.AbstractQueue, str] | None = None
        self._reconnect_callbacks: list[Callable[[], Awaitable[None]]] = []

    # -- lifecycle ------------------------------------------------------------------------------------------
    @property
    def is_ready(self) -> bool:
        return self._connection is not None and not self._connection.is_closed

    def declare_publisher(self, contract: ContractIdentity) -> None:
        if contract not in self._publishes:
            self._publishes.append(contract)

    def is_transient(self, error: BaseException) -> bool:
        return isinstance(error, _TRANSIENT)

    async def start(self) -> None:
        try:
            self._connection = await aio_pika.connect_robust(self._amqp_url, timeout=15)
            self._channel = await self._connection.channel(publisher_confirms=True)
            await self._channel.set_qos(prefetch_count=self._prefetch)
            for identity in self._publishes:
                await self._channel.declare_exchange(topology.exchange_name(identity.name), aio_pika.ExchangeType.FANOUT, durable=True)
        except _TRANSIENT as ex:
            raise StartupError(f"RabbitMQ unavailable: {ex}") from ex

    async def stop(self) -> None:
        self._reply_consumer, self._notify_consumer = None, None
        self._consumer_tags.clear()
        self._reconnect_callbacks.clear()
        conn, self._connection, self._channel = self._connection, None, None
        if conn is not None:
            try:
                await conn.close()
            except Exception:  # noqa: BLE001
                pass

    async def ensure_event_route(self, contract: ContractIdentity) -> None:
        if self._channel is None:
            raise TransportUnavailableError("The transport is not started.")
        await self._channel.declare_exchange(topology.exchange_name(contract.name), aio_pika.ExchangeType.FANOUT, durable=True)

    # -- consuming ------------------------------------------------------------------------------------------
    def consumer_name(self, contract: ContractIdentity, command: bool) -> str:
        """The consumer's identity on this broker (its queue): what the inbox keys on, unchanged from before the transport split."""
        return (topology.command_queue_name(self.application_name, contract.name) if command
                else topology.queue_name(self.application_name, contract.name))

    async def start_consuming(self, endpoints: list[ConsumerEndpoint], settings: ConsumeSettings) -> None:
        self._settings, self._shutdown_timeout = settings, settings.shutdown_timeout
        self._warn_unused_queue_overrides(endpoints)
        try:
            # Declare every queue first, then start consuming: a conflicting queue fails startup before any handler can run.
            declared = [(endpoint, await self._declare_consumer(endpoint, settings)) for endpoint in endpoints]
            for endpoint, queues in declared:
                await self._start_consumer(endpoint, queues)
        except _TRANSIENT as ex:
            raise StartupError(f"RabbitMQ unavailable: {ex}") from ex

    async def stop_consuming(self) -> None:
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

    async def _declare_queue(self, name: str, queue_type: str, arguments: dict | None = None, wait_queue: bool = False):
        """Declares a durable queue. A mismatch with an existing queue is a 406 from the broker, reported as TopologyConflictError; nothing is deleted or altered."""
        assert self._channel is not None
        try:
            return await self._channel.declare_queue(name, durable=True, arguments=arguments or topology.queue_arguments(queue_type) or None)
        except aio_pika.exceptions.ChannelPreconditionFailed as ex:
            raise TopologyConflictError(name, queue_type, str(ex), wait_queue=wait_queue) from ex

    def _warn_unused_queue_overrides(self, endpoints: list[ConsumerEndpoint]) -> None:
        if self._warned_overrides:
            return
        self._warned_overrides = True
        used = {e.contract.name for e in endpoints}
        for contract in self._contract_queue_types.keys() - used:
            log.warning("contract_queue_types has an entry for %r, which this application does not consume; the default queue type applies to its queues", contract)

    async def _declare_consumer(self, endpoint: ConsumerEndpoint, settings: ConsumeSettings) -> tuple[str, dict]:
        assert self._channel is not None
        identity = endpoint.contract
        # A command handler consumes its own queue, bound to nothing: it never sees events of the same contract (docs/commands.md).
        queue_name = self.consumer_name(identity, endpoint.command)
        queues = {}
        queue_type = self._contract_queue_types.get(identity.name, self._queue_type)
        for q in (queue_name, topology.invalid_queue_name(queue_name), topology.error_queue_name(queue_name)):
            queues[q] = await self._declare_queue(q, queue_type)
        if not endpoint.command:
            exchange = await self._channel.declare_exchange(topology.exchange_name(identity.name), aio_pika.ExchangeType.FANOUT, durable=True)
            await queues[queue_name].bind(exchange, routing_key="")
        for delay_ms in settings.retry.tiers():   # one uniform-TTL wait queue per delay; expiry dead-letters back to the consumer queue
            await self._declare_queue(topology.retry_queue_name(queue_name, delay_ms), "quorum", {
                "x-queue-type": "quorum", "x-dead-letter-strategy": "at-least-once", "x-overflow": "reject-publish",
                "x-message-ttl": delay_ms, "x-dead-letter-exchange": "", "x-dead-letter-routing-key": queue_name}, wait_queue=True)
        return queue_name, queues

    async def _start_consumer(self, endpoint: ConsumerEndpoint, declared: tuple[str, dict]) -> None:
        queue_name, queues = declared

        async def on_message(message: AbstractIncomingMessage) -> None:
            task = asyncio.current_task()
            assert task is not None
            self._inflight.add(task)
            try:
                await self._process(message, endpoint, queue_name)
            finally:
                self._inflight.discard(task)

        tag = await queues[queue_name].consume(on_message, no_ack=False)
        self._consumer_tags.append((queues[queue_name], tag))

    async def _process(self, message: AbstractIncomingMessage, endpoint: ConsumerEndpoint, queue_name: str) -> None:
        headers = normalize_headers(message.headers)
        inbound = InboundTransportMessage(message.body, headers, message.message_id)
        result = await endpoint.handler.handle(inbound)
        schedule, app = self._settings.retry, self.application_name
        try:
            match result.disposition:
                case Disposition.ACK:
                    await message.ack()
                case Disposition.INVALID:
                    await self._republish(topology.invalid_queue_name(queue_name), message, {
                        H_INVALID_REASON: result.reason or "invalid message",
                        H_INVALID_ERRORS: json.dumps([{"path": e.path, "message": e.message} for e in result.errors], ensure_ascii=False),
                        H_INVALID_TIMESTAMP: utc_now(),
                        H_INVALID_CONSUMER: app,
                    }, queue_name)
                    await message.ack()
                case Disposition.RETRY:
                    failed = read_retry_count(headers) + 1
                    delay_ms = schedule.delay_ms(failed)
                    await self._republish(queue_name if delay_ms == 0 else topology.retry_queue_name(queue_name, delay_ms),
                                          message, {
                        H_RETRY_COUNT: str(failed),
                        H_RETRY_REASON: result.reason or "consumer failed",
                        H_RETRY_TIMESTAMP: utc_now(),
                    }, queue_name)
                    await message.ack()
                case Disposition.DEFER:
                    # Look again later without spending an attempt: same x-retry-count, parked in a wait queue.
                    delay_ms = schedule.delay_ms(max(1, read_retry_count(headers)))
                    parked = delay_ms > 0 and delay_ms in schedule.tiers()
                    if not parked:
                        await asyncio.sleep(1.0)   # no wait queue to use: pause here instead
                    await self._republish(topology.retry_queue_name(queue_name, delay_ms) if parked else queue_name, message,
                                          {H_RETRY_REASON: result.reason or "deferred"}, queue_name)
                    await message.ack()
                case Disposition.FAULT:
                    await self._republish(topology.error_queue_name(queue_name), message, {
                        H_ERROR_REASON: result.reason or "consumer failed",
                        H_ERROR_TIMESTAMP: utc_now(),
                        H_ERROR_CONSUMER: app,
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
            return
        if result.disposition in (Disposition.INVALID, Disposition.FAULT, Disposition.DISCARD) and isinstance(endpoint.handler, InboundFailureNotifier):
            await endpoint.handler.notify_failure(inbound, result)   # after the settle: the request's caller is told it ended in the invalid / error queue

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

    # -- publishing -----------------------------------------------------------------------------------------
    async def publish(self, message: OutboundTransportMessage) -> None:
        if self._channel is None or not self.is_ready:
            raise TransportUnavailableError("Cannot publish: the transport is not ready (not started, or the broker connection is down).")
        identity, endpoint = message.contract, message.endpoint
        amqp = aio_pika.Message(message.body, content_type="application/json", message_id=message.message_id,
                                delivery_mode=aio_pika.DeliveryMode.PERSISTENT if message.persistent else aio_pika.DeliveryMode.NOT_PERSISTENT,
                                headers=dict(message.headers), expiration=message.ttl_seconds)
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
                amqp, routing_key=topology.command_queue_name(endpoint, identity.name) if endpoint is not None else "",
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

    # -- request / response ---------------------------------------------------------------------------------
    def validate_reply_owner(self, application_name: str) -> None:
        if not topology.valid_reply_address(topology.reply_queue_name(application_name, "0" * 32)):
            raise ValueError(f"application_name '{application_name}' cannot own a reply queue: it must be a valid endpoint name.")

    def is_valid_reply_address(self, address: object) -> bool:
        return topology.valid_reply_address(address)

    async def start_reply_consumer(self, on_reply: Callable[[InboundTransportMessage], Awaitable[None]]) -> str:
        assert self._channel is not None
        name = topology.reply_queue_name(self.application_name, uuid.uuid4().hex)
        try:
            queue = await self._channel.declare_queue(name, durable=False, exclusive=True, auto_delete=True)
        except _TRANSIENT as ex:
            raise StartupError(f"RabbitMQ unavailable: {ex}") from ex

        async def on_message(message: AbstractIncomingMessage) -> None:
            await on_reply(InboundTransportMessage(message.body, normalize_headers(message.headers), message.message_id))

        try:
            tag = await queue.consume(on_message, no_ack=True)
        except _TRANSIENT as ex:
            raise StartupError(f"RabbitMQ unavailable: {ex}") from ex
        self._reply_consumer = (queue, tag)
        return name

    async def publish_reply(self, reply_to: str, message: OutboundTransportMessage) -> None:
        if self._channel is None or self._channel.is_closed:
            raise TransportUnavailableError("Cannot reply: the broker channel is closed (recovering).")
        amqp = aio_pika.Message(message.body, content_type="application/json", message_id=message.message_id,
                                delivery_mode=aio_pika.DeliveryMode.NOT_PERSISTENT, headers=dict(message.headers))
        result = await self._channel.default_exchange.publish(amqp, routing_key=reply_to, mandatory=True, timeout=self._confirm_timeout)
        if isinstance(result, DeliveredMessage):   # returned: the caller is gone; there is nobody to tell
            log.info("Dropped the response to request %s: its caller's reply queue no longer exists", message.headers.get("x-in-reply-to"))

    # -- notifications --------------------------------------------------------------------------------------
    def on_reconnect(self, callback: Callable[[], Awaitable[None]]) -> None:
        if callback not in self._reconnect_callbacks:   # idempotent: a restart registers the same callback again
            self._reconnect_callbacks.append(callback)

    async def _after_reconnect(self, *_: object) -> None:
        for callback in self._reconnect_callbacks:
            await callback()

    async def start_notifications(self, on_notification: Callable[[bytes], Awaitable[None]]) -> None:
        assert self._channel is not None and self._connection is not None
        self._on_notification_body = on_notification
        try:
            exchange = await self._channel.declare_exchange(_notifications.EXCHANGE_NAME, aio_pika.ExchangeType.FANOUT, durable=True)
            # Exclusive and auto-delete: this instance's own copy of every notification (no competing consumers), gone when it is.
            queue = await self._channel.declare_queue(
                f"{self.application_name}.contract-events.{uuid.uuid4().hex}", durable=False, exclusive=True, auto_delete=True)
            await queue.bind(exchange, routing_key="")
            tag = await queue.consume(self._on_notification, no_ack=True)   # best effort: nothing is redelivered
        except _TRANSIENT as ex:
            raise StartupError(f"RabbitMQ unavailable: {ex}") from ex
        self._notify_consumer = (queue, tag)
        if self._reconnect_callbacks:
            self._connection.reconnect_callbacks.add(self._after_reconnect)

    async def _on_notification(self, message: AbstractIncomingMessage) -> None:
        task = asyncio.current_task()
        if task is not None:
            self._inflight.add(task)   # stop waits for a running handler, like any consumer
        try:
            await self._on_notification_body(message.body)
        finally:
            if task is not None:
                self._inflight.discard(task)
