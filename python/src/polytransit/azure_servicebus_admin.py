"""Failed-message management on Azure Service Bus (docs/failed-messages-design.md, docs/azure-service-bus.md): the Python counterpart of the .NET ``AzureFailedMessageAdmin``.

*Inspect* and *count* are read-only: they **peek** the dead-letter queue of a subscription (events: ``topic = contract``, ``subscription = application``) or of a command queue
(``<endpoint>/<contract>._command``), so nothing is locked, redelivered or removed. *Replay* sends each selected message back to the topic (addressed to the failing application only) or
the command queue and settles the dead-letter original **only after the broker accepted the copy**; it is at-least-once, and the preserved ``x-message-id`` lets the inbox absorb the
duplicate an interrupted replay can leave. Purge is reserved and not offered.

Needs the optional ``azure`` extra. Receiving needs the *Azure Service Bus Data Receiver* role, replay also *Data Sender*, an exact count from the management API *Manage* rights.

>>> async with AzureFailedMessageAdmin(options, audit=print) as admin:
...     records = await admin.inspect_events("orders.placed", "billing")
...     report = await admin.replay_events("orders.placed", "billing", ReplayOptions(limit=5, dry_run=True))
"""
from __future__ import annotations

import contextlib
import re
import uuid
from collections.abc import Callable, Collection
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any, NoReturn

from azure.core.exceptions import ClientAuthenticationError, HttpResponseError, ResourceNotFoundError
from azure.servicebus import ServiceBusMessage, ServiceBusReceivedMessage, ServiceBusSubQueue
from azure.servicebus import exceptions as _sb
from azure.servicebus.aio import ServiceBusClient, ServiceBusReceiver
from azure.servicebus.aio.management import ServiceBusAdministrationClient

from .azure_servicebus import (
    PROVIDER, TARGET_APPLICATION_PROPERTY, AzureServiceBusOptions, _body, _headers, command_queue_for, subscription_for, topic_for,
)
from .envelope import (
    H_CAUSATION_ID, H_CONTRACT_VERSION, H_CORRELATION_ID, H_ERROR_CONSUMER, H_ERROR_TIMESTAMP, H_INVALID_CONSUMER, H_INVALID_ERRORS, H_INVALID_TIMESTAMP, H_MESSAGE_ID,
    H_MESSAGE_TYPE, H_REPLAY_COUNT, H_REPLAYED_AT, H_REPLAYED_FROM, H_RETRY_COUNT, H_RETRY_REASON, H_RETRY_TIMESTAMP, H_SOURCE,
)
from .failed_messages import FailedMessageCount, FailedMessageRecord, FailureStage, invalid_diagnostics, parse_int
from .telemetry import H_TRACEPARENT
from .transport import TransportCapabilities, TransportResourceMissingError, UnsupportedTransportCapabilityError

MAX_LIMIT = 1000
#: The most messages a count scans when it has to peek (no management API).
MAX_COUNT_SCAN = 10_000
_PAGE = 250

#: What the Python adapter writes into the dead-letter description (the Python SDK cannot attach custom properties when dead-lettering): ``reason; key=value; key=value``.
_DESCRIBED = re.compile(r";\s*(x-invalid-errors|x-invalid-timestamp|x-invalid-consumer|x-error-timestamp|x-error-consumer)=")
_REASON_INVALID, _REASON_FAULT = "invalid", "fault"


class DeadLetterSource:
    """Which dead-letter sub-queue to read."""

    DEAD_LETTER = "dead-letter"            #: consumer faults, invalid messages, max delivery count: where PolyTransit parks failures
    TRANSFER_DEAD_LETTER = "transfer"      #: messages the broker could not forward from this entity to another


@dataclass(frozen=True)
class ReplayOptions:
    """What a replay run does. ``message_ids`` replays only those PolyTransit ids (empty: the oldest messages); ``limit`` is the most messages one run replays (1 to 1000) and is ignored when
    ids are named. Messages that are not selected are released, which raises the broker's delivery count of a dead-lettered message by one. ``dry_run`` lists what would be replayed and sends
    and settles nothing."""

    message_ids: Collection[str] | None = None
    limit: int = 10
    dry_run: bool = False


@dataclass(frozen=True)
class ReplayReport:
    """The outcome of a replay run. ``failure`` is set when the run stopped early; treat that as a failed run. ``incomplete``: more messages remain than this run was allowed to take."""

    message_ids: list[str]
    incomplete: bool
    failure: str | None
    dry_run: bool


def _is_refused(error: BaseException) -> bool:
    if isinstance(error, ClientAuthenticationError):
        return False   # a credential that is wrong or expired is not a missing role: it surfaces as itself
    if isinstance(error, (_sb.ServiceBusAuthorizationError, PermissionError)):
        return True
    if isinstance(error, HttpResponseError) and error.status_code in (401, 403):
        return True
    return isinstance(error, _sb.ServiceBusError) and "unauthorized" in str(error).lower()


def _is_missing(error: BaseException) -> bool:
    return isinstance(error, (_sb.MessagingEntityNotFoundError, ResourceNotFoundError))


def _missing_destination(destination: str, inner: BaseException) -> NoReturn:
    raise TransportResourceMissingError(destination, f"The Service Bus destination '{destination}' does not exist, so there is nowhere to replay to; the dead-lettered messages are untouched. {inner}") from inner


def _refusal(capability: TransportCapabilities, message: str, inner: BaseException) -> UnsupportedTransportCapabilityError:
    return UnsupportedTransportCapabilityError(PROVIDER, capability, f"{message} ({type(inner).__name__})")


def _missing(entity: str, inner: BaseException) -> NoReturn:
    raise TransportResourceMissingError(entity, f"The Service Bus entity '{entity}' does not exist, so it has no failed messages to show. {inner}") from inner


def _utc_text(value: str | None) -> str | None:
    """A timestamp in UTC as ``yyyy-MM-ddTHH:mm:ss.fffZ``, or ``None`` when the text is not one (nothing is guessed)."""
    if not value:
        return None
    try:
        parsed = datetime.fromisoformat(value.strip().replace("Z", "+00:00"))
    except ValueError:
        return None
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return parsed.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.") + f"{parsed.microsecond // 1000:03d}Z"


def _from_description(description: str | None) -> dict[str, str]:
    """The ``key=value`` pairs the Python adapter appends to the dead-letter description (a value runs to the next known key)."""
    if not description:
        return {}
    marks = list(_DESCRIBED.finditer(description))
    return {m.group(1): description[m.end():(marks[i + 1].start() if i + 1 < len(marks) else len(description))] for i, m in enumerate(marks)}


def describe(message: ServiceBusReceivedMessage, original_destination: str, native_address: str, source: str, show_payload: bool) -> FailedMessageRecord:
    """Maps one dead-lettered message to the normalized record. Nothing is invented: a value the message does not carry is ``None``. Diagnostics the .NET adapter writes as properties and the
    Python adapter writes into the description are both read."""
    props = _headers(message.application_properties)
    described = _from_description(message.dead_letter_error_description)

    def text(key: str) -> str | None:
        return props.get(key) or described.get(key)

    def number(key: str) -> int | None:
        return parse_int(text(key))

    reason = message.dead_letter_reason
    invalid, fault = reason == _REASON_INVALID, reason == _REASON_FAULT
    stage = (FailureStage.FORWARDING if source == DeadLetterSource.TRANSFER_DEAD_LETTER else FailureStage.VALIDATION if invalid
             else FailureStage.CONSUMER_PROCESSING if fault else None)   # the broker's own reasons (MaxDeliveryCountExceeded, TTLExpiredException) do not say where it failed
    retry = number(H_RETRY_COUNT)
    delivery = message.delivery_count or 0
    body = _body(message)
    return FailedMessageRecord(
        message_id=props.get(H_MESSAGE_ID) or (str(message.message_id) if message.message_id is not None else None),
        contract=props.get(H_MESSAGE_TYPE), contract_version=props.get(H_CONTRACT_VERSION), source_application=props.get(H_SOURCE),
        consumer_application=text(H_INVALID_CONSUMER if invalid else H_ERROR_CONSUMER),
        original_destination=original_destination, failure_stage=stage, provider=PROVIDER, native_address=native_address,
        first_failed_at=None,   # retries rewrite x-retry-timestamp, and Service Bus gives no first-failure time
        last_failed_at=_utc_text(text(H_INVALID_TIMESTAMP if invalid else H_ERROR_TIMESTAMP)),   # the broker gives no dead-letter time
        attempts=retry + 1 if (invalid or fault) and retry is not None else delivery if delivery > 0 else None,   # PolyTransit's own retries only explain its own dead-letters
        native_reason=reason, native_description=message.dead_letter_error_description,
        diagnostics=invalid_diagnostics(text(H_INVALID_ERRORS), show_payload) if invalid else None,
        correlation_id=props.get(H_CORRELATION_ID), causation_id=props.get(H_CAUSATION_ID), traceparent=props.get(H_TRACEPARENT),
        replay_count=number(H_REPLAY_COUNT) or 0, last_replayed_at=_utc_text(props.get(H_REPLAYED_AT)), replayed_from=props.get(H_REPLAYED_FROM),
        payload_retrievable=True, size_bytes=len(body), payload=body.decode("utf-8", "replace") if show_payload else None)


def build_copy(original: ServiceBusReceivedMessage, target_application: str | None, entity: str) -> ServiceBusMessage:
    """The replacement of a dead-lettered message: the canonical id, correlation, causation and trace headers stay; failure, retry and routing headers go; ``x-replay-*`` are added; the broker
    message id is fresh (duplicate detection must not drop the copy); events carry ``x-target-application`` so only the failing application receives it."""
    properties = {k: v for k, v in _headers(original.application_properties).items()
                  if k not in (H_RETRY_COUNT, H_RETRY_REASON, H_RETRY_TIMESTAMP, "DeadLetterReason", "DeadLetterErrorDescription", TARGET_APPLICATION_PROPERTY)
                  and not k.startswith(("x-error-", "x-invalid-"))}
    if target_application is not None:
        properties[TARGET_APPLICATION_PROPERTY] = target_application
    properties[H_REPLAY_COUNT] = str((parse_int(properties.get(H_REPLAY_COUNT)) or 0) + 1)
    now = datetime.now(timezone.utc)
    properties[H_REPLAYED_AT] = now.strftime("%Y-%m-%dT%H:%M:%S.") + f"{now.microsecond // 1000:03d}Z"
    properties[H_REPLAYED_FROM] = entity + "/$deadletterqueue"
    return ServiceBusMessage(_body(original), content_type=original.content_type, message_id=uuid.uuid4().hex, correlation_id=original.correlation_id,
                             application_properties=properties)


def _id_of(message: ServiceBusReceivedMessage) -> str:
    return _headers(message.application_properties).get(H_MESSAGE_ID) or str(message.message_id)


class AzureFailedMessageAdmin:
    """Inspect, count and replay the failed messages of Azure Service Bus entities. One instance owns one connection; use it with ``async with`` or call :meth:`close`."""

    def __init__(self, options: AzureServiceBusOptions, audit: Callable[[str], None] | None = None):
        options.validate()
        self._audit = audit or (lambda line: None)
        identifier = "polytransit-admin"
        if options.connection_string:
            self._client = ServiceBusClient.from_connection_string(options.connection_string, retry_total=options.max_retries, retry_mode="exponential", client_identifier=identifier)
            self._admin = ServiceBusAdministrationClient.from_connection_string(options.connection_string) if options.use_management_api else None
        else:
            self._client = ServiceBusClient(options.fully_qualified_namespace, options.credential, retry_total=options.max_retries, retry_mode="exponential", client_identifier=identifier)
            self._admin = ServiceBusAdministrationClient(options.fully_qualified_namespace, options.credential) if options.use_management_api else None

    async def __aenter__(self) -> AzureFailedMessageAdmin:
        return self

    async def __aexit__(self, *exc: object) -> None:
        await self.close()

    async def close(self) -> None:
        for closer in (self._admin, self._client):
            if closer is not None:
                with contextlib.suppress(Exception):
                    await closer.close()

    # -- inspect --------------------------------------------------------------------------------------------
    async def inspect_events(self, contract: str, application: str, *, limit: int = 20, show_payload: bool = False,
                             source: str = DeadLetterSource.DEAD_LETTER) -> list[FailedMessageRecord]:
        """Failed messages of ``application``'s subscription to the event ``contract``, oldest first."""
        topic, subscription = topic_for(contract), subscription_for(application)
        entity = f"{topic}/Subscriptions/{subscription}"
        return await self._peek(lambda: self._client.get_subscription_receiver(topic, subscription, sub_queue=_sub_queue(source)), entity, _native(entity, source), limit, show_payload, source)

    async def inspect_commands(self, endpoint: str, contract: str, *, limit: int = 20, show_payload: bool = False,
                               source: str = DeadLetterSource.DEAD_LETTER) -> list[FailedMessageRecord]:
        """Failed messages of the command queue of ``endpoint`` for ``contract``, oldest first."""
        queue = command_queue_for(endpoint, contract)
        return await self._peek(lambda: self._client.get_queue_receiver(queue, sub_queue=_sub_queue(source)), queue, _native(queue, source), limit, show_payload, source)

    async def _peek(self, open_receiver: Callable[[], ServiceBusReceiver], original: str, native_address: str, limit: int, show_payload: bool, source: str) -> list[FailedMessageRecord]:
        _check_limit(limit)
        _check_source(source)
        records: list[FailedMessageRecord] = []
        start = 0
        try:
            async with open_receiver() as receiver:
                while len(records) < limit:
                    batch = await receiver.peek_messages(min(_PAGE, limit - len(records)), sequence_number=start)
                    if not batch:
                        break
                    records.extend(describe(m, original, native_address, source, show_payload) for m in batch)
                    start = batch[-1].sequence_number + 1
        except Exception as ex:  # noqa: BLE001
            if _is_refused(ex):
                raise _refusal(TransportCapabilities.FAILED_MESSAGE_INSPECT, "Inspecting needs receive rights (the Azure Service Bus Data Receiver role) on the entity.", ex) from ex
            if _is_missing(ex):
                _missing(original, ex)
            raise
        return records

    # -- count ----------------------------------------------------------------------------------------------
    async def count_events(self, contract: str, application: str, *, source: str = DeadLetterSource.DEAD_LETTER) -> FailedMessageCount:
        """How many failed messages ``application``'s subscription to ``contract`` holds."""
        topic, subscription = topic_for(contract), subscription_for(application)
        return await self._count(lambda: self._admin.get_subscription_runtime_properties(topic, subscription) if self._admin else None,
                                 lambda: self._client.get_subscription_receiver(topic, subscription, sub_queue=_sub_queue(source)), f"{topic}/Subscriptions/{subscription}", source)

    async def count_commands(self, endpoint: str, contract: str, *, source: str = DeadLetterSource.DEAD_LETTER) -> FailedMessageCount:
        """How many failed messages the command queue of ``endpoint`` for ``contract`` holds."""
        queue = command_queue_for(endpoint, contract)
        return await self._count(lambda: self._admin.get_queue_runtime_properties(queue) if self._admin else None,
                                 lambda: self._client.get_queue_receiver(queue, sub_queue=_sub_queue(source)), queue, source)

    async def _count(self, runtime: Callable[[], Any], open_receiver: Callable[[], ServiceBusReceiver], entity: str, source: str) -> FailedMessageCount:
        _check_source(source)
        if self._admin is not None:
            try:
                props = await runtime()
                return FailedMessageCount(props.dead_letter_message_count if source == DeadLetterSource.DEAD_LETTER else props.transfer_dead_letter_message_count, True, "management-api")
            except Exception as ex:  # noqa: BLE001
                if _is_refused(ex):
                    raise _refusal(TransportCapabilities.FAILED_MESSAGE_COUNT, "Counting with the management API needs Manage rights on the namespace; set use_management_api=False to count by peeking.", ex) from ex
                if _is_missing(ex):
                    _missing(entity, ex)
                raise
        total, start = 0, 0
        try:
            async with open_receiver() as receiver:
                while total < MAX_COUNT_SCAN:
                    batch = await receiver.peek_messages(min(_PAGE, MAX_COUNT_SCAN - total), sequence_number=start)
                    if not batch:
                        return FailedMessageCount(total, True, "peek")
                    total += len(batch)
                    start = batch[-1].sequence_number + 1
                more = await receiver.peek_messages(1, sequence_number=start)   # the scan limit was reached: exact only if nothing follows
                return FailedMessageCount(total, not more, "peek")
        except Exception as ex:  # noqa: BLE001
            if _is_refused(ex):
                raise _refusal(TransportCapabilities.FAILED_MESSAGE_COUNT, "Counting by peeking needs receive rights (the Azure Service Bus Data Receiver role) on the entity.", ex) from ex
            if _is_missing(ex):
                _missing(entity, ex)
            raise

    # -- replay ---------------------------------------------------------------------------------------------
    async def replay_events(self, contract: str, application: str, options: ReplayOptions | None = None) -> ReplayReport:
        """Replay dead-lettered messages of ``application``'s subscription to ``contract``: each goes back to the topic addressed to that application only."""
        if not contract.strip() or not application.strip():
            raise ValueError("contract and application are required")
        topic, subscription = topic_for(contract), subscription_for(application)
        return await self._replay(lambda: self._client.get_subscription_receiver(topic, subscription, sub_queue=ServiceBusSubQueue.DEAD_LETTER),
                                  lambda: self._client.get_topic_sender(topic), application, f"{topic}/Subscriptions/{subscription}", options or ReplayOptions(), topic)

    async def replay_commands(self, endpoint: str, contract: str, options: ReplayOptions | None = None) -> ReplayReport:
        """Replay dead-lettered commands of the queue of ``endpoint`` for ``contract`` back into that queue."""
        if not endpoint.strip() or not contract.strip():
            raise ValueError("endpoint and contract are required")
        queue = command_queue_for(endpoint, contract)
        return await self._replay(lambda: self._client.get_queue_receiver(queue, sub_queue=ServiceBusSubQueue.DEAD_LETTER), lambda: self._client.get_queue_sender(queue), None, queue, options or ReplayOptions(), queue)

    def _say(self, line: str) -> None:
        with contextlib.suppress(Exception):   # an audit sink that throws must not lose a replay that already happened
            self._audit(line)

    async def _replay(self, open_receiver: Callable[[], ServiceBusReceiver], open_sender: Callable[[], Any], target_application: str | None, entity: str, options: ReplayOptions,
                      sendto_name: str = "") -> ReplayReport:
        wanted = set(options.message_ids) if options.message_ids else None
        limit = len(wanted) if wanted is not None else options.limit   # naming ids takes exactly those, whatever limit says
        if not 1 <= limit <= MAX_LIMIT:
            raise ValueError(f"limit (or the number of ids) must be between 1 and {MAX_LIMIT}")
        replayed: list[str] = []
        failure: str | None = None
        incomplete = False
        try:
            async with open_receiver() as receiver:
                if options.dry_run:
                    start = 0   # peek: a dry run takes no lock and changes no delivery count; it reaches as far as a real run would (the scan cap) and reports `incomplete` by the same rule
                    peeked_count = 0
                    while len(replayed) < limit and not incomplete:
                        if peeked_count >= MAX_LIMIT:
                            incomplete = True
                            break
                        peeked = await receiver.peek_messages(min(_PAGE, MAX_LIMIT - peeked_count), sequence_number=start)
                        if not peeked:
                            break
                        peeked_count += len(peeked)
                        for m in peeked:
                            start = m.sequence_number + 1
                            mid = _id_of(m)
                            if wanted is not None and mid not in wanted:
                                continue
                            if len(replayed) >= limit:
                                incomplete = True
                                break
                            replayed.append(mid)
                            self._say(f"replay dry-run {entity} {mid}")
                    if wanted is None and len(replayed) >= limit:
                        incomplete = True   # the limit stopped the run: more may remain
                    return ReplayReport(replayed, incomplete, None, True)

                async with open_sender() as sender:
                    scanned = 0
                    seen: set[int] = set()
                    held: list[ServiceBusReceivedMessage] = []   # locked but not replayed: kept locked so the next receive moves on, released at the end
                    unhandled: list[ServiceBusReceivedMessage] = []   # received in the current batch and not looked at yet: a refusal midway must not leave them locked
                    try:
                        while len(replayed) < limit and failure is None:
                            if scanned >= MAX_LIMIT:
                                incomplete = True
                                break
                            # Never receive more than the run may still take, so nothing is locked only to be put back (selecting by id is the exception: the others are released).
                            take = min(_PAGE, min(limit - len(replayed) if wanted is None else MAX_LIMIT, MAX_LIMIT - scanned))
                            batch = await receiver.receive_messages(max_message_count=take, max_wait_time=2)
                            if not batch:
                                break   # nothing more is available; messages locked by another operator are not returned, so they are skipped
                            scanned += len(batch)
                            repeated = False
                            unhandled[:] = batch
                            for original in list(batch):
                                unhandled.remove(original)
                                if original.sequence_number in seen:
                                    repeated = True
                                    held.append(original)
                                    continue
                                seen.add(original.sequence_number)
                                mid = _id_of(original)
                                if failure is not None or len(replayed) >= limit or (wanted is not None and mid not in wanted):
                                    held.append(original)
                                    continue
                                try:
                                    await sender.send_messages(build_copy(original, target_application, entity))
                                except Exception as ex:  # noqa: BLE001
                                    held.append(original)
                                    if _is_missing(ex):
                                        _missing_destination(sendto_name, ex)
                                    if _is_refused(ex):
                                        raise
                                    failure = f"The copy of {mid} was not accepted ({type(ex).__name__}: {ex}); the original stays in the dead-letter queue and the replay stopped."
                                    self._say(f"replay stopped {entity} {mid}: {failure}")
                                    continue
                                try:
                                    await receiver.complete_message(original)
                                except Exception as ex:  # noqa: BLE001
                                    # The copy was accepted but the original could not be settled (lock lost): a duplicate is possible, which at-least-once delivery and the inbox tolerate.
                                    failure = f"The copy of {mid} was accepted but the original could not be removed ({type(ex).__name__}); running the replay again replays it again."
                                    self._say(f"replay stopped {entity} {mid}: {failure}")
                                    replayed.append(mid)
                                    held.append(original)
                                    continue
                                replayed.append(mid)
                                self._say(f"replayed {entity} {mid}")
                            if repeated:
                                break
                    finally:
                        for m in [*held, *unhandled]:
                            with contextlib.suppress(Exception):   # the lock expired or the link closed: the message is free again
                                await receiver.abandon_message(m)
        except Exception as ex:  # noqa: BLE001
            if replayed and not options.dry_run and (_is_refused(ex) or _is_missing(ex) or isinstance(ex, TransportResourceMissingError)):
                # Some messages are already gone from the dead-letter queue: the caller must learn which, so this is a report, not an exception.
                failure = f"The replay stopped after {len(replayed)} message(s): {type(ex).__name__}: {ex}"
                self._say(f"replay stopped {entity}: {failure}")
                return ReplayReport(replayed, False, failure, False)
            if _is_refused(ex):
                raise _refusal(TransportCapabilities.FAILED_MESSAGE_REPLAY, "Replaying needs receive rights on the dead-letter queue and send rights on the destination (the Azure Service Bus Data Receiver and Data Sender roles).", ex) from ex
            if _is_missing(ex):
                _missing(entity, ex)
            raise
        if wanted is None and len(replayed) >= limit and failure is None:
            incomplete = True   # the limit stopped the run: more may remain (naming ids is complete when they were handled)
        return ReplayReport(replayed, incomplete, failure, False)


def _check_limit(limit: int) -> None:
    if not 1 <= limit <= MAX_LIMIT:
        raise ValueError(f"limit must be between 1 and {MAX_LIMIT}")


def _check_source(source: str) -> None:
    if source not in (DeadLetterSource.DEAD_LETTER, DeadLetterSource.TRANSFER_DEAD_LETTER):
        raise ValueError(f"source must be DeadLetterSource.DEAD_LETTER or DeadLetterSource.TRANSFER_DEAD_LETTER, not {source!r}")


def _sub_queue(source: str) -> ServiceBusSubQueue:
    return ServiceBusSubQueue.DEAD_LETTER if source == DeadLetterSource.DEAD_LETTER else ServiceBusSubQueue.TRANSFER_DEAD_LETTER


def _native(entity: str, source: str) -> str:
    return entity + "/$deadletterqueue" if source == DeadLetterSource.DEAD_LETTER else entity + "/$Transfer/$deadletterqueue"


__all__ = ["AzureFailedMessageAdmin", "DeadLetterSource", "ReplayOptions", "ReplayReport", "describe", "build_copy", "MAX_LIMIT", "MAX_COUNT_SCAN"]
