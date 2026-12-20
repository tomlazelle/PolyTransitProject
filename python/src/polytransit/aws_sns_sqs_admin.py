"""Failed-message management on AWS SNS/SQS (docs/failed-messages-design.md, docs/aws-sns-sqs.md): the Python counterpart of the .NET ``AwsFailedMessageAdmin``.

A queue's failed messages live in its parking queue ``<queue>__dlq``: what PolyTransit parked (``polytransit-parked-reason`` ``fault``, ``invalid``, ``unrecognized``) and what SQS moved
there itself at ``max_receive_count`` (no reason). **SQS has no peek**, so inspecting receives the messages and gives them back at once: it is not strictly read-only, because each
inspection raises SQS's ``ApproximateReceiveCount`` of the messages it shows (which is why that number is a diagnostic, never ``attempts``). A crash mid-call loses nothing: the messages
reappear when the 30-second hold ends. Counts are SQS's approximations. Replay republishes each parked message to its **source queue (never the topic**: a topic would fan it out to every
application) and deletes the parked copy only after the send succeeded; it is at-least-once and the inbox absorbs the duplicate an interrupted run can leave. Purge is not offered.

Needs the optional ``aws`` extra and ``sqs:GetQueueUrl``, ``sqs:ReceiveMessage``, ``sqs:ChangeMessageVisibility`` (inspect), ``sqs:GetQueueAttributes`` (count), and for replay also
``sqs:DeleteMessage`` on the parking queue and ``sqs:SendMessage`` on the source queue.

>>> async with AwsFailedMessageAdmin(AwsSnsSqsOptions(region="eu-west-1"), audit=print) as admin:
...     records = await admin.inspect_events("orders.placed", "billing")
...     report = await admin.replay_events("orders.placed", "billing", ReplayOptions(limit=5, dry_run=True))
"""
from __future__ import annotations

import asyncio
import contextlib
import json
from collections.abc import Callable, Collection
from contextlib import AsyncExitStack
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any, NoReturn

import aioboto3
from botocore.config import Config
from botocore.exceptions import ClientError

from .aws_sns_sqs import (
    HEADERS_ATTRIBUTE, PARKED_DETAIL_ATTRIBUTE, PARKED_REASON_ATTRIBUTE, PROVIDER, AwsSnsSqsOptions, command_queue_for, parking_queue_for, queue_for,
    subscription_dead_letter_queue_for,
)
from .envelope import (
    H_CAUSATION_ID, H_CONTRACT_VERSION, H_CORRELATION_ID, H_ERROR_CONSUMER, H_ERROR_TIMESTAMP, H_INVALID_CONSUMER, H_INVALID_ERRORS, H_INVALID_TIMESTAMP, H_MESSAGE_ID,
    H_MESSAGE_TYPE, H_REPLAY_COUNT, H_REPLAYED_AT, H_REPLAYED_FROM, H_RETRY_COUNT, H_RETRY_REASON, H_RETRY_TIMESTAMP, H_SOURCE,
)
from .failed_messages import FailedMessageCount, FailedMessageRecord, FailureStage, invalid_diagnostics, parse_int
from .telemetry import H_TRACEPARENT
from .transport import TransportCapabilities, TransportResourceMissingError, UnsupportedTransportCapabilityError

MAX_LIMIT = 1000
_HOLD_SECONDS = 30
_NO_QUEUE = {"AWS.SimpleQueueService.NonExistentQueue", "QueueDoesNotExist"}
_DENIED = {"AccessDenied", "AccessDeniedException", "AuthorizationError", "KMS.AccessDeniedException"}
#: Bad or expired credentials are not a missing permission: they surface as themselves.
_CREDENTIAL_ERRORS = {"InvalidClientTokenId", "SignatureDoesNotMatch", "ExpiredToken", "UnrecognizedClientException", "InvalidSignatureException"}


@dataclass(frozen=True)
class ReplayOptions:
    """What a replay run does. ``message_ids`` replays only those PolyTransit ids (empty: any parked messages); ``limit`` is the most messages one run replays (1 to 1000) and is ignored when
    ids are named. ``dry_run`` lists what would be replayed and sends and deletes nothing (SQS has no peek, so the messages are received and released, which raises their receive count).
    ``min_interval`` is the pause in seconds after each replayed message, to bound the rate."""

    message_ids: Collection[str] | None = None
    limit: int = 10
    dry_run: bool = False
    min_interval: float = 0.0


@dataclass(frozen=True)
class ReplayReport:
    """The outcome of a replay run. ``failure`` is set when the run stopped early; treat that as a failed run. ``unreplayable`` are ids left in the parking queue because they carry no readable
    ``polytransit-headers`` (an ``unrecognized`` message): replaying them would only park them again. ``incomplete``: more may remain than this run was allowed to take."""

    message_ids: list[str]
    unreplayable: list[str]
    incomplete: bool
    failure: str | None
    dry_run: bool


def _code(error: BaseException) -> str:
    return str(error.response.get("Error", {}).get("Code", "")) if isinstance(error, ClientError) else ""


def _is_denied(error: BaseException) -> bool:
    if not isinstance(error, ClientError):
        return False
    code = _code(error)
    return code in _DENIED or (int(error.response.get("ResponseMetadata", {}).get("HTTPStatusCode", 0)) == 403 and code not in _CREDENTIAL_ERRORS)


def _is_no_queue(error: BaseException) -> bool:
    return _code(error) in _NO_QUEUE


def _refusal(capability: TransportCapabilities, permission: str, queue: str, inner: BaseException) -> UnsupportedTransportCapabilityError:
    return UnsupportedTransportCapabilityError(PROVIDER, capability, f"Not allowed to use '{queue}': the principal needs {permission} on it ({type(inner).__name__}).")


def _missing_source(queue: str, inner: BaseException) -> NoReturn:
    raise TransportResourceMissingError(queue, f"The SQS source queue '{queue}' does not exist, so there is nowhere to replay to; the parked messages are untouched. {inner}") from inner


def _missing(queue: str, inner: BaseException, subscription: bool = False) -> NoReturn:
    detail = (f"The subscription dead-letter queue '{queue}' does not exist: SubscriptionDeadLetterQueue was never enabled for this queue, so messages SNS could not deliver are not captured at all "
              f"(docs/aws-sns-sqs.md). {inner}" if subscription else f"The SQS parking queue '{queue}' does not exist, so it has no failed messages to show. {inner}")
    raise TransportResourceMissingError(queue, detail) from inner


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
    parsed = parsed.astimezone(timezone.utc)
    return parsed.strftime("%Y-%m-%dT%H:%M:%S.") + f"{parsed.microsecond // 1000:03d}Z"


def _attribute(message: dict[str, Any], name: str) -> str | None:
    return ((message.get("MessageAttributes") or {}).get(name) or {}).get("StringValue")


def read_headers(message: dict[str, Any], keep_case: bool = False) -> dict[str, str] | None:
    """The PolyTransit headers of a queue message with lower-cased keys (``keep_case``: as written, for a copy that must not change them), or ``None`` when the attribute is missing or not
    a JSON object."""
    raw = _attribute(message, HEADERS_ATTRIBUTE)
    if not raw:
        return None
    try:
        parsed = json.loads(raw)
    except ValueError:
        return None
    return {(str(k) if keep_case else str(k).lower()): str(v) for k, v in parsed.items()} if isinstance(parsed, dict) else None


def describe(message: dict[str, Any], queue: str, consumer: str, native_address: str, show_payload: bool, subscription: bool = False) -> FailedMessageRecord:
    """Maps one parked or redriven message to the normalized record. Nothing is invented: a value the message does not carry is ``None``. With ``subscription`` the message came from the
    subscription's dead-letter queue: SNS's ``ERROR_CODE`` and ``ERROR_MESSAGE`` are the reason and description when present (a real SNS sends neither), and the stage is ``publish-to-subscription``."""
    headers = read_headers(message) or {}
    reason = _attribute(message, "ERROR_CODE") if subscription else _attribute(message, PARKED_REASON_ATTRIBUTE)
    invalid = reason == "invalid"
    if subscription:
        stage = FailureStage.PUBLISH_TO_SUBSCRIPTION
    elif reason == "invalid":
        stage = FailureStage.VALIDATION
    elif reason in ("fault", None):
        stage = FailureStage.CONSUMER_PROCESSING   # no reason: SQS moved it at maxReceiveCount, which only a consumer that never finished can cause
    else:
        stage = None
    receives = (message.get("Attributes") or {}).get("ApproximateReceiveCount")
    body = message.get("Body") or ""
    parts = [p for p in (invalid_diagnostics(headers.get(H_INVALID_ERRORS), show_payload) if invalid else None,
                         f"sqs-approximate-receive-count={receives} (includes inspections)" if receives is not None else None) if p]
    return FailedMessageRecord(
        message_id=headers.get(H_MESSAGE_ID) or message.get("MessageId"), contract=headers.get(H_MESSAGE_TYPE), contract_version=headers.get(H_CONTRACT_VERSION),
        source_application=headers.get(H_SOURCE),
        consumer_application=consumer if subscription else headers.get(H_INVALID_CONSUMER if invalid else H_ERROR_CONSUMER) or (consumer if reason in ("fault", "invalid") else None),
        original_destination=queue, failure_stage=stage, provider=PROVIDER, native_address=native_address, first_failed_at=None,
        last_failed_at=_utc_text(headers.get(H_INVALID_TIMESTAMP if invalid else H_ERROR_TIMESTAMP)),   # a redriven message has none: SQS gives no move time
        attempts=None,   # ApproximateReceiveCount counts every inspection too, so it is shown as a diagnostic instead
        native_reason=reason, native_description=_attribute(message, "ERROR_MESSAGE") if subscription else _attribute(message, PARKED_DETAIL_ATTRIBUTE),
        diagnostics="; ".join(parts) or None, correlation_id=headers.get(H_CORRELATION_ID), causation_id=headers.get(H_CAUSATION_ID), traceparent=headers.get(H_TRACEPARENT),
        replay_count=parse_int(headers.get(H_REPLAY_COUNT)) or 0, last_replayed_at=_utc_text(headers.get(H_REPLAYED_AT)), replayed_from=headers.get(H_REPLAYED_FROM),
        payload_retrievable=True, size_bytes=len(body.encode("utf-8")), payload=body if show_payload else None)


def replay_headers(original: dict[str, str], replayed_from: str) -> dict[str, str]:
    """The canonical identity, correlation, causation, trace and source are kept; retry and failure state go, so the replay gets a full set of attempts; ``x-replay-*`` are added."""
    dropped = (H_RETRY_COUNT, H_RETRY_REASON, H_RETRY_TIMESTAMP, H_REPLAY_COUNT, H_REPLAYED_AT, H_REPLAYED_FROM)
    headers = {k: v for k, v in original.items() if k.lower() not in dropped and not k.lower().startswith(("x-error-", "x-invalid-"))}   # every other header keeps its key as written
    earlier = next((v for k, v in original.items() if k.lower() == H_REPLAY_COUNT), None)
    now = datetime.now(timezone.utc)
    headers[H_REPLAY_COUNT] = str((parse_int(earlier) or 0) + 1)
    headers[H_REPLAYED_AT] = now.strftime("%Y-%m-%dT%H:%M:%S.") + f"{now.microsecond // 1000:03d}Z"
    headers[H_REPLAYED_FROM] = replayed_from
    return headers


class AwsFailedMessageAdmin:
    """Inspect, count and replay the failed messages of SQS queues. One instance owns one SQS client; use it with ``async with`` or call :meth:`start` and :meth:`close`."""

    def __init__(self, options: AwsSnsSqsOptions, audit: Callable[[str], None] | None = None):
        options.validate()
        self._options = options
        self._audit = audit or (lambda line: None)
        self._stack: AsyncExitStack | None = None
        self._sqs: Any = None

    async def start(self) -> None:
        if self._sqs is not None:
            return
        o = self._options
        session = aioboto3.Session(aws_access_key_id=o.access_key_id, aws_secret_access_key=o.secret_access_key, aws_session_token=o.session_token, profile_name=o.profile, region_name=o.region)
        config = Config(retries={"max_attempts": o.max_retries + 1, "mode": "standard"}, connect_timeout=o.operation_timeout, read_timeout=o.operation_timeout + 2)
        stack = AsyncExitStack()
        self._sqs = await stack.enter_async_context(session.client("sqs", endpoint_url=o.service_url, config=config))
        self._stack = stack

    async def __aenter__(self) -> AwsFailedMessageAdmin:
        await self.start()
        return self

    async def __aexit__(self, *exc: object) -> None:
        await self.close()

    async def close(self) -> None:
        stack, self._stack, self._sqs = self._stack, None, None
        if stack is not None:
            with contextlib.suppress(Exception):
                await stack.aclose()

    # -- names ----------------------------------------------------------------------------------------------
    def _event_queue(self, contract: str, application: str) -> str:
        if not contract.strip() or not application.strip():
            raise ValueError("contract and application are required")
        return queue_for(self._options.name_prefix, application, contract)

    def _command_queue(self, endpoint: str, contract: str) -> str:
        if not endpoint.strip() or not contract.strip():
            raise ValueError("endpoint and contract are required")
        return command_queue_for(self._options.name_prefix, endpoint, contract)

    # -- inspect --------------------------------------------------------------------------------------------
    async def inspect_events(self, contract: str, application: str, *, limit: int = 20, show_payload: bool = False) -> list[FailedMessageRecord]:
        """Failed messages of ``application``'s queue for the event ``contract``, in the order SQS returns them (not guaranteed). A list taken while another operator holds messages in flight
        can be incomplete: compare it with :meth:`count_events`."""
        return await self._inspect(self._event_queue(contract, application), application, limit, show_payload)

    async def inspect_commands(self, endpoint: str, contract: str, *, limit: int = 20, show_payload: bool = False) -> list[FailedMessageRecord]:
        """Failed commands of the queue of ``endpoint`` for ``contract``."""
        return await self._inspect(self._command_queue(endpoint, contract), endpoint, limit, show_payload)

    async def inspect_subscription_failures(self, contract: str, application: str, *, limit: int = 20, show_payload: bool = False) -> list[FailedMessageRecord]:
        """Messages SNS could not deliver to ``application``'s queue for ``contract`` (the subscription's dead-letter queue ``<queue>__sdl``), stage ``publish-to-subscription``: a different place
        from the parking queue, which holds what the consumer failed. Exists only when the subscription was created with a redrive policy. Replay is not offered for these: fix the cause (the
        queue, its policy, its key) and have the producer publish again."""
        return await self._inspect(self._event_queue(contract, application), application, limit, show_payload, subscription=True)

    async def _inspect(self, queue: str, consumer: str, limit: int, show_payload: bool, subscription: bool = False) -> list[FailedMessageRecord]:
        if not 1 <= limit <= MAX_LIMIT:
            raise ValueError(f"limit must be between 1 and {MAX_LIMIT}")
        await self.start()
        parking = subscription_dead_letter_queue_for(queue) if subscription else parking_queue_for(queue)
        url = await self._parking_url(parking, TransportCapabilities.FAILED_MESSAGE_INSPECT, subscription)
        seen: set[str] = set()
        held: list[dict[str, Any]] = []
        result: list[FailedMessageRecord] = []
        try:
            idle = 0
            while len(result) < limit and idle < 2:
                try:
                    response = await self._sqs.receive_message(QueueUrl=url, MaxNumberOfMessages=min(10, limit - len(result)), WaitTimeSeconds=1, VisibilityTimeout=_HOLD_SECONDS,
                                                               AttributeNames=["ApproximateReceiveCount", "SentTimestamp"], MessageAttributeNames=["All"])
                except ClientError as ex:
                    if _is_no_queue(ex):
                        _missing(parking, ex, subscription)
                    if _is_denied(ex):
                        raise _refusal(TransportCapabilities.FAILED_MESSAGE_INSPECT, "sqs:ReceiveMessage", parking, ex) from ex
                    raise
                fresh = 0
                for m in response.get("Messages") or []:
                    held.append(m)
                    if m["MessageId"] in seen:
                        continue
                    seen.add(m["MessageId"])
                    fresh += 1
                    result.append(describe(m, queue, consumer, parking, show_payload, subscription))
                idle = idle + 1 if fresh == 0 else 0
        finally:
            await self._release(url, held)
        return result

    # -- count ----------------------------------------------------------------------------------------------
    async def count_events(self, contract: str, application: str) -> FailedMessageCount:
        """An approximate count (SQS gives no exact one) of the parking queue of ``application``'s queue for ``contract``."""
        return await self._count(self._event_queue(contract, application))

    async def count_commands(self, endpoint: str, contract: str) -> FailedMessageCount:
        """An approximate count of the parking queue of the command queue of ``endpoint`` for ``contract``."""
        return await self._count(self._command_queue(endpoint, contract))

    async def count_subscription_failures(self, contract: str, application: str) -> FailedMessageCount:
        """An approximate count of the subscription's dead-letter queue (see :meth:`inspect_subscription_failures`)."""
        return await self._count(self._event_queue(contract, application), subscription=True)

    async def _count(self, queue: str, subscription: bool = False) -> FailedMessageCount:
        await self.start()
        parking = subscription_dead_letter_queue_for(queue) if subscription else parking_queue_for(queue)
        url = await self._parking_url(parking, TransportCapabilities.FAILED_MESSAGE_COUNT, subscription)
        try:
            a = (await self._sqs.get_queue_attributes(QueueUrl=url, AttributeNames=["ApproximateNumberOfMessages", "ApproximateNumberOfMessagesNotVisible",
                                                                                        "ApproximateNumberOfMessagesDelayed"]))["Attributes"]
        except ClientError as ex:
            if _is_no_queue(ex):
                _missing(parking, ex, subscription)
            if _is_denied(ex):
                raise _refusal(TransportCapabilities.FAILED_MESSAGE_COUNT, "sqs:GetQueueAttributes", parking, ex) from ex
            raise
        return FailedMessageCount(sum(int(a.get(k, 0)) for k in ("ApproximateNumberOfMessages", "ApproximateNumberOfMessagesNotVisible", "ApproximateNumberOfMessagesDelayed")), False, "sqs-approximate")

    # -- replay ---------------------------------------------------------------------------------------------
    async def replay_events(self, contract: str, application: str, options: ReplayOptions | None = None) -> ReplayReport:
        """Replay parked messages of ``application``'s queue for the event ``contract`` back into that queue (never the topic: a topic would fan them out to every application)."""
        return await self._replay(self._event_queue(contract, application), options or ReplayOptions())

    async def replay_commands(self, endpoint: str, contract: str, options: ReplayOptions | None = None) -> ReplayReport:
        """Replay parked commands of the queue of ``endpoint`` for ``contract`` back into that queue."""
        return await self._replay(self._command_queue(endpoint, contract), options or ReplayOptions())

    def _say(self, line: str) -> None:
        with contextlib.suppress(Exception):   # an audit sink that throws must not lose a replay that already happened
            self._audit(line)

    async def _replay(self, queue: str, options: ReplayOptions) -> ReplayReport:
        wanted = set(options.message_ids) if options.message_ids else None
        limit = len(wanted) if wanted is not None else options.limit
        if not 1 <= limit <= MAX_LIMIT:
            raise ValueError(f"limit (or the number of ids) must be between 1 and {MAX_LIMIT}")
        if options.min_interval < 0:
            raise ValueError("min_interval must not be negative")
        await self.start()
        parking = parking_queue_for(queue)
        parking_url = await self._parking_url(parking, TransportCapabilities.FAILED_MESSAGE_REPLAY)
        try:
            source_url = (await self._sqs.get_queue_url(QueueName=queue))["QueueUrl"]
        except ClientError as ex:
            if _is_no_queue(ex):
                _missing_source(queue, ex)
            if _is_denied(ex):
                raise _refusal(TransportCapabilities.FAILED_MESSAGE_REPLAY, "sqs:GetQueueUrl", queue, ex) from ex
            raise

        replayed: list[str] = []
        unreplayable: list[str] = []
        failure: str | None = None
        incomplete = False
        seen: set[str] = set()
        held: list[dict[str, Any]] = []   # received but not deleted (not selected, dry run, unreplayable, failed): released at the end
        unhandled: list[dict[str, Any]] = []   # received in the current batch and not looked at yet: a refusal midway must not leave them hidden for the hold
        scanned = 0
        started_ms = datetime.now(timezone.utc).timestamp() * 1000   # a message that fails again and is parked after the run began is not this run's to replay (it would loop)
        try:
            idle = 0
            while len(replayed) < limit and failure is None and idle < 2:
                if scanned >= MAX_LIMIT:
                    incomplete = True
                    break
                try:
                    response = await self._sqs.receive_message(QueueUrl=parking_url, MaxNumberOfMessages=10 if wanted is not None else min(10, limit - len(replayed)), WaitTimeSeconds=1,
                                                               VisibilityTimeout=_HOLD_SECONDS, AttributeNames=["ApproximateReceiveCount", "SentTimestamp"], MessageAttributeNames=["All"])
                except ClientError as ex:
                    if _is_no_queue(ex):
                        _missing(parking, ex)
                    if _is_denied(ex):
                        raise _refusal(TransportCapabilities.FAILED_MESSAGE_REPLAY, "sqs:ReceiveMessage", parking, ex) from ex
                    raise
                fresh = 0
                unhandled[:] = response.get("Messages") or []
                for m in list(unhandled):
                    unhandled.remove(m)
                    scanned += 1
                    if m["MessageId"] in seen:
                        held.append(m)
                        continue
                    seen.add(m["MessageId"])
                    fresh += 1
                    sent = (m.get("Attributes") or {}).get("SentTimestamp")
                    if sent is not None and sent.isdigit() and int(sent) > started_ms:
                        held.append(m)
                        continue
                    if options.min_interval > 0:
                        await self._renew(parking_url, [m, *unhandled])   # the hold of this message and of the rest of the batch is renewed, so a long pause cannot expose them
                    headers = read_headers(m)
                    mid = (headers or {}).get(H_MESSAGE_ID) or m["MessageId"]
                    if failure is not None or len(replayed) >= limit:
                        held.append(m)
                        incomplete = incomplete or wanted is None
                        continue
                    if wanted is not None and mid not in wanted:
                        held.append(m)
                        continue
                    if headers is None or H_MESSAGE_ID not in headers or _attribute(m, PARKED_REASON_ATTRIBUTE) == "unrecognized":
                        held.append(m)
                        unreplayable.append(mid)
                        self._say(f"replay skipped {queue} {mid}: not a PolyTransit message (no readable headers with x-message-id)")   # the consumer would only park it again
                        continue
                    if options.dry_run:
                        held.append(m)
                        replayed.append(mid)
                        self._say(f"replay dry-run {queue} {mid}")
                        continue
                    try:
                        await self._sqs.send_message(QueueUrl=source_url, MessageBody=m["Body"],
                                                     MessageAttributes={HEADERS_ATTRIBUTE: {"DataType": "String", "StringValue": json.dumps(replay_headers(read_headers(m, keep_case=True) or headers, parking))}})
                    except ClientError as ex:
                        held.append(m)
                        if _is_no_queue(ex):
                            _missing_source(queue, ex)
                        if _is_denied(ex):
                            raise _refusal(TransportCapabilities.FAILED_MESSAGE_REPLAY, "sqs:SendMessage", queue, ex) from ex
                        failure = f"The copy of {mid} was not accepted ({type(ex).__name__}: {ex}); the parked message stays and the replay stopped."
                        self._say(f"replay stopped {queue} {mid}: {failure}")
                        continue
                    except Exception as ex:  # noqa: BLE001
                        held.append(m)
                        failure = f"The copy of {mid} was not accepted ({type(ex).__name__}: {ex}); the parked message stays and the replay stopped."
                        self._say(f"replay stopped {queue} {mid}: {failure}")
                        continue
                    try:
                        await self._sqs.delete_message(QueueUrl=parking_url, ReceiptHandle=m["ReceiptHandle"])
                    except Exception as ex:  # noqa: BLE001
                        # The copy is in the queue but the parked message could not be deleted: it reappears and a second run replays it again (a duplicate, which the inbox suppresses).
                        failure = f"The copy of {mid} was accepted but the parked message could not be removed ({type(ex).__name__}); running the replay again replays it again."
                        self._say(f"replay stopped {queue} {mid}: {failure}")
                        replayed.append(mid)
                        held.append(m)
                        continue
                    replayed.append(mid)
                    self._say(f"replayed {queue} {mid}")
                    if options.min_interval > 0:
                        await asyncio.sleep(options.min_interval)
                idle = idle + 1 if fresh == 0 else 0
        except asyncio.CancelledError:
            raise
        except Exception as ex:  # noqa: BLE001
            if not replayed or options.dry_run:
                raise
            # Some messages are already gone from the parking queue: the caller must learn which, so this is a report, not an exception.
            failure = f"The replay stopped after {len(replayed)} message(s): {type(ex).__name__}: {ex}"
            self._say(f"replay stopped {queue}: {failure}")
        finally:
            await self._release(parking_url, held + unhandled)
        if wanted is None and len(replayed) >= limit and failure is None:
            incomplete = True   # the limit stopped the run: more may remain
        return ReplayReport(replayed, unreplayable, incomplete, failure, options.dry_run)

    # -- shared ---------------------------------------------------------------------------------------------
    async def _parking_url(self, parking: str, capability: TransportCapabilities, subscription: bool = False) -> str:
        try:
            return (await self._sqs.get_queue_url(QueueName=parking))["QueueUrl"]
        except ClientError as ex:
            if _is_no_queue(ex):
                _missing(parking, ex, subscription)
            if _is_denied(ex):
                raise _refusal(capability, "sqs:GetQueueUrl", parking, ex) from ex
            raise

    async def _renew(self, url: str, held: list[dict[str, Any]]) -> None:
        """Extends the hold of the given messages by another 30 seconds. A failure is harmless here: a message whose hold lapsed fails its own send or delete and the run reports it."""
        for i in range(0, len(held), 10):
            with contextlib.suppress(Exception):
                await self._sqs.change_message_visibility_batch(QueueUrl=url, Entries=[{"Id": str(n), "ReceiptHandle": m["ReceiptHandle"], "VisibilityTimeout": _HOLD_SECONDS}
                                                                                       for n, m in enumerate(held[i:i + 10])])

    async def _release(self, url: str, held: list[dict[str, Any]]) -> None:
        """Makes every message visible again at once. A failure here, or an entry the batch reports as failed because its hold already expired, is harmless: the visibility timeout frees the
        message within 30 seconds."""
        for i in range(0, len(held), 10):
            chunk = held[i:i + 10]
            with contextlib.suppress(Exception):
                await self._sqs.change_message_visibility_batch(QueueUrl=url, Entries=[{"Id": str(n), "ReceiptHandle": m["ReceiptHandle"], "VisibilityTimeout": 0} for n, m in enumerate(chunk)])


__all__ = ["AwsFailedMessageAdmin", "ReplayOptions", "ReplayReport", "describe", "replay_headers", "read_headers", "MAX_LIMIT"]
