"""The AWS SNS/SQS Standard transport adapter for events (PT-940, PT-941, docs/aws-sns-sqs-python.md).

Events over SNS topics fanned out to SQS queues, with the same names and wire format as the .NET adapter (``PolyTransit.AwsSnsSqs``): one **SNS topic per event
contract** and one **SQS queue per consuming application and contract**, subscribed to the topic with raw message delivery. Workers of one application share its
queue; two applications each get their own copy. A Python producer and a .NET consumer (or the reverse) exchange real messages.

The queue message body is the canonical JSON envelope; every header travels in one message attribute (``polytransit-headers``, a JSON object, because AWS allows ten
attributes per message). Messages a handler gave up on are moved to the queue's parking queue (``<queue>__dlq``) with a reason attribute.

This module needs the optional ``aws`` extra (``pip install "polytransit[aws]"``); importing ``polytransit`` itself never loads it. Point-to-point commands (PT-941) go straight to one SQS queue per endpoint and contract. Request/response
(docs/request-response-cloud-design.md) gives every process one short-lived reply queue. Registry notifications (docs/contract-notifications-cloud-design.md) are heard through a
queue of their own per process, subscribed to the SNS topic ``pt-polytransit_pcontracts``. Native scheduling is not supported here and fails deterministically
(:class:`~polytransit.transport.UnsupportedTransportCapabilityError`).

>>> from polytransit.aws_sns_sqs import AwsSnsSqsOptions, AwsSnsSqsTransport
>>> transport = AwsSnsSqsTransport("billing", AwsSnsSqsOptions(region="eu-west-1"))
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
from contextlib import AsyncExitStack
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any, Awaitable, Callable

try:
    import aioboto3
    from botocore.config import Config
    from botocore.exceptions import BotoCoreError, ClientError
except ImportError as _ex:   # pragma: no cover - exercised only without the extra
    raise ImportError('The AWS SNS/SQS transport needs the optional dependencies: pip install "polytransit[aws]"') from _ex

from . import topology
from .contracts import ContractIdentity
from .envelope import (
    H_ERROR_CONSUMER, H_ERROR_TIMESTAMP, H_EXPIRES_AT, H_IN_REPLY_TO, H_INVALID_CONSUMER, H_INVALID_ERRORS, H_INVALID_TIMESTAMP, H_MESSAGE_ID, H_MESSAGE_KIND,
    H_REPLY_TO, H_RETRY_COUNT, H_RETRY_REASON, H_RETRY_TIMESTAMP, utc_now,
)
from .errors import EndpointNotFoundError, PublishOutcomeUnknownError, PublishRejectedError, StartupError, TransportUnavailableError
from .pipeline import Disposition, InboundResult, read_retry_count
from .retry import RetrySchedule
from .transport import (
    ConsumeSettings, ConsumerEndpoint, InboundFailureNotifier, InboundTransportMessage, MessageTransport, OutboundTransportMessage, TransportCapabilities,
    TransportProvisioningMode, TransportResourceMissingError, classify_publish_outcome,
)

log = logging.getLogger("polytransit")

PROVIDER = "aws-sns-sqs"
MAX_TOPIC_LENGTH = 256
MAX_QUEUE_LENGTH = 80
PARKING_SUFFIX = "__dlq"
SUBSCRIPTION_DEAD_LETTER_SUFFIX = "__sdl"
COMMAND_SUFFIX = "__cmd"
REPLY_INFIX = "__reply__"
NOTIFICATION_INFIX = "__contracts__"
#: The registry announces published contracts on the SNS topic named after this contract-like name (the .NET registry and adapters use the same).
NOTIFICATION_TOPIC_NAME = "polytransit.contracts"
NOTIFICATION_RESYNC_DELAY = 5.0
NOTIFICATION_MIN_RESYNC_INTERVAL = 60.0
#: A reply queue of a crashed process is deleted by the next start of the same application once it is this idle (a live process touches its queue more often).
REPLY_QUEUE_MAX_IDLE = 15 * 60.0
REPLY_QUEUE_TOUCH_EVERY = 5 * 60.0
SEPARATOR = "__"
HEADERS_ATTRIBUTE = "polytransit-headers"
PARKED_REASON_ATTRIBUTE = "polytransit-parked-reason"
PARKED_DETAIL_ATTRIBUTE = "polytransit-parked-detail"
#: Seconds after a connection problem during which the transport reports itself not ready.
PROBLEM_WINDOW = 10.0

_VALID = re.compile(r"^[A-Za-z0-9_-]+\Z")
_ESCAPES = {"_": "_u", ".": "_p", "/": "_s"}
_DENIED = {"AuthorizationError", "AccessDenied", "AccessDeniedException", "KMS.AccessDeniedException", "InvalidClientTokenId", "SignatureDoesNotMatch",
           "UnrecognizedClientException", "AuthorizationErrorException", "InvalidSecurity"}
_REFUSED = {"InvalidParameter", "InvalidParameterValue", "ValidationError", "ValidationException", "EndpointDisabled", "KMSDisabled", "KMSInvalidState", "KMSNotFound",
            "InvalidParameterException"}
_THROTTLED = {"Throttled", "ThrottledException", "Throttling", "ThrottlingException", "KMSThrottling", "RequestThrottled", "RequestLimitExceeded"}
_NO_QUEUE = {"AWS.SimpleQueueService.NonExistentQueue", "QueueDoesNotExist"}
_NO_TOPIC = {"NotFound", "NotFoundException", "NotFoundError"}


def escape(name: str) -> str:
    """The injective escape of a logical name: ``_`` becomes ``_u``, ``.`` becomes ``_p``, ``/`` becomes ``_s``. Two different names never collide."""
    return "".join(_ESCAPES.get(c, c) for c in name)


def validate_prefix(prefix: str) -> None:
    if prefix and (not _VALID.match(prefix) or SEPARATOR in prefix):
        raise ValueError("name_prefix may contain only letters, digits, '-' and '_' (no two underscores in a row).")


def _check(name: str, limit: int, logical: str, kind: str) -> str:
    if len(name) > limit or not _VALID.match(name):
        raise ValueError(f"'{logical}' cannot be {kind} name here ('{name}': letters, digits, '-' and '_' only after escaping, at most {limit} characters). "
                         "Shorten the name or the prefix.")
    return name


def topic_for(prefix: str, contract_name: str) -> str:
    """The SNS topic of an event contract: ``<prefix><escaped contract>``. Raises ``ValueError`` for a name that can never be a topic."""
    return _check(prefix + escape(contract_name), MAX_TOPIC_LENGTH, contract_name, "an SNS topic")


def queue_for(prefix: str, application_name: str, contract_name: str) -> str:
    """The SQS queue of an application for an event contract: ``<prefix><app>__<contract>`` (escaped). Raises ``ValueError`` for names that can never be a queue."""
    return _check(prefix + escape(application_name) + SEPARATOR + escape(contract_name), MAX_QUEUE_LENGTH - len(PARKING_SUFFIX), f"{application_name} / {contract_name}",
                  "an SQS queue (and its parking queue)")


def command_queue_for(prefix: str, endpoint: str, contract_name: str) -> str:
    """The SQS queue of commands of ``contract_name`` for ``endpoint``: ``<prefix><endpoint>__<contract><__cmd>`` (the .NET name; SNS is not involved). Raises ``ValueError``
    for names that can never be a queue."""
    return _check(prefix + escape(endpoint) + SEPARATOR + escape(contract_name) + COMMAND_SUFFIX, MAX_QUEUE_LENGTH - len(PARKING_SUFFIX), f"{endpoint} / {contract_name}",
                  "an SQS command queue (and its parking queue)")


def reply_queue_prefix_for(prefix: str, application_name: str) -> str:
    """The name every reply queue of ``application_name`` starts with (what the start-up sweep lists)."""
    return prefix + escape(application_name) + REPLY_INFIX


def notification_queue_prefix_for(prefix: str, application_name: str) -> str:
    """The name every contract-notification queue of ``application_name`` starts with (what the start-up sweep lists)."""
    return prefix + escape(application_name) + NOTIFICATION_INFIX


def notification_queue_for(prefix: str, application_name: str, instance: str) -> str:
    """The queue one running process owns to receive the registry's announcements: ``<prefix><app>__contracts__<instance>``."""
    return _check(notification_queue_prefix_for(prefix, application_name) + instance, MAX_QUEUE_LENGTH, application_name, "an SQS contract-notification queue")


def reply_queue_for(prefix: str, reply_address: str) -> str:
    """The queue and nothing else a validated reply address names: ``<application>._reply.<32 hex>`` maps to ``<prefix><application>__reply__<hex>``, so a hostile
    ``x-reply-to`` can name only a reply queue. Raises ``ValueError`` for an invalid address or a name SQS cannot take."""
    if not topology.valid_reply_address(reply_address):
        raise ValueError(f"'{reply_address}' is not a valid reply address.")
    split = len(reply_address) - 33   # '.' + 32 hex
    application = reply_address[:split - len("._reply")]
    return _check(reply_queue_prefix_for(prefix, application) + reply_address[split + 1:], MAX_QUEUE_LENGTH, application, "an SQS reply queue")


def parking_queue_for(queue: str) -> str:
    return queue + PARKING_SUFFIX


def subscription_dead_letter_queue_for(queue: str) -> str:
    """The queue SNS redrives to when it cannot deliver to ``queue``'s subscription (``<queue>__sdl``). The .NET adapter creates it when ``SubscriptionDeadLetterQueue`` is on; this
    adapter never creates it, but the admin can read it (docs/aws-sns-sqs.md)."""
    return queue + SUBSCRIPTION_DEAD_LETTER_SUFFIX


@dataclass
class TransportStats:
    """Counters the transport keeps (the .NET adapter's meter, as plain numbers): read ``transport.stats``, or export them yourself."""

    published: int = 0
    publish_failed: dict[str, int] = field(default_factory=dict)   #: by neutral outcome: ``not_sent``, ``rejected``, ``unknown``
    settled: dict[str, int] = field(default_factory=dict)          #: by disposition: ``ack``, ``retry``, ``defer``, ``fault``, ``invalid``, ``discard``
    abandoned: int = 0                                             #: deliveries released back to the queue after a failure or a shutdown
    unrecognized: int = 0                                          #: queue messages without PolyTransit headers, parked
    visibility_extended: int = 0                                   #: visibility timeouts pushed forward while a handler ran

    def _failed(self, outcome: str) -> None:
        self.publish_failed[outcome] = self.publish_failed.get(outcome, 0) + 1


@dataclass
class AwsSnsSqsOptions:
    """Configuration of the AWS SNS/SQS transport (docs/aws-sns-sqs-python.md). Mirrors the .NET ``AwsSnsSqsOptions``.

    Credentials follow the usual AWS chain (environment, shared config and profile, container or instance role) unless you set ``access_key_id`` and
    ``secret_access_key`` (or a ``profile``). ``service_url`` points at an emulator such as LocalStack.
    """

    region: str = "us-east-1"
    #: An emulator (LocalStack) endpoint; leave unset for AWS.
    service_url: str | None = None
    access_key_id: str | None = None
    secret_access_key: str | None = None
    session_token: str | None = None
    profile: str | None = None
    #: The account that owns the topics. Unset: the caller's account (STS ``GetCallerIdentity``, once).
    account_id: str | None = None
    #: The account that owns the command queues this application sends to, when it is not the caller's (that queue's policy must allow ``sqs:GetQueueUrl`` and ``sqs:SendMessage``).
    command_queue_owner_account_id: str | None = None
    #: Prefix of every topic and queue; scopes one environment and lets an IAM policy name ``arn:aws:sns:*:*:pt-*``. Empty for none.
    name_prefix: str = "pt-"
    #: ``VERIFY_EXISTING`` (default): create nothing, fail at startup naming anything missing. ``CREATE_IF_MISSING``: create topics, queues and subscriptions (never altered afterwards).
    provisioning_mode: TransportProvisioningMode = TransportProvisioningMode.VERIFY_EXISTING
    #: Check a publisher's topic exists at startup (VERIFY_EXISTING; needs ``sns:GetTopicAttributes``). Off: the first publish reports a missing topic.
    verify_topics: bool = True
    #: Messages one queue may handle at once.
    max_concurrent_calls: int = 1
    #: Seconds a receive call long-polls (0-20).
    wait_time_seconds: int = 20
    #: Seconds a received message stays invisible to other workers; on queues this transport creates it is also the queue's default.
    visibility_timeout: float = 60.0
    #: Longest a handler's visibility is extended (SQS has no lock renewal; it is pushed forward at half its length). A handler running longer is delivered again.
    max_visibility_extension: float = 1800.0
    #: Receives before SQS moves a message to the parking queue, on queues this transport creates (infrastructure failures; handler results are settled explicitly).
    max_receive_count: int = 10
    #: How long SQS keeps a message, on queues this transport creates.
    message_retention: float = 4 * 24 * 3600.0
    #: Seconds one AWS call may take; past it a publish's outcome is unknown.
    operation_timeout: float = 30.0
    #: Retries of a call inside the SDK before the failure is reported.
    max_retries: int = 3
    #: Registry notifications: the name of an existing queue, subscribed to the topic ``pt-polytransit_pcontracts`` with raw delivery, to listen on (nothing is created). Without it
    #: every process creates its own queue ``<prefix><application>__contracts__<16 hex>`` with its SNS subscription, deleted at stop (needs sqs:CreateQueue and sns:Subscribe).
    notification_queue: str | None = None

    def validate(self) -> None:
        """Raise ``ValueError`` for settings that cannot work. Called when the transport is built, before any connection."""
        validate_prefix(self.name_prefix)
        if self.notification_queue is not None:
            _check(self.notification_queue, MAX_QUEUE_LENGTH, self.notification_queue, "an SQS queue")
        if not self.region or not self.region.strip():
            raise ValueError("region is required.")
        if bool(self.access_key_id) != bool(self.secret_access_key):
            raise ValueError("Set access_key_id and secret_access_key together (or neither, to use the default AWS credential chain).")
        if self.command_queue_owner_account_id is not None and not re.fullmatch(r"\d{12}", self.command_queue_owner_account_id):
            raise ValueError("command_queue_owner_account_id must be a 12-digit AWS account id.")
        if self.max_concurrent_calls < 1:
            raise ValueError("max_concurrent_calls must be at least 1.")
        if not 0 <= self.wait_time_seconds <= 20:
            raise ValueError("wait_time_seconds must be between 0 and 20 (SQS limit).")
        if not 1 <= self.visibility_timeout <= 43200:
            raise ValueError("visibility_timeout must be between 1 second and 12 hours (SQS limit).")
        if self.max_visibility_extension < 0:
            raise ValueError("max_visibility_extension must not be negative.")
        if self.max_receive_count < 1:
            raise ValueError("max_receive_count must be at least 1.")
        if not 60 <= self.message_retention <= 1209600:
            raise ValueError("message_retention must be between 1 minute and 14 days (SQS limit).")
        if self.operation_timeout <= 0:
            raise ValueError("operation_timeout must be positive.")
        if self.max_retries < 0:
            raise ValueError("max_retries must not be negative.")


def _code(error: BaseException) -> str:
    return str(error.response.get("Error", {}).get("Code", "")) if isinstance(error, ClientError) else ""


def _status(error: BaseException) -> int:
    return int(error.response.get("ResponseMetadata", {}).get("HTTPStatusCode", 0)) if isinstance(error, ClientError) else 0


def _is_denied(error: BaseException) -> bool:
    return isinstance(error, ClientError) and (_code(error) in _DENIED or _status(error) in (401, 403))


def _detail(text: str) -> str:
    """SQS refuses an empty attribute and limits it: substitute a placeholder and cut."""
    if not text or not text.strip():
        return "(no detail)"
    return text if len(text) <= 1024 else text[:1023] + "…"


class AwsSnsSqsTransport(MessageTransport):
    """Events over AWS SNS and SQS. Pass it as ``Messaging(..., transport=...)``; it serves one application (the queue names)."""

    provider = PROVIDER

    def event_destination(self, contract_name: str) -> str:
        return topic_for(self._options.name_prefix, contract_name)

    def command_destination(self, endpoint: str, contract_name: str) -> str:
        return command_queue_for(self._options.name_prefix, endpoint, contract_name)

    def __init__(self, application_name: str, options: AwsSnsSqsOptions):
        options.validate()
        if not application_name or not application_name.strip():
            raise ValueError("application_name is required")
        self.application_name = application_name
        self._options = options
        self.capabilities = (TransportCapabilities.EVENTS | TransportCapabilities.CONSUMING | TransportCapabilities.COMMANDS | TransportCapabilities.REQUEST_REPLY
                             | TransportCapabilities.EVENT_ROUTE_PROVISIONING | TransportCapabilities.NOTIFICATIONS
                             | TransportCapabilities.CREATES_RESOURCES | TransportCapabilities.PREPROVISIONED_RESOURCES | TransportCapabilities.FAILED_MESSAGE_INSPECT
                             | TransportCapabilities.FAILED_MESSAGE_COUNT | TransportCapabilities.FAILED_MESSAGE_REPLAY)
        self._publishes: list[ContractIdentity] = []
        self._stack: AsyncExitStack | None = None
        self._sns: Any = None
        self._sqs: Any = None
        self._sts_factory: Any = None
        self._caller: str | None = None
        self._topic_arns: dict[str, str] = {}
        self._command_urls: dict[str, str] = {}
        self._reply_address: str | None = None             # request/response: this process's address, its queue (created by the first request), what is awaited
        self._reply_queue: str | None = None
        self._reply_url: str | None = None
        self._on_reply: Callable[[InboundTransportMessage], Awaitable[None]] | None = None
        self._pending_replies: dict[str, float] = {}       # request message id -> deadline (epoch seconds)
        self._reply_targets: dict[str, str] = {}           # reply queue name -> url (queues of callers this process answers)
        self._reply_loop_task: asyncio.Task[None] | None = None
        self._reply_keepalive_task: asyncio.Task[None] | None = None
        self._reply_queue_lock = asyncio.Lock()
        self._touch_toggle = False
        self._notify_task: asyncio.Task[None] | None = None
        self._notify_stop = asyncio.Event()
        self._notify_queue: str | None = None               # the queue this process listens on
        self._notify_owned = False                          # this process created it (and deletes it with its subscription)
        self._notify_url: str | None = None
        self._notify_subscription: str | None = None
        self._notify_topic_arn = ""
        self._reconnect_callbacks: list[Callable[[], Awaitable[None]]] = []
        self._last_resync = 0.0
        self._resync_task: asyncio.Task[None] | None = None
        self._workers: list[asyncio.Task[None]] = []
        self._retry = RetrySchedule(5, 0.0, 0.0, 1.0, False)
        self._stopping = asyncio.Event()
        self._last_problem = 0.0
        self._started = False
        self.stats = TransportStats()
        self._shutdown_timeout = 30.0

    # -- lifecycle ------------------------------------------------------------------------------------------
    @property
    def partition(self) -> str:
        region = self._options.region
        return "aws-cn" if region.startswith("cn-") else "aws-us-gov" if region.startswith("us-gov-") else "aws"

    @property
    def is_ready(self) -> bool:
        """False before start, after stop, when a poller has died, and for 10 seconds after the last connection problem."""
        if not self._started or self._sns is None:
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
        """A failure that says AWS could not be reached right now (a startup may retry it)."""
        if isinstance(error, ClientError):
            return _code(error) in _THROTTLED or _status(error) >= 500
        return isinstance(error, (TransportUnavailableError, BotoCoreError, ConnectionError, OSError, TimeoutError, asyncio.TimeoutError))

    def is_transient(self, error: BaseException) -> bool:
        return self.is_unreachable(error)

    async def start(self) -> None:
        await self._dispose_clients()
        self._stopping = asyncio.Event()
        opts = self._options
        try:
            session = aioboto3.Session(aws_access_key_id=opts.access_key_id, aws_secret_access_key=opts.secret_access_key, aws_session_token=opts.session_token,
                                       profile_name=opts.profile, region_name=opts.region)
            retries = {"max_attempts": opts.max_retries + 1, "mode": "standard"}
            sns_config = Config(retries=retries, connect_timeout=opts.operation_timeout, read_timeout=opts.operation_timeout)
            # A receive long-polls: its read timeout must outlast the wait.
            sqs_config = Config(retries=retries, connect_timeout=opts.operation_timeout, read_timeout=opts.operation_timeout + opts.wait_time_seconds)
            stack = AsyncExitStack()
            self._stack = stack
            self._sns = await stack.enter_async_context(session.client("sns", endpoint_url=opts.service_url, config=sns_config))
            self._sqs = await stack.enter_async_context(session.client("sqs", endpoint_url=opts.service_url, config=sqs_config))
            self._sts_factory = lambda: session.client("sts", endpoint_url=opts.service_url, config=sns_config)
            for identity in self._publishes:   # a publisher declares its topics when it starts, as the RabbitMQ transport declares its exchanges
                await self.ensure_event_route(identity)
        except (TransportResourceMissingError, ValueError):
            await self._dispose_clients()
            raise
        except Exception as ex:  # noqa: BLE001
            await self._dispose_clients()
            raise StartupError(f"AWS SNS/SQS unavailable: {ex}") from ex
        self._started = True

    async def _dispose_clients(self) -> None:
        self._started = False
        await self._cancel_reply_tasks()
        await self._stop_notifications()
        self._topic_arns.clear()
        self._command_urls.clear()
        self._reply_targets.clear()
        stack, self._stack = self._stack, None
        self._sns = self._sqs = None
        if stack is not None:
            with contextlib.suppress(Exception):
                await stack.aclose()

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
        self._resync_task = asyncio.create_task(self._resync(), name="sqs:notification-resync")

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
        """Listen for the registry's contract-published notifications on this process's own queue, subscribed to the SNS topic ``pt-polytransit_pcontracts``."""
        if self._sqs is None or not self._started:
            raise StartupError("The AWS SNS/SQS transport has not been started.")
        await self._stop_notifications()   # a second start replaces the first
        self._notify_stop = asyncio.Event()
        self._last_resync = 0.0
        topic = topic_for(self._options.name_prefix, NOTIFICATION_TOPIC_NAME)
        try:
            self._notify_topic_arn = await self._topic_arn(topic)
            if self._options.notification_queue:
                name = self._options.notification_queue
                self._notify_queue = name
                self._notify_url = await self._queue_url(name, "notification queue")
                await self._verify_subscription(self._notify_topic_arn, topic, await self._queue_arn(self._notify_url), name)   # subscribed, with raw delivery
            else:
                await self._sweep_abandoned_notification_queues()
                await self._create_notification_queue(topic)
        except (TransportResourceMissingError, StartupError):
            await self._stop_notifications()
            raise
        except Exception as ex:  # noqa: BLE001
            await self._stop_notifications()
            if _is_denied(ex):
                raise self._notification_denied(self._notify_queue or topic, ex) from ex
            if self.is_unreachable(ex):
                raise StartupError(f"AWS SNS/SQS unavailable: {ex}") from ex
            raise
        self._notify_task = asyncio.create_task(self._notification_loop(on_notification), name=f"sqs:notifications#{self._notify_queue}")
        log.info("Listening for contract notifications on %s", self._notify_queue)
        self._schedule_resync()   # anything announced while no listener existed is repaired by reconciling now

    def _notification_denied(self, resource: str, ex: BaseException) -> TransportResourceMissingError:
        prefix = notification_queue_prefix_for(self._options.name_prefix, self.application_name)
        topic = topic_for(self._options.name_prefix, NOTIFICATION_TOPIC_NAME)
        return TransportResourceMissingError(resource, f"Not authorized for contract notifications on '{resource}': the identity needs sqs:CreateQueue, SetQueueAttributes, TagQueue, "
                                                       f"GetQueueAttributes, DeleteQueue, ListQueues on '{prefix}*' and sns:Subscribe, Unsubscribe, ListSubscriptionsByTopic on '{topic}' "
                                                       f"(or name an existing, subscribed queue in notification_queue). ({ex})")

    async def _create_notification_queue(self, topic: str) -> None:
        """Created even under VERIFY_EXISTING (the second exception, docs/contract-notifications-cloud-design.md): a per-process queue cannot exist in infrastructure code."""
        name = notification_queue_for(self._options.name_prefix, self.application_name, uuid.uuid4().hex[:16])
        try:
            self._notify_url = (await self._sqs.create_queue(QueueName=name, Attributes={"MessageRetentionPeriod": "600", "VisibilityTimeout": "30"},
                                                            tags={"polytransit:owner": self.application_name}))["QueueUrl"]
            self._notify_queue, self._notify_owned = name, True
            arn = await self._queue_arn(self._notify_url)
            await self._sqs.set_queue_attributes(QueueUrl=self._notify_url, Attributes={"Policy": self._queue_policy(arn, self._notify_topic_arn)})
            self._notify_subscription = (await self._sns.subscribe(TopicArn=self._notify_topic_arn, Protocol="sqs", Endpoint=arn, Attributes={"RawMessageDelivery": "true"},
                                                                  ReturnSubscriptionArn=True))["SubscriptionArn"]
        except BaseException as ex:
            await self._delete_notification_queue()
            if isinstance(ex, ClientError) and _code(ex) in _NO_TOPIC:
                raise TransportResourceMissingError(topic, f"The SNS topic '{topic}' does not exist; create it in your infrastructure code (the registry publishes to it, "
                                                           "applications subscribe to it).") from ex
            raise

    async def _delete_notification_queue(self) -> None:
        subscription, self._notify_subscription = self._notify_subscription, None
        url, owned = self._notify_url, self._notify_owned
        self._notify_owned = False
        if subscription is not None and self._sns is not None:
            try:
                await asyncio.shield(self._sns.unsubscribe(SubscriptionArn=subscription))
            except Exception as ex:  # noqa: BLE001
                log.debug("Could not remove the notification subscription; the next start of this application removes it: %s", ex)
        if owned and url is not None and self._sqs is not None:
            try:
                await asyncio.shield(self._sqs.delete_queue(QueueUrl=url))
                log.info("Notification queue %s deleted", self._notify_queue)
            except Exception as ex:  # noqa: BLE001
                log.debug("Could not delete the notification queue %s; the next start of this application removes it: %s", self._notify_queue, ex)

    async def _stop_notifications(self) -> None:
        self._notify_stop.set()
        tasks = [t for t in (self._notify_task, self._resync_task) if t is not None]
        self._notify_task = self._resync_task = None
        for task in tasks:
            task.cancel()
        if tasks:
            await asyncio.wait(tasks, timeout=10)
        await self._delete_notification_queue()
        self._notify_queue = self._notify_url = None

    async def _notification_loop(self, on_notification: Callable[[bytes], Awaitable[None]]) -> None:
        """Receives announcements until stopped. Best effort: each is deleted after it was handed on, never retried. A broken receive is retried after a growing pause; a queue another
        instance swept as abandoned (this process was suspended for 15 minutes) is created again, or the process would stay deaf."""
        stop, failures, last_touch = self._notify_stop, 0, time.monotonic()
        opts = self._options
        while not stop.is_set():
            try:
                sqs, url = self._sqs, self._notify_url
                if sqs is None or url is None:
                    return
                response = await sqs.receive_message(QueueUrl=url, MaxNumberOfMessages=10, WaitTimeSeconds=opts.wait_time_seconds)
                if failures:
                    failures = 0
                    self._schedule_resync(recovered=True)   # the receive works again: repair what the outage swallowed
                batch = response.get("Messages", [])
                for message in batch:
                    try:
                        await on_notification(message["Body"].encode("utf-8"))
                    except asyncio.CancelledError:
                        raise
                    except Exception:  # noqa: BLE001
                        log.warning("A contract notification could not be processed", exc_info=True)
                    try:
                        await sqs.delete_message(QueueUrl=url, ReceiptHandle=message["ReceiptHandle"])
                    except Exception as ex:  # noqa: BLE001
                        if isinstance(ex, asyncio.CancelledError):
                            raise
                        log.debug("Could not delete a notification message: %s", ex)
                if self._notify_owned and time.monotonic() - last_touch >= REPLY_QUEUE_TOUCH_EVERY:
                    last_touch = time.monotonic()
                    self._touch_toggle = not self._touch_toggle   # a different value each time: SQS may not count an unchanged attribute as a modification
                    await sqs.set_queue_attributes(QueueUrl=url, Attributes={"VisibilityTimeout": "31" if self._touch_toggle else "30"})
                if not batch and opts.wait_time_seconds == 0:
                    await asyncio.sleep(1.0)   # short polling returns at once: never a tight request loop
            except asyncio.CancelledError:
                raise
            except Exception as ex:  # noqa: BLE001
                failures += 1
                if isinstance(ex, ClientError) and _code(ex) in _NO_QUEUE:
                    if not opts.notification_queue:
                        log.warning("The notification queue %s disappeared; creating a new one", self._notify_queue)
                        try:
                            old, self._notify_owned, self._notify_subscription = self._notify_subscription, False, None   # the queue is gone: nothing to delete
                            if old is not None:
                                with contextlib.suppress(Exception):
                                    await self._sns.unsubscribe(SubscriptionArn=old)   # its subscription is not: it would stay on the topic, delivering to nothing
                            await self._create_notification_queue(topic_for(opts.name_prefix, NOTIFICATION_TOPIC_NAME))
                            last_touch, failures = time.monotonic(), 0
                            self._schedule_resync()
                            continue
                        except asyncio.CancelledError:
                            raise
                        except Exception as again:  # noqa: BLE001
                            log.error("Could not recreate the notification queue: %s", again)
                    else:
                        log.warning("The notification queue %s does not exist", self._notify_queue)
                    pause = 30.0
                else:
                    log.warning("Contract notification listener problem on %s: %s", self._notify_queue, ex)
                    self._schedule_resync()
                    pause = min(60.0, 2.0 * 2 ** min(failures, 5))
                with contextlib.suppress(asyncio.TimeoutError):
                    await asyncio.wait_for(stop.wait(), pause)

    async def _sweep_abandoned_notification_queues(self) -> None:
        """Deletes this application's notification queues that nothing has touched for 15 minutes, and their subscriptions: the leftovers of crashed processes. Best effort."""
        sqs = self._sqs
        prefix = notification_queue_prefix_for(self._options.name_prefix, self.application_name)
        try:
            token: str | None = None
            while True:
                page = await sqs.list_queues(QueueNamePrefix=prefix, MaxResults=100, **({"NextToken": token} if token else {}))
                for url in page.get("QueueUrls", []):
                    name = url[url.rfind("/") + 1:]
                    if len(name) != len(prefix) + 16:
                        continue
                    try:
                        attributes = (await sqs.get_queue_attributes(QueueUrl=url, AttributeNames=["LastModifiedTimestamp", "QueueArn"]))["Attributes"]
                        if time.time() - float(attributes["LastModifiedTimestamp"]) < REPLY_QUEUE_MAX_IDLE:
                            continue
                        await self._unsubscribe_endpoint(attributes["QueueArn"])
                        await sqs.delete_queue(QueueUrl=url)
                        log.info("Deleted the abandoned notification queue %s", name)
                    except asyncio.CancelledError:
                        raise
                    except Exception as ex:  # noqa: BLE001
                        log.debug("Could not clean up notification queue %s: %s", name, ex)
                token = page.get("NextToken")
                if not token:
                    break
        except asyncio.CancelledError:
            raise
        except Exception as ex:  # noqa: BLE001
            log.warning("Could not list this application's notification queues to remove abandoned ones (sqs:ListQueues, sqs:GetQueueAttributes, sqs:DeleteQueue on '%s*', "
                        "sns:ListSubscriptionsByTopic, sns:Unsubscribe): %s", prefix, ex)

    async def _unsubscribe_endpoint(self, queue_arn: str) -> None:
        token: str | None = None
        while True:
            page = await self._sns.list_subscriptions_by_topic(TopicArn=self._notify_topic_arn, **({"NextToken": token} if token else {}))
            for subscription in page.get("Subscriptions", []):
                if subscription.get("Endpoint") == queue_arn:
                    await self._sns.unsubscribe(SubscriptionArn=subscription["SubscriptionArn"])
            token = page.get("NextToken")
            if not token:
                return

    async def stop(self) -> None:
        await self.stop_consuming()
        await self._stop_replies()   # after the handlers drained: one of them may still be asking
        await self._dispose_clients()

    # -- provisioning ---------------------------------------------------------------------------------------
    @staticmethod
    def _unauthorized(resource: str, action: str, ex: BaseException) -> TransportResourceMissingError:
        return TransportResourceMissingError(resource, f"Not authorized to {action} '{resource}'. CREATE_IF_MISSING needs sns:CreateTopic, sqs:CreateQueue, sns:Subscribe and "
                                                       "sqs:SetQueueAttributes; VERIFY_EXISTING needs sqs:GetQueueUrl, sqs:GetQueueAttributes, sns:GetTopicAttributes and "
                                                       f"sns:ListSubscriptionsByTopic (docs/aws-sns-sqs-python.md). ({ex})")

    async def _caller_account(self) -> str:
        """The account of the credentials in use (STS, once): it owns the queues, whatever account owns the topics."""
        if self._caller is None:
            async with self._sts_factory() as sts:
                self._caller = (await sts.get_caller_identity())["Account"]
        return self._caller

    async def _topic_arn(self, topic: str) -> str:
        return f"arn:{self.partition}:sns:{self._options.region}:{self._options.account_id or await self._caller_account()}:{topic}"

    async def ensure_event_route(self, contract: ContractIdentity) -> None:
        """Create (CREATE_IF_MISSING) or verify (VERIFY_EXISTING, when ``verify_topics``) the SNS topic of an event contract. Idempotent."""
        if self._sns is None:
            raise TransportUnavailableError("The transport is not started.")
        topic = topic_for(self._options.name_prefix, contract.name)
        if topic in self._topic_arns:
            return
        try:
            if self._options.provisioning_mode is TransportProvisioningMode.CREATE_IF_MISSING:
                try:
                    arn = (await self._sns.create_topic(Name=topic))["TopicArn"]   # idempotent: returns the existing topic
                    log.info("Topology ensured: topic %s", topic)
                except ClientError as ex:
                    if _is_denied(ex):
                        raise self._unauthorized(topic, "create", ex) from ex
                    raise
            else:
                arn = await self._topic_arn(topic)
                if self._options.verify_topics:
                    try:
                        await self._sns.get_topic_attributes(TopicArn=arn)
                    except ClientError as ex:
                        if _code(ex) in _NO_TOPIC:
                            raise TransportResourceMissingError(topic, f"The SNS topic '{topic}' ({arn}) does not exist. Create it (and a queue and subscription per consuming "
                                                                       "application), or set provisioning_mode to CREATE_IF_MISSING.") from ex
                        if _is_denied(ex):
                            raise self._unauthorized(topic, "check", ex) from ex
                        raise
            self._topic_arns[topic] = arn
        except (ClientError, BotoCoreError) as ex:
            if self.is_unreachable(ex):
                raise TransportUnavailableError(f"AWS could not be reached while preparing topic '{topic}': {ex}") from ex
            raise

    async def _ensure_queues(self, contract: ContractIdentity) -> tuple[str, str, str]:
        """The queue, its URL and its parking queue's URL for one consumed event contract; created or verified according to the provisioning mode."""
        opts = self._options
        topic = topic_for(opts.name_prefix, contract.name)
        queue = queue_for(opts.name_prefix, self.application_name, contract.name)
        parking = parking_queue_for(queue)
        sqs, sns = self._sqs, self._sns
        try:
            if opts.provisioning_mode is TransportProvisioningMode.CREATE_IF_MISSING:
                try:
                    topic_arn = (await sns.create_topic(Name=topic))["TopicArn"]
                    self._topic_arns[topic] = topic_arn
                    parking_url = await self._create_queue(parking, {"MessageRetentionPeriod": "1209600"})   # 14 days: time to look
                    parking_arn = await self._queue_arn(parking_url)
                    queue_arn = f"arn:{self.partition}:sqs:{opts.region}:{await self._caller_account()}:{queue}"
                    url = await self._create_queue(queue, {
                        "VisibilityTimeout": str(int(opts.visibility_timeout)),
                        "MessageRetentionPeriod": str(int(opts.message_retention)),
                        "RedrivePolicy": json.dumps({"deadLetterTargetArn": parking_arn, "maxReceiveCount": opts.max_receive_count}),
                        "Policy": self._queue_policy(queue_arn, topic_arn),
                    })
                    queue_arn = await self._queue_arn(url)
                    # Subscribing again with the same settings returns the existing subscription.
                    await sns.subscribe(TopicArn=topic_arn, Protocol="sqs", Endpoint=queue_arn, ReturnSubscriptionArn=True, Attributes={"RawMessageDelivery": "true"})
                    log.info("Topology ensured: queue %s subscribed to topic %s", queue, topic)
                    return queue, url, parking_url
                except ClientError as ex:
                    if _is_denied(ex):
                        raise self._unauthorized(queue, "create", ex) from ex
                    raise
            # VERIFY_EXISTING: a read-only look; nothing is created.
            try:
                url = await self._queue_url(queue, "queue")
                parking_url = await self._queue_url(parking, "parking queue")
                queue_arn = await self._queue_arn(url)
                topic_arn = await self._topic_arn(topic)
                await self._verify_subscription(topic_arn, topic, queue_arn, queue)
            except ClientError as ex:
                if _is_denied(ex):
                    raise self._unauthorized(queue, "check", ex) from ex
                raise
            self._topic_arns[topic] = topic_arn
            return queue, url, parking_url
        except (ClientError, BotoCoreError) as ex:
            if self.is_unreachable(ex):
                raise TransportUnavailableError(f"AWS could not be reached while preparing the queue of '{contract.name}': {ex}") from ex
            raise

    async def _ensure_command_queues(self, endpoint: str, contract: ContractIdentity) -> tuple[str, str, str]:
        """The command queue of this application for a contract and its parking queue: no topic, no subscription, no queue policy for SNS."""
        opts = self._options
        queue = command_queue_for(opts.name_prefix, endpoint, contract.name)
        parking = parking_queue_for(queue)
        try:
            try:
                if opts.provisioning_mode is TransportProvisioningMode.CREATE_IF_MISSING:
                    parking_url = await self._create_queue(parking, {"MessageRetentionPeriod": "1209600"})
                    parking_arn = await self._queue_arn(parking_url)
                    url = await self._create_queue(queue, {
                        "VisibilityTimeout": str(int(opts.visibility_timeout)),
                        "MessageRetentionPeriod": str(int(opts.message_retention)),
                        "RedrivePolicy": json.dumps({"deadLetterTargetArn": parking_arn, "maxReceiveCount": opts.max_receive_count}),
                    })
                    log.info("Topology ensured: command queue %s", queue)
                    return queue, url, parking_url
                return queue, await self._queue_url(queue, "command queue"), await self._queue_url(parking, "parking queue")
            except ClientError as ex:
                if _is_denied(ex):
                    raise self._unauthorized(queue, "create or check", ex) from ex
                raise
        except (ClientError, BotoCoreError) as ex:
            if self.is_unreachable(ex):
                raise TransportUnavailableError(f"AWS could not be reached while preparing the command queue of '{contract.name}': {ex}") from ex
            raise

    async def _create_queue(self, name: str, attributes: dict[str, str]) -> str:
        try:
            return (await self._sqs.create_queue(QueueName=name, Attributes=attributes))["QueueUrl"]
        except ClientError as ex:
            if _code(ex) not in ("QueueNameExists", "QueueAlreadyExists"):
                raise
            # Never altered afterwards: an existing queue with other settings is used as it is.
            log.info("Queue %s already exists with other settings; using it as it is. Its policy must allow the topic to send to it (docs/aws-sns-sqs-python.md)", name)
            return (await self._sqs.get_queue_url(QueueName=name))["QueueUrl"]

    async def _queue_url(self, name: str, kind: str) -> str:
        try:
            return (await self._sqs.get_queue_url(QueueName=name))["QueueUrl"]
        except ClientError as ex:
            if _code(ex) in _NO_QUEUE:
                raise TransportResourceMissingError(name, f"The SQS {kind} '{name}' does not exist. Create it (docs/aws-sns-sqs-python.md), or set provisioning_mode to CREATE_IF_MISSING.") from ex
            raise

    async def _queue_arn(self, url: str) -> str:
        return (await self._sqs.get_queue_attributes(QueueUrl=url, AttributeNames=["QueueArn"]))["Attributes"]["QueueArn"]

    async def _verify_subscription(self, topic_arn: str, topic: str, queue_arn: str, queue: str) -> None:
        token: str | None = None
        try:
            while True:
                page = await self._sns.list_subscriptions_by_topic(TopicArn=topic_arn, **({"NextToken": token} if token else {}))
                for subscription in page.get("Subscriptions", []):
                    if subscription.get("Protocol") != "sqs" or subscription.get("Endpoint") != queue_arn:
                        continue
                    attributes = (await self._sns.get_subscription_attributes(SubscriptionArn=subscription["SubscriptionArn"]))["Attributes"]
                    if str(attributes.get("RawMessageDelivery", "")).lower() == "true":
                        return
                    raise TransportResourceMissingError(queue, f"The SNS subscription of queue '{queue}' to topic '{topic}' does not use raw message delivery; PolyTransit "
                                                               "needs RawMessageDelivery=true so the queue message is the canonical envelope.")
                token = page.get("NextToken")
                if not token:
                    break
        except ClientError as ex:
            if _code(ex) in _NO_TOPIC:
                raise TransportResourceMissingError(topic, f"The SNS topic '{topic}' ({topic_arn}) does not exist. Create it, or set provisioning_mode to CREATE_IF_MISSING.") from ex
            raise
        raise TransportResourceMissingError(queue, f"Queue '{queue}' is not subscribed to topic '{topic}'. Subscribe it with raw message delivery (docs/aws-sns-sqs-python.md), "
                                                   "or set provisioning_mode to CREATE_IF_MISSING.")

    @staticmethod
    def _queue_policy(queue_arn: str, topic_arn: str) -> str:
        return json.dumps({"Version": "2012-10-17", "Statement": [{
            "Sid": "polytransit-sns-to-sqs", "Effect": "Allow", "Principal": {"Service": "sns.amazonaws.com"}, "Action": "sqs:SendMessage", "Resource": queue_arn,
            "Condition": {"ArnEquals": {"aws:SourceArn": topic_arn}}}]})

    # -- publishing -----------------------------------------------------------------------------------------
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
        if self._sns is None or not self._started:
            raise TransportUnavailableError("Cannot publish: the transport is not started (or was stopped).")
        if message.endpoint is not None:
            await self._send_command(message.endpoint, message)
            return
        try:
            topic = topic_for(self._options.name_prefix, message.contract.name)
        except ValueError as ex:   # it can never be sent: refused at once, not retried as if a resource were missing
            raise PublishRejectedError(str(ex)) from ex
        try:
            arn = self._topic_arns.get(topic) or await self._topic_arn(topic)
            # CancelledError is deliberately not caught: before the send it means "not sent", after it "outcome unknown".
            await self._sns.publish(TopicArn=arn, Message=message.body.decode("utf-8"),
                                    MessageAttributes={HEADERS_ATTRIBUTE: {"DataType": "String", "StringValue": json.dumps(dict(message.headers))}})
            self._last_problem = 0.0
            self.stats.published += 1
            # SNS's own MessageId is not the PolyTransit one (x-message-id in the headers), which is what consumers deduplicate on.
        except Exception as ex:  # noqa: BLE001
            if isinstance(ex, (asyncio.CancelledError, GeneratorExit)):
                raise
            raise self._translate(topic, ex) from ex

    async def _send_command(self, endpoint: str, message: OutboundTransportMessage) -> None:
        """A command: straight to its endpoint's SQS queue, never through SNS and never creating the queue. A queue that does not exist is ``EndpointNotFoundError``."""
        try:
            queue = command_queue_for(self._options.name_prefix, endpoint, message.contract.name)
        except ValueError as ex:   # no queue of that name can exist, so no such endpoint does
            raise EndpointNotFoundError(endpoint, str(ex)) from ex
        sqs = self._sqs
        if sqs is None:
            raise TransportUnavailableError("Cannot publish: the transport is not started (or was stopped).")
        try:
            url = self._command_urls.get(queue)
            if url is None:   # a failed lookup sent nothing: not "unknown"
                owner = self._options.command_queue_owner_account_id
                try:
                    url = self._command_urls[queue] = (await sqs.get_queue_url(QueueName=queue, **({"QueueOwnerAWSAccountId": owner} if owner else {})))["QueueUrl"]
                except Exception as ex:  # noqa: BLE001
                    if isinstance(ex, (asyncio.CancelledError, GeneratorExit)) or (isinstance(ex, ClientError) and _code(ex) in _NO_QUEUE):
                        raise
                    if isinstance(ex, ClientError) and _is_denied(ex):
                        raise PublishRejectedError(f"Not authorized to look up the command queue '{queue}': {ex}") from ex
                    raise TransportUnavailableError(f"AWS could not look up the command queue '{queue}' ({ex}); nothing was sent.") from ex
            armed = await self._arm_reply(message)   # a request of this process: its reply queue exists and is read before the request can be answered
            try:
                await sqs.send_message(QueueUrl=url, MessageBody=message.body.decode("utf-8"),
                                       MessageAttributes={HEADERS_ATTRIBUTE: {"DataType": "String", "StringValue": json.dumps(dict(message.headers))}})
            except BaseException:
                self._pending_replies.pop(armed or "", None)   # it never left: nothing can answer it, so nothing should be polled for it
                raise
            self._last_problem = 0.0
            self.stats.published += 1
        except Exception as ex:  # noqa: BLE001
            if isinstance(ex, (asyncio.CancelledError, GeneratorExit)):
                raise
            if isinstance(ex, ClientError) and _code(ex) in _NO_QUEUE:
                self._command_urls.pop(queue, None)   # a queue created later is found
                raise EndpointNotFoundError(endpoint, f"SQS has no queue '{queue}': the endpoint '{endpoint}' does not exist for this contract (no worker of it has provisioned it, "
                                                      "or this identity may not see it), so the command was not sent.") from ex
            if isinstance(ex, TransportUnavailableError | PublishRejectedError):
                raise
            raise self._translate(queue, ex, "SQS", "queue") from ex

    def _translate(self, topic: str, ex: Exception, service: str = "SNS", kind: str = "topic") -> Exception:
        """Puts an AWS failure into PolyTransit's publish-outcome vocabulary. A failure that leaves it unclear whether SNS took the message is unknown."""
        if isinstance(ex, (TransportResourceMissingError, TransportUnavailableError, PublishRejectedError, PublishOutcomeUnknownError)):
            return ex
        code = _code(ex)
        if isinstance(ex, ClientError):
            if code in _NO_TOPIC and service == "SNS":
                self._topic_arns.pop(topic, None)
                return TransportResourceMissingError(topic, f"The SNS topic '{topic}' does not exist. Create it, or set provisioning_mode to CREATE_IF_MISSING.")
            if _is_denied(ex):
                return PublishRejectedError(f"Not authorized to publish to '{topic}': {ex}")
            if code in _REFUSED:
                return PublishRejectedError(f"{service} refused the message for {kind} '{topic}': {ex}")
            if code in _THROTTLED:   # transient: clears with the load
                return TransportUnavailableError(f"{service} did not accept the message for {kind} '{topic}' ({ex}); try again later.")
            if 400 <= _status(ex) < 500:   # a definite answer (expired credentials, a malformed request): SNS did not take it
                return PublishRejectedError(f"{service} refused the message for {kind} '{topic}': {ex}")
        self._note_problem()   # a timeout, a connection failure or a server error: the message may or may not have been accepted
        return PublishOutcomeUnknownError(f"{service} did not confirm the message for {kind} '{topic}' ({ex}). It may or may not have been accepted.")

    # -- request / response (docs/request-response-cloud-design.md) -----------------------------------------
    # SQS cannot receive "only my messages" from a shared queue, so every process owns a short-lived queue <prefix><application>__reply__<32 hex>, created when its
    # first request starts and read only while a request is pending.
    def validate_reply_owner(self, application_name: str) -> None:
        reply_queue_for(self._options.name_prefix, topology.reply_queue_name(application_name, "0" * 32))

    def is_valid_reply_address(self, address: object) -> bool:
        return topology.valid_reply_address(address)

    async def start_reply_consumer(self, on_reply: Callable[[InboundTransportMessage], Awaitable[None]]) -> str:
        """The reply address of this process (new at every start). Its queue is created by the first request; abandoned queues of this application are swept now."""
        if self._sqs is None or not self._started:
            raise StartupError("The AWS SNS/SQS transport has not been started.")
        await self._stop_replies()   # a second start replaces the first
        address = topology.reply_queue_name(self.application_name, uuid.uuid4().hex)
        queue = reply_queue_for(self._options.name_prefix, address)   # validates the length now, not at the first request
        self._on_reply, self._reply_address, self._reply_queue, self._reply_url = on_reply, address, queue, None
        await self._sweep_abandoned_reply_queues(queue)
        log.info("Reply address %s ready (the queue %s is created by the first request)", address, queue)
        return address

    async def _arm_reply(self, message: OutboundTransportMessage) -> str | None:
        """Called before a command leaves: when it is a request of this process, make sure its reply queue exists and is read until the request's deadline."""
        headers = message.headers
        request_id = headers.get(H_MESSAGE_ID)
        if (self._reply_address is None or headers.get(H_MESSAGE_KIND) != "request" or headers.get(H_REPLY_TO) != self._reply_address or not request_id):
            return None
        deadline = time.time() + (message.ttl_seconds or 60.0)
        try:
            if headers.get(H_EXPIRES_AT):
                deadline = datetime.fromisoformat(headers[H_EXPIRES_AT].replace("Z", "+00:00")).timestamp()
        except ValueError:
            log.warning("Request %s has an unreadable %s header; its reply is awaited for %gs", request_id, H_EXPIRES_AT, message.ttl_seconds or 60.0)
        await self._ensure_reply_queue()
        key = request_id.lower()
        self._pending_replies[key] = deadline
        if self._reply_loop_task is None or self._reply_loop_task.done():
            self._reply_loop_task = asyncio.create_task(self._reply_loop(), name=f"sqs-reply:{self._reply_queue}")
        if self._reply_keepalive_task is None or self._reply_keepalive_task.done():
            self._reply_keepalive_task = asyncio.create_task(self._keep_reply_queue_alive(), name=f"sqs-reply-touch:{self._reply_queue}")
        return key

    async def _ensure_reply_queue(self) -> None:
        if self._reply_url is not None:
            return
        async with self._reply_queue_lock:
            if self._reply_url is not None:
                return
            sqs, queue = self._sqs, self._reply_queue
            if sqs is None or queue is None:
                raise TransportUnavailableError("Cannot request: the transport is not started (or was stopped).")
            try:
                # Created even under VERIFY_EXISTING (the single exception, docs/request-response-cloud-design.md): a per-process queue cannot exist in infrastructure code.
                self._reply_url = (await sqs.create_queue(QueueName=queue, Attributes={"MessageRetentionPeriod": "60", "VisibilityTimeout": "30"},
                                                          tags={"polytransit:owner": self.application_name}))["QueueUrl"]
                log.info("Reply queue %s created", queue)
            except ClientError as ex:
                if _is_denied(ex):
                    raise TransportResourceMissingError(queue, f"Not authorized to create the reply queue '{queue}' (sqs:CreateQueue and sqs:TagQueue on "
                                                               f"'{reply_queue_prefix_for(self._options.name_prefix, self.application_name)}*'). A requesting application needs this even "
                                                               "with VERIFY_EXISTING: its reply queue is private to the process and cannot be pre-created.") from ex
                if self.is_unreachable(ex):
                    raise TransportUnavailableError(f"AWS could not be reached while creating the reply queue '{queue}': {ex}") from ex
                raise
            except BotoCoreError as ex:
                raise TransportUnavailableError(f"AWS could not be reached while creating the reply queue '{queue}': {ex}") from ex

    async def _reply_loop(self) -> None:
        """Reads the reply queue while any request is pending: long polling, so nothing is received, and nothing is billed beyond one poll per wait, once none is."""
        opts = self._options
        while True:
            now = time.time()
            for key in [k for k, deadline in self._pending_replies.items() if deadline < now]:
                del self._pending_replies[key]
            if not self._pending_replies:
                return   # idle: no receive calls until the next request (decided with no await in between, so a request arming now starts a new loop)
            sqs, url = self._sqs, self._reply_url
            try:
                if sqs is None:
                    return
                if url is None:   # taken from under us (the keep-alive saw it gone): create it again so the next reply can land
                    await self._ensure_reply_queue()
                    continue
                response = await sqs.receive_message(QueueUrl=url, MaxNumberOfMessages=10, WaitTimeSeconds=opts.wait_time_seconds, MessageAttributeNames=["All"])
                batch = response.get("Messages", [])
                for message in batch:
                    try:
                        headers = self._read_headers(message)
                        if headers is not None and H_MESSAGE_ID in headers:
                            self._pending_replies.pop((headers.get(H_IN_REPLY_TO) or "").lower(), None)
                            assert self._on_reply is not None
                            await self._on_reply(InboundTransportMessage(message["Body"].encode("utf-8"), headers, headers.get(H_MESSAGE_ID)))
                    except asyncio.CancelledError:
                        raise
                    except Exception:  # noqa: BLE001
                        log.warning("Could not process a reply from %s", self._reply_queue, exc_info=True)
                    try:   # a reply is never retried: a lost reply is a timeout
                        await sqs.delete_message(QueueUrl=url, ReceiptHandle=message["ReceiptHandle"])
                    except Exception as ex:  # noqa: BLE001
                        if isinstance(ex, asyncio.CancelledError):
                            raise
                        log.debug("Could not delete a reply message: %s", ex)
                if not batch and opts.wait_time_seconds == 0:
                    await asyncio.sleep(1.0)   # short polling returns at once: never a tight request loop
            except asyncio.CancelledError:
                raise
            except Exception as ex:  # noqa: BLE001
                if isinstance(ex, ClientError) and _code(ex) in _NO_QUEUE:
                    # Taken from under us (an operator, a sweeper): create it again so the next reply can land; replies already sent to it are lost and those requests time out.
                    log.warning("The reply queue %s disappeared; creating it again", self._reply_queue)
                    self._reply_url = None
                    try:
                        await self._ensure_reply_queue()
                    except Exception as inner:  # noqa: BLE001
                        if isinstance(inner, asyncio.CancelledError):
                            raise
                        log.warning("Could not create the reply queue %s again: %s", self._reply_queue, inner)
                        await asyncio.sleep(2.0)
                    continue
                self._note_problem()
                log.warning("Receiving from the reply queue %s failed; trying again shortly (pending requests time out if it does not recover): %s", self._reply_queue, ex)
                await asyncio.sleep(2.0)

    async def _keep_reply_queue_alive(self) -> None:
        """Touches the queue every few minutes for as long as the transport runs, so a sibling instance starting later never takes an idle but live process's queue for an
        abandoned one (the queue is only read while a request is pending, but it must stay alive in between)."""
        while True:
            await asyncio.sleep(REPLY_QUEUE_TOUCH_EVERY)
            try:
                # A different value each time: SQS may not count an unchanged attribute as a modification.
                self._touch_toggle = not self._touch_toggle
                if self._sqs is not None and self._reply_url is not None:
                    await self._sqs.set_queue_attributes(QueueUrl=self._reply_url, Attributes={"VisibilityTimeout": "31" if self._touch_toggle else "30"})
            except asyncio.CancelledError:
                raise
            except Exception as ex:  # noqa: BLE001
                if isinstance(ex, ClientError) and _code(ex) in _NO_QUEUE:
                    self._reply_url = None   # taken from under us: the next request creates it again
                else:
                    log.warning("Could not refresh the reply queue %s (sqs:SetQueueAttributes): a sibling instance of this application may delete it as abandoned: %s",
                                self._reply_queue, ex)

    async def publish_reply(self, reply_to: str, message: OutboundTransportMessage) -> None:
        """Send a reply to the caller's queue. A caller whose queue no longer exists is gone: nobody is waiting, so the reply is dropped (as RabbitMQ drops an unroutable one)."""
        sqs = self._sqs
        if sqs is None or not self._started:
            raise TransportUnavailableError("Cannot reply: the transport is not started (or was stopped).")
        queue = reply_queue_for(self._options.name_prefix, reply_to)   # only ever a reply queue
        try:
            url = self._reply_targets.get(queue)
            if url is None:
                owner = self._options.command_queue_owner_account_id
                url = (await sqs.get_queue_url(QueueName=queue, **({"QueueOwnerAWSAccountId": owner} if owner else {})))["QueueUrl"]
                if len(self._reply_targets) > 1000:
                    self._reply_targets.clear()
                self._reply_targets[queue] = url
            await sqs.send_message(QueueUrl=url, MessageBody=message.body.decode("utf-8"),
                                   MessageAttributes={HEADERS_ATTRIBUTE: {"DataType": "String", "StringValue": json.dumps(dict(message.headers))}})
            self._last_problem = 0.0
        except Exception as ex:  # noqa: BLE001
            if isinstance(ex, (asyncio.CancelledError, GeneratorExit)):
                raise
            if isinstance(ex, ClientError) and _code(ex) in _NO_QUEUE:
                self._reply_targets.pop(queue, None)
                log.debug("Dropped a reply to %s: the caller no longer exists", reply_to)   # nobody is waiting; as on RabbitMQ, not an error
                return
            raise self._translate(queue, ex, "SQS", "queue") from ex

    async def _sweep_abandoned_reply_queues(self, own_queue: str) -> None:
        """Deletes this application's reply queues that nothing has touched for 15 minutes: the leftovers of crashed processes. Best effort, never a startup failure."""
        sqs = self._sqs
        prefix = reply_queue_prefix_for(self._options.name_prefix, self.application_name)
        try:
            token: str | None = None
            while True:
                page = await sqs.list_queues(QueueNamePrefix=prefix, MaxResults=100, **({"NextToken": token} if token else {}))
                for url in page.get("QueueUrls", []):
                    name = url[url.rfind("/") + 1:]
                    if name == own_queue or len(name) != len(prefix) + 32:
                        continue
                    try:
                        attributes = (await sqs.get_queue_attributes(QueueUrl=url, AttributeNames=["LastModifiedTimestamp"]))["Attributes"]
                        if time.time() - float(attributes["LastModifiedTimestamp"]) < REPLY_QUEUE_MAX_IDLE:
                            continue
                        await sqs.delete_queue(QueueUrl=url)
                        log.info("Deleted the abandoned reply queue %s", name)
                    except asyncio.CancelledError:
                        raise
                    except Exception as ex:  # noqa: BLE001
                        log.debug("Could not clean up reply queue %s: %s", name, ex)
                token = page.get("NextToken")
                if not token:
                    break
        except asyncio.CancelledError:
            raise
        except Exception as ex:  # noqa: BLE001
            log.warning("Could not list this application's reply queues to remove abandoned ones (sqs:ListQueues, sqs:GetQueueAttributes, sqs:DeleteQueue on '%s*'); "
                        "they expire on their own only if deleted by hand: %s", prefix, ex)

    async def _cancel_reply_tasks(self) -> None:
        tasks = [t for t in (self._reply_loop_task, self._reply_keepalive_task) if t is not None]
        self._reply_loop_task = self._reply_keepalive_task = None
        for task in tasks:
            task.cancel()
        if tasks:
            await asyncio.wait(tasks, timeout=10)
        self._pending_replies.clear()

    async def _stop_replies(self) -> None:
        """At a graceful stop: stop reading and delete this process's reply queue."""
        await self._cancel_reply_tasks()
        url, self._reply_url = self._reply_url, None
        if url is not None and self._sqs is not None:
            try:
                await self._sqs.delete_queue(QueueUrl=url)
                log.info("Reply queue %s deleted", self._reply_queue)
            except Exception as ex:  # noqa: BLE001
                log.debug("Could not delete the reply queue %s; the next start of this application removes it: %s", self._reply_queue, ex)
        self._reply_address = None

    # -- consuming ------------------------------------------------------------------------------------------
    def consumer_name(self, contract: ContractIdentity, command: bool) -> str:
        """The consumer's identity (what the inbox keys on), the same as every SDK: ``<application>.<contract>`` for an event, ``<application>.<contract>._command`` for a command."""
        return topology.command_queue_name(self.application_name, contract.name) if command else f"{self.application_name}.{contract.name}"

    async def start_consuming(self, endpoints: list[ConsumerEndpoint], settings: ConsumeSettings) -> None:
        if self._sqs is None or not self._started:
            raise StartupError("The AWS SNS/SQS transport has not been started.")
        self._retry = settings.retry
        self._shutdown_timeout = settings.shutdown_timeout
        prepared: list[tuple[ConsumerEndpoint, str, str, str]] = []
        try:
            # Phase 1 verifies or creates every queue, so a missing one fails startup before any handler runs; phase 2 starts receiving.
            for endpoint in endpoints:
                queue, url, parking_url = (await self._ensure_command_queues(self.application_name, endpoint.contract) if endpoint.command
                                           else await self._ensure_queues(endpoint.contract))
                prepared.append((endpoint, queue, url, parking_url))
        except (TransportResourceMissingError, ValueError):
            raise
        except Exception as ex:  # noqa: BLE001 - a transient failure is a StartupError with a transient cause: Messaging retries it, then closes the transport
            raise StartupError(f"AWS SNS/SQS unavailable: {ex}") from ex
        for endpoint, queue, url, parking_url in prepared:
            self._workers.append(asyncio.create_task(self._poll(endpoint, queue, url, parking_url), name=f"sqs:{queue}"))
            log.info("Consumer started on queue %s for contract %s", queue, endpoint.contract)

    async def stop_consuming(self) -> None:
        """Stop taking deliveries, let in-flight handlers finish within the shutdown timeout, then cancel the rest (their messages are delivered again)."""
        self._stopping.set()
        workers, self._workers = self._workers, []
        if not workers:
            return
        _, pending = await asyncio.wait(workers, timeout=self._options.wait_time_seconds + self._shutdown_timeout + 12)   # a last long poll, the drain, the cancel and the release of what was cancelled
        for task in pending:
            task.cancel()
        if pending:
            log.warning("Shutdown timeout: cancelled %d poller(s) with handlers still running", len(pending))
            await asyncio.wait(pending, timeout=10)
        for task in workers:
            if task.done() and not task.cancelled() and task.exception() is not None:
                log.debug("A poller stopped with an error: %s", task.exception())

    async def _poll(self, endpoint: ConsumerEndpoint, queue: str, url: str, parking_url: str) -> None:
        """One queue's poller. It lives until the transport stops: a failed receive is retried after a pause."""
        opts = self._options
        slots = asyncio.Semaphore(opts.max_concurrent_calls)
        running: set[asyncio.Task[None]] = set()
        try:
            while not self._stopping.is_set():
                await slots.acquire()
                want = 1
                while want < min(10, opts.max_concurrent_calls) and not slots.locked():   # take every free slot (up to ten): never fetch more than can be handled now
                    await slots.acquire()
                    want += 1
                try:
                    sqs = self._sqs
                    if sqs is None:
                        break
                    response = await sqs.receive_message(QueueUrl=url, MaxNumberOfMessages=want, WaitTimeSeconds=opts.wait_time_seconds,
                                                         VisibilityTimeout=int(opts.visibility_timeout), MessageAttributeNames=["All"], AttributeNames=["ApproximateReceiveCount"])
                    batch = response.get("Messages", [])
                    self._last_problem = 0.0
                    if not batch and opts.wait_time_seconds == 0:
                        await self._pause(1.0)   # short polling returns at once: never a tight request loop
                except asyncio.CancelledError:
                    raise
                except Exception as ex:  # noqa: BLE001
                    for _ in range(want):
                        slots.release()
                    self._note_problem()
                    if _is_denied(ex) or (isinstance(ex, ClientError) and _code(ex) in _NO_QUEUE):
                        log.error("Cannot receive from %s: %s", queue, ex)
                    else:
                        log.warning("Receiving from SQS queue %s failed; trying again shortly: %s", queue, ex)
                    await self._pause(2.0)   # never a hot loop
                    continue
                for _ in range(want - len(batch)):
                    slots.release()
                for message in batch:
                    task = asyncio.create_task(self._handle_slot(slots, endpoint, queue, url, parking_url, message))
                    running.add(task)
                    task.add_done_callback(running.discard)
        finally:
            # Receiving has stopped: let the running handlers finish within the shutdown timeout, then cancel them.
            if running:
                _, pending = await asyncio.wait(set(running), timeout=self._shutdown_timeout)
                for task in pending:
                    task.cancel()
                if pending:
                    await asyncio.wait(pending, timeout=5)

    async def _handle_slot(self, slots: asyncio.Semaphore, endpoint: ConsumerEndpoint, queue: str, url: str, parking_url: str, message: dict[str, Any]) -> None:
        try:
            await self._on_message(endpoint, queue, url, parking_url, message)
        finally:
            slots.release()

    async def _pause(self, seconds: float) -> None:
        with contextlib.suppress(asyncio.TimeoutError):
            await asyncio.wait_for(self._stopping.wait(), seconds)

    @staticmethod
    def _read_headers(message: dict[str, Any]) -> dict[str, str] | None:
        attribute = (message.get("MessageAttributes") or {}).get(HEADERS_ATTRIBUTE)
        text = attribute.get("StringValue") if attribute else None
        if not text:
            return None
        try:
            data = json.loads(text)
        except ValueError:
            return None
        return {str(k): str(v) for k, v in data.items() if v is not None} if isinstance(data, dict) else None

    async def _on_message(self, endpoint: ConsumerEndpoint, queue: str, url: str, parking_url: str, message: dict[str, Any]) -> None:
        handler_done = asyncio.Event()
        extender: asyncio.Task[None] | None = None
        try:
            headers = self._read_headers(message)
            if headers is None or H_MESSAGE_ID not in headers:
                # Not a PolyTransit message (raw delivery off, or someone wrote to the queue): never handled, never lost, never looped.
                self.stats.unrecognized += 1
                log.warning("SQS message %s on %s has no PolyTransit headers; parking it", message.get("MessageId"), queue)
                await self._park(url, parking_url, message, {}, "unrecognized", "no polytransit-headers attribute (is RawMessageDelivery on?)")
                return
            extender = asyncio.create_task(self._extend_visibility(url, message, handler_done))
            inbound = InboundTransportMessage(message["Body"].encode("utf-8"), headers, headers.get(H_MESSAGE_ID))
            result = await endpoint.handler.handle(inbound)
            handler_done.set()
            await self._settle(url, parking_url, message, headers, result, queue)
            self.stats.settled[result.disposition.value] = self.stats.settled.get(result.disposition.value, 0) + 1   # only a settlement SQS accepted
            if result.disposition in (Disposition.INVALID, Disposition.FAULT, Disposition.DISCARD) and isinstance(endpoint.handler, InboundFailureNotifier):
                try:
                    await endpoint.handler.notify_failure(inbound, result)
                except Exception:  # noqa: BLE001
                    log.warning("Could not notify the handler of a failed delivery", exc_info=True)
        except asyncio.CancelledError:
            # Shutdown timeout elapsed mid-handler: make the message visible now, so another instance gets it now, not when the visibility timeout ends.
            await self._abandon(url, message)
            raise
        except Exception:  # noqa: BLE001
            # Includes a lost connection mid-flight: SQS delivers it again. Pause so a broken dependency cannot cause a hot redelivery loop.
            log.exception("Failed to complete a delivery from %s; it will be delivered again", queue)
            handler_done.set()
            await self._abandon(url, message)
            await self._pause(1.0)
        finally:
            handler_done.set()
            if extender is not None:
                extender.cancel()
                with contextlib.suppress(asyncio.CancelledError, Exception):
                    await extender

    async def _extend_visibility(self, url: str, message: dict[str, Any], done: asyncio.Event) -> None:
        """SQS has no lock renewal: while the handler runs, the visibility timeout is pushed forward at half its length, up to ``max_visibility_extension``."""
        opts = self._options
        visibility = int(opts.visibility_timeout)
        every = max(1.0, visibility / 2.0)
        started = time.monotonic()
        while True:
            with contextlib.suppress(asyncio.TimeoutError):
                await asyncio.wait_for(done.wait(), every)
            if done.is_set() or time.monotonic() - started >= opts.max_visibility_extension:
                return   # finished, or the handler outlived the allowance: the message becomes visible and is delivered again
            try:
                await self._sqs.change_message_visibility(QueueUrl=url, ReceiptHandle=message["ReceiptHandle"], VisibilityTimeout=visibility)
                self.stats.visibility_extended += 1
            except asyncio.CancelledError:
                raise
            except Exception as ex:  # noqa: BLE001 - a throttle or a blip must not end the extension: the next tick tries again
                if _code(ex) in ("ReceiptHandleIsInvalid", "MessageNotInflight", "InvalidParameterValue"):
                    log.warning("The visibility of a message on %s can no longer be extended (it was already released or deleted): %s", url, ex)
                    return
                log.warning("Could not extend the visibility of a message on %s; trying again: %s", url, ex)

    async def _delete(self, url: str, message: dict[str, Any]) -> None:
        await asyncio.shield(self._sqs.delete_message(QueueUrl=url, ReceiptHandle=message["ReceiptHandle"]))

    async def _abandon(self, url: str, message: dict[str, Any]) -> None:
        try:
            await asyncio.shield(self._sqs.change_message_visibility(QueueUrl=url, ReceiptHandle=message["ReceiptHandle"], VisibilityTimeout=0))
            self.stats.abandoned += 1
        except Exception:  # noqa: BLE001
            log.debug("Could not release a delivery (its visibility has probably ended); SQS delivers it again")

    async def _settle(self, url: str, parking_url: str, message: dict[str, Any], headers: dict[str, str], result: InboundResult, queue: str) -> None:
        match result.disposition:
            case Disposition.ACK | Disposition.DISCARD:
                await self._delete(url, message)
            case Disposition.RETRY:
                # Wait in SQS, not here: a copy with the new attempt count becomes visible after the delay, then the original is deleted.
                failed = read_retry_count(headers) + 1
                copy = {**headers, H_RETRY_COUNT: str(failed), H_RETRY_REASON: result.reason or "consumer failed", H_RETRY_TIMESTAMP: utc_now()}
                await self._redeliver(url, message, copy, self._retry.delay_ms(failed) / 1000)
                await self._delete(url, message)
            case Disposition.DEFER:
                delay = self._retry.delay_ms(max(1, read_retry_count(headers))) / 1000
                await self._redeliver(url, message, {**headers, H_RETRY_REASON: result.reason or "deferred"}, delay if delay > 0 else 1.0)
                await self._delete(url, message)
            case Disposition.INVALID:
                errors = json.dumps([{"path": e.path, "message": e.message} for e in result.errors], ensure_ascii=False)
                parked = {**headers, H_INVALID_ERRORS: errors, H_INVALID_TIMESTAMP: utc_now(), H_INVALID_CONSUMER: self.application_name}
                await self._park(url, parking_url, message, parked, "invalid", result.reason or "invalid message")
                log.warning("Invalid message parked on %s: %s", queue, result.reason)
            case Disposition.FAULT:
                parked = {**headers, H_ERROR_TIMESTAMP: utc_now(), H_ERROR_CONSUMER: self.application_name}
                await self._park(url, parking_url, message, parked, "fault", result.reason or "consumer failed")
                log.error("Message parked on %s after repeated consumer failures: %s", queue, result.reason)

    async def _redeliver(self, url: str, original: dict[str, Any], headers: dict[str, str], delay: float) -> None:
        """A copy of the delivery that becomes visible after ``delay`` seconds (SQS allows at most 15 minutes of delivery delay; a longer delay is shortened to it)."""
        await self._sqs.send_message(QueueUrl=url, MessageBody=original["Body"], DelaySeconds=int(min(max(-(-delay // 1), 0), 900)),
                                     MessageAttributes={HEADERS_ATTRIBUTE: {"DataType": "String", "StringValue": json.dumps(headers)}})

    async def _park(self, url: str, parking_url: str, original: dict[str, Any], headers: dict[str, str], reason: str, detail: str) -> None:
        """Moves the message to the parking queue with the reason and diagnostics, then deletes it: written first, so a crash in between duplicates it rather than losing it."""
        attributes = {PARKED_REASON_ATTRIBUTE: {"DataType": "String", "StringValue": reason}, PARKED_DETAIL_ATTRIBUTE: {"DataType": "String", "StringValue": _detail(detail)}}
        if headers:
            attributes[HEADERS_ATTRIBUTE] = {"DataType": "String", "StringValue": json.dumps(headers)}
        elif (kept := ((original.get("MessageAttributes") or {}).get(HEADERS_ATTRIBUTE) or {}).get("StringValue")):   # a foreign writer's binary or empty attribute is not carried over
            attributes[HEADERS_ATTRIBUTE] = {"DataType": "String", "StringValue": kept}
        await asyncio.shield(self._sqs.send_message(QueueUrl=parking_url, MessageBody=original["Body"], MessageAttributes=attributes))
        await self._delete(url, original)


__all__ = ["AwsSnsSqsOptions", "AwsSnsSqsTransport", "TransportStats", "command_queue_for", "reply_queue_for", "reply_queue_prefix_for", "topic_for", "queue_for", "parking_queue_for", "escape", "HEADERS_ATTRIBUTE",
           "PARKED_REASON_ATTRIBUTE", "PARKED_DETAIL_ATTRIBUTE"]
