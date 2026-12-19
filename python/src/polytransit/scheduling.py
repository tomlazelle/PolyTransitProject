"""Scheduling the future first delivery of an event or a command (ADR 008, wiki: Scheduling).

This module is the portable abstraction only: :class:`Scheduler` (what application code calls), :class:`ScheduleProvider` (what a scheduling
backend implements), the value types and the error taxonomy, and an in-memory :class:`FakeScheduleProvider` for tests. It stores and times
nothing itself. Concrete providers (the HTTP scheduling gateway fronting the native, Hangfire or Quartz engines) plug in through the same
interface, so application code does not change when the backend does.

Guarantees (the same as the .NET SDK): the payload is validated against its contract before anything is accepted; due times are UTC instants;
an accepted schedule is durable in the provider but **not** delivered (``dispatched`` means the broker confirmed the publish); delivery is
at-least-once with the same message id; an unsupported operation raises instead of being approximated; there is no fallback to an immediate publish.
"""
from __future__ import annotations

import asyncio
import hashlib
import json
import re
import uuid
from abc import ABC, abstractmethod
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from enum import Enum
from typing import Any, Callable, Mapping

from . import topology
from .contracts import Contract, ContractIdentity, SchemaValidator
from .errors import ContractValidationError, PolyTransitError, StartupError
from .registry import RegistryClient, RegistryToken

__all__ = [
    "Scheduler", "ScheduleProvider", "FakeScheduleProvider", "ScheduleId", "ScheduleKind", "ScheduleStatus", "CreateOutcome", "CancelOutcome",
    "RescheduleOutcome", "ScheduleRequest", "ScheduleResult", "ScheduleInfo", "RescheduleResult", "SchedulerCapabilities", "SchedulingError",
    "ScheduleConflictError", "ScheduleRejectedError", "SchedulerCapabilityError", "SchedulerTransportMismatchError", "SchedulerUnavailableError", "SchedulerAuthError", "SchedulerNotStartedError",
    "SchedulerClosedError", "register_provider", "create_provider", "format_instant", "parse_instant",
]


# ---- identifiers, enums, values ------------------------------------------------------------------------------------

_SCHEDULE_ID = re.compile(r"[A-Za-z0-9._:-]{1,128}")
_INSTANT = re.compile(r"[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}(\.[0-9]{1,9})?(Z|[+-]00:00)")


class ScheduleId(str):
    """Portable, opaque identifier of a schedule: 1-128 characters of ``A-Za-z0-9._:-`` (safe in a URL path, a log line and a key). Every provider
    and every language SDK means the same thing by it; compare and store it as a plain string."""

    def __new__(cls, value: str) -> "ScheduleId":
        if not isinstance(value, str) or _SCHEDULE_ID.fullmatch(value) is None:
            raise ValueError("A schedule id is 1-128 characters of A-Z a-z 0-9 . _ : - ")
        return super().__new__(cls, value)

    @staticmethod
    def is_valid(value: object) -> bool:
        return isinstance(value, str) and _SCHEDULE_ID.fullmatch(value) is not None

    @classmethod
    def new(cls) -> "ScheduleId":
        """``sch_`` followed by 32 hex digits, like the .NET SDK mints."""
        return cls("sch_" + uuid.uuid4().hex)


class ScheduleKind(str, Enum):
    EVENT = "event"
    COMMAND = "command"


class ScheduleStatus(str, Enum):
    """``scheduled -> dispatching -> dispatched``; ``scheduled -> cancelled``; a failed attempt returns to ``scheduled`` (retry) or ends ``failed``.
    ``dispatched`` means the broker confirmed the publish, not that anyone consumed the message."""

    SCHEDULED = "scheduled"
    DISPATCHING = "dispatching"
    DISPATCHED = "dispatched"
    CANCELLED = "cancelled"
    FAILED = "failed"


class CreateOutcome(str, Enum):
    CREATED = "created"
    ALREADY_EXISTS = "alreadyExists"
    """The idempotency key was already used with identical content; the existing schedule is returned."""


class CancelOutcome(str, Enum):
    CANCELLED = "cancelled"
    ALREADY_CANCELLED = "alreadyCancelled"
    TOO_LATE = "tooLate"
    """Dispatch has begun or finished; nothing was changed and the message may be (or have been) delivered."""
    NOT_FOUND = "notFound"


class RescheduleOutcome(str, Enum):
    RESCHEDULED = "rescheduled"
    TOO_LATE = "tooLate"
    CANCELLED = "cancelled"
    NOT_FOUND = "notFound"


def format_instant(value: datetime) -> str:
    """The one wire format for an instant: UTC, millisecond precision, trailing ``Z`` (``2030-01-01T00:00:00.000Z``)."""
    utc = _require_utc(value)
    return utc.strftime("%Y-%m-%dT%H:%M:%S.") + f"{utc.microsecond // 1000:03d}Z"


def parse_instant(text: str) -> datetime:
    """Parses an RFC 3339 UTC instant (``Z`` or ``+00:00``) into an aware UTC ``datetime``. A local offset or no offset is rejected."""
    if not isinstance(text, str) or _INSTANT.fullmatch(text) is None:
        raise ValueError(f"{text!r} is not an RFC 3339 instant in UTC (ending in Z or +00:00).")
    base = text[:19]
    fraction = re.match(r"\.(\d{1,9})", text[19:])
    micro = int((fraction.group(1) + "000000")[:6]) if fraction else 0
    return datetime.strptime(base, "%Y-%m-%dT%H:%M:%S").replace(microsecond=micro, tzinfo=timezone.utc)


def _require_utc(value: datetime) -> datetime:
    if not isinstance(value, datetime):
        raise TypeError("A due time is a datetime.")
    if value.tzinfo is None or value.utcoffset() != timedelta(0):
        raise ValueError("A due time must be a UTC instant: pass a timezone-aware datetime with offset zero, e.g. datetime(..., tzinfo=timezone.utc). "
                         "Naive and local-offset datetimes are refused so a schedule never fires at the wrong time.")
    utc = value.astimezone(timezone.utc)
    if utc.microsecond % 1000:
        # The wire format has millisecond precision: round UP so a schedule is never dispatched before the time that was asked for.
        utc = utc.replace(microsecond=utc.microsecond // 1000 * 1000) + timedelta(milliseconds=1)
    return utc


@dataclass(frozen=True)
class SchedulerCapabilities:
    """What a provider can do. An operation it cannot do raises :class:`SchedulerCapabilityError`; it is never approximated or replaced by an
    immediate publish."""

    provider: str
    events: bool = True
    commands: bool = True
    cancel: bool = True
    reschedule: bool = True
    idempotent_create: bool = True
    durable: bool = True
    owner_checks: bool = False


@dataclass(frozen=True)
class ScheduleRequest:
    """A validated request handed to a provider: the payload has already been checked against its contract and is plain JSON data."""

    kind: ScheduleKind
    contract: str
    contract_version: str
    due_at_utc: datetime
    payload: Any
    endpoint: str | None = None
    idempotency_key: str | None = None
    correlation_id: str | None = None
    causation_id: str | None = None


@dataclass(frozen=True)
class ScheduleResult:
    id: ScheduleId
    outcome: CreateOutcome
    status: ScheduleStatus
    due_at_utc: datetime
    message_id: uuid.UUID


@dataclass(frozen=True)
class RescheduleResult:
    outcome: RescheduleOutcome
    due_at_utc: datetime | None = None


@dataclass(frozen=True)
class ScheduleInfo:
    """A schedule as a provider reports it. Never contains the payload (it may be sensitive and the caller already has it)."""

    id: ScheduleId
    status: ScheduleStatus
    kind: ScheduleKind
    contract: str
    contract_version: str
    endpoint: str | None
    due_at_utc: datetime
    message_id: uuid.UUID
    created_at_utc: datetime
    dispatched_at_utc: datetime | None = None
    attempts: int = 0
    last_error: str | None = None


# ---- errors --------------------------------------------------------------------------------------------------------

class SchedulingError(PolyTransitError):
    """Base class for scheduling failures. Nothing was scheduled, changed or approximated unless the subclass says otherwise."""


class ScheduleConflictError(SchedulingError):
    """The idempotency key was already used with different content (contract, payload, endpoint, kind or due time)."""

    def __init__(self, idempotency_key: str):
        self.idempotency_key = idempotency_key
        super().__init__("This idempotency key was already used with different content.")


class SchedulerCapabilityError(SchedulingError):
    """The provider does not support the requested operation; nothing was scheduled or changed."""

    def __init__(self, provider: str, capability: str):
        self.provider, self.capability = provider, capability
        super().__init__(f"Scheduler provider '{provider}' does not support {capability}.")


class SchedulerTransportMismatchError(SchedulingError):
    """The gateway dispatches to another broker than the one this application uses (``expected_transport``): scheduled messages would never arrive. Nothing was scheduled."""

    def __init__(self, expected: str, gateway: str):
        self.expected, self.gateway = expected, gateway
        super().__init__(f"This application uses the '{expected}' transport but the scheduling gateway dispatches to '{gateway}'. Point the scheduler at a gateway for '{expected}'.")


class SchedulerUnavailableError(SchedulingError):
    """The scheduling backend could not be reached or failed. Publishing and consuming are unaffected.

    ``maybe_applied`` is False when the request provably never took effect (it was not sent, or the backend said it failed before changing anything), so
    the call is safe to repeat. It is True when the outcome is unknown (a timeout or a lost response after the request was sent): the schedule may
    exist, so repeat a create only with an idempotency key, and check the status before repeating a cancel or reschedule."""

    def __init__(self, message: str = "", *, maybe_applied: bool = False):
        self.maybe_applied = maybe_applied
        super().__init__(message)


class SchedulerAuthError(SchedulingError):
    """The backend refused the credentials (not authenticated, or the token lacks the scope, namespace or owner for this operation)."""


class ScheduleRejectedError(SchedulingError):
    """The backend refused the request as not acceptable (for example the contract is not served by it, or the request is malformed). ``code`` is the
    backend's stable error code; nothing was scheduled."""

    def __init__(self, code: str, message: str):
        self.code = code
        super().__init__(f"{code}: {message}")


class SchedulerNotStartedError(SchedulingError):
    """The scheduler was used before ``start()``."""


class SchedulerClosedError(SchedulingError):
    """The scheduler was used after ``close()``."""


# ---- provider interface and registry -------------------------------------------------------------------------------

class ScheduleProvider(ABC):
    """What a scheduling backend implements. Providers store and time schedules; validation, UTC checks and capability checks happen in
    :class:`Scheduler` before a provider is called. Implementations raise the :class:`SchedulingError` subclasses above and report races as
    outcomes (``TOO_LATE``), never as exceptions."""

    @property
    @abstractmethod
    def capabilities(self) -> SchedulerCapabilities: ...

    @abstractmethod
    async def create(self, request: ScheduleRequest) -> ScheduleResult: ...

    @abstractmethod
    async def get(self, schedule_id: ScheduleId) -> ScheduleInfo | None:
        """The schedule, or ``None`` when it does not exist (or is not visible to the caller)."""

    @abstractmethod
    async def cancel(self, schedule_id: ScheduleId) -> CancelOutcome: ...

    @abstractmethod
    async def reschedule(self, schedule_id: ScheduleId, due_at_utc: datetime) -> RescheduleResult: ...

    async def open(self) -> None:
        """Called once by :meth:`Scheduler.start`, before any operation: connect, discover capabilities, fail fast on a bad configuration."""

    async def close(self) -> None:
        """Releases connections. Called once by :meth:`Scheduler.close`, after in-flight calls finished."""


_PROVIDERS: dict[str, Callable[..., ScheduleProvider]] = {}


def register_provider(name: str, factory: Callable[..., ScheduleProvider], *, replace_existing: bool = False) -> None:
    """Makes ``create_provider(name, **settings)`` build a provider, so an application can choose its backend by configuration."""
    if not name or not isinstance(name, str):
        raise ValueError("A provider name is a non-empty string.")
    if name in _PROVIDERS and not replace_existing:
        raise ValueError(f"A scheduling provider named '{name}' is already registered.")
    _PROVIDERS[name] = factory


def create_provider(name: str, **settings: Any) -> ScheduleProvider:
    try:
        factory = _PROVIDERS[name]
    except KeyError:
        raise ValueError(f"No scheduling provider named '{name}' is registered (known: {', '.join(sorted(_PROVIDERS)) or 'none'}).") from None
    return factory(**settings)


# ---- the scheduler ------------------------------------------------------------------------------------------------

class Scheduler:
    """Schedules events and commands through a :class:`ScheduleProvider`.

    >>> scheduler = Scheduler(provider, registry_url="http://localhost:5050")
    >>> scheduler.events("orders.order-cancelled:1.0")
    >>> async with scheduler:
    ...     result = await scheduler.schedule_event("orders.order-cancelled", {...}, due_at_utc=datetime(2030, 1, 1, tzinfo=timezone.utc))

    Contracts are declared before ``start()``; ``start()`` loads them from the registry (or from ``schemas``) so every payload is validated
    before anything is accepted, exactly as ``Messaging.publish`` does. Scheduling is separate from consuming: a scheduled message is delivered
    once, later, by the backend; consumer retry and backoff are unrelated.
    """

    def __init__(
        self, provider: ScheduleProvider, *, registry_url: str | None = None, registry_token: RegistryToken = None,
        schemas: Mapping[str, Mapping[str, Any]] | None = None,
    ):
        if not isinstance(provider, ScheduleProvider):
            raise TypeError("provider must be a ScheduleProvider.")
        self._provider = provider
        self._registry_url, self._registry_token, self._schemas = registry_url, registry_token, dict(schemas or {})
        self._events: dict[str, ContractIdentity] = {}
        self._commands: dict[str, ContractIdentity] = {}
        self._contracts: dict[ContractIdentity, Contract] = {}
        self._validate: dict[ContractIdentity, bool] = {}
        self._state = "new"            # new -> started -> closed
        self._inflight = 0
        self._idle = asyncio.Event()
        self._idle.set()
        self._closing: asyncio.Future[None] | None = None

    # -- declaration -----------------------------------------------------------------------------------------
    def events(self, contract: str, *, validate: bool = True) -> None:
        """Declare an event contract (``name:version``) this application schedules. ``validate=False`` skips the local schema check and needs no registry:
        use it only when the backend validates (the scheduling gateway always does)."""
        self._declare(self._events, contract, validate)

    def commands(self, contract: str, *, validate: bool = True) -> None:
        """Declare a command contract (``name:version``) this application schedules to a named endpoint. See :meth:`events` for ``validate``."""
        self._declare(self._commands, contract, validate)

    def _declare(self, target: dict[str, ContractIdentity], contract: str, validate: bool = True) -> None:
        if self._state != "new":
            raise SchedulingError("Contracts are declared before start().")
        identity = ContractIdentity.parse(contract)
        existing = target.get(identity.name)
        if existing and existing != identity:
            raise ValueError(f"{identity.name} is already declared as version {existing.version}.")
        target[identity.name] = identity
        if self._validate.setdefault(identity, validate) != validate:
            raise ValueError(f"{identity} is declared both with and without local validation; declare it the same way everywhere.")

    # -- lifecycle -------------------------------------------------------------------------------------------
    @property
    def capabilities(self) -> SchedulerCapabilities:
        return self._provider.capabilities

    async def start(self) -> None:
        """Loads and compiles the declared contracts. Fails with :class:`StartupError` naming each contract that is missing or invalid."""
        if self._state == "closed":
            raise SchedulerClosedError("This scheduler was closed; create a new one.")
        if self._state == "started":
            return
        try:
            await self._start()
        except BaseException:
            self._state = "closed"      # a failed start is final: release the provider's connections; build a new Scheduler to retry
            await self._provider.close()
            raise

    async def _start(self) -> None:
        wanted = [*self._events.values(), *self._commands.values()]
        problems: list[str] = []
        registry = RegistryClient(self._registry_url, token=self._registry_token) if self._registry_url else None
        try:
            for identity in wanted:
                if identity in self._contracts:
                    continue
                if not self._validate.get(identity, True):
                    self._contracts[identity] = Contract(identity, "", SchemaValidator({}))   # the backend validates
                    continue
                try:
                    if str(identity) in self._schemas:
                        self._contracts[identity] = Contract(identity, "", SchemaValidator(dict(self._schemas[str(identity)])))
                    elif registry is not None:
                        body = await registry.get(identity)
                        self._contracts[identity] = Contract(identity, body["hash"], SchemaValidator(body["schema"]))
                    else:
                        problems.append(f"Contract {identity} needs a registry to validate against: pass registry_url (or schemas).")
                except StartupError as ex:
                    problems.append(str(ex))
                except (ValueError, KeyError, TypeError) as ex:
                    problems.append(f"Contract {identity} came back from the registry unusable ({type(ex).__name__}: {ex}).")
        finally:
            if registry is not None:
                await registry.aclose()
        if problems:
            raise StartupError("Scheduler startup failed:\n  - " + "\n  - ".join(problems))
        await self._provider.open()
        self._state = "started"

    async def close(self) -> None:
        """Stops accepting calls, waits for the ones in flight, then closes the provider. Safe to call more than once."""
        if self._state != "closed":
            self._state = "closed"
            self._closing = asyncio.ensure_future(self._drain())
        if self._closing is not None:       # None after a failed start: that already closed the provider
            await asyncio.shield(self._closing)

    async def _drain(self) -> None:
        await self._idle.wait()
        await self._provider.close()

    async def __aenter__(self) -> "Scheduler":
        await self.start()
        return self

    async def __aexit__(self, *exc: object) -> None:
        await self.close()

    def _enter(self) -> None:
        if self._state == "new":
            raise SchedulerNotStartedError("The scheduler is not started: call start() (or use 'async with').")
        if self._state == "closed":
            raise SchedulerClosedError("The scheduler is closed.")
        self._inflight += 1
        self._idle.clear()

    def _leave(self) -> None:
        self._inflight -= 1
        if self._inflight == 0:
            self._idle.set()

    # -- operations ------------------------------------------------------------------------------------------
    async def schedule_event(
        self, contract: str, payload: Any, *, due_at_utc: datetime, idempotency_key: str | None = None,
        correlation_id: str | None = None, causation_id: str | None = None,
    ) -> ScheduleResult:
        """Publishes ``payload`` as an event no earlier than ``due_at_utc`` (a UTC instant). A past instant is accepted and dispatched as soon as possible."""
        return await self._create(ScheduleKind.EVENT, contract, None, payload, due_at_utc, idempotency_key, correlation_id, causation_id)

    async def schedule_command(
        self, contract: str, endpoint: str, payload: Any, *, due_at_utc: datetime, idempotency_key: str | None = None,
        correlation_id: str | None = None, causation_id: str | None = None,
    ) -> ScheduleResult:
        """Sends ``payload`` as a command to ``endpoint`` no earlier than ``due_at_utc``."""
        if not topology.valid_endpoint(endpoint):
            raise ValueError(f"{endpoint!r} is not a valid endpoint name: use 1-128 ASCII letters, digits, '.', '_' or '-', starting with a letter or digit.")
        return await self._create(ScheduleKind.COMMAND, contract, endpoint, payload, due_at_utc, idempotency_key, correlation_id, causation_id)

    async def _create(self, kind: ScheduleKind, contract: str, endpoint: str | None, payload: Any, due_at_utc: datetime,
                      key: str | None, correlation_id: str | None, causation_id: str | None) -> ScheduleResult:
        self._enter()
        try:
            caps = self._provider.capabilities
            self._require(caps.events if kind is ScheduleKind.EVENT else caps.commands, "scheduling events" if kind is ScheduleKind.EVENT else "scheduling commands")
            due = _require_utc(due_at_utc)
            if key is not None:
                self._require(caps.idempotent_create, "idempotent creation")
                if not isinstance(key, str) or not 1 <= len(key) <= 200 or any(ord(c) < 32 or ord(c) == 127 for c in key):
                    raise ValueError("An idempotency key is 1-200 characters with no control characters.")
            for name, value in (("correlation_id", correlation_id), ("causation_id", causation_id)):
                if value is not None and (not isinstance(value, str) or not 1 <= len(value) <= 200):
                    raise ValueError(f"{name} is 1-200 characters.")
            declared = (self._events if kind is ScheduleKind.EVENT else self._commands).get(contract)
            if declared is None:
                what = "events" if kind is ScheduleKind.EVENT else "commands"
                raise ValueError(f"{contract} is not declared for scheduling as {kind.value}s. Call {what}('{contract}:<version>').")
            # Validate exactly the JSON that will be sent, before anything is accepted.
            try:
                canonical = json.loads(json.dumps(payload, ensure_ascii=False, separators=(",", ":"), allow_nan=False))
            except (TypeError, ValueError) as ex:
                raise ValueError(f"The payload is not JSON-serializable: {ex}") from ex
            errors = self._contracts[declared].validator.validate(canonical)
            if errors:
                raise ContractValidationError(str(declared), errors)
            request = ScheduleRequest(kind, declared.name, declared.version, due, canonical, endpoint, key, correlation_id, causation_id)
            return await self._provider.create(request)
        finally:
            self._leave()

    async def get_status(self, schedule_id: str) -> ScheduleInfo | None:
        """The schedule, or ``None`` when it does not exist (or is not visible to the caller)."""
        return await self._call(lambda: self._provider.get(ScheduleId(schedule_id)))

    async def cancel(self, schedule_id: str) -> CancelOutcome:
        """Cancels a schedule that has not begun dispatching. Returns ``TOO_LATE`` otherwise; a race is never an exception."""
        self._enter()
        try:
            self._require(self._provider.capabilities.cancel, "cancel")
            return await self._provider.cancel(ScheduleId(schedule_id))
        finally:
            self._leave()

    async def reschedule(self, schedule_id: str, due_at_utc: datetime) -> RescheduleResult:
        """Moves a schedule that has not begun dispatching to a new UTC instant. The message content is unchanged."""
        self._enter()
        try:
            self._require(self._provider.capabilities.reschedule, "reschedule")
            return await self._provider.reschedule(ScheduleId(schedule_id), _require_utc(due_at_utc))
        finally:
            self._leave()

    async def _call(self, call: Callable[[], Any]) -> Any:
        self._enter()
        try:
            return await call()
        finally:
            self._leave()

    def _require(self, supported: bool, capability: str) -> None:
        if not supported:
            raise SchedulerCapabilityError(self._provider.capabilities.provider, capability)


# ---- an in-memory provider for tests ------------------------------------------------------------------------------

@dataclass
class _Record:
    id: ScheduleId
    request: ScheduleRequest
    message_id: uuid.UUID
    created_at: datetime
    status: ScheduleStatus = ScheduleStatus.SCHEDULED
    due_at: datetime = field(default_factory=lambda: datetime.now(timezone.utc))
    dispatched_at: datetime | None = None
    attempts: int = 0
    last_error: str | None = None
    fingerprint: str = ""


class FakeScheduleProvider(ScheduleProvider):
    """An in-memory provider with the real outcomes and races, driven by hand: nothing is dispatched until a test calls :meth:`begin_dispatch`,
    :meth:`complete_dispatch` or :meth:`fail_dispatch`. Not durable (``capabilities.durable`` is false)."""

    def __init__(self, *, capabilities: SchedulerCapabilities | None = None, clock: Callable[[], datetime] | None = None):
        self._caps = capabilities or SchedulerCapabilities("fake", durable=False, owner_checks=False)
        self._clock = clock or (lambda: datetime.now(timezone.utc))
        self._records: dict[str, _Record] = {}
        self._keys: dict[str, str] = {}
        self.requests: list[ScheduleRequest] = []
        self.closed = False
        self.fail_next: SchedulingError | None = None

    @property
    def capabilities(self) -> SchedulerCapabilities:
        return self._caps

    def _check(self) -> None:
        if self.closed:
            raise SchedulerUnavailableError("The fake provider is closed.")
        if self.fail_next is not None:
            error, self.fail_next = self.fail_next, None
            raise error

    async def create(self, request: ScheduleRequest) -> ScheduleResult:
        self._check()
        fingerprint = hashlib.sha256(json.dumps(
            [request.kind.value, request.contract, request.contract_version, request.endpoint, format_instant(request.due_at_utc), request.payload],
            sort_keys=True, separators=(",", ":")).encode()).hexdigest()
        if request.idempotency_key is not None and (existing := self._keys.get(request.idempotency_key)) is not None:
            record = self._records[existing]
            if record.fingerprint != fingerprint:
                raise ScheduleConflictError(request.idempotency_key)
            return ScheduleResult(record.id, CreateOutcome.ALREADY_EXISTS, record.status, record.due_at, record.message_id)
        record = _Record(ScheduleId.new(), request, uuid.uuid4(), self._clock(), due_at=request.due_at_utc, fingerprint=fingerprint)
        self._records[record.id] = record
        if request.idempotency_key is not None:
            self._keys[request.idempotency_key] = record.id
        self.requests.append(request)
        return ScheduleResult(record.id, CreateOutcome.CREATED, record.status, record.due_at, record.message_id)

    async def get(self, schedule_id: ScheduleId) -> ScheduleInfo | None:
        self._check()
        r = self._records.get(schedule_id)
        if r is None:
            return None
        q = r.request
        return ScheduleInfo(r.id, r.status, q.kind, q.contract, q.contract_version, q.endpoint, r.due_at, r.message_id, r.created_at,
                            r.dispatched_at, r.attempts, r.last_error)

    async def cancel(self, schedule_id: ScheduleId) -> CancelOutcome:
        self._check()
        r = self._records.get(schedule_id)
        if r is None:
            return CancelOutcome.NOT_FOUND
        if r.status is ScheduleStatus.CANCELLED:
            return CancelOutcome.ALREADY_CANCELLED
        if r.status is not ScheduleStatus.SCHEDULED:
            return CancelOutcome.TOO_LATE
        r.status = ScheduleStatus.CANCELLED
        return CancelOutcome.CANCELLED

    async def reschedule(self, schedule_id: ScheduleId, due_at_utc: datetime) -> RescheduleResult:
        self._check()
        r = self._records.get(schedule_id)
        if r is None:
            return RescheduleResult(RescheduleOutcome.NOT_FOUND)
        if r.status is ScheduleStatus.CANCELLED:
            return RescheduleResult(RescheduleOutcome.CANCELLED)
        if r.status is not ScheduleStatus.SCHEDULED:
            return RescheduleResult(RescheduleOutcome.TOO_LATE)
        r.due_at = due_at_utc
        return RescheduleResult(RescheduleOutcome.RESCHEDULED, due_at_utc)

    async def close(self) -> None:
        self.closed = True

    # -- test controls: what a real backend's worker does ----------------------------------------------------
    def begin_dispatch(self, schedule_id: str) -> None:
        """A worker claims the schedule: from now on cancel and reschedule answer ``TOO_LATE``."""
        r = self._records[schedule_id]
        if r.status is not ScheduleStatus.SCHEDULED:
            raise AssertionError(f"{schedule_id} is {r.status.value}, not scheduled")
        r.status, r.attempts = ScheduleStatus.DISPATCHING, r.attempts + 1

    def complete_dispatch(self, schedule_id: str) -> None:
        r = self._records[schedule_id]
        r.status, r.dispatched_at = ScheduleStatus.DISPATCHED, self._clock()

    def fail_dispatch(self, schedule_id: str, error: str, *, final: bool = False) -> None:
        r = self._records[schedule_id]
        r.status, r.last_error = (ScheduleStatus.FAILED if final else ScheduleStatus.SCHEDULED), error


register_provider("fake", lambda **settings: FakeScheduleProvider(**settings))
