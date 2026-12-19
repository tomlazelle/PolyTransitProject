"""A :class:`ScheduleProvider` that talks to the PolyTransit scheduling gateway (HTTP/JSON API v1, ADR 012, wiki: Scheduling).

The gateway fronts the first-party PostgreSQL scheduler (``Gateway:Backend=postgres``, PT-621), Hangfire (PT-622) or Quartz (PT-623); this one client
works with all three, because the semantics (outcomes, races, idempotency, at-least-once) are the gateway's, not the engine's. It never stores
anything itself and never publishes to the broker: if the gateway is down only scheduling calls fail, and nothing is dispatched early or immediately.
"""
from __future__ import annotations

import inspect
import re
import uuid
from datetime import datetime
from typing import Any

import httpx

from .errors import ContractValidationError, ValidationError
from .registry import RegistryToken
from .scheduling import (
    CancelOutcome, CreateOutcome, RescheduleOutcome, RescheduleResult, ScheduleConflictError, ScheduleId, ScheduleInfo, ScheduleKind,
    ScheduleProvider, ScheduleRejectedError, ScheduleRequest, ScheduleResult, ScheduleStatus, SchedulerAuthError, SchedulerCapabilities,
    SchedulerCapabilityError, SchedulerTransportMismatchError, SchedulerUnavailableError, SchedulingError, format_instant, parse_instant, register_provider,
)

__all__ = ["GatewayScheduleProvider"]

_SAFE_TOKEN = re.compile(r"[\x21-\x7e]+")
_API_VERSION = "1"


class GatewayScheduleProvider(ScheduleProvider):
    """``GatewayScheduleProvider("https://scheduling.internal", token=...)``.

    ``token`` is a bearer token, or a (sync or async) callable asked before every request so it can rotate. ``client`` lets a test supply its own
    ``httpx.AsyncClient``. ``expected_transport`` (``"rabbitmq"``, ``"azureservicebus"`` or ``"awssnssqs"``) is the transport of the adapter your application uses: when the
    gateway reports another one, ``open()`` refuses it with :class:`SchedulerTransportMismatchError` (an older gateway that reports none is accepted). ``open()`` (called by ``Scheduler.start``) reads ``GET /v1/capabilities`` and refuses a gateway whose API version is not 1.
    """

    def __init__(self, base_url: str, *, token: RegistryToken = None, timeout: float = 10.0, client: httpx.AsyncClient | None = None,
                 expected_transport: str | None = None):
        if not base_url and client is None:
            raise ValueError("base_url is required.")
        self._token = token
        self.expected_transport = expected_transport
        self.transport: str | None = None
        self._client = client or httpx.AsyncClient(base_url=base_url.rstrip("/"), timeout=timeout)
        self._owns = client is None
        self._caps: SchedulerCapabilities | None = None
        self.max_body_bytes: int | None = None
        self.served_contracts: list[tuple[str, str]] = []

    # -- capabilities ------------------------------------------------------------------------------------------
    @property
    def capabilities(self) -> SchedulerCapabilities:
        if self._caps is None:
            raise SchedulingError("The gateway provider has not been opened: start the Scheduler (or await provider.open()) first.")
        return self._caps

    async def open(self) -> None:
        status, body = await self._send("GET", "/v1/capabilities")
        if status != 200 or not isinstance(body, dict):
            raise self._error(status, body)
        if body.get("apiVersion") != _API_VERSION:
            raise SchedulerCapabilityError(str(body.get("provider", "gateway")), f"API version {body.get('apiVersion')!r} (this client speaks {_API_VERSION})")
        reported = body.get("transport")
        self.transport = reported if isinstance(reported, str) else None
        if self.expected_transport is not None and self.transport is not None and self.transport.lower() != self.expected_transport.strip().lower():
            raise SchedulerTransportMismatchError(self.expected_transport, self.transport)
        self._caps = SchedulerCapabilities(
            provider=str(body.get("provider", "gateway")), events=bool(body.get("events")), commands=bool(body.get("commands")),
            cancel=bool(body.get("cancel")), reschedule=bool(body.get("reschedule")), idempotent_create=bool(body.get("idempotentCreate")),
            durable=bool(body.get("durable")), owner_checks=bool(body.get("ownerChecks")))
        self.max_body_bytes = body.get("maxBodyBytes")
        self.served_contracts = [(c["name"], c["version"]) for c in body.get("contracts", []) if isinstance(c, dict) and "name" in c and "version" in c]

    # -- operations --------------------------------------------------------------------------------------------
    async def create(self, request: ScheduleRequest) -> ScheduleResult:
        body: dict[str, Any] = {
            "kind": request.kind.value, "contract": request.contract, "contractVersion": request.contract_version,
            "dueAtUtc": format_instant(request.due_at_utc), "payload": request.payload,
        }
        for field, value in (("endpoint", request.endpoint), ("idempotencyKey", request.idempotency_key),
                             ("correlationId", request.correlation_id), ("causationId", request.causation_id)):
            if value is not None:
                body[field] = value
        status, data = await self._send("POST", "/v1/schedules", body)
        if status in (200, 202) and isinstance(data, dict):
            try:
                return ScheduleResult(ScheduleId(data["id"]), CreateOutcome(data["outcome"]), ScheduleStatus(data["status"]),
                                      parse_instant(data["dueAtUtc"]), uuid.UUID(data["messageId"]))
            except (KeyError, ValueError, TypeError) as ex:
                raise SchedulerUnavailableError(f"The scheduling gateway returned an unreadable create response: {ex}") from ex
        if status == 409 and _code(data) == "idempotency_conflict":
            raise ScheduleConflictError(request.idempotency_key or "")
        if status == 422 and _code(data) == "contract_invalid":
            raise ContractValidationError(f"{request.contract}:{request.contract_version}", _validation_errors(data))
        raise self._error(status, data, write=True)

    async def get(self, schedule_id: ScheduleId) -> ScheduleInfo | None:
        status, data = await self._send("GET", f"/v1/schedules/{schedule_id}")
        if status == 404 and _code(data) == "not_found":
            return None
        if status != 200 or not isinstance(data, dict):
            raise self._error(status, data)
        try:
            return ScheduleInfo(
                ScheduleId(data["id"]), ScheduleStatus(data["status"]), ScheduleKind(data["kind"]), data["contract"], data["contractVersion"],
                data.get("endpoint"), parse_instant(data["dueAtUtc"]), uuid.UUID(data["messageId"]), parse_instant(data["createdAtUtc"]),
                parse_instant(data["dispatchedAtUtc"]) if data.get("dispatchedAtUtc") else None, int(data.get("attempts", 0)), data.get("lastError"))
        except (KeyError, ValueError, TypeError) as ex:
            raise SchedulerUnavailableError(f"The scheduling gateway returned an unreadable status response: {ex}") from ex

    async def cancel(self, schedule_id: ScheduleId) -> CancelOutcome:
        status, data = await self._send("POST", f"/v1/schedules/{schedule_id}/cancel")
        if status == 200 and isinstance(data, dict):
            try:
                return CancelOutcome(data["outcome"])
            except (KeyError, ValueError) as ex:
                raise SchedulerUnavailableError(f"The scheduling gateway returned an unreadable cancel response: {ex}") from ex
        if status == 404 and _code(data) == "not_found":
            return CancelOutcome.NOT_FOUND
        if status == 409 and _code(data) == "too_late":
            return CancelOutcome.TOO_LATE
        raise self._error(status, data, write=True)

    async def reschedule(self, schedule_id: ScheduleId, due_at_utc: datetime) -> RescheduleResult:
        status, data = await self._send("POST", f"/v1/schedules/{schedule_id}/reschedule", {"dueAtUtc": format_instant(due_at_utc)})
        if status == 200 and isinstance(data, dict):
            try:
                return RescheduleResult(RescheduleOutcome(data["outcome"]), parse_instant(data["dueAtUtc"]))
            except (KeyError, ValueError, TypeError) as ex:
                raise SchedulerUnavailableError(f"The scheduling gateway returned an unreadable reschedule response: {ex}") from ex
        if status == 404 and _code(data) == "not_found":
            return RescheduleResult(RescheduleOutcome.NOT_FOUND)
        if status == 409 and _code(data) == "too_late":
            return RescheduleResult(RescheduleOutcome.TOO_LATE)
        if status == 409 and _code(data) == "cancelled":
            return RescheduleResult(RescheduleOutcome.CANCELLED)
        raise self._error(status, data, write=True)

    async def close(self) -> None:
        if self._owns:
            await self._client.aclose()

    # -- plumbing ----------------------------------------------------------------------------------------------
    async def _send(self, method: str, path: str, body: Any = None) -> tuple[int, Any]:
        headers = {"Accept": "application/json"}
        try:
            token = self._token() if callable(self._token) else self._token
            if inspect.isawaitable(token):
                token = await token
        except Exception as ex:
            raise SchedulerAuthError(f"The scheduling token callback failed ({type(ex).__name__}).") from ex
        if token is not None and not isinstance(token, str):
            raise SchedulerAuthError("The scheduling token must be a string (or a callable returning one).")
        if token:
            token = token.strip()
        if token:
            if not _SAFE_TOKEN.fullmatch(token):
                # Checked here so the message never contains the token.
                raise SchedulerAuthError("The configured scheduling token contains whitespace or non-ASCII characters and is not a valid bearer token.")
            headers["Authorization"] = f"Bearer {token}"
        try:
            response = await self._client.request(method, path, json=body, headers=headers)
        except (httpx.ConnectError, httpx.ConnectTimeout, httpx.PoolTimeout) as ex:
            raise SchedulerUnavailableError(f"The scheduling gateway is unreachable ({type(ex).__name__}); the request was not sent.") from ex
        except httpx.HTTPError as ex:
            # The request may have been received: the outcome of a write is unknown.
            if method == "GET":
                raise SchedulerUnavailableError(f"The scheduling gateway did not answer ({type(ex).__name__}).") from ex
            raise SchedulerUnavailableError(f"The scheduling gateway did not answer ({type(ex).__name__}); the request may have been applied.",
                                            maybe_applied=True) from ex
        try:
            data = response.json() if response.content else None
        except ValueError:
            data = None
        return response.status_code, data

    @staticmethod
    def _error(status: int, data: Any, *, write: bool = False) -> SchedulingError:
        code, message = _code(data), _message(data)
        if status in (401, 403):
            return SchedulerAuthError(f"The scheduling gateway refused the request (HTTP {status}{', ' + code if code else ''}): {message}")
        if status == 501 or code == "unsupported":
            return SchedulerCapabilityError("gateway", message or "this operation")
        if status in (400, 413, 422) or code in ("invalid_request", "contract_not_served", "contract_invalid"):
            return ScheduleRejectedError(code or f"http_{status}", message)
        if status == 404:
            return ScheduleRejectedError(code or "not_found", message or "not found")
        if code == "scheduler_unavailable" or not write:
            return SchedulerUnavailableError(f"The scheduling gateway failed (HTTP {status}{', ' + code if code else ''}); nothing was changed.")
        return SchedulerUnavailableError(f"The scheduling gateway failed (HTTP {status}{', ' + code if code else ''}); the request may have been applied.",
                                         maybe_applied=True)


def _code(data: Any) -> str:
    return data.get("code", "") if isinstance(data, dict) and isinstance(data.get("code"), str) else ""


def _message(data: Any) -> str:
    return data.get("message", "") if isinstance(data, dict) and isinstance(data.get("message"), str) else ""


def _validation_errors(data: Any) -> list[ValidationError]:
    items = data.get("errors") if isinstance(data, dict) else None
    out = [ValidationError(str(e.get("path", "$")), str(e.get("message", ""))) for e in items if isinstance(e, dict)] if isinstance(items, list) else []
    return out or [ValidationError("$", _message(data) or "The payload does not satisfy the contract.")]


register_provider("gateway", GatewayScheduleProvider)
register_provider("quartz", GatewayScheduleProvider)       # PT-623: the gateway with Gateway:Backend=quartz
register_provider("hangfire", GatewayScheduleProvider)   # PT-622: the gateway with Gateway:Backend=hangfire
register_provider("native", GatewayScheduleProvider)     # PT-621: the gateway with Gateway:Backend=postgres; same client, named for configuration
