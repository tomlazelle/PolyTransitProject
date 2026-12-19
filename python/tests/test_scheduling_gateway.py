"""GatewayScheduleProvider (PT-621..623): HTTP mapping against a mock gateway, and a replay of the shared conformance scenarios."""
from __future__ import annotations

import json
import re
import uuid
from datetime import datetime, timedelta, timezone

import httpx
import pytest

from polytransit import (
    CancelOutcome, ContractValidationError, CreateOutcome, GatewayScheduleProvider, RescheduleOutcome, ScheduleConflictError, ScheduleKind,
    ScheduleRejectedError, ScheduleStatus, Scheduler, SchedulerAuthError, SchedulerCapabilityError, SchedulerTransportMismatchError, SchedulerUnavailableError, SchedulingError, create_provider,
)
from polytransit.scheduling import ScheduleId, ScheduleRequest, format_instant, parse_instant
from conftest import ROOT

NAME = "orders.order-cancelled"
DUE = datetime(2031, 5, 6, 7, 8, 9, 123000, tzinfo=timezone.utc)
CAPS = {"apiVersion": "1", "provider": "native-postgres", "events": True, "commands": True, "cancel": True, "reschedule": True,
        "idempotentCreate": True, "durable": True, "ownerChecks": True, "maxBodyBytes": 1048576, "contracts": [{"name": NAME, "version": "1.0"}]}
SID = "sch_" + "a" * 32
MID = str(uuid.uuid4())


def schedule_json(**over):
    base = {"id": SID, "status": "scheduled", "kind": "event", "contract": NAME, "contractVersion": "1.0", "endpoint": None,
            "dueAtUtc": format_instant(DUE), "messageId": MID, "createdAtUtc": "2031-01-01T00:00:00.000Z", "dispatchedAtUtc": None, "attempts": 0}
    return {**base, **over}


class Gateway:
    """A scripted gateway: records requests, answers from a handler."""

    def __init__(self, handler):
        self.requests: list[httpx.Request] = []
        self.handler = handler

    def __call__(self, request: httpx.Request) -> httpx.Response:
        self.requests.append(request)
        if request.url.path == "/v1/capabilities":
            return httpx.Response(200, json=CAPS)
        return self.handler(request)


async def provider_for(handler, **kw) -> tuple[GatewayScheduleProvider, Gateway]:
    gw = Gateway(handler)
    p = GatewayScheduleProvider("http://gw.test", client=httpx.AsyncClient(base_url="http://gw.test", transport=httpx.MockTransport(gw)), **kw)
    await p.open()
    return p, gw


def req(**over) -> ScheduleRequest:
    base = dict(kind=ScheduleKind.EVENT, contract=NAME, contract_version="1.0", due_at_utc=DUE, payload={"orderId": "o"})
    return ScheduleRequest(**{**base, **over})


def created(status=202, outcome="created"):
    return httpx.Response(status, json={"id": SID, "outcome": outcome, "status": "scheduled", "dueAtUtc": format_instant(DUE), "messageId": MID,
                                        "delivery": "not-confirmed"})


def err(status, code, message="m", **extra):
    return httpx.Response(status, json={"code": code, "message": message, **extra})


async def test_open_reads_capabilities_and_scheduler_uses_them() -> None:
    p, _ = await provider_for(lambda r: err(500, "x"))
    assert p.capabilities.provider == "native-postgres" and p.capabilities.owner_checks and p.max_body_bytes == 1048576
    assert p.served_contracts == [(NAME, "1.0")]


async def test_a_gateway_for_another_transport_is_refused_before_anything_is_scheduled() -> None:
    caps = {**CAPS, "transport": "rabbitmq"}
    def handler(r: httpx.Request) -> httpx.Response:
        return httpx.Response(200, json=caps) if r.url.path == "/v1/capabilities" else created()
    client = httpx.AsyncClient(base_url="http://gw.test", transport=httpx.MockTransport(handler))
    p = GatewayScheduleProvider("http://gw.test", client=client, expected_transport="azureservicebus")
    with pytest.raises(SchedulerTransportMismatchError) as ex:
        await p.open()
    assert ex.value.expected == "azureservicebus" and ex.value.gateway == "rabbitmq"
    assert "azureservicebus" in str(ex.value) and "rabbitmq" in str(ex.value)
    assert isinstance(ex.value, SchedulingError)


async def test_close_after_a_refused_start_is_a_no_op() -> None:
    caps = {**CAPS, "transport": "rabbitmq"}
    client = httpx.AsyncClient(base_url="http://gw.test", transport=httpx.MockTransport(lambda r: httpx.Response(200, json=caps)))
    s = Scheduler(GatewayScheduleProvider("http://gw.test", client=client, expected_transport="azureservicebus"))
    with pytest.raises(SchedulerTransportMismatchError):
        await s.start()
    await s.close()      # a failed start already closed the provider; closing again must not raise
    await s.close()


async def test_the_same_transport_no_expectation_or_an_older_gateway_without_the_field_is_accepted() -> None:
    for caps, expected in (({**CAPS, "transport": "azureservicebus"}, "AzureServiceBus"), ({**CAPS, "transport": "azureservicebus"}, "azureservicebus"), ({**CAPS, "transport": "azureservicebus"}, None), (CAPS, "azureservicebus")):
        client = httpx.AsyncClient(base_url="http://gw.test", transport=httpx.MockTransport(lambda r, c=caps: httpx.Response(200, json=c)))
        p = GatewayScheduleProvider("http://gw.test", client=client, expected_transport=expected)
        await p.open()
        assert p.transport == caps.get("transport")


async def test_capabilities_before_open_is_a_clear_error() -> None:
    with pytest.raises(Exception, match="not been opened"):
        GatewayScheduleProvider("http://gw.test").capabilities


async def test_wrong_api_version_is_refused() -> None:
    gw = lambda r: httpx.Response(200, json={**CAPS, "apiVersion": "2"})  # noqa: E731
    p = GatewayScheduleProvider("http://x", client=httpx.AsyncClient(base_url="http://x", transport=httpx.MockTransport(gw)))
    with pytest.raises(SchedulerCapabilityError):
        await p.open()


async def test_create_sends_the_documented_body_and_maps_the_result() -> None:
    p, gw = await provider_for(lambda r: created())
    r = await p.create(req(kind=ScheduleKind.COMMAND, endpoint="billing", idempotency_key="k", correlation_id="c", causation_id="m"))
    sent = json.loads(gw.requests[-1].content)
    assert sent == {"kind": "command", "contract": NAME, "contractVersion": "1.0", "dueAtUtc": "2031-05-06T07:08:09.123Z", "payload": {"orderId": "o"},
                    "endpoint": "billing", "idempotencyKey": "k", "correlationId": "c", "causationId": "m"}
    assert (r.id, r.outcome, r.status, r.due_at_utc, str(r.message_id)) == (SID, CreateOutcome.CREATED, ScheduleStatus.SCHEDULED, DUE, MID)


async def test_optional_fields_are_omitted_and_already_exists_maps() -> None:
    p, gw = await provider_for(lambda r: created(200, "alreadyExists"))
    r = await p.create(req())
    assert r.outcome is CreateOutcome.ALREADY_EXISTS
    assert set(json.loads(gw.requests[-1].content)) == {"kind", "contract", "contractVersion", "dueAtUtc", "payload"}


async def test_create_errors_map_to_the_error_taxonomy() -> None:
    cases = [
        (err(409, "idempotency_conflict"), ScheduleConflictError),
        (err(422, "contract_invalid", errors=[{"path": "$.orderId", "message": "bad"}]), ContractValidationError),
        (err(422, "contract_not_served"), ScheduleRejectedError),
        (err(400, "invalid_request"), ScheduleRejectedError),
        (err(413, "invalid_request"), ScheduleRejectedError),
        (err(401, "unauthorized"), SchedulerAuthError),
        (err(403, "forbidden"), SchedulerAuthError),
        (err(501, "unsupported"), SchedulerCapabilityError),
        (err(503, "scheduler_unavailable"), SchedulerUnavailableError),
        (httpx.Response(502, text="<html>bad gateway</html>"), SchedulerUnavailableError),
    ]
    for response, expected in cases:
        p, _ = await provider_for(lambda r, response=response: response)
        with pytest.raises(expected):
            await p.create(req(idempotency_key="k"))


async def test_contract_validation_error_carries_the_gateways_paths() -> None:
    p, _ = await provider_for(lambda r: err(422, "contract_invalid", errors=[{"path": "$.orderId", "message": "bad"}]))
    with pytest.raises(ContractValidationError) as ex:
        await p.create(req())
    assert ex.value.errors[0].path == "$.orderId"


async def test_get_maps_status_and_unknown_is_none() -> None:
    p, gw = await provider_for(lambda r: httpx.Response(200, json=schedule_json(status="dispatched", dispatchedAtUtc="2031-05-06T07:08:10.000Z",
                                                                                 attempts=2, lastError="redacted")))
    info = await p.get(SID)  # type: ignore[arg-type]
    assert gw.requests[-1].method == "GET" and gw.requests[-1].url.path == f"/v1/schedules/{SID}"
    assert info is not None and info.status is ScheduleStatus.DISPATCHED and info.attempts == 2 and info.dispatched_at_utc == parse_instant("2031-05-06T07:08:10.000Z")
    p2, _ = await provider_for(lambda r: err(404, "not_found"))
    assert await p2.get(SID) is None  # type: ignore[arg-type]


async def test_cancel_outcomes_map() -> None:
    for response, expected in [(httpx.Response(200, json={"id": SID, "outcome": "cancelled"}), CancelOutcome.CANCELLED),
                               (httpx.Response(200, json={"id": SID, "outcome": "alreadyCancelled"}), CancelOutcome.ALREADY_CANCELLED),
                               (err(409, "too_late"), CancelOutcome.TOO_LATE), (err(404, "not_found"), CancelOutcome.NOT_FOUND)]:
        p, gw = await provider_for(lambda r, response=response: response)
        assert await p.cancel(SID) is expected  # type: ignore[arg-type]
        assert gw.requests[-1].method == "POST" and gw.requests[-1].url.path == f"/v1/schedules/{SID}/cancel"


async def test_reschedule_outcomes_map() -> None:
    later = DUE + timedelta(hours=1)
    p, gw = await provider_for(lambda r: httpx.Response(200, json={"id": SID, "outcome": "rescheduled", "dueAtUtc": format_instant(later)}))
    r = await p.reschedule(SID, later)  # type: ignore[arg-type]
    assert r.outcome is RescheduleOutcome.RESCHEDULED and r.due_at_utc == later and json.loads(gw.requests[-1].content) == {"dueAtUtc": format_instant(later)}
    for response, expected in [(err(409, "too_late"), RescheduleOutcome.TOO_LATE), (err(409, "cancelled"), RescheduleOutcome.CANCELLED),
                               (err(404, "not_found"), RescheduleOutcome.NOT_FOUND)]:
        p, _ = await provider_for(lambda r, response=response: response)
        assert (await p.reschedule(SID, later)).outcome is expected  # type: ignore[arg-type]


async def test_unreachable_gateway_is_unavailable_and_the_message_hides_the_url() -> None:
    def boom(request):
        raise httpx.ConnectError("connection refused to http://secret-host")

    p, _ = await provider_for(lambda r: created())
    p._client = httpx.AsyncClient(base_url="http://gw.test", transport=httpx.MockTransport(boom))
    with pytest.raises(SchedulerUnavailableError) as ex:
        await p.create(req())
    assert "secret-host" not in str(ex.value)


async def test_bearer_token_static_callable_and_async_and_bad_values() -> None:
    seen: list[str | None] = []

    def handler(r):
        seen.append(r.headers.get("authorization"))
        return created()

    async def rotating():
        return "rotated\n"

    for token in ("abc\n", lambda: "fn", rotating):
        p, _ = await provider_for(handler, token=token)
        await p.create(req())
    assert seen[-3:] == ["Bearer abc", "Bearer fn", "Bearer rotated"]
    with pytest.raises(SchedulerAuthError) as ex:
        await provider_for(handler, token="has space")
    assert "has space" not in str(ex.value)


async def test_scheduler_over_the_gateway_provider_without_local_schemas() -> None:
    p, gw = await provider_for(lambda r: created())
    s = Scheduler(p)
    s.events(f"{NAME}:1.0", validate=False)            # the gateway validates
    async with s:
        r = await s.schedule_event(NAME, {"orderId": "o"}, due_at_utc=DUE, idempotency_key="k")
        assert r.outcome is CreateOutcome.CREATED
    assert json.loads(gw.requests[-1].content)["idempotencyKey"] == "k"


async def test_registry_name_creates_the_provider() -> None:
    for name in ("gateway", "native", "hangfire", "quartz"):
        assert isinstance(create_provider(name, base_url="http://x"), GatewayScheduleProvider)


# ---- shared conformance scenarios, replayed against a mock ---------------------------------------------------------------

SCENARIOS = sorted((ROOT / "conformance" / "scheduling" / "scenarios").glob("*.json"))


def _materialize(value, vars_):
    if isinstance(value, str):
        value = re.sub(r"\{\{(\w+)\}\}", lambda m: str(vars_[m.group(1)]), value)
        return {"$id": "sch_" + uuid.uuid4().hex, "$uuid": str(uuid.uuid4()), "$instant": "2031-01-01T00:00:00.000Z", "$any": "x", "$nonEmpty": [{}]}.get(value, value)
    if isinstance(value, dict):
        return {k: _materialize(v, vars_) for k, v in value.items() if v != "$absent"}
    return value


def _vars(spec):
    out = {}
    for k, v in spec.items():
        if v == "uuid":
            out[k] = str(uuid.uuid4())
        else:
            m = re.fullmatch(r"now([+-])(\d+)s", v)
            out[k] = format_instant(datetime.now(timezone.utc) + timedelta(seconds=int(m.group(2)) * (1 if m.group(1) == "+" else -1)))
    return out


def _default_response(request: httpx.Request, status: int) -> dict:
    """Scenario expectations are partial matches; fill in the rest of a well-formed gateway response."""
    if status >= 400:
        return {"code": "invalid_request", "message": "m"}
    path = request.url.path
    if path.endswith("/cancel"):
        return {"id": SID, "outcome": "cancelled"}
    if path.endswith("/reschedule"):
        return {"id": SID, "outcome": "rescheduled", "dueAtUtc": "2031-01-01T00:00:00.000Z"}
    if request.method == "POST":
        return {"id": SID, "outcome": "created", "status": "scheduled", "dueAtUtc": "2031-01-01T00:00:00.000Z", "messageId": MID, "delivery": "not-confirmed"}
    return schedule_json()


@pytest.mark.parametrize("path", SCENARIOS, ids=lambda p: p.stem)
async def test_scenario_requests_and_responses_round_trip_through_the_provider(path) -> None:
    """For every step the provider can express (a well-formed create/get/cancel/reschedule): it must send exactly the scenario's request, and turn the
    scenario's response into the typed result. Steps that are deliberately malformed (rawBody, bad kinds) are the gateway's to reject; skipped here."""
    scenario = json.loads(path.read_text())
    vars_ = _vars(scenario.get("vars", {}))
    ran = 0
    for step in scenario["steps"]:
        r = step["request"]
        if "rawBody" in r:
            continue
        expect = step["expect"]
        body_expect = _materialize(expect.get("body", {}), vars_)
        method, rpath = r["method"], _materialize(r["path"], vars_)
        if rpath == "/v1/capabilities":
            continue
        sent_body = _materialize(r.get("body"), vars_) if "body" in r else None
        holder: list[httpx.Request] = []
        bodies: list[dict] = []

        def handler(request, expect=expect, body_expect=body_expect):
            holder.append(request)
            bodies.append({**_default_response(request, expect["status"]), **body_expect})
            return httpx.Response(expect["status"], json=bodies[-1])

        p, _ = await provider_for(handler)
        sid = rpath.split("/")[3] if rpath.count("/") >= 3 else None
        if sid is not None and not ScheduleId.is_valid(sid):
            continue                  # an id the typed API refuses before any request is made
        try:
            if rpath == "/v1/schedules" and method == "POST":
                try:
                    due = parse_instant(sent_body["dueAtUtc"])
                    request = ScheduleRequest(ScheduleKind(sent_body["kind"]), sent_body["contract"], sent_body["contractVersion"], due, sent_body["payload"],
                                              sent_body.get("endpoint"), sent_body.get("idempotencyKey"), sent_body.get("correlationId"), sent_body.get("causationId"))
                except (ValueError, KeyError, TypeError):
                    continue          # not expressible through the typed API: refused client-side or the gateway's job
                try:
                    result = await p.create(request)
                    assert expect["status"] in (200, 202) and result.outcome.value == bodies[-1]["outcome"]
                except (ScheduleConflictError, ContractValidationError, ScheduleRejectedError):
                    assert expect["status"] in (400, 409, 413, 422)
            elif method == "GET":
                info = await p.get(sid)  # type: ignore[arg-type]
                assert (info is None) == (expect["status"] == 404)
                if info:
                    assert info.status.value == bodies[-1]["status"]
            elif rpath.endswith("/cancel"):
                outcome = await p.cancel(sid)  # type: ignore[arg-type]
                assert expect["status"] in (404, 409) or outcome.value == bodies[-1]["outcome"]
            elif rpath.endswith("/reschedule"):
                try:
                    res = await p.reschedule(sid, parse_instant(sent_body["dueAtUtc"]))  # type: ignore[arg-type]
                except ValueError:
                    continue
                assert expect["status"] in (200, 404, 409)
                if expect["status"] == 200:
                    assert res.outcome is RescheduleOutcome.RESCHEDULED
            else:
                continue
        except SchedulerAuthError:
            assert expect["status"] in (401, 403)
        sent = holder[-1]
        body_expect = bodies[-1]
        assert sent.method == method and sent.url.path == rpath
        if sent_body is not None and "dueAtUtc" in sent_body:
            assert json.loads(sent.content)["dueAtUtc"] == format_instant(parse_instant(sent_body["dueAtUtc"]))
        for var, field in step.get("capture", {}).items():
            vars_[var] = body_expect[field]
        ran += 1
    assert ran or path.stem in {"capabilities", "validation-errors"}


async def test_a_lost_response_to_a_write_is_reported_as_maybe_applied_but_a_refused_connection_is_not() -> None:
    p, _ = await provider_for(lambda r: created())
    for exc, applied in [(httpx.ReadTimeout("slow"), True), (httpx.RemoteProtocolError("dropped"), True), (httpx.ConnectError("refused"), False)]:
        def boom(request, exc=exc):
            raise exc
        p._client = httpx.AsyncClient(base_url="http://gw.test", transport=httpx.MockTransport(boom))
        with pytest.raises(SchedulerUnavailableError) as ex:
            await p.create(req())
        assert ex.value.maybe_applied is applied
    p._client = httpx.AsyncClient(base_url="http://gw.test", transport=httpx.MockTransport(lambda r: httpx.Response(502, text="bad gateway")))
    with pytest.raises(SchedulerUnavailableError) as ex:
        await p.cancel(SID)  # type: ignore[arg-type]
    assert ex.value.maybe_applied is True
    p._client = httpx.AsyncClient(base_url="http://gw.test", transport=httpx.MockTransport(lambda r: err(503, "scheduler_unavailable")))
    with pytest.raises(SchedulerUnavailableError) as ex:
        await p.create(req())
    assert ex.value.maybe_applied is False


async def test_a_404_that_is_not_the_gateways_not_found_is_not_reported_as_unknown_schedule() -> None:
    p, _ = await provider_for(lambda r: httpx.Response(404, text="nginx: not found"))
    with pytest.raises(ScheduleRejectedError):
        await p.get(SID)  # type: ignore[arg-type]
    with pytest.raises(ScheduleRejectedError):
        await p.cancel(SID)  # type: ignore[arg-type]
    with pytest.raises(ScheduleRejectedError):
        await p.reschedule(SID, DUE)  # type: ignore[arg-type]


async def test_bad_token_values_are_auth_errors() -> None:
    for token in (lambda: b"bytes", lambda: 5, lambda: (_ for _ in ()).throw(RuntimeError("secret detail"))):
        with pytest.raises(SchedulerAuthError) as ex:
            await provider_for(lambda r: created(), token=token)
        assert "secret detail" not in str(ex.value)


async def test_a_failed_start_closes_the_provider_and_conflicting_validation_flags_are_refused() -> None:
    closed: list[bool] = []
    p, _ = await provider_for(lambda r: created())
    original = p.close

    async def spy():
        closed.append(True)
        await original()

    p.close = spy  # type: ignore[method-assign]
    p._client = httpx.AsyncClient(base_url="http://gw.test", transport=httpx.MockTransport(lambda r: err(503, "scheduler_unavailable")))
    s = Scheduler(p)
    s.events(f"{NAME}:1.0", validate=False)
    with pytest.raises(SchedulerUnavailableError):
        await s.start()
    assert closed == [True]
    s2 = Scheduler(p)
    s2.events(f"{NAME}:1.0", validate=False)
    with pytest.raises(ValueError, match="with and without"):
        s2.commands(f"{NAME}:1.0")
