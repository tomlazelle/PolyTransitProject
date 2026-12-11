"""Scheduling abstraction (PT-620): provider substitution, input validation, lifecycle, capability checks, fake semantics, wire-contract parity."""
from __future__ import annotations

import asyncio
import json
import re
from datetime import datetime, timedelta, timezone

import pytest

from polytransit import (
    CancelOutcome, ContractValidationError, CreateOutcome, FakeScheduleProvider, RescheduleOutcome, ScheduleConflictError, ScheduleId, ScheduleKind,
    ScheduleProvider, ScheduleStatus, Scheduler, SchedulerCapabilities, SchedulerCapabilityError, SchedulerClosedError, SchedulerNotStartedError,
    SchedulerUnavailableError, StartupError, create_provider, register_provider,
)
from polytransit.scheduling import format_instant, parse_instant

from conftest import ROOT

NAME = "orders.order-cancelled"
SCHEMA = {"type": "object", "required": ["orderId"], "properties": {"orderId": {"type": "string"}}, "additionalProperties": False}
DUE = datetime(2031, 5, 6, 7, 8, 9, 123000, tzinfo=timezone.utc)
OPENAPI = ROOT / "dotnet" / "src" / "PolyTransit.SchedulingGateway" / "openapi.v1.json"


def make(provider: ScheduleProvider | None = None) -> tuple[Scheduler, FakeScheduleProvider]:
    fake = provider or FakeScheduleProvider()
    scheduler = Scheduler(fake, schemas={f"{NAME}:1.0": SCHEMA})  # type: ignore[arg-type]
    scheduler.events(f"{NAME}:1.0")
    scheduler.commands(f"{NAME}:1.0")
    return scheduler, fake  # type: ignore[return-value]


async def started(provider: ScheduleProvider | None = None) -> tuple[Scheduler, FakeScheduleProvider]:
    scheduler, fake = make(provider)
    await scheduler.start()
    return scheduler, fake


# ---- wire parity --------------------------------------------------------------------------------------------------

def test_enum_wire_values_match_the_gateway_openapi() -> None:
    schemas = json.loads(OPENAPI.read_text())["components"]["schemas"]
    assert [s.value for s in ScheduleStatus] == schemas["Status"]["enum"]
    assert [s.value for s in ScheduleKind] == schemas["Schedule"]["properties"]["kind"]["enum"]
    assert [s.value for s in CreateOutcome] == schemas["CreateResult"]["properties"]["outcome"]["enum"]
    cancel = set(schemas["CancelResult"]["properties"]["outcome"]["enum"])
    assert cancel <= {s.value for s in CancelOutcome}
    assert {"tooLate", "notFound"} <= {s.value for s in CancelOutcome}   # the 409 / 404 responses
    assert set(schemas["RescheduleResult"]["properties"]["outcome"]["enum"]) <= {s.value for s in RescheduleOutcome}


def test_instant_pattern_matches_the_gateway_openapi_and_round_trips() -> None:
    pattern = json.loads(OPENAPI.read_text())["components"]["schemas"]["Instant"]["pattern"]
    text = format_instant(DUE)
    assert text == "2031-05-06T07:08:09.123Z"
    assert re.match(pattern, text)
    assert parse_instant(text) == DUE
    assert parse_instant("2031-05-06T07:08:09+00:00") == DUE.replace(microsecond=0)


@pytest.mark.parametrize("bad", ["2031-05-06T07:08:09", "2031-05-06T07:08:09+02:00", "2031-05-06", "soon", ""])
def test_parse_instant_rejects_non_utc(bad: str) -> None:
    with pytest.raises(ValueError):
        parse_instant(bad)


# ---- ids ----------------------------------------------------------------------------------------------------------

def test_schedule_id_pattern_matches_the_ids_the_other_sdks_mint() -> None:
    new = ScheduleId.new()
    assert re.fullmatch(r"sch_[0-9a-f]{32}", new)
    assert ScheduleId("a.b_c:d-1") == "a.b_c:d-1"
    assert ScheduleId.is_valid("x" * 128) and not ScheduleId.is_valid("x" * 129)


@pytest.mark.parametrize("bad", ["", "has space", "slash/inside", "ünï", "x" * 129, "a\nb"])
def test_schedule_id_rejects_invalid(bad: str) -> None:
    with pytest.raises(ValueError):
        ScheduleId(bad)


# ---- creating -----------------------------------------------------------------------------------------------------

async def test_schedule_event_reaches_the_provider_with_validated_json() -> None:
    scheduler, fake = await started()
    result = await scheduler.schedule_event(NAME, {"orderId": "o-1"}, due_at_utc=DUE, correlation_id="c-1", causation_id="m-1")
    assert result.outcome is CreateOutcome.CREATED and result.status is ScheduleStatus.SCHEDULED and result.due_at_utc == DUE
    request = fake.requests[0]
    assert (request.kind, request.contract, request.contract_version, request.endpoint) == (ScheduleKind.EVENT, NAME, "1.0", None)
    assert request.payload == {"orderId": "o-1"} and request.correlation_id == "c-1" and request.causation_id == "m-1"
    await scheduler.close()


async def test_schedule_command_carries_the_endpoint() -> None:
    scheduler, fake = await started()
    await scheduler.schedule_command(NAME, "billing", {"orderId": "o-1"}, due_at_utc=DUE)
    assert fake.requests[0].kind is ScheduleKind.COMMAND and fake.requests[0].endpoint == "billing"


async def test_invalid_payload_is_rejected_before_the_provider_is_called() -> None:
    scheduler, fake = await started()
    with pytest.raises(ContractValidationError):
        await scheduler.schedule_event(NAME, {"orderId": 5}, due_at_utc=DUE)
    with pytest.raises(ValueError):
        await scheduler.schedule_event(NAME, {"orderId": float("nan")}, due_at_utc=DUE)
    assert fake.requests == []


@pytest.mark.parametrize("due", [datetime(2031, 1, 1), datetime(2031, 1, 1, tzinfo=timezone(timedelta(hours=2))), "2031-01-01T00:00:00Z", 1893456000])
async def test_due_time_must_be_a_utc_instant(due: object) -> None:
    scheduler, fake = await started()
    with pytest.raises((ValueError, TypeError)):
        await scheduler.schedule_event(NAME, {"orderId": "o"}, due_at_utc=due)  # type: ignore[arg-type]
    assert fake.requests == []


async def test_a_utc_instant_expressed_with_a_zero_offset_zone_is_accepted() -> None:
    scheduler, _ = await started()
    await scheduler.schedule_event(NAME, {"orderId": "o"}, due_at_utc=datetime(2031, 1, 1, tzinfo=timezone(timedelta(0), "UTC")))


@pytest.mark.parametrize("endpoint", ["", "has space", "-leading", "a/b", None])
async def test_command_endpoint_is_validated(endpoint: object) -> None:
    scheduler, fake = await started()
    with pytest.raises(ValueError):
        await scheduler.schedule_command(NAME, endpoint, {"orderId": "o"}, due_at_utc=DUE)  # type: ignore[arg-type]
    assert fake.requests == []


@pytest.mark.parametrize("key", ["", "x" * 201, "bad\nkey", 5])
async def test_idempotency_key_is_validated(key: object) -> None:
    scheduler, fake = await started()
    with pytest.raises(ValueError):
        await scheduler.schedule_event(NAME, {"orderId": "o"}, due_at_utc=DUE, idempotency_key=key)  # type: ignore[arg-type]
    assert fake.requests == []


async def test_undeclared_contract_is_refused() -> None:
    scheduler, _ = await started()
    with pytest.raises(ValueError, match="not declared"):
        await scheduler.schedule_event("orders.other", {}, due_at_utc=DUE)


async def test_declaring_after_start_is_refused() -> None:
    scheduler, _ = await started()
    with pytest.raises(Exception):
        scheduler.events("orders.other:1.0")


async def test_a_second_version_of_the_same_contract_is_refused() -> None:
    scheduler = Scheduler(FakeScheduleProvider(), schemas={})
    scheduler.events(f"{NAME}:1.0")
    with pytest.raises(ValueError):
        scheduler.events(f"{NAME}:2.0")


# ---- idempotency ----------------------------------------------------------------------------------------------------

async def test_same_key_and_content_returns_the_existing_schedule() -> None:
    scheduler, fake = await started()
    first = await scheduler.schedule_event(NAME, {"orderId": "o-1"}, due_at_utc=DUE, idempotency_key="k")
    again = await scheduler.schedule_event(NAME, {"orderId": "o-1"}, due_at_utc=DUE, idempotency_key="k")
    assert again.outcome is CreateOutcome.ALREADY_EXISTS and again.id == first.id and again.message_id == first.message_id
    assert len(fake.requests) == 1


async def test_same_key_with_different_content_conflicts() -> None:
    scheduler, _ = await started()
    await scheduler.schedule_event(NAME, {"orderId": "o-1"}, due_at_utc=DUE, idempotency_key="k")
    with pytest.raises(ScheduleConflictError) as ex:
        await scheduler.schedule_event(NAME, {"orderId": "o-2"}, due_at_utc=DUE, idempotency_key="k")
    assert ex.value.idempotency_key == "k"
    with pytest.raises(ScheduleConflictError):
        await scheduler.schedule_event(NAME, {"orderId": "o-1"}, due_at_utc=DUE + timedelta(seconds=1), idempotency_key="k")


# ---- status, cancel, reschedule -------------------------------------------------------------------------------------

async def test_status_never_contains_the_payload_and_unknown_is_none() -> None:
    scheduler, _ = await started()
    result = await scheduler.schedule_event(NAME, {"orderId": "secret"}, due_at_utc=DUE)
    info = await scheduler.get_status(result.id)
    assert info is not None and info.status is ScheduleStatus.SCHEDULED and info.due_at_utc == DUE and info.message_id == result.message_id
    assert "secret" not in repr(info)
    assert await scheduler.get_status("sch_" + "0" * 32) is None


async def test_cancel_outcomes() -> None:
    scheduler, fake = await started()
    a = await scheduler.schedule_event(NAME, {"orderId": "a"}, due_at_utc=DUE)
    assert await scheduler.cancel(a.id) is CancelOutcome.CANCELLED
    assert await scheduler.cancel(a.id) is CancelOutcome.ALREADY_CANCELLED
    b = await scheduler.schedule_event(NAME, {"orderId": "b"}, due_at_utc=DUE)
    fake.begin_dispatch(b.id)
    assert await scheduler.cancel(b.id) is CancelOutcome.TOO_LATE
    fake.complete_dispatch(b.id)
    assert await scheduler.cancel(b.id) is CancelOutcome.TOO_LATE
    assert await scheduler.cancel("missing") is CancelOutcome.NOT_FOUND


async def test_reschedule_outcomes() -> None:
    scheduler, fake = await started()
    a = await scheduler.schedule_event(NAME, {"orderId": "a"}, due_at_utc=DUE)
    later = DUE + timedelta(hours=1)
    moved = await scheduler.reschedule(a.id, later)
    assert moved.outcome is RescheduleOutcome.RESCHEDULED and moved.due_at_utc == later
    assert (await scheduler.get_status(a.id)).due_at_utc == later  # type: ignore[union-attr]
    with pytest.raises(ValueError):
        await scheduler.reschedule(a.id, datetime(2031, 1, 1))
    fake.begin_dispatch(a.id)
    assert (await scheduler.reschedule(a.id, later)).outcome is RescheduleOutcome.TOO_LATE
    c = await scheduler.schedule_event(NAME, {"orderId": "c"}, due_at_utc=DUE)
    await scheduler.cancel(c.id)
    assert (await scheduler.reschedule(c.id, later)).outcome is RescheduleOutcome.CANCELLED
    assert (await scheduler.reschedule("missing", later)).outcome is RescheduleOutcome.NOT_FOUND


async def test_status_tracks_dispatch_and_failure() -> None:
    scheduler, fake = await started()
    r = await scheduler.schedule_event(NAME, {"orderId": "a"}, due_at_utc=DUE)
    fake.begin_dispatch(r.id)
    fake.fail_dispatch(r.id, "broker nacked")
    info = await scheduler.get_status(r.id)
    assert info.status is ScheduleStatus.SCHEDULED and info.attempts == 1 and info.last_error == "broker nacked"  # type: ignore[union-attr]
    fake.begin_dispatch(r.id)
    fake.complete_dispatch(r.id)
    assert (await scheduler.get_status(r.id)).status is ScheduleStatus.DISPATCHED  # type: ignore[union-attr]
    r2 = await scheduler.schedule_event(NAME, {"orderId": "b"}, due_at_utc=DUE)
    fake.begin_dispatch(r2.id)
    fake.fail_dispatch(r2.id, "gave up", final=True)
    assert (await scheduler.get_status(r2.id)).status is ScheduleStatus.FAILED  # type: ignore[union-attr]


# ---- capabilities -------------------------------------------------------------------------------------------------

@pytest.mark.parametrize("caps,call,capability", [
    (dict(events=False), lambda s: s.schedule_event(NAME, {"orderId": "o"}, due_at_utc=DUE), "events"),
    (dict(commands=False), lambda s: s.schedule_command(NAME, "billing", {"orderId": "o"}, due_at_utc=DUE), "commands"),
    (dict(cancel=False), lambda s: s.cancel("sch_x"), "cancel"),
    (dict(reschedule=False), lambda s: s.reschedule("sch_x", DUE), "reschedule"),
    (dict(idempotent_create=False), lambda s: s.schedule_event(NAME, {"orderId": "o"}, due_at_utc=DUE, idempotency_key="k"), "idempotent"),
])
async def test_unsupported_operations_fail_clearly_and_change_nothing(caps: dict, call, capability: str) -> None:  # type: ignore[no-untyped-def]
    fake = FakeScheduleProvider(capabilities=SchedulerCapabilities("limited", **caps))
    scheduler, _ = await started(fake)
    with pytest.raises(SchedulerCapabilityError) as ex:
        await call(scheduler)
    assert ex.value.provider == "limited" and capability in ex.value.capability
    assert fake.requests == []


async def test_capabilities_are_exposed() -> None:
    scheduler, _ = make()
    assert scheduler.capabilities.provider == "fake" and scheduler.capabilities.durable is False


# ---- lifecycle ----------------------------------------------------------------------------------------------------

async def test_use_before_start_and_after_close_fails() -> None:
    scheduler, fake = make()
    with pytest.raises(SchedulerNotStartedError):
        await scheduler.schedule_event(NAME, {"orderId": "o"}, due_at_utc=DUE)
    await scheduler.start()
    await scheduler.close()
    await scheduler.close()   # idempotent
    assert fake.closed
    with pytest.raises(SchedulerClosedError):
        await scheduler.cancel("sch_x")
    with pytest.raises(SchedulerClosedError):
        await scheduler.start()


async def test_close_waits_for_in_flight_calls() -> None:
    gate = asyncio.Event()

    class Slow(FakeScheduleProvider):
        async def cancel(self, schedule_id):  # type: ignore[no-untyped-def]
            await gate.wait()
            return CancelOutcome.CANCELLED

    scheduler, slow = await started(Slow())
    call = asyncio.create_task(scheduler.cancel("sch_x"))
    await asyncio.sleep(0)
    closing = asyncio.create_task(scheduler.close())
    await asyncio.sleep(0.02)
    assert not closing.done() and not slow.closed          # still waiting for the in-flight cancel
    with pytest.raises(SchedulerClosedError):
        await scheduler.cancel("sch_y")                      # new calls are refused immediately
    gate.set()
    assert await call is CancelOutcome.CANCELLED
    await closing
    assert slow.closed


async def test_async_context_manager_starts_and_closes() -> None:
    scheduler, fake = make()
    async with scheduler as s:
        await s.schedule_event(NAME, {"orderId": "o"}, due_at_utc=DUE)
    assert fake.closed


async def test_start_without_a_registry_or_schema_names_the_missing_contract() -> None:
    scheduler = Scheduler(FakeScheduleProvider())
    scheduler.events(f"{NAME}:1.0")
    with pytest.raises(StartupError, match=NAME):
        await scheduler.start()


async def test_provider_outage_surfaces_as_unavailable_and_recovers() -> None:
    scheduler, fake = await started()
    fake.fail_next = SchedulerUnavailableError("backend down")
    with pytest.raises(SchedulerUnavailableError):
        await scheduler.schedule_event(NAME, {"orderId": "o"}, due_at_utc=DUE)
    assert fake.requests == []
    await scheduler.schedule_event(NAME, {"orderId": "o"}, due_at_utc=DUE)   # the next call works; nothing was half-created


# ---- provider substitution ------------------------------------------------------------------------------------------

async def test_a_custom_provider_is_substitutable_through_the_registry() -> None:
    class Recording(ScheduleProvider):
        def __init__(self, label: str) -> None:
            self.label, self.calls = label, []

        @property
        def capabilities(self) -> SchedulerCapabilities:
            return SchedulerCapabilities("recording", cancel=False, reschedule=False)

        async def create(self, request):  # type: ignore[no-untyped-def]
            self.calls.append(request)
            return await FakeScheduleProvider().create(request)

        async def get(self, schedule_id):  # type: ignore[no-untyped-def]
            return None

        async def cancel(self, schedule_id):  # type: ignore[no-untyped-def]
            raise AssertionError("never called: capability says no")

        async def reschedule(self, schedule_id, due_at_utc):  # type: ignore[no-untyped-def]
            raise AssertionError("never called: capability says no")

    register_provider("recording-test", Recording, replace_existing=True)
    provider = create_provider("recording-test", label="x")
    scheduler, _ = await started(provider)
    await scheduler.schedule_event(NAME, {"orderId": "o"}, due_at_utc=DUE)
    assert len(provider.calls) == 1                                    # type: ignore[attr-defined]
    with pytest.raises(SchedulerCapabilityError):
        await scheduler.cancel("sch_x")


def test_registry_rejects_duplicates_and_unknown_names() -> None:
    with pytest.raises(ValueError, match="already registered"):
        register_provider("fake", FakeScheduleProvider)
    with pytest.raises(ValueError, match="No scheduling provider"):
        create_provider("nope")
    assert isinstance(create_provider("fake"), FakeScheduleProvider)


def test_scheduler_requires_a_provider() -> None:
    with pytest.raises(TypeError):
        Scheduler(object())  # type: ignore[arg-type]


async def test_sub_millisecond_due_times_round_up_never_early() -> None:
    scheduler, fake = await started()
    due = datetime(2031, 1, 1, 0, 0, 0, 900, tzinfo=timezone.utc)
    r = await scheduler.schedule_event(NAME, {"orderId": "o"}, due_at_utc=due)
    assert r.due_at_utc == datetime(2031, 1, 1, 0, 0, 0, 1000, tzinfo=timezone.utc) and r.due_at_utc >= due
    assert format_instant(due) == "2031-01-01T00:00:00.001Z"


def test_parse_instant_rejects_non_ascii_digits() -> None:
    with pytest.raises(ValueError):
        parse_instant("٢٠٣٠-01-01T00:00:00Z")


async def test_concurrent_closes_both_wait_for_the_drain() -> None:
    gate = asyncio.Event()

    class Slow(FakeScheduleProvider):
        async def cancel(self, schedule_id):  # type: ignore[no-untyped-def]
            await gate.wait()
            return CancelOutcome.CANCELLED

    scheduler, slow = await started(Slow())
    call = asyncio.create_task(scheduler.cancel("sch_x"))
    await asyncio.sleep(0)
    a, b = asyncio.create_task(scheduler.close()), asyncio.create_task(scheduler.close())
    await asyncio.sleep(0.02)
    assert not a.done() and not b.done() and not slow.closed
    gate.set()
    await call
    await asyncio.gather(a, b)
    assert slow.closed


async def test_registry_body_missing_fields_is_reported_as_a_startup_problem() -> None:
    import httpx
    from polytransit.registry import RegistryClient  # noqa: F401  (client is built inside start())

    transport = httpx.MockTransport(lambda r: httpx.Response(200, json={"schemaType": "json-schema", "schemaVersion": "2020-12"}))
    original = httpx.AsyncClient
    httpx.AsyncClient = lambda **kw: original(transport=transport, **kw)  # type: ignore[misc,assignment]
    try:
        scheduler = Scheduler(FakeScheduleProvider(), registry_url="http://registry.test")
        scheduler.events(f"{NAME}:1.0")
        with pytest.raises(StartupError, match=NAME):
            await scheduler.start()
    finally:
        httpx.AsyncClient = original  # type: ignore[misc]
