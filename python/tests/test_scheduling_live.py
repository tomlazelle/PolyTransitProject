"""End to end against a running stack: the scheduling gateway (any backend), PostgreSQL, RabbitMQ and the Contract Registry.

    POLYTRANSIT_GATEWAY_BACKEND=postgres|hangfire|quartz docker compose --profile gateway up -d --build --wait
    POLYTRANSIT_SCHEDULING_GATEWAY_URL=http://localhost:5052 POLYTRANSIT_AMQP_URL=amqp://guest:guest@localhost/ \
      POLYTRANSIT_REGISTRY_URL=http://localhost:5050 pytest tests/test_scheduling_live.py

Set POLYTRANSIT_SCHEDULING_COMPOSE=1 as well to run the restart and broker-outage tests, which stop and start the compose services.
POLYTRANSIT_SCHEDULING_PROVIDER=native|hangfire|quartz names the backend the gateway runs (default native).
Without the variables these tests are skipped.
"""
import asyncio
import os
import subprocess
import uuid
from datetime import datetime, timedelta, timezone

import pytest

from conftest import ROOT
from polytransit import (
    CancelOutcome, ContractValidationError, CreateOutcome, Messaging, RescheduleOutcome, ScheduleConflictError, ScheduleStatus, Scheduler,
    create_provider,
)

GATEWAY = os.environ.get("POLYTRANSIT_SCHEDULING_GATEWAY_URL")
AMQP = os.environ.get("POLYTRANSIT_AMQP_URL")
REGISTRY = os.environ.get("POLYTRANSIT_REGISTRY_URL")
TOKEN = os.environ.get("POLYTRANSIT_SCHEDULING_TOKEN")
PROVIDER = os.environ.get("POLYTRANSIT_SCHEDULING_PROVIDER", "native")      # native | hangfire | quartz: the gateway's backend, by the name this SDK registers
BACKEND_NAME = {"native": "native-postgres", "hangfire": "hangfire", "quartz": "quartz"}
COMPOSE = os.environ.get("POLYTRANSIT_SCHEDULING_COMPOSE") == "1"
pytestmark = pytest.mark.skipif(not (GATEWAY and AMQP and REGISTRY), reason="no scheduling gateway / RabbitMQ / registry configured")

CANCELLED = "orders.order-cancelled:1.0"


def _order() -> dict:
    return {"orderId": str(uuid.uuid4()), "reason": "payment window expired", "cancelledAt": "2031-01-01T00:00:00Z"}


def _scheduler() -> Scheduler:
    s = Scheduler(create_provider(PROVIDER, base_url=GATEWAY, token=TOKEN), registry_url=REGISTRY)   # contracts validated here AND by the gateway
    s.events(CANCELLED)
    return s


async def _consumer(got: list) -> Messaging:
    m = Messaging("pytest-sched-" + uuid.uuid4().hex[:8], registry_url=REGISTRY, amqp_url=AMQP)

    async def handler(ctx):
        got.append(ctx)

    m.consumes(CANCELLED, handler)
    await m.start()          # the queue must exist before the dispatch, or the broker drops the event
    return m


async def _until(predicate, timeout: float) -> bool:
    end = asyncio.get_running_loop().time() + timeout
    while asyncio.get_running_loop().time() < end:
        if predicate():
            return True
        await asyncio.sleep(0.2)
    return False


def _compose(*args: str) -> None:
    subprocess.run(["docker", "compose", "--profile", "gateway", *args], cwd=ROOT, check=True, capture_output=True, timeout=180)


async def test_capabilities_and_a_scheduled_event_is_delivered_with_the_scheduled_message_id() -> None:
    got: list = []
    consumer = await _consumer(got)
    try:
        async with _scheduler() as s:
            assert s.capabilities.provider == BACKEND_NAME[PROVIDER]
            assert s.capabilities.cancel and s.capabilities.reschedule and s.capabilities.idempotent_create and s.capabilities.durable
            payload = _order()
            result = await s.schedule_event("orders.order-cancelled", payload, due_at_utc=datetime.now(timezone.utc) + timedelta(seconds=3),
                                            idempotency_key=str(uuid.uuid4()), correlation_id="corr-1")
            assert result.outcome is CreateOutcome.CREATED and result.status is ScheduleStatus.SCHEDULED
            assert not got                                            # accepted is not delivered
            assert await _until(lambda: got, 30)
            ctx = got[0]
            assert ctx.payload == payload and ctx.message_id == result.message_id and ctx.correlation_id == "corr-1"
            assert await _until_status(s, result.id, ScheduleStatus.DISPATCHED, 15)
    finally:
        await consumer.stop()


async def test_a_schedule_that_is_already_late_is_delivered_at_once_and_reports_when() -> None:
    """A due time already in the past (a misfire, or a producer clock skew): never dropped, dispatched as soon as possible, and the status shows the lateness."""
    got: list = []
    consumer = await _consumer(got)
    try:
        async with _scheduler() as s:
            due = datetime.now(timezone.utc) - timedelta(seconds=30)
            result = await s.schedule_event("orders.order-cancelled", _order(), due_at_utc=due)
            assert await _until(lambda: got, 30) and got[0].message_id == result.message_id
            assert await _until_status(s, result.id, ScheduleStatus.DISPATCHED, 15)
            info = await s.get_status(result.id)
            assert info.dispatched_at_utc is not None and info.dispatched_at_utc >= info.due_at_utc
    finally:
        await consumer.stop()


async def _until_status(s: Scheduler, schedule_id: str, status: ScheduleStatus, timeout: float) -> bool:
    end = asyncio.get_running_loop().time() + timeout
    while asyncio.get_running_loop().time() < end:
        info = await s.get_status(schedule_id)
        if info and info.status is status:
            return True
        await asyncio.sleep(0.3)
    return False


async def test_idempotency_status_reschedule_cancel_and_validation_against_the_real_gateway() -> None:
    async with _scheduler() as s:
        due = datetime.now(timezone.utc) + timedelta(hours=1)
        key = str(uuid.uuid4())
        payload = _order()
        first = await s.schedule_event("orders.order-cancelled", payload, due_at_utc=due, idempotency_key=key)
        again = await s.schedule_event("orders.order-cancelled", payload, due_at_utc=due, idempotency_key=key)
        assert again.outcome is CreateOutcome.ALREADY_EXISTS and again.id == first.id and again.message_id == first.message_id
        with pytest.raises(ScheduleConflictError):
            await s.schedule_event("orders.order-cancelled", _order(), due_at_utc=due, idempotency_key=key)

        info = await s.get_status(first.id)
        assert info.status is ScheduleStatus.SCHEDULED and abs((info.due_at_utc - due).total_seconds()) < 0.002 and info.message_id == first.message_id

        later = due + timedelta(minutes=10)
        moved = await s.reschedule(first.id, later)
        assert moved.outcome is RescheduleOutcome.RESCHEDULED and abs((moved.due_at_utc - later).total_seconds()) < 0.002
        assert (await s.get_status(first.id)).message_id == first.message_id

        assert await s.cancel(first.id) is CancelOutcome.CANCELLED
        assert await s.cancel(first.id) is CancelOutcome.ALREADY_CANCELLED
        assert (await s.reschedule(first.id, later)).outcome is RescheduleOutcome.CANCELLED
        assert await s.cancel("sch_" + "0" * 32) is CancelOutcome.NOT_FOUND
        assert await s.get_status("sch_" + "0" * 32) is None

        with pytest.raises(ContractValidationError):                                 # refused locally, before any request
            await s.schedule_event("orders.order-cancelled", {**_order(), "reason": ""}, due_at_utc=due)


async def test_a_retry_after_a_lost_response_with_the_same_key_finds_the_same_schedule() -> None:
    """The client cannot know whether a timed-out create was applied (maybe_applied); the key makes the retry safe."""
    import httpx
    from polytransit import SchedulerUnavailableError

    key, due, payload = str(uuid.uuid4()), datetime.now(timezone.utc) + timedelta(hours=1), _order()
    s = _scheduler()
    async with s:
        provider = s._provider
        real = provider._client
        lose = {"on": True}

        class LoseResponse(httpx.AsyncBaseTransport):
            async def handle_async_request(self, request):
                response = await real._transport.handle_async_request(request)    # the gateway applies it...
                if lose["on"] and request.method == "POST":
                    lose["on"] = False
                    raise httpx.ReadTimeout("response lost", request=request)       # ...but the answer never arrives
                return response

        provider._client = httpx.AsyncClient(base_url=GATEWAY, transport=LoseResponse(), headers=real.headers)
        with pytest.raises(SchedulerUnavailableError) as ex:
            await s.schedule_event("orders.order-cancelled", payload, due_at_utc=due, idempotency_key=key)
        assert ex.value.maybe_applied
        retried = await s.schedule_event("orders.order-cancelled", payload, due_at_utc=due, idempotency_key=key)
        assert retried.outcome is CreateOutcome.ALREADY_EXISTS
        assert await s.cancel(retried.id) is CancelOutcome.CANCELLED


async def test_the_gateway_validates_even_when_the_client_does_not() -> None:
    s = Scheduler(create_provider(PROVIDER, base_url=GATEWAY, token=TOKEN))
    s.events(CANCELLED, validate=False)
    async with s:
        with pytest.raises(ContractValidationError) as ex:
            await s.schedule_event("orders.order-cancelled", {**_order(), "reason": ""}, due_at_utc=datetime.now(timezone.utc) + timedelta(hours=1))
        assert any("reason" in e.path for e in ex.value.errors)


@pytest.mark.skipif(not COMPOSE, reason="set POLYTRANSIT_SCHEDULING_COMPOSE=1 to restart services")
async def test_a_schedule_survives_a_gateway_restart() -> None:
    got: list = []
    consumer = await _consumer(got)
    try:
        async with _scheduler() as s:
            result = await s.schedule_event("orders.order-cancelled", _order(), due_at_utc=datetime.now(timezone.utc) + timedelta(seconds=25))
        _compose("restart", "scheduling-gateway")
        assert await _until(lambda: got, 90)
        assert got[0].message_id == result.message_id
    finally:
        await consumer.stop()


@pytest.mark.skipif(not COMPOSE, reason="set POLYTRANSIT_SCHEDULING_COMPOSE=1 to stop the broker")
async def test_a_schedule_due_during_a_broker_outage_is_delivered_after_it() -> None:
    got: list = []
    consumer = await _consumer(got)
    try:
        async with _scheduler() as s:
            result = await s.schedule_event("orders.order-cancelled", _order(), due_at_utc=datetime.now(timezone.utc) + timedelta(seconds=8))
            _compose("stop", "rabbitmq")
            try:
                await asyncio.sleep(14)                                    # the due time passes with no broker
                info = await s.get_status(result.id)                     # the gateway and the stored schedule are still there
                assert info is not None and info.status is not ScheduleStatus.DISPATCHED
            finally:
                _compose("start", "rabbitmq")
            assert await _until(lambda: got, 120)
            assert got[0].message_id == result.message_id
            assert await _until_status(s, result.id, ScheduleStatus.DISPATCHED, 60)
    finally:
        await consumer.stop()
