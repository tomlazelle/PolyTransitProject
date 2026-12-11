"""Scheduling with the in-memory provider (PT-620): the whole API and every outcome, with no broker, registry or database.

    python examples/scheduling_fake.py

Swap FakeScheduleProvider for a real provider (the HTTP scheduling gateway, PT-621..623) and the application code below does not change.
"""
import asyncio
from datetime import datetime, timedelta, timezone

from polytransit import FakeScheduleProvider, Scheduler

SCHEMA = {"type": "object", "required": ["orderId"], "properties": {"orderId": {"type": "string"}}, "additionalProperties": False}


async def main() -> None:
    provider = FakeScheduleProvider()
    scheduler = Scheduler(provider, schemas={"orders.order-cancelled:1.0": SCHEMA})   # real apps: registry_url="http://registry:5050"
    scheduler.events("orders.order-cancelled:1.0")

    async with scheduler:
        due = datetime.now(timezone.utc) + timedelta(minutes=30)               # always a UTC instant; naive datetimes are refused
        first = await scheduler.schedule_event("orders.order-cancelled", {"orderId": "o-1"}, due_at_utc=due, idempotency_key="cancel-o-1")
        again = await scheduler.schedule_event("orders.order-cancelled", {"orderId": "o-1"}, due_at_utc=due, idempotency_key="cancel-o-1")
        print("create:", first.outcome.value, "| retry with the same key:", again.outcome.value, "| same schedule:", first.id == again.id)

        moved = await scheduler.reschedule(first.id, due + timedelta(minutes=5))
        print("reschedule:", moved.outcome.value, moved.due_at_utc)

        provider.begin_dispatch(first.id)                                      # what a backend worker does when the time comes
        print("cancel while dispatching:", (await scheduler.cancel(first.id)).value)   # tooLate: it may already be delivered
        provider.complete_dispatch(first.id)
        print("status:", (await scheduler.get_status(first.id)).status.value)  # dispatched = the broker confirmed the publish


asyncio.run(main())
