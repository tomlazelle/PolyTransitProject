"""Scheduling through the PolyTransit scheduling gateway (PT-621 native PostgreSQL scheduler; the same client serves Hangfire and Quartz).

    POLYTRANSIT_GATEWAY_BACKEND=postgres docker compose --profile gateway up -d --build --wait
    python examples/scheduling_gateway.py

The gateway listens on http://localhost:5052 (auth disabled in the compose file; a real deployment passes token=...). 202 means durable, not delivered:
the message is published, once the due time passes, by the gateway's dispatcher, at-least-once with the message id returned here.
"""
import asyncio
import os
import uuid
from datetime import datetime, timedelta, timezone

from polytransit import Messaging, Scheduler, create_provider

GATEWAY = os.environ.get("POLYTRANSIT_SCHEDULING_GATEWAY_URL", "http://localhost:5052")
REGISTRY = os.environ.get("POLYTRANSIT_REGISTRY_URL", "http://localhost:5050")
AMQP = os.environ.get("POLYTRANSIT_AMQP_URL", "amqp://guest:guest@localhost/")


async def main() -> None:
    received: list = []

    async def on_cancelled(ctx):
        received.append(ctx)
        print("delivered:", ctx.payload["orderId"], "message", ctx.message_id)

    consumer = Messaging("py-sched-demo", registry_url=REGISTRY, amqp_url=AMQP)
    consumer.consumes("orders.order-cancelled:1.0", on_cancelled)

    scheduler = Scheduler(create_provider("native", base_url=GATEWAY, token=os.environ.get("POLYTRANSIT_SCHEDULING_TOKEN")), registry_url=REGISTRY)
    scheduler.events("orders.order-cancelled:1.0")

    async with consumer, scheduler:
        order = str(uuid.uuid4())
        due = datetime.now(timezone.utc) + timedelta(seconds=5)
        result = await scheduler.schedule_event(
            "orders.order-cancelled", {"orderId": order, "reason": "payment window expired", "cancelledAt": "2030-01-01T00:00:00Z"},
            due_at_utc=due, idempotency_key=f"expire:{order}")
        print("scheduled:", result.id, result.outcome.value, "message", result.message_id)
        for _ in range(60):
            if received:
                break
            await asyncio.sleep(0.5)
        print("status:", (await scheduler.get_status(result.id)).status.value)


asyncio.run(main())
