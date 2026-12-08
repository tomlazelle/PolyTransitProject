"""Tiny CLI used by the cross-language interop matrix (interop/run.py).

  interop.py consume <application-name>   prints READY, then one 'RECEIVED <contract> <orderId> <source>' per message
  interop.py produce <source-name>        publishes one order-submitted and one order-cancelled, prints the order id
"""
import asyncio
import json
import os
import sys
import uuid

from polytransit import Messaging

REGISTRY = os.environ.get("POLYTRANSIT_REGISTRY_URL", "http://localhost:5050")
AMQP = os.environ.get("POLYTRANSIT_AMQP_URL", "amqp://guest:guest@localhost:5672/")
SUBMITTED, CANCELLED = "orders.order-submitted:1.0", "orders.order-cancelled:1.0"


async def consume(app: str) -> None:
    m = Messaging(app, registry_url=REGISTRY, amqp_url=AMQP)

    async def on(ctx):
        print("RECEIVED", ctx.contract.name, ctx.payload["orderId"], ctx.source, flush=True)

    m.consumes(SUBMITTED, on)
    m.consumes(CANCELLED, on)
    async with m:
        print("READY", flush=True)
        await asyncio.Event().wait()


async def produce(source: str) -> None:
    m = Messaging(source, registry_url=REGISTRY, amqp_url=AMQP)
    m.publishes(SUBMITTED)
    m.publishes(CANCELLED)
    order_id = str(uuid.uuid4())
    async with m:
        await m.publish("orders.order-submitted", {"orderId": order_id, "total": 19.99, "submittedAt": "2026-10-02T20:30:00Z"})
        await m.publish("orders.order-cancelled", {"orderId": order_id, "reason": "interop", "cancelledAt": "2026-10-02T21:00:00Z"})
    print(json.dumps({"orderId": order_id}), flush=True)


if __name__ == "__main__":
    mode, name = sys.argv[1], sys.argv[2]
    asyncio.run(consume(name) if mode == "consume" else produce(name))
