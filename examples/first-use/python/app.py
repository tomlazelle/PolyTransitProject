"""First-use sample: a validated publish and consume with the published polytransit package.

Needs the shared first-use fixture (RabbitMQ and the Contract Registry); REGISTRY_URL and AMQP_URL point at it.
"""
import asyncio
import os
import sys
import uuid
from datetime import datetime, timezone

from polytransit import ContractValidationError, Messaging

REGISTRY_URL = os.environ.get("REGISTRY_URL", "http://127.0.0.1:5050")
AMQP_URL = os.environ.get("AMQP_URL", "amqp://guest:guest@127.0.0.1:5672/")


async def main() -> int:
    consumed: dict[str, dict] = {}

    async def on_order(ctx):
        consumed[ctx.payload["orderId"]] = ctx.payload

    consumer = Messaging("first-use-python-consumer", registry_url=REGISTRY_URL, amqp_url=AMQP_URL)
    consumer.consumes("orders.order-submitted:1.0", on_order)
    producer = Messaging("first-use-python-producer", registry_url=REGISTRY_URL, amqp_url=AMQP_URL)
    producer.publishes("orders.order-submitted:1.0")

    failed = False
    async with consumer, producer:
        # 1. A valid message. publish() returns once the BROKER has confirmed it, which is not the same as "a consumer processed it".
        order_id = str(uuid.uuid4())
        await producer.publish("orders.order-submitted", {"orderId": order_id, "total": 42.5, "submittedAt": datetime.now(timezone.utc).isoformat()})
        print(f"PUBLISHED order {order_id} (the broker confirmed the publish)")

        for _ in range(300):  # up to 30 s
            if order_id in consumed:
                break
            await asyncio.sleep(0.1)
        if order_id in consumed:
            print(f"CONSUMED order {order_id} (the consumer processed it)")
        else:
            print("FAIL: the consumer did not process the message")
            failed = True

        # 2. A message that breaks the contract is refused BEFORE anything is sent.
        try:
            await producer.publish("orders.order-submitted", {"orderId": "not-a-uuid", "total": -5, "submittedAt": "nope"})
            print("FAIL: an invalid message was accepted")
            failed = True
        except ContractValidationError as e:  # only the contract refusal counts; a transport error must fail the run
            print(f"REFUSED invalid message before sending: {type(e).__name__}")
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(asyncio.run(main()))
