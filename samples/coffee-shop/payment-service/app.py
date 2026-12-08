"""Payment service (Python SDK): takes the money for every placed order.

Consumes  coffee.order-placed
Publishes coffee.payment-captured | coffee.payment-declined
A payment is declined for the token "tok_declined" or when the total is over 100.
"""
import asyncio
import logging
import os
import signal
import uuid
from datetime import datetime, timezone

from polytransit import Messaging

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
log = logging.getLogger("payment-service")

REGISTRY = os.environ.get("POLYTRANSIT_REGISTRY_URL", "http://localhost:5050")
AMQP = os.environ.get("POLYTRANSIT_AMQP_URL", "amqp://guest:guest@localhost:5672/")
DECLINE_OVER = 100


def now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")


async def main() -> None:
    m = Messaging("payment-service", registry_url=REGISTRY, amqp_url=AMQP, startup_retry_timeout=60)
    m.publishes("coffee.payment-captured:1.0")
    m.publishes("coffee.payment-declined:1.0")

    async def on_order_placed(ctx) -> None:
        order = ctx.payload
        order_id, total = order["orderId"], order["total"]
        await asyncio.sleep(0.3)  # talking to the "card processor"
        if order["paymentToken"] == "tok_declined" or total > DECLINE_OVER:
            reason = "card declined" if order["paymentToken"] == "tok_declined" else f"total over {DECLINE_OVER} needs manager approval"
            log.info("Order %s declined: %s", order_id, reason)
            await m.publish("coffee.payment-declined", {"orderId": order_id, "reason": reason, "declinedAt": now()},
                            causation_id=str(ctx.message_id))
            return
        log.info("Order %s paid: %.2f from %s", order_id, total, order["customerName"])
        await m.publish("coffee.payment-captured",
                        {"orderId": order_id, "paymentId": str(uuid.uuid4()), "amount": total, "capturedAt": now()},
                        causation_id=str(ctx.message_id))

    m.consumes("coffee.order-placed:1.0", on_order_placed)

    stop = asyncio.Event()
    for sig in (signal.SIGINT, signal.SIGTERM):
        asyncio.get_running_loop().add_signal_handler(sig, stop.set)
    async with m:
        log.info("payment-service ready")
        await stop.wait()


if __name__ == "__main__":
    asyncio.run(main())
