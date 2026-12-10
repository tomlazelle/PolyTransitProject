"""Tiny CLI used by the cross-language interop matrix (interop/run.py).

  interop.py consume <application-name>   prints READY, then one 'RECEIVED <contract> <orderId> <source>' per message
  interop.py produce <source-name>        publishes one order-submitted and one order-cancelled, prints the order id
  interop.py send <source-name> <endpoint> <order-id>   sends one orders.cancel-order command to the endpoint, prints {"orderId"} or {"error"}
  interop.py respond <application-name>   env REQ_CONTRACT/RESP_CONTRACT (name:version); prints READY, answers {"n":N} with {"doubled":2N}
  interop.py request <source-name> <endpoint>   sends {"n":21}; prints RESPONSE <json> | FAILED <code> | TIMEOUT | ENDPOINT-NOT-FOUND
  interop.py relay <application-name>     prints READY; for every order-submitted publishes an order-cancelled from inside the
                                          handler and prints this SDK's spans as 'SPAN <json>' lines (the trace proof)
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
CANCEL_ORDER = "orders.cancel-order:1.0"   # used as a command


async def consume(app: str) -> None:
    m = Messaging(app, registry_url=REGISTRY, amqp_url=AMQP)

    async def on(ctx):
        print("RECEIVED", ctx.contract.name, ctx.payload["orderId"], ctx.source, flush=True)

    async def on_command(ctx):
        print("COMMAND", ctx.payload["orderId"], ctx.source, flush=True)

    m.consumes(SUBMITTED, on)
    m.consumes(CANCELLED, on)
    m.handles(CANCEL_ORDER, on_command)
    async with m:
        print("READY", flush=True)
        await asyncio.Event().wait()


async def send(source: str, endpoint: str, order_id: str) -> None:
    from polytransit import EndpointNotFoundError

    m = Messaging(source, registry_url=REGISTRY, amqp_url=AMQP)
    m.sends(CANCEL_ORDER)
    async with m:
        try:
            await m.send("orders.cancel-order", endpoint, {"orderId": order_id, "reason": "interop"})
            print(json.dumps({"orderId": order_id}), flush=True)
        except EndpointNotFoundError:
            print(json.dumps({"error": "EndpointNotFound"}), flush=True)


async def respond(app: str) -> None:
    m = Messaging(app, registry_url=REGISTRY, amqp_url=AMQP)

    async def on(ctx):
        return {"doubled": ctx.payload["n"] * 2}

    m.responds(os.environ["REQ_CONTRACT"], os.environ["RESP_CONTRACT"], on)
    async with m:
        print("READY", flush=True)
        await asyncio.Event().wait()


async def request(source: str, endpoint: str) -> None:
    from polytransit import EndpointNotFoundError, RequestFailedError, RequestTimeoutError

    m = Messaging(source, registry_url=REGISTRY, amqp_url=AMQP)
    m.requests(os.environ["REQ_CONTRACT"], os.environ["RESP_CONTRACT"])
    async with m:
        try:
            print("RESPONSE", json.dumps(await m.request(os.environ["REQ_CONTRACT"].split(":")[0], endpoint, {"n": 21}, timeout=20)), flush=True)
        except RequestTimeoutError:
            print("TIMEOUT", flush=True)
        except RequestFailedError as ex:
            print("FAILED", ex.code, flush=True)
        except EndpointNotFoundError:
            print("ENDPOINT-NOT-FOUND", flush=True)


async def relay(app: str) -> None:
    from opentelemetry import trace
    from opentelemetry.sdk.trace import TracerProvider
    from opentelemetry.sdk.trace.export import SimpleSpanProcessor, SpanExporter, SpanExportResult

    class PrintSpans(SpanExporter):
        def export(self, spans):
            for s in spans:
                if s.instrumentation_scope.name != "polytransit":
                    continue
                a = s.attributes or {}
                print("SPAN", json.dumps({
                    "sdk": "python", "kind": s.kind.name.lower(), "name": s.name, "trace": format(s.context.trace_id, "032x"),
                    "span": format(s.context.span_id, "016x"), "parent": format(s.parent.span_id, "016x") if s.parent else None,
                    "message": a.get("messaging.message.id"), "correlation": a.get("messaging.message.conversation_id"),
                    "causation": a.get("polytransit.message.causation_id")}), flush=True)
            return SpanExportResult.SUCCESS

    provider = TracerProvider()
    provider.add_span_processor(SimpleSpanProcessor(PrintSpans()))
    trace.set_tracer_provider(provider)

    m = Messaging(app, registry_url=REGISTRY, amqp_url=AMQP)
    m.publishes(CANCELLED)

    async def on(ctx):   # no correlation or causation passed: they come from the message being handled
        await m.publish("orders.order-cancelled", {"orderId": ctx.payload["orderId"], "reason": "relay", "cancelledAt": "2026-10-02T21:00:00Z"})

    m.consumes(SUBMITTED, on)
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
    if mode == "request":
        asyncio.run(request(name, sys.argv[3]))
    elif mode == "send":
        asyncio.run(send(name, sys.argv[3], sys.argv[4]))
    else:
        asyncio.run({"consume": consume, "relay": relay, "respond": respond}.get(mode, produce)(name))
