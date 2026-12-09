"""PT-301: point-to-point commands to a named endpoint (docs/commands.md). Vectors need no broker; the live tests need the Compose stack."""
import asyncio
import json
import os
import uuid

import aio_pika
import httpx
import pytest

from conftest import CONFORMANCE
from polytransit import EndpointNotFoundError, Messaging, UnroutableMessageError, current_message, topology

ADDRESSING = json.loads((CONFORMANCE / "commands" / "addressing.json").read_text())["cases"]


@pytest.mark.parametrize("case", ADDRESSING, ids=lambda c: c["name"])
def test_addressing_vector(case):
    assert topology.valid_endpoint(case["endpoint"]) == case["valid"]
    if "queue" in case:
        assert topology.command_queue_name(case["endpoint"], case["contract"]) == case["queue"]


def test_a_trailing_newline_is_not_a_valid_endpoint():
    assert not topology.valid_endpoint("billing\n")
    assert not topology.valid_endpoint(None)


def test_a_contract_is_a_command_handler_or_an_event_consumer_not_both():
    m = Messaging("app", registry_url="http://x", amqp_url="amqp://x")
    m.consumes("a.b:1.0", lambda c: None)
    with pytest.raises(ValueError, match="event"):
        m.handles("a.b:1.0", lambda c: None)
    n = Messaging("app", registry_url="http://x", amqp_url="amqp://x")
    n.handles("a.b:1.0", lambda c: None)
    with pytest.raises(ValueError, match="command"):
        n.consumes("a.b:1.0", lambda c: None)


def test_handling_commands_needs_a_valid_application_name():
    m = Messaging("not valid", registry_url="http://x", amqp_url="amqp://x")
    with pytest.raises(ValueError, match="endpoint name"):
        m.handles("a.b:1.0", lambda c: None)


async def test_send_refuses_a_bad_endpoint_before_anything_else():
    m = Messaging("app", registry_url="http://x", amqp_url="amqp://x")
    with pytest.raises(ValueError, match="endpoint name"):
        await m.send("a.b", "bad endpoint", {})


# -- live ------------------------------------------------------------------------------------------------------------------
AMQP = os.environ.get("POLYTRANSIT_AMQP_URL")
REGISTRY = os.environ.get("POLYTRANSIT_REGISTRY_URL")
live = pytest.mark.skipif(not (AMQP and REGISTRY), reason="no RabbitMQ/registry configured")
SCHEMA = {"$schema": "https://json-schema.org/draft/2020-12/schema", "type": "object", "additionalProperties": False,
          "required": ["id"], "properties": {"id": {"type": "string", "format": "uuid"}}}


def _contract() -> str:
    name = "tests.cmd-" + uuid.uuid4().hex[:10]
    r = httpx.post(f"{REGISTRY}/contracts", json={"name": name, "version": "1.0", "schemaType": "json-schema",
                                                  "schemaVersion": "2020-12", "schema": SCHEMA})
    assert r.status_code in (200, 201), r.text
    return name


def _app(prefix: str) -> str:
    return f"{prefix}-{uuid.uuid4().hex[:8]}"


async def _until(cond, timeout=15.0) -> bool:
    end = asyncio.get_event_loop().time() + timeout
    while asyncio.get_event_loop().time() < end:
        if cond():
            return True
        await asyncio.sleep(0.05)
    return False


@live
async def test_a_command_goes_to_one_worker_and_not_to_event_subscribers():
    name, endpoint = _contract(), _app("billing")
    got: dict[str, list] = {"w1": [], "w2": [], "events": []}

    def worker(key):
        async def handle(ctx):
            got[key].append((ctx.message_id, ctx.correlation_id, ctx.source))
        return handle

    async def on_event(ctx):
        got["events"].append(ctx.message_id)

    w1 = Messaging(endpoint, registry_url=REGISTRY, amqp_url=AMQP)
    w2 = Messaging(endpoint, registry_url=REGISTRY, amqp_url=AMQP)   # a second worker of the same endpoint
    w1.handles(f"{name}:1.0", worker("w1"))
    w2.handles(f"{name}:1.0", worker("w2"))
    watcher = Messaging(_app("watcher"), registry_url=REGISTRY, amqp_url=AMQP)   # subscribes to the same contract as an event
    watcher.consumes(f"{name}:1.0", on_event)
    sender = Messaging(_app("sender"), registry_url=REGISTRY, amqp_url=AMQP)
    sender.sends(f"{name}:1.0")
    async with w1, w2, watcher, sender:
        ids = [await sender.send(name, endpoint, {"id": str(uuid.uuid4())}, correlation_id="order-42") for _ in range(10)]
        assert await _until(lambda: len(got["w1"]) + len(got["w2"]) >= 10)
        await asyncio.sleep(0.5)   # nothing more arrives: no duplicates, nothing for the event subscriber
    handled = [m for key in ("w1", "w2") for m, _, _ in got[key]]
    assert sorted(map(str, handled)) == sorted(map(str, ids))      # every command exactly once, across the two workers
    assert {c for key in ("w1", "w2") for _, c, _ in got[key]} == {"order-42"}
    assert {s for key in ("w1", "w2") for _, _, s in got[key]} == {sender.application_name}
    assert got["events"] == []                                      # separate subscribers are independent


@live
async def test_a_command_to_a_missing_endpoint_is_always_an_error():
    name = _contract()
    sender = Messaging(_app("sender"), registry_url=REGISTRY, amqp_url=AMQP)   # fail_on_unroutable is off, and still:
    sender.sends(f"{name}:1.0")
    async with sender:
        with pytest.raises(EndpointNotFoundError) as exc:
            await sender.send(name, "nobody-" + uuid.uuid4().hex[:8], {"id": str(uuid.uuid4())})
        assert isinstance(exc.value, UnroutableMessageError)
        assert "does not exist" in str(exc.value)


@live
async def test_command_headers_and_the_wire_envelope():
    name, endpoint = _contract(), _app("billing")
    got: list = []

    async def on_command(ctx):
        got.append(ctx)

    handler_started = Messaging(endpoint, registry_url=REGISTRY, amqp_url=AMQP)
    handler_started.handles(f"{name}:1.0", on_command)
    sender = Messaging(_app("sender"), registry_url=REGISTRY, amqp_url=AMQP)
    sender.sends(f"{name}:1.0")
    conn = await aio_pika.connect_robust(AMQP)
    try:
        async with handler_started:
            # Take the command off the queue ourselves to read the headers: stop the real consumer's interest by sending to a queue
            # we create for a different endpoint name.
            ch = await conn.channel()
            other = _app("raw")
            q = await ch.declare_queue(f"{other}.{name}._command", durable=True)
            async with sender:
                mid = await sender.send(name, other, {"id": str(uuid.uuid4())})
            m = await q.get(timeout=10)
            await m.ack()
            await asyncio.sleep(0.5)
            assert got == []   # the live handler's endpoint was not the addressee
    finally:
        await conn.close()
    assert m.headers["x-message-kind"] == "command" and m.headers["x-endpoint"] == other
    assert m.headers["x-message-id"] == str(mid) and m.delivery_mode.value == 2
    env = json.loads(m.body)
    assert env["messageType"] == name and env["source"] == sender.application_name


@live
async def test_a_handler_that_publishes_inherits_the_command_as_its_cause():
    name, endpoint, other = _contract(), _app("billing"), _app("audit")
    seen = []

    async def handle(ctx):
        seen.append((current_message(), ctx.correlation_id))
        await app.send(name, other, {"id": str(uuid.uuid4())})   # a command sent while handling one is caused by it

    app = Messaging(endpoint, registry_url=REGISTRY, amqp_url=AMQP)
    app.handles(f"{name}:1.0", handle)
    app.sends(f"{name}:1.0")
    got = []
    audit = Messaging(other, registry_url=REGISTRY, amqp_url=AMQP)
    audit.handles(f"{name}:1.0", lambda ctx: got.append((ctx.correlation_id, ctx.causation_id)) or asyncio.sleep(0))
    sender = Messaging(_app("sender"), registry_url=REGISTRY, amqp_url=AMQP)
    sender.sends(f"{name}:1.0")
    async with audit, app, sender:
        first = await sender.send(name, endpoint, {"id": str(uuid.uuid4())}, correlation_id="order-42")
        assert await _until(lambda: len(got) == 1)
    assert got == [("order-42", str(first))]


@live
async def test_a_failing_command_handler_ends_in_the_command_error_queue():
    name, endpoint = _contract(), _app("billing")
    calls = []

    async def handle(ctx):
        calls.append(ctx.message_id)
        raise RuntimeError("boom")

    worker = Messaging(endpoint, registry_url=REGISTRY, amqp_url=AMQP, max_consumer_attempts=2, retry_initial_delay=0)
    worker.handles(f"{name}:1.0", handle)
    sender = Messaging(_app("sender"), registry_url=REGISTRY, amqp_url=AMQP)
    sender.sends(f"{name}:1.0")
    conn = await aio_pika.connect_robust(AMQP)
    try:
        async with worker, sender:
            mid = await sender.send(name, endpoint, {"id": str(uuid.uuid4())})
            assert await _until(lambda: len(calls) == 2)
            ch = await conn.channel()
            q = await ch.declare_queue(f"{endpoint}.{name}._command._error", durable=True)
            m = None
            for _ in range(100):
                m = await q.get(fail=False)
                if m:
                    break
                await asyncio.sleep(0.1)
    finally:
        await conn.close()
    assert m is not None and m.headers["x-message-id"] == str(mid) and m.headers["x-original-queue"] == f"{endpoint}.{name}._command"
