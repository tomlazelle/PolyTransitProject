"""PT-302: request/response (docs/request-response.md). Vectors need no broker; the live tests need the Compose stack."""
import asyncio
import json
import os
import uuid

import aio_pika
import httpx
import pytest

from conftest import CONFORMANCE
from polytransit import (
    InvalidResponseError, Messaging, RequestFailedError, RequestFailure, RequestTimeoutError, EndpointNotFoundError, topology,
)

VECTORS = json.loads((CONFORMANCE / "requests" / "reply-address.json").read_text())


@pytest.mark.parametrize("case", VECTORS["reply_queue"], ids=lambda c: c["application"])
def test_reply_queue_vector(case):
    assert topology.reply_queue_name(case["application"], case["id"]) == case["queue"]


@pytest.mark.parametrize("case", VECTORS["accept"], ids=lambda c: c["name"])
def test_reply_address_vector(case):
    assert topology.valid_reply_address(case["address"]) == case["accept"]


@pytest.mark.parametrize("code", ["handler-failed", "invalid-request", "Bad", "1x", "", "a" * 65, "has space"])
def test_unusable_failure_codes(code):
    with pytest.raises(ValueError):
        RequestFailure(code)


FAILURE_TEXT = json.loads((CONFORMANCE / "requests" / "failure-message.json").read_text())["cases"]


@pytest.mark.parametrize("case", FAILURE_TEXT, ids=lambda c: c["name"])
def test_failure_message_length_vector(case):
    text = case["unit"] * case["length"]
    if case["valid"]:
        assert RequestFailure("some-code", text).reason == (text or "some-code")
    else:
        with pytest.raises(ValueError):
            RequestFailure("some-code", text)


def test_failure_code_and_message():
    f = RequestFailure("order-not-found", "no such order")
    assert (f.code, f.reason) == ("order-not-found", "no such order")
    assert RequestFailure("nope").reason == "nope"


def test_a_request_and_its_response_are_different_contracts():
    m = Messaging("app", registry_url="http://x", amqp_url="amqp://x")
    with pytest.raises(ValueError, match="different"):
        m.requests("a.b:1.0", "a.b:1.0")
    with pytest.raises(ValueError, match="different"):
        m.responds("a.b:1.0", "a.b:1.0", lambda c: None)


def test_a_request_handler_is_a_command_handler_so_not_an_event_consumer():
    m = Messaging("app", registry_url="http://x", amqp_url="amqp://x")
    m.consumes("a.req:1.0", lambda c: None)
    with pytest.raises(ValueError, match="event"):
        m.responds("a.req:1.0", "a.resp:1.0", lambda c: None)


async def test_request_validates_before_sending():
    m = Messaging("app", registry_url="http://x", amqp_url="amqp://x")
    m.requests("a.req:1.0", "a.resp:1.0")
    with pytest.raises(ValueError, match="endpoint name"):
        await m.request("a.req", "bad endpoint", {})
    with pytest.raises(ValueError, match="timeout"):
        await m.request("a.req", "ok", {}, timeout=0)
    with pytest.raises(ValueError, match="not declared"):
        await m.request("other", "ok", {})


# -- live ------------------------------------------------------------------------------------------------------------------
AMQP = os.environ.get("POLYTRANSIT_AMQP_URL")
REGISTRY = os.environ.get("POLYTRANSIT_REGISTRY_URL")
live = pytest.mark.skipif(not (AMQP and REGISTRY), reason="no RabbitMQ/registry configured")
REQ_SCHEMA = {"$schema": "https://json-schema.org/draft/2020-12/schema", "type": "object", "additionalProperties": False,
              "required": ["n"], "properties": {"n": {"type": "integer"}}}
RESP_SCHEMA = {"$schema": "https://json-schema.org/draft/2020-12/schema", "type": "object", "additionalProperties": False,
               "required": ["doubled"], "properties": {"doubled": {"type": "integer"}}}


def _register(prefix: str, schema: dict) -> str:
    name = f"tests.{prefix}-" + uuid.uuid4().hex[:10]
    r = httpx.post(f"{REGISTRY}/contracts", json={"name": name, "version": "1.0", "schemaType": "json-schema",
                                                  "schemaVersion": "2020-12", "schema": schema})
    assert r.status_code in (200, 201), r.text
    return name


def _app(prefix: str) -> str:
    return f"{prefix}-{uuid.uuid4().hex[:8]}"


def _pair() -> tuple[str, str]:
    return _register("req", REQ_SCHEMA), _register("resp", RESP_SCHEMA)


def _client(app: str, **kw) -> Messaging:
    return Messaging(app, registry_url=REGISTRY, amqp_url=AMQP, **kw)


@live
async def test_a_request_gets_its_typed_response():
    req, resp = _pair()
    server, caller = _app("server"), _client(_app("caller"))
    s = _client(server)
    seen = {}

    async def handle(ctx):
        seen["headers"], seen["correlation"] = dict(ctx.headers), ctx.correlation_id
        return {"doubled": ctx.payload["n"] * 2}

    s.responds(f"{req}:1.0", f"{resp}:1.0", handle)
    caller.requests(f"{req}:1.0", f"{resp}:1.0")
    async with s, caller:
        got = await caller.request(req, server, {"n": 21}, correlation_id="order-42")
    assert got == {"doubled": 42}
    h = seen["headers"]
    assert h["x-message-kind"] == "request" and h["x-endpoint"] == server
    assert topology.valid_reply_address(h["x-reply-to"]) and h["x-expires-at"].endswith("Z")
    assert seen["correlation"] == "order-42"


@live
async def test_a_deliberate_rejection_is_a_failed_response_and_is_not_retried():
    req, resp = _pair()
    server, caller, s = _app("server"), _client(_app("caller")), None
    s = _client(server)
    calls = []

    async def handle(ctx):
        calls.append(1)
        raise RequestFailure("order-not-found", "no order 7")

    s.responds(f"{req}:1.0", f"{resp}:1.0", handle)
    caller.requests(f"{req}:1.0", f"{resp}:1.0")
    async with s, caller:
        with pytest.raises(RequestFailedError) as exc:
            await caller.request(req, server, {"n": 7})
        await asyncio.sleep(1)
    assert (exc.value.code, exc.value.reason) == ("order-not-found", "no order 7")
    assert len(calls) == 1


@live
async def test_a_handler_that_always_fails_ends_in_handler_failed_without_leaking_the_exception():
    req, resp = _pair()
    server = _app("server")
    s = _client(server, max_consumer_attempts=2, retry_initial_delay=0)
    caller = _client(_app("caller"))

    async def handle(ctx):
        raise RuntimeError("secret internal detail")

    s.responds(f"{req}:1.0", f"{resp}:1.0", handle)
    caller.requests(f"{req}:1.0", f"{resp}:1.0")
    async with s, caller:
        with pytest.raises(RequestFailedError) as exc:
            await caller.request(req, server, {"n": 1}, timeout=20)
    assert exc.value.code == "handler-failed"
    assert "secret" not in str(exc.value)


@live
async def test_a_handler_answering_outside_the_response_contract_has_failed():
    req, resp = _pair()
    server = _app("server")
    s, caller = _client(server, max_consumer_attempts=1, retry_initial_delay=0), _client(_app("caller"))
    s.responds(f"{req}:1.0", f"{resp}:1.0", lambda ctx: asyncio.sleep(0, {"doubled": "not a number"}))
    caller.requests(f"{req}:1.0", f"{resp}:1.0")
    async with s, caller:
        with pytest.raises(RequestFailedError) as exc:
            await caller.request(req, server, {"n": 1}, timeout=20)
    assert exc.value.code == "handler-failed"


@live
async def test_an_invalid_request_payload_never_leaves_the_caller():
    req, resp = _pair()
    caller = _client(_app("caller"))
    caller.requests(f"{req}:1.0", f"{resp}:1.0")
    async with caller:
        from polytransit import ContractValidationError
        with pytest.raises(ContractValidationError):
            await caller.request(req, "anywhere", {"n": "x"})
        assert caller._pending == {}


@live
async def test_a_timeout_releases_the_pending_entry_and_a_late_response_is_dropped():
    req, resp = _pair()
    server, caller = _app("server"), _client(_app("caller"))
    s = _client(server)
    release = asyncio.Event()
    done = []

    async def slow(ctx):
        await release.wait()
        done.append(1)
        return {"doubled": 0}

    s.responds(f"{req}:1.0", f"{resp}:1.0", slow)
    caller.requests(f"{req}:1.0", f"{resp}:1.0")
    async with s, caller:
        with pytest.raises(RequestTimeoutError):
            await caller.request(req, server, {"n": 1}, timeout=1)
        assert caller._pending == {}
        release.set()
        await asyncio.sleep(1.5)   # the late response arrives and is dropped
        assert done == [1] and caller._pending == {}
        # still usable afterwards
        s2 = None
    # nothing raised from the late reply


@live
async def test_cancelling_a_request_releases_the_pending_entry():
    req, resp = _pair()
    server, caller = _app("server"), _client(_app("caller"))
    s = _client(server)
    s.responds(f"{req}:1.0", f"{resp}:1.0", lambda ctx: asyncio.sleep(30))
    caller.requests(f"{req}:1.0", f"{resp}:1.0")
    async with s, caller:
        task = asyncio.ensure_future(caller.request(req, server, {"n": 1}, timeout=60))
        await asyncio.sleep(1)
        assert len(caller._pending) == 1
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        assert caller._pending == {}


@live
async def test_a_missing_endpoint_is_endpoint_not_found_and_leaves_nothing_pending():
    req, resp = _pair()
    caller = _client(_app("caller"))
    caller.requests(f"{req}:1.0", f"{resp}:1.0")
    async with caller:
        with pytest.raises(EndpointNotFoundError):
            await caller.request(req, _app("nobody"), {"n": 1})
        assert caller._pending == {}


@live
async def test_many_outstanding_requests_each_get_their_own_answer():
    req, resp = _pair()
    server, caller = _app("server"), _client(_app("caller"))
    s1, s2 = _client(server), _client(server)   # two workers of one endpoint compete

    async def handle(ctx):
        await asyncio.sleep(0.05 * (ctx.payload["n"] % 5))
        return {"doubled": ctx.payload["n"] * 2}

    for s in (s1, s2):
        s.responds(f"{req}:1.0", f"{resp}:1.0", handle)
    caller.requests(f"{req}:1.0", f"{resp}:1.0")
    async with s1, s2, caller:
        results = await asyncio.gather(*(caller.request(req, server, {"n": n}) for n in range(40)))
        assert caller._pending == {}
    assert [r["doubled"] for r in results] == [n * 2 for n in range(40)]


@live
async def test_orphan_and_duplicate_responses_are_dropped_without_effect():
    req, resp = _pair()
    caller = _client(_app("caller"))
    caller.requests(f"{req}:1.0", f"{resp}:1.0")
    conn = await aio_pika.connect_robust(AMQP)
    try:
        async with caller:
            ch = await conn.channel()
            body = json.dumps({"messageId": str(uuid.uuid4()), "messageType": resp, "payload": {"doubled": 1}}).encode()
            for headers in ({"x-in-reply-to": str(uuid.uuid4()), "x-reply-status": "ok"}, {"x-reply-status": "ok"}, {}):
                await ch.default_exchange.publish(aio_pika.Message(body, headers=headers), routing_key=caller._reply_queue, mandatory=True)
            await asyncio.sleep(0.5)
            assert caller._pending == {} and caller.is_ready
    finally:
        await conn.close()


@live
async def test_a_message_that_can_never_be_answered_goes_straight_to_the_invalid_queue():
    req, resp = _pair()
    server = _app("server")
    s = _client(server, max_consumer_attempts=5, retry_initial_delay=0)
    called = []
    s.responds(f"{req}:1.0", f"{resp}:1.0", lambda ctx: called.append(1))
    sender = _client(_app("sender"))
    sender.sends(f"{req}:1.0")   # a plain command to a request endpoint: nothing to reply to
    async with s, sender:
        await sender.send(req, server, {"n": 1})
        queue = topology.invalid_queue_name(topology.command_queue_name(server, req))
        conn = await aio_pika.connect_robust(AMQP)
        try:
            ch = await conn.channel()
            q = await ch.declare_queue(queue, durable=True)
            m = None
            for _ in range(20):
                m = await q.get(fail=False)
                if m:
                    break
                await asyncio.sleep(0.5)
            assert m is not None and called == []
            await m.ack()
        finally:
            await conn.close()


@live
async def test_a_responder_refuses_to_reply_anywhere_but_a_reply_queue():
    req, resp = _pair()
    server = _app("server")
    s = _client(server, max_consumer_attempts=1, retry_initial_delay=0)
    called = []
    s.responds(f"{req}:1.0", f"{resp}:1.0", lambda ctx: called.append(1))
    conn = await aio_pika.connect_robust(AMQP)
    try:
        async with s:
            ch = await conn.channel()
            victim = await ch.declare_queue(_app("victim"), durable=False, exclusive=True)
            env = {"messageId": str(uuid.uuid4()), "messageType": req, "contractVersion": "1.0", "timestamp": "2026-01-01T00:00:00.000Z",
                   "source": "x", "payload": {"n": 1}}
            headers = {"x-message-id": env["messageId"], "x-message-type": req, "x-contract-version": "1.0", "x-messaging-protocol-version": "1",
                       "x-source": "x", "x-message-kind": "request", "x-reply-to": victim.name}
            await ch.default_exchange.publish(aio_pika.Message(json.dumps(env).encode(), headers=headers),
                                              routing_key=topology.command_queue_name(server, req))
            await asyncio.sleep(1.5)
            assert called == [] and victim.declaration_result.message_count == 0
            assert await victim.get(fail=False) is None
    finally:
        await conn.close()
