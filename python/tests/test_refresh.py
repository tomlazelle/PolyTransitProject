"""Runtime contract refresh: the shared decision vectors, the store's guarantees, and the consumer pipeline for accepted versions."""
import asyncio
import json
import uuid
from pathlib import Path

import httpx
import pytest

from polytransit import Contract, ConsumerPipeline, ContractIdentity, Disposition, Messaging, RefreshOutcome, SchemaValidator
from polytransit.refresh import ContractNotFound, ContractStore, decide
from polytransit.registry import RegistryClient

ROOT = Path(__file__).resolve().parents[2] / "conformance" / "refresh"
CASES = json.loads((ROOT / "decisions.json").read_text())["cases"]
A, B = "sha256:" + "a" * 64, "sha256:" + "b" * 64
V10, V11 = ContractIdentity("shop.order", "1.0"), ContractIdentity("shop.order", "1.1")
SCHEMA = {"type": "object", "properties": {"id": {"type": "string"}}, "required": ["id"]}


def body(version="1.1", hash=A, schema=None):
    return {"name": "shop.order", "version": version, "schemaType": "json-schema", "schemaVersion": "2020-12",
            "hash": hash, "schema": schema or SCHEMA}


@pytest.mark.parametrize("case", CASES, ids=[c["name"] for c in CASES])
def test_decide(case):
    outcome, reason, validator = decide(ContractIdentity.parse(case["identity"]), case["loadedHash"], case["body"],
                                        case.get("expectedHash"))
    assert outcome.value == case["expect"]["outcome"]
    assert (validator is not None) == (outcome is RefreshOutcome.LOADED)
    if "reasonContains" in case["expect"]:
        assert case["expect"]["reasonContains"].lower() in (reason or "").lower()


async def test_a_failed_refresh_keeps_the_loaded_set_and_a_good_one_adds_an_entry():
    store = ContractStore()
    store.add(Contract(V10, A, SchemaValidator(SCHEMA)))
    before = store.items

    async def down(_):
        raise ConnectionError("registry down")

    async def missing(_):
        raise ContractNotFound("no such contract")

    async def bad(_):
        return body(schema={"type": 42})

    assert (await store.refresh(V11, down)).outcome is RefreshOutcome.UNAVAILABLE
    assert (await store.refresh(V11, missing)).outcome is RefreshOutcome.NOT_FOUND
    assert (await store.refresh(V11, bad)).outcome is RefreshOutcome.INVALID_SCHEMA
    assert store.items is before and V11 not in store

    async def good(_):
        return body()

    assert (await store.refresh(V11, good)).outcome is RefreshOutcome.LOADED
    assert V10 in store and V11 in store            # added, not replaced
    assert store.items is not before and len(before) == 1   # a snapshot a reader already holds never changes
    assert (await store.refresh(V11, good)).outcome is RefreshOutcome.UNCHANGED
    assert store.stats["loaded"] == 1 and store.stats["unavailable"] == 1


async def test_a_loaded_version_is_never_modified():
    store = ContractStore()
    contract = Contract(V11, A, SchemaValidator(SCHEMA))
    store.add(contract)

    async def changed(_):
        return body(hash=B, schema={"type": "string"})

    result = await store.refresh(V11, changed)
    assert result.outcome is RefreshOutcome.CONFLICT
    assert store.get(V11) is contract


async def test_concurrent_refreshes_of_one_contract_share_one_fetch():
    store = ContractStore()
    calls, gate = 0, asyncio.Event()

    async def slow(_):
        nonlocal calls
        calls += 1
        await gate.wait()
        return body()

    tasks = [asyncio.create_task(store.refresh(V11, slow)) for _ in range(10)]
    await asyncio.sleep(0.05)
    gate.set()
    results = await asyncio.gather(*tasks)
    assert calls == 1 and {r.outcome for r in results} == {RefreshOutcome.LOADED}
    assert not store.is_refreshing(V11)


async def test_a_cancelled_waiter_does_not_cancel_the_shared_fetch():
    store = ContractStore()
    gate = asyncio.Event()

    async def slow(_):
        await gate.wait()
        return body()

    first = asyncio.create_task(store.refresh(V11, slow))
    second = asyncio.create_task(store.refresh(V11, slow))
    await asyncio.sleep(0.05)
    first.cancel()
    gate.set()
    assert (await second).outcome is RefreshOutcome.LOADED
    assert V11 in store


async def test_a_joining_caller_keeps_its_own_hash_check():
    store = ContractStore()
    gate = asyncio.Event()

    async def slow(_):
        await gate.wait()
        return body()   # the registry's hash is A

    first = asyncio.create_task(store.refresh(V11, slow))                     # e.g. a periodic reconcile: no expectation
    second = asyncio.create_task(store.refresh(V11, slow, expected_hash=B))   # a notification that announced B
    await asyncio.sleep(0.05)
    gate.set()
    assert (await first).outcome is RefreshOutcome.LOADED
    rejected = await second
    assert rejected.outcome is RefreshOutcome.REJECTED and "notification" in (rejected.reason or "")
    assert store.stats["rejected"] == 1


@pytest.mark.parametrize("response", [
    lambda: httpx.Response(200, json={**body(), "schemaVersion": "draft-07"}),
    lambda: httpx.Response(200, content=b"{nope"),
    lambda: httpx.Response(200, json=[1, 2]),
], ids=["unsupported-schema", "malformed-json", "not-an-object"])
async def test_an_unusable_registry_answer_is_rejected_not_unavailable(response):
    client = httpx.AsyncClient(base_url="http://r", transport=httpx.MockTransport(lambda request: response()))
    registry = RegistryClient("http://r", client=client)
    assert (await ContractStore().refresh(V11, registry.get)).outcome is RefreshOutcome.REJECTED
    await client.aclose()


class _Accepted:
    def __init__(self, store, configured, nudged):
        self.store, self.configured, self.nudged = store, configured, nudged

    def lookup(self, identity):
        return self.store.get(identity) if identity in self.configured else None

    def is_configured(self, identity):
        return identity in self.configured

    def nudge(self, identity):
        self.nudged.append(identity)


def _message(version):
    mid = str(uuid.uuid4())
    env = {"messageId": mid, "messageType": "shop.order", "contractVersion": version, "timestamp": "2026-12-10T10:00:00Z",
           "source": "t", "payload": {"id": "1"}}
    headers = {"x-message-id": mid, "x-message-type": "shop.order", "x-contract-version": version, "x-messaging-protocol-version": "1"}
    return json.dumps(env).encode(), headers


async def test_pipeline_accepts_configured_versions_retries_pending_ones_and_rejects_unknown_ones():
    store, nudged, calls = ContractStore(), [], []
    primary = Contract(V10, A, SchemaValidator(SCHEMA))

    async def handler(ctx):
        calls.append(ctx.contract)

    pipeline = ConsumerPipeline(primary, handler, 3, False, None, "q", accepted=_Accepted(store, {V11}, nudged))

    # configured but not loaded: retried (not dropped as invalid), and a refresh is requested
    r = await pipeline.handle(*_message("1.1"))
    assert r.disposition is Disposition.RETRY and nudged == [V11] and not calls
    # ... and it ends in the error queue, not lost, once attempts run out
    b, h = _message("1.1")
    h["x-retry-count"] = "2"
    assert (await pipeline.handle(b, h)).disposition is Disposition.FAULT
    # never configured: rejected as unknown
    r = await pipeline.handle(*_message("1.2"))
    assert r.disposition is Disposition.INVALID and "Unknown contract" in (r.reason or "")
    # once loaded: processed and validated against its own schema
    store.add(Contract(V11, B, SchemaValidator(SCHEMA)))
    assert (await pipeline.handle(*_message("1.1"))).disposition is Disposition.ACK
    assert calls == [V11]


def test_accept_versions_validation():
    m = Messaging("t", registry_url="http://r", amqp_url="amqp://x")
    with pytest.raises(ValueError):
        m.consumes("shop.order:1.0", lambda c: None, accept_versions=["1.0"])
    with pytest.raises(ValueError):
        m.consumes("shop.order:1.0", lambda c: None, accept_versions=["x"])
    m.consumes("shop.order:1.0", lambda c: None, accept_versions=["1.1"])
    assert [str(i) for i in m._wanted()] == ["shop.order:1.0", "shop.order:1.1"]


async def test_refresh_contract_refuses_anything_not_configured():
    m = Messaging("t", registry_url="http://r", amqp_url="amqp://x")
    m.consumes("shop.order:1.0", lambda c: None)
    with pytest.raises(ValueError, match="not configured"):
        await m.refresh_contract("shop.order:9.9")


async def test_an_unreachable_registry_is_an_outcome_not_an_exception_and_changes_nothing():
    m = Messaging("t", registry_url="http://127.0.0.1:1", amqp_url="amqp://x")
    m.consumes("shop.order:1.0", lambda c: None, accept_versions=["1.1"])
    result = await m.refresh_contract("shop.order:1.1")
    assert result.outcome is RefreshOutcome.UNAVAILABLE
    assert [r.outcome for r in await m.reconcile_contracts()] == [RefreshOutcome.UNAVAILABLE] * 2
    assert m.refresh_stats == {"unavailable": 3}


# -- live: the real registry and broker --------------------------------------------------------------------------

import os  # noqa: E402


AMQP = os.environ.get("POLYTRANSIT_AMQP_URL")
REGISTRY = os.environ.get("POLYTRANSIT_REGISTRY_URL")
LIVE = pytest.mark.skipif(not (AMQP and REGISTRY), reason="no RabbitMQ/registry configured")
LIVE_SCHEMA = {"type": "object", "required": ["id"], "properties": {"id": {"type": "string"}}, "additionalProperties": False}


async def _register(http, name, version, schema=LIVE_SCHEMA):
    r = await http.post("/contracts", json={"name": name, "version": version, "schemaType": "json-schema",
                                            "schemaVersion": "2020-12", "schema": schema})
    assert r.status_code == 201, r.text
    return r.json()["hash"]


async def _until(predicate, seconds=10.0):
    for _ in range(int(seconds * 20)):
        if predicate():
            return True
        await asyncio.sleep(0.05)
    return False


@LIVE
async def test_a_new_version_published_after_startup_is_loaded_from_the_notification_and_then_consumed():
    name = "pytest.n" + uuid.uuid4().hex[:10]
    received = []

    async def handler(ctx):
        received.append((str(ctx.contract), ctx.payload))

    consumer = Messaging("py-refresh-live", registry_url=REGISTRY, amqp_url=AMQP, refresh_on_notification=True)
    consumer.consumes(f"{name}:1.0", handler, accept_versions=["1.1"])
    async with httpx.AsyncClient(base_url=REGISTRY) as http:
        await _register(http, name, "1.0")
        async with consumer:
            assert consumer.refresh_stats.get("notFound") == 1          # 1.1 is configured but the registry has none yet
            await _register(http, name, "1.1")
            assert await _until(lambda: consumer.refresh_stats.get("loaded") == 1)   # picked up from the notification

            publisher = Messaging("py-refresh-pub", registry_url=REGISTRY, amqp_url=AMQP)
            publisher.publishes(f"{name}:1.1")
            async with publisher:
                await publisher.publish(name, {"id": "42"})
            assert await _until(lambda: received)
    assert received == [(f"{name}:1.1", {"id": "42"})]


@LIVE
async def test_forced_refresh_loads_a_missed_version_and_never_replaces_a_loaded_one():
    name = "pytest.n" + uuid.uuid4().hex[:10]
    async with httpx.AsyncClient(base_url=REGISTRY) as http:
        await _register(http, name, "1.0")
        m = Messaging("py-refresh-force", registry_url=REGISTRY, amqp_url=AMQP)   # no notifications, no timer: it missed the news
        m.consumes(f"{name}:1.0", lambda c: None, accept_versions=["1.1"])
        async with m:
            assert (await m.refresh_contract(f"{name}:1.1")).outcome is RefreshOutcome.NOT_FOUND
            digest = await _register(http, name, "1.1")
            result = await m.refresh_contract(f"{name}:1.1")
            assert (result.outcome, result.hash) == (RefreshOutcome.LOADED, digest)
            assert [r.outcome for r in await m.reconcile_contracts()] == [RefreshOutcome.UNCHANGED] * 2
            # a notification whose hash the registry does not confirm is rejected, and nothing changes
            assert (await m.refresh_contract(f"{name}:1.1", expected_hash="sha256:" + "0" * 64)).outcome is RefreshOutcome.REJECTED


# -- refresh does not depend on the broker: the same behaviour on a transport that is not RabbitMQ (the cloud adapters use the core
#    unchanged). A real registry-shaped HTTP server, the in-memory transport, no external service.

import http.server  # noqa: E402
import threading  # noqa: E402

from polytransit.memory_transport import InMemoryTransport  # noqa: E402
from polytransit.transport import InboundTransportMessage  # noqa: E402


class _Registry:
    def __init__(self):
        self.registered = {"1.0"}
        registry = self

        class Handler(http.server.BaseHTTPRequestHandler):
            def do_GET(self):  # noqa: N802
                version = self.path.rstrip("/").rsplit("/", 1)[-1]
                if version not in registry.registered:
                    self.send_response(404)
                    self.end_headers()
                    return
                payload = json.dumps(body(version, A if version == "1.0" else B)).encode()
                self.send_response(200)
                self.send_header("content-type", "application/json")
                self.end_headers()
                self.wfile.write(payload)

            def log_message(self, *args):
                pass

        self.server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.url = f"http://127.0.0.1:{self.server.server_address[1]}"
        threading.Thread(target=self.server.serve_forever, daemon=True).start()

    def close(self):
        self.server.shutdown()
        self.server.server_close()


async def test_contract_registered_after_startup_is_loaded_by_manual_and_periodic_refresh_on_a_non_rabbitmq_transport():
    registry = _Registry()
    try:
        for periodic in (False, True):
            registry.registered = {"1.0"}
            transport = InMemoryTransport("app")
            m = Messaging("app", registry_url=registry.url, transport=transport, contract_refresh_interval=0.05 if periodic else 0.0)
            handled = []

            async def handler(ctx):
                handled.append(str(ctx.contract))

            m.consumes("shop.order:1.0", handler, accept_versions=["1.1"])
            async with m:        # starts although 1.1 is not registered
                endpoint = transport._endpoints[0].handler
                b, h = _message("1.1")
                assert (await endpoint.handle(InboundTransportMessage(b, h, h["x-message-id"]))).disposition is Disposition.RETRY
                registry.registered.add("1.1")
                if periodic:
                    for _ in range(100):
                        if m.refresh_stats.get("loaded"):
                            break
                        await asyncio.sleep(0.05)
                else:
                    assert (await m.refresh_contract("shop.order:1.1")).outcome is RefreshOutcome.LOADED
                assert m.refresh_stats.get("loaded") == 1
                assert (await endpoint.handle(InboundTransportMessage(b, h, h["x-message-id"]))).disposition is Disposition.ACK
            assert handled == ["shop.order:1.1"]
    finally:
        registry.close()
