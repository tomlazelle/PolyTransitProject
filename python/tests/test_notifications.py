"""Contract-change notifications: the shared conformance vectors, plus a live check against the Compose stack."""
import asyncio
import json
import os
import uuid
from pathlib import Path

import httpx
import pytest

from polytransit import Messaging
from polytransit.notifications import NotificationDeduper, parse_notification

ROOT = Path(__file__).resolve().parents[2] / "conformance" / "notifications"
PARSE = json.loads((ROOT / "parse.json").read_text())["cases"]
SEQUENCE = json.loads((ROOT / "sequence.json").read_text())["cases"]


@pytest.mark.parametrize("case", PARSE, ids=[c["name"] for c in PARSE])
def test_parse(case):
    body = case["bodyText"].encode() if "bodyText" in case else json.dumps(case["body"]).encode()
    result, event, error = parse_notification(body)
    expect = case["expect"]
    assert result == expect["result"]
    if "event" in expect:
        assert event is not None
        got = {"eventId": event.event_id, "name": event.name, "version": event.version, "hash": event.hash}
        assert got == expect["event"]
    if "reasonContains" in expect:
        assert expect["reasonContains"].lower() in (error or "").lower()


@pytest.mark.parametrize("case", SEQUENCE, ids=[c["name"] for c in SEQUENCE])
def test_sequence(case):
    deduper = NotificationDeduper(case["capacity"])
    delivered = [d["eventId"] for d in case["deliveries"] if deduper.try_add(d["eventId"])]
    assert delivered == case["delivered"]


async def test_process_notification_drops_duplicates_malformed_and_unknown_types_and_survives_a_failing_handler():
    seen = []

    async def handler(event):
        seen.append(event)
        raise RuntimeError("boom")   # must not break the listener

    m = Messaging("py-notify", registry_url="http://registry", amqp_url="amqp://nowhere")
    m.on_contract_published(handler)
    body = json.dumps({"eventId": str(uuid.uuid4()), "type": "contract.published", "name": "shop.order", "version": "1.0",
                       "hash": "sha256:" + "a" * 64, "publishedAt": "2026-12-10T10:00:00Z"}).encode()
    await m.process_notification(b"{nope")
    await m.process_notification(body)
    await m.process_notification(body)
    await m.process_notification(b'{"type":"contract.deprecated"}')
    assert len(seen) == 1


async def test_a_running_notification_handler_counts_as_in_flight_so_stop_waits_for_it():
    during = []

    class Msg:
        body = json.dumps({"eventId": str(uuid.uuid4()), "type": "contract.published", "name": "shop.order", "version": "1.0",
                           "hash": "sha256:" + "a" * 64, "publishedAt": "2026-12-10T10:00:00Z"}).encode()

    m = Messaging("py-notify", registry_url="http://registry", amqp_url="amqp://nowhere")

    async def handler(event):
        during.append(len(m.transport._inflight))

    m.on_contract_published(handler)
    m.transport._on_notification_body = m.process_notification
    await m.transport._on_notification(Msg())
    assert during == [1] and not m.transport._inflight


AMQP = os.environ.get("POLYTRANSIT_AMQP_URL")
REGISTRY = os.environ.get("POLYTRANSIT_REGISTRY_URL")


@pytest.mark.skipif(not (AMQP and REGISTRY), reason="no RabbitMQ/registry configured")
async def test_every_instance_hears_a_publication_from_the_real_registry():
    name = "pytest.n" + uuid.uuid4().hex[:10]
    got: list[list] = [[], []]

    def make(i):
        async def handler(event):
            got[i].append(event)
        return handler

    instances = []
    for i in range(2):   # same application name: still one copy each
        m = Messaging("py-notify-live", registry_url=REGISTRY, amqp_url=AMQP)
        m.on_contract_published(make(i))
        await m.start()
        instances.append(m)
    try:
        async with httpx.AsyncClient(base_url=REGISTRY) as http:
            r = await http.post("/contracts", json={"name": name, "version": "1.0", "schemaType": "json-schema",
                                                    "schemaVersion": "2020-12", "schema": {"type": "object"}})
            assert r.status_code == 201
            digest = r.json()["hash"]
        for _ in range(100):
            if all(got):
                break
            await asyncio.sleep(0.1)
        for events in got:
            assert [(e.name, e.version, e.hash) for e in events] == [(name, "1.0", digest)]
    finally:
        for m in instances:
            await m.stop()
