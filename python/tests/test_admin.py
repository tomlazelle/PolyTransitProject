"""Operator tools: inspect and replay (needs a broker)."""
import asyncio
import os
import uuid

import aio_pika
import pytest

from polytransit import admin
from polytransit.admin import AdminError, describe, replay_headers, target_queue

AMQP = os.environ.get("POLYTRANSIT_AMQP_URL")
needs_broker = pytest.mark.skipif(not AMQP, reason="no RabbitMQ configured")


def test_kind_and_target_derivation():
    assert admin.kind_of("app.orders._error") == "error"
    assert target_queue("app.orders._invalid", {}) == "app.orders"
    assert target_queue("app.orders._error", {"x-original-queue": "other.q"}) == "other.q"
    with pytest.raises(AdminError):
        admin.kind_of("app.orders")


def test_replay_headers_reset_failure_and_retry_metadata_but_keep_identity():
    h = replay_headers("app.q._error", {
        "x-message-id": "m1", "x-message-type": "orders.order-submitted", "x-retry-count": "4", "x-retry-reason": "boom",
        "x-error-reason": "boom", "x-error-consumer": "app", "x-replay-count": "1", "x-death": [], "x-source": "svc"})
    assert h["x-message-id"] == "m1" and h["x-source"] == "svc"
    assert h["x-replay-count"] == "2" and h["x-replayed-from"] == "app.q._error" and h["x-original-queue"] == "app.q"
    assert not any(k.startswith(("x-error-", "x-retry-", "x-death")) for k in h)


class _Msg:
    def __init__(self, headers, body=b'{"secret": 1}', message_id="m1"):
        self.headers, self.body, self.message_id = headers, body, message_id


def test_describe_hides_the_payload_by_default():
    m = _Msg({"x-error-reason": "boom", "x-retry-count": "2", "x-message-type": "c"})
    assert "payload" not in describe("a.q._error", m)
    assert describe("a.q._error", m, True)["payload"] == '{"secret": 1}'
    assert describe("a.q._error", m)["retryCount"] == 2


async def _seed(queue_base: str, kind: str, n: int = 3):
    conn = await aio_pika.connect_robust(AMQP)
    async with conn:
        ch = await conn.channel()
        await ch.declare_queue(queue_base, durable=True)
        await ch.declare_queue(f"{queue_base}._{kind}", durable=True)
        ids = []
        for i in range(n):
            mid = str(uuid.uuid4())
            ids.append(mid)
            await ch.default_exchange.publish(aio_pika.Message(
                b'{"n": %d}' % i, message_id=mid, content_type="application/json",
                headers={"x-message-id": mid, "x-message-type": "orders.order-submitted", "x-contract-version": "1.0",
                         "x-error-reason": "boom", "x-retry-count": "4", "x-original-queue": queue_base}),
                routing_key=f"{queue_base}._{kind}")
        return ids


async def _drain(queue: str):
    conn = await aio_pika.connect_robust(AMQP)
    async with conn:
        ch = await conn.channel()
        q = await ch.declare_queue(queue, durable=True, passive=True)
        out = []
        while (m := await q.get(no_ack=True, fail=False)) is not None:
            out.append(m)
        return out


@needs_broker
async def test_inspect_does_not_consume():
    base = "pt-admin-" + uuid.uuid4().hex[:8]
    ids = await _seed(base, "error")
    first = await admin.inspect(AMQP, f"{base}._error")
    assert sorted(i["messageId"] for i in first) == sorted(ids)
    assert all("payload" not in i for i in first)
    assert len(await admin.inspect(AMQP, f"{base}._error")) == 3


@needs_broker
async def test_dry_run_changes_nothing():
    base = "pt-admin-" + uuid.uuid4().hex[:8]
    await _seed(base, "error")
    report = await admin.replay(AMQP, f"{base}._error", dry_run=True)
    assert len(report.replayed) == 3 and report.dry_run
    assert len(await _drain(base)) == 0 and len(await admin.inspect(AMQP, f"{base}._error")) == 3


@needs_broker
async def test_replay_selected_message_preserves_id_and_resets_counters():
    base = "pt-admin-" + uuid.uuid4().hex[:8]
    ids = await _seed(base, "error")
    report = await admin.replay(AMQP, f"{base}._error", ids=[ids[1]])
    assert [r["messageId"] for r in report.replayed] == [ids[1]] and report.failed is None
    back = await _drain(base)
    assert len(back) == 1 and back[0].message_id == ids[1]
    h = back[0].headers
    assert h["x-replay-count"] == "1" and "x-retry-count" not in h and "x-error-reason" not in h
    assert len(await _drain(f"{base}._error")) == 2     # the other two were left alone


@needs_broker
async def test_duplicate_replay_finds_nothing_the_second_time():
    base = "pt-admin-" + uuid.uuid4().hex[:8]
    ids = await _seed(base, "error", 1)
    await admin.replay(AMQP, f"{base}._error", ids=ids)
    again = await admin.replay(AMQP, f"{base}._error", ids=ids)
    assert again.replayed == [] and again.not_found == ids
    assert len(await _drain(base)) == 1                   # delivered exactly once


@needs_broker
async def test_replay_batch_is_bounded_by_limit():
    base = "pt-admin-" + uuid.uuid4().hex[:8]
    await _seed(base, "error", 5)
    report = await admin.replay(AMQP, f"{base}._error", limit=2)
    assert len(report.replayed) == 2
    assert len(await _drain(base)) == 2 and len(await _drain(f"{base}._error")) == 3


@needs_broker
async def test_publish_failure_keeps_the_original():
    base = "pt-admin-" + uuid.uuid4().hex[:8]
    conn = await aio_pika.connect_robust(AMQP)
    async with conn:                                    # target queue deliberately missing
        ch = await conn.channel()
        await ch.declare_queue(f"{base}._error", durable=True)
        mid = str(uuid.uuid4())
        await ch.default_exchange.publish(aio_pika.Message(b"{}", message_id=mid, headers={"x-original-queue": base + ".missing"}),
                                          routing_key=f"{base}._error")
    report = await admin.replay(AMQP, f"{base}._error")
    assert report.failed and report.failed["messageId"] == mid and report.replayed == []
    assert len(await _drain(f"{base}._error")) == 1


@needs_broker
async def test_cancellation_stops_and_leaves_the_rest():
    base = "pt-admin-" + uuid.uuid4().hex[:8]
    await _seed(base, "error", 3)
    cancel = asyncio.Event()
    cancel.set()
    report = await admin.replay(AMQP, f"{base}._error", cancel=cancel)
    assert report.cancelled and report.replayed == []
    assert len(await _drain(f"{base}._error")) == 3


@needs_broker
async def test_invalid_messages_replay_to_their_consumer_queue():
    base = "pt-admin-" + uuid.uuid4().hex[:8]
    await _seed(base, "invalid", 1)
    report = await admin.replay(AMQP, f"{base}._invalid")
    assert len(report.replayed) == 1 and len(await _drain(base)) == 1


@needs_broker
async def test_rejects_a_non_failure_queue():
    with pytest.raises(AdminError):
        await admin.replay(AMQP, "some.regular.queue")


def test_describe_hides_validation_text_unless_payload_requested():
    errs = '[{"path": "$.card", "message": "4111 is not a valid card"}]'
    m = _Msg({"x-invalid-errors": errs})
    assert describe("a.q._invalid", m)["errors"] == [{"path": "$.card"}]
    assert describe("a.q._invalid", m, True)["errors"][0]["message"].startswith("4111")


@needs_broker
async def test_an_id_bounced_back_is_replayed_only_once_per_run():
    base = "pt-admin-" + uuid.uuid4().hex[:8]
    ids = await _seed(base, "error", 1)
    conn = await aio_pika.connect_robust(AMQP)
    async with conn:                                    # a second copy with the same id, as a still-invalid replay would be
        ch = await conn.channel()
        await ch.default_exchange.publish(aio_pika.Message(b"{}", message_id=ids[0], headers={"x-original-queue": base}),
                                          routing_key=f"{base}._error")
    report = await admin.replay(AMQP, f"{base}._error", ids=ids, limit=10)
    assert len(report.replayed) == 1
    assert len(await _drain(f"{base}._error")) == 1
