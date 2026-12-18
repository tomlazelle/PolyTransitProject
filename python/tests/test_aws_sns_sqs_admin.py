"""PT-983: failed-message management on AWS SNS/SQS from Python (docs/aws-sns-sqs.md, docs/failed-messages-design.md).

The first group needs no broker: a fake SQS client drives the paths LocalStack cannot (a missing permission, a send that fails midway, a delete that fails after the copy was accepted).
The rest run against LocalStack (``POLYTRANSIT_AWS_ENDPOINT_URL``): real parked messages from a failing consumer, inspected, counted and replayed.
"""
from __future__ import annotations

import asyncio
import json
import uuid
from types import SimpleNamespace

import pytest

pytest.importorskip("aioboto3")

from botocore.exceptions import ClientError  # noqa: E402

from polytransit import (  # noqa: E402
    FailureStage, TransportCapabilities, TransportResourceMissingError, UnsupportedTransportCapabilityError,
)
from polytransit.aws_sns_sqs import (  # noqa: E402
    HEADERS_ATTRIBUTE, PARKED_DETAIL_ATTRIBUTE, PARKED_REASON_ATTRIBUTE, AwsSnsSqsOptions, AwsSnsSqsTransport, parking_queue_for, queue_for, subscription_dead_letter_queue_for,
)
from polytransit.aws_sns_sqs_admin import AwsFailedMessageAdmin, ReplayOptions, describe, replay_headers  # noqa: E402
from polytransit.pipeline import Disposition, InboundResult  # noqa: E402
from test_aws_sns_sqs import _options, _Raw, _unique, _until, localstack  # noqa: E402
from test_aws_sns_sqs_reliability import Script, _close, _message, _transports  # noqa: E402

APP = "app-a"


# -- no broker needed --------------------------------------------------------------------------------------------------
def _parked(mid="m-1", reason="fault", headers=None, detail="gave up", receives="1", body='{"secret":1}', sent="1700000000000", raw_id=None):
    h = {"x-message-id": mid, "x-message-type": "orders.placed", "x-contract-version": "1.0", "x-source": "shop", "x-correlation-id": "corr", "x-causation-id": "cause",
         "traceparent": "00-abc-def-01", "x-error-consumer": "app-a", "x-error-timestamp": "2026-12-18T10:00:00Z", "x-retry-count": "4"}
    h.update(headers or {})
    attributes = {HEADERS_ATTRIBUTE: {"DataType": "String", "StringValue": json.dumps(h)}}
    if reason:
        attributes[PARKED_REASON_ATTRIBUTE] = {"DataType": "String", "StringValue": reason}
        attributes[PARKED_DETAIL_ATTRIBUTE] = {"DataType": "String", "StringValue": detail}
    return {"MessageId": raw_id or "sqs-" + mid, "ReceiptHandle": "rh-" + mid, "Body": body, "MessageAttributes": attributes,
            "Attributes": {"ApproximateReceiveCount": receives, "SentTimestamp": sent}}


def test_the_transport_declares_inspect_count_and_replay():
    t = AwsSnsSqsTransport("billing", AwsSnsSqsOptions(region="us-east-1"))
    for capability in (TransportCapabilities.FAILED_MESSAGE_INSPECT, TransportCapabilities.FAILED_MESSAGE_COUNT, TransportCapabilities.FAILED_MESSAGE_REPLAY):
        assert capability in t.capabilities


def test_a_fault_is_described_from_its_headers_and_nothing_is_invented():
    record = describe(_parked(), "pt-app-a__orders_pplaced", "app-a", "pt-app-a__orders_pplaced__dlq", False)
    assert (record.message_id, record.contract, record.contract_version, record.source_application) == ("m-1", "orders.placed", "1.0", "shop")
    assert record.failure_stage is FailureStage.CONSUMER_PROCESSING and record.consumer_application == "app-a"
    assert record.last_failed_at == "2026-12-18T10:00:00.000Z" and record.first_failed_at is None
    assert record.attempts is None                                  # SQS's receive count includes inspections: a diagnostic, never attempts
    assert "sqs-approximate-receive-count=1 (includes inspections)" in record.diagnostics
    assert (record.native_reason, record.native_description) == ("fault", "gave up")
    assert record.payload is None and record.size_bytes == 12 and (record.correlation_id, record.causation_id, record.traceparent) == ("corr", "cause", "00-abc-def-01")


def test_an_invalid_message_shows_only_the_failing_paths_unless_the_payload_was_asked_for():
    errors = json.dumps([{"path": "$.text", "message": "'secret-value' must be shorter"}])
    m = _parked(reason="invalid", headers={"x-invalid-errors": errors, "x-invalid-consumer": "app-a", "x-invalid-timestamp": "2026-12-18T11:00:00Z"})
    hidden = describe(m, "q", "app-a", "q__dlq", False)
    assert hidden.failure_stage is FailureStage.VALIDATION and hidden.last_failed_at == "2026-12-18T11:00:00.000Z"
    assert '[{"path":"$.text"}]' in hidden.diagnostics and "secret-value" not in hidden.diagnostics
    shown = describe(m, "q", "app-a", "q__dlq", True)
    assert "secret-value" in shown.diagnostics and shown.payload == '{"secret":1}'


def test_a_message_sqs_moved_itself_carries_no_reason_and_no_time():
    record = describe(_parked(reason=None, headers={"x-error-consumer": "", "x-error-timestamp": ""}), "q", "app-a", "q__dlq", False)
    assert record.native_reason is None and record.native_description is None and record.last_failed_at is None
    assert record.failure_stage is FailureStage.CONSUMER_PROCESSING        # only a consumer that never finished causes a redrive
    assert record.consumer_application is None                             # nothing says which; the queue's owner is not assumed for an unreasoned message


def test_a_message_that_is_not_polytransit_is_described_by_the_queue_alone():
    record = describe({"MessageId": "sqs-1", "Body": "hello", "MessageAttributes": {PARKED_REASON_ATTRIBUTE: {"StringValue": "unrecognized"}}}, "q", "app-a", "q__dlq", False)
    assert record.message_id == "sqs-1" and record.failure_stage is None and record.contract is None and record.native_reason == "unrecognized"


def test_the_headers_are_case_insensitive():
    record = describe(_parked(headers={"X-Message-Id": "ignored"}), "q", "app-a", "q__dlq", False)
    assert record.message_id in ("m-1", "ignored")   # a foreign writer's casing is read, not rejected
    m = {"MessageId": "s", "Body": "", "MessageAttributes": {HEADERS_ATTRIBUTE: {"StringValue": json.dumps({"X-Message-Id": "Mixed", "X-Error-Consumer": "billing"})}}}
    assert describe(m, "q", "app-a", "q__dlq", False).message_id == "Mixed"


def test_a_subscription_dead_letter_is_the_publish_stage_with_snss_own_reason():
    m = {"MessageId": "s-1", "Body": "{}", "MessageAttributes": {"ERROR_CODE": {"StringValue": "AccessDenied"}, "ERROR_MESSAGE": {"StringValue": "queue policy"}}}
    record = describe(m, "q", "app-a", "q__sdl", False, subscription=True)
    assert record.failure_stage is FailureStage.PUBLISH_TO_SUBSCRIPTION and (record.native_reason, record.native_description) == ("AccessDenied", "queue policy")
    assert record.consumer_application == "app-a"
    assert subscription_dead_letter_queue_for("q") == "q__sdl"


def test_the_replacement_keeps_identity_and_drops_failure_and_retry_state():
    headers = replay_headers({"x-message-id": "m-1", "x-correlation-id": "corr", "traceparent": "t", "X-Retry-Count": "3", "x-retry-reason": "r", "x-retry-timestamp": "t", "x-error-consumer": "c",
                              "x-invalid-errors": "[]", "x-replay-count": "2"}, "q__dlq")
    assert headers["x-message-id"] == "m-1" and headers["x-correlation-id"] == "corr" and headers["traceparent"] == "t"
    assert not [k for k in headers if k.lower().startswith(("x-error-", "x-invalid-", "x-retry-"))]
    assert headers["x-replay-count"] == "3" and headers["x-replayed-from"] == "q__dlq" and headers["x-replayed-at"].endswith("Z")


def _error(code, status):
    return ClientError({"Error": {"Code": code, "Message": code}, "ResponseMetadata": {"HTTPStatusCode": status}}, "op")


class FakeSqs:
    """Two queues, ``source`` and its parking queue; ``fail`` maps an operation to the exception it raises (``("send_message", 1)`` raises on the second send)."""

    def __init__(self, parked, fail=None, missing=()):
        self.parked, self.sent, self.deleted, self.released, self.fail, self.missing = list(parked), [], [], [], fail or {}, set(missing)
        self._hidden: set[str] = set()
        self.renewed: list[str] = []
        self.calls: dict[str, int] = {}

    def _maybe(self, op):
        n = self.calls[op] = self.calls.get(op, 0) + 1
        error = self.fail.get((op, n - 1)) or self.fail.get((op, None))
        if error:
            raise error

    async def get_queue_url(self, QueueName):
        self._maybe("get_queue_url")
        if QueueName in self.missing:
            raise _error("AWS.SimpleQueueService.NonExistentQueue", 400)
        return {"QueueUrl": "http://sqs/" + QueueName}

    async def receive_message(self, QueueUrl, MaxNumberOfMessages=1, **kw):
        self._maybe("receive_message")
        out = [m for m in self.parked if m["ReceiptHandle"] not in self._hidden and m not in self.deleted][:MaxNumberOfMessages]
        self._hidden.update(m["ReceiptHandle"] for m in out)
        return {"Messages": out}

    async def send_message(self, **kw):
        self._maybe("send_message")
        self.sent.append(kw)

    async def delete_message(self, QueueUrl, ReceiptHandle):
        self._maybe("delete_message")
        self.deleted.extend(m for m in self.parked if m["ReceiptHandle"] == ReceiptHandle)

    async def change_message_visibility(self, **kw):
        return {}

    async def change_message_visibility_batch(self, QueueUrl, Entries):
        for e in Entries:
            if e["VisibilityTimeout"] == 0:
                self._hidden.discard(e["ReceiptHandle"])
                self.released.append(e["ReceiptHandle"])
            else:
                self.renewed.append(e["ReceiptHandle"])
        return {}

    async def get_queue_attributes(self, QueueUrl, AttributeNames):
        self._maybe("get_queue_attributes")
        return {"Attributes": {"ApproximateNumberOfMessages": "2", "ApproximateNumberOfMessagesNotVisible": "1", "ApproximateNumberOfMessagesDelayed": "0"}}


def _admin(sqs, audit=None):
    admin = AwsFailedMessageAdmin(AwsSnsSqsOptions(region="us-east-1", name_prefix="pt-"), audit=audit)
    admin._sqs = sqs
    return admin


def _three():
    return [_parked(f"m-{i}") for i in (1, 2, 3)]


async def test_a_copy_sqs_rejects_midway_stops_the_run_keeps_the_parked_message_and_names_who_got_through():
    lines: list[str] = []
    sqs = FakeSqs(_three(), fail={("send_message", 1): _error("InternalError", 500)})
    report = await _admin(sqs, lines.append).replay_events("orders.placed", APP, ReplayOptions(limit=10))
    assert report.message_ids == ["m-1"] and "m-2 was not accepted" in report.failure
    assert [m["ReceiptHandle"] for m in sqs.deleted] == ["rh-m-1"]                 # only the accepted copy's original was deleted
    assert sorted(sqs.released) == ["rh-m-2", "rh-m-3"]                           # the rest went back, never lost
    assert lines[0] == f"replayed {queue_for('pt-', APP, 'orders.placed')} m-1"


async def test_a_delete_that_fails_after_the_copy_was_accepted_is_a_possible_duplicate_not_a_lost_message():
    sqs = FakeSqs(_three()[:1], fail={("delete_message", 0): _error("InternalError", 500)})
    report = await _admin(sqs).replay_events("orders.placed", APP)
    assert report.message_ids == ["m-1"] and "accepted but the parked message could not be removed" in report.failure and "rh-m-1" in sqs.released


async def test_a_receive_that_fails_after_some_were_replayed_is_a_report_not_an_exception():
    sqs = FakeSqs(_three(), fail={("receive_message", 1): _error("InternalError", 500)})
    report = await _admin(sqs).replay_events("orders.placed", APP, ReplayOptions(message_ids=["m-1", "m-9"]))
    assert report.message_ids == ["m-1"] and "The replay stopped after 1 message(s)" in report.failure


async def test_a_message_that_is_not_polytransit_is_left_in_place_and_listed():
    odd = {"MessageId": "sqs-raw", "ReceiptHandle": "rh-raw", "Body": "hello", "MessageAttributes": {PARKED_REASON_ATTRIBUTE: {"StringValue": "unrecognized"}}, "Attributes": {"SentTimestamp": "1"}}
    sqs = FakeSqs([odd, _parked("m-1")])
    report = await _admin(sqs).replay_events("orders.placed", APP)
    assert report.message_ids == ["m-1"] and report.unreplayable == ["sqs-raw"] and [m["ReceiptHandle"] for m in sqs.deleted] == ["rh-m-1"] and "rh-raw" in sqs.released


async def test_a_message_parked_after_the_run_began_is_not_replayed_so_a_failing_consumer_cannot_loop_it():
    future = _parked("m-2", sent=str(int(asyncio.get_running_loop().time() * 0) + 99999999999999))
    report = await _admin(FakeSqs([_parked("m-1"), future])).replay_events("orders.placed", APP)
    assert report.message_ids == ["m-1"]


async def test_a_dry_run_receives_and_releases_but_sends_and_deletes_nothing():
    sqs = FakeSqs(_three())
    report = await _admin(sqs).replay_events("orders.placed", APP, ReplayOptions(dry_run=True))
    assert report.dry_run and report.message_ids == ["m-1", "m-2", "m-3"] and not sqs.sent and not sqs.deleted and len(sqs.released) == 3


async def test_selecting_ids_replays_exactly_those_and_the_limit_stops_the_run_incomplete():
    sqs = FakeSqs(_three())
    assert (await _admin(sqs).replay_events("orders.placed", APP, ReplayOptions(message_ids=["m-2"]))).message_ids == ["m-2"]
    limited = await _admin(FakeSqs(_three())).replay_events("orders.placed", APP, ReplayOptions(limit=2))
    assert limited.message_ids == ["m-1", "m-2"] and limited.incomplete


async def test_the_replay_goes_to_the_source_queue_with_the_body_unchanged_and_the_audit_headers():
    sqs = FakeSqs(_three()[:1])
    await _admin(sqs).replay_events("orders.placed", APP)
    (sent,) = sqs.sent
    assert sent["QueueUrl"].endswith(queue_for("pt-", APP, "orders.placed")) and not sent["QueueUrl"].endswith("__dlq") and sent["MessageBody"] == '{"secret":1}'
    headers = json.loads(sent["MessageAttributes"][HEADERS_ATTRIBUTE]["StringValue"])
    assert headers["x-message-id"] == "m-1" and headers["x-replay-count"] == "1" and "x-error-consumer" not in headers and "x-retry-count" not in headers
    assert list(sent["MessageAttributes"]) == [HEADERS_ATTRIBUTE]


async def test_a_custom_header_keeps_its_casing_through_a_replay_and_a_garbled_count_is_unknown():
    parked = _parked(headers={"X-Tenant": "acme", "x-replay-count": "²"})
    sqs = FakeSqs([parked])
    await _admin(sqs).replay_events("orders.placed", APP)
    headers = json.loads(sqs.sent[0]["MessageAttributes"][HEADERS_ATTRIBUTE]["StringValue"])
    assert headers["X-Tenant"] == "acme" and "x-tenant" not in headers                  # a case-sensitive consumer still finds it
    assert headers["x-replay-count"] == "1"
    assert describe(parked, "q", "app-a", "q__dlq", False).replay_count == 0


async def test_the_hold_of_the_whole_received_batch_is_renewed_while_a_rate_limit_pauses_the_run():
    sqs = FakeSqs(_three())
    await _admin(sqs).replay_events("orders.placed", APP, ReplayOptions(min_interval=0.001))
    assert "rh-m-3" in sqs.renewed and len(sqs.deleted) == 3                              # the last message is renewed before the first is even handled


async def test_an_audit_sink_that_throws_loses_nothing():
    def boom(_):
        raise RuntimeError("down")

    assert (await _admin(FakeSqs(_three()[:1]), boom).replay_events("orders.placed", APP)).message_ids == ["m-1"]


@pytest.mark.parametrize("operation, capability, permission", [("inspect", TransportCapabilities.FAILED_MESSAGE_INSPECT, "sqs:ReceiveMessage"),
                                                                ("count", TransportCapabilities.FAILED_MESSAGE_COUNT, "sqs:GetQueueAttributes"),
                                                                ("replay", TransportCapabilities.FAILED_MESSAGE_REPLAY, "sqs:ReceiveMessage")])
async def test_without_the_permission_every_operation_refuses_naming_the_action_before_changing_anything(operation, capability, permission):
    op = {"inspect": "receive_message", "count": "get_queue_attributes", "replay": "receive_message"}[operation]
    sqs = FakeSqs(_three(), fail={(op, None): _error("AccessDenied", 403)})
    admin = _admin(sqs)
    with pytest.raises(UnsupportedTransportCapabilityError, match=permission) as caught:
        if operation == "inspect":
            await admin.inspect_events("orders.placed", APP)
        elif operation == "count":
            await admin.count_events("orders.placed", APP)
        else:
            await admin.replay_events("orders.placed", APP)
    assert caught.value.capability is capability and not sqs.sent and not sqs.deleted


async def test_a_missing_send_permission_stops_before_anything_is_deleted():
    sqs = FakeSqs(_three(), fail={("send_message", None): _error("AccessDenied", 403)})
    with pytest.raises(UnsupportedTransportCapabilityError, match="sqs:SendMessage"):
        await _admin(sqs).replay_events("orders.placed", APP)
    assert not sqs.deleted and len(sqs.released) == 3


async def test_bad_credentials_are_not_reported_as_a_missing_permission():
    sqs = FakeSqs([], fail={("get_queue_url", None): _error("InvalidClientTokenId", 403)})
    with pytest.raises(ClientError):
        await _admin(sqs).inspect_events("orders.placed", APP)


async def test_missing_queues_are_named_and_the_subscription_one_says_it_was_never_enabled():
    parking = parking_queue_for(queue_for("pt-", APP, "orders.placed"))
    with pytest.raises(TransportResourceMissingError, match=parking):
        await _admin(FakeSqs([], missing={parking})).inspect_events("orders.placed", APP)
    source = queue_for("pt-", APP, "orders.placed")
    with pytest.raises(TransportResourceMissingError, match="nowhere to replay to"):
        await _admin(FakeSqs([], missing={source})).replay_events("orders.placed", APP)
    sdl = subscription_dead_letter_queue_for(source)
    with pytest.raises(TransportResourceMissingError, match="SubscriptionDeadLetterQueue was never enabled"):
        await _admin(FakeSqs([], missing={sdl})).inspect_subscription_failures("orders.placed", APP)


async def test_the_count_is_approximate_and_says_so():
    count = await _admin(FakeSqs([])).count_events("orders.placed", APP)
    assert (count.count, count.exact, count.method) == (3, False, "sqs-approximate")


@pytest.mark.parametrize("limit", [0, 1001])
async def test_a_limit_outside_the_bounds_is_refused(limit):
    with pytest.raises(ValueError, match="between 1 and 1000"):
        await _admin(FakeSqs([])).inspect_events("orders.placed", APP, limit=limit)
    with pytest.raises(ValueError, match="between 1 and 1000"):
        await _admin(FakeSqs([])).replay_events("orders.placed", APP, ReplayOptions(limit=limit))


# -- LocalStack --------------------------------------------------------------------------------------------------------
async def _park_faults(topic: str, n: int) -> list[str]:
    handler = Script(lambda message, _n: InboundResult(Disposition.FAULT, "dependency was down"))
    consumer, producer = await _transports(topic, APP, handler)
    ids = []
    try:
        for i in range(n):
            message = _message(topic, str(i))
            ids.append(message.headers["x-message-id"])
            await producer.publish(message)
        await _until(lambda: len(handler.seen) >= n, 30)
        await asyncio.sleep(1)
    finally:
        await _close(consumer, producer)
    return ids


async def _parking_depth(topic: str) -> int:
    async with _Raw() as raw:
        url = (await raw.sqs.get_queue_url(QueueName=parking_queue_for(queue_for("pt-", APP, topic))))["QueueUrl"]
        a = (await raw.sqs.get_queue_attributes(QueueUrl=url, AttributeNames=["All"]))["Attributes"]
        return int(a["ApproximateNumberOfMessages"]) + int(a["ApproximateNumberOfMessagesNotVisible"])


@localstack
async def test_inspect_and_count_show_the_parked_messages_and_give_them_back():
    topic = _unique()
    ids = await _park_faults(topic, 3)
    async with AwsFailedMessageAdmin(_options()) as admin:
        records = await admin.inspect_events(topic, APP)
        assert sorted(r.message_id for r in records) == sorted(ids)
        record = records[0]
        assert record.failure_stage is FailureStage.CONSUMER_PROCESSING and record.consumer_application == APP and record.native_reason == "fault"
        assert record.native_description and "dependency was down" in record.native_description and record.attempts is None
        assert record.payload is None and (await admin.inspect_events(topic, APP, show_payload=True))[0].payload
        assert len(await admin.inspect_events(topic, APP, limit=2)) == 2
        assert len(await admin.inspect_events(topic, APP)) == 3                      # given back at once: a second look sees them all
        await _until(lambda: True)
        count = await admin.count_events(topic, APP)
        assert count.method == "sqs-approximate" and not count.exact and count.count == 3
        with pytest.raises(TransportResourceMissingError):
            await admin.inspect_events(_unique(), APP)


@localstack
async def test_replay_dry_run_selection_and_two_operators_never_replay_a_message_twice():
    topic = _unique()
    ids = await _park_faults(topic, 4)
    healthy = Script(lambda message, _n: InboundResult(Disposition.ACK))
    audit: list[str] = []
    async with AwsFailedMessageAdmin(_options(), audit.append) as admin, AwsFailedMessageAdmin(_options()) as other:
        dry = await admin.replay_events(topic, APP, ReplayOptions(dry_run=True))
        assert dry.dry_run and sorted(dry.message_ids) == sorted(ids)
        await asyncio.sleep(1)
        assert await _parking_depth(topic) == 4                                      # nothing sent, nothing deleted

        one = await admin.replay_events(topic, APP, ReplayOptions(message_ids=[ids[0]]))
        assert one.message_ids == [ids[0]] and one.failure is None
        assert any(line.startswith("replayed ") and ids[0] in line for line in audit)

        both = await asyncio.gather(admin.replay_events(topic, APP, ReplayOptions(limit=10)), other.replay_events(topic, APP, ReplayOptions(limit=10)))
        everyone = [i for r in both for i in r.message_ids]
        assert sorted(everyone) == sorted(ids[1:])                                   # each remaining message exactly once between them
        await asyncio.sleep(1)
        assert await _parking_depth(topic) == 0

    consumer, producer = await _transports(topic, APP, healthy)
    try:
        await _until(lambda: len(healthy.seen) >= 4, 30)
    finally:
        await _close(consumer, producer)
    assert sorted(m.headers["x-message-id"] for m in healthy.seen) == sorted(ids)
    assert all(m.headers["x-replay-count"] == "1" and "x-error-consumer" not in m.headers and m.headers.get("x-retry-count", "0") == "0" for m in healthy.seen)


@localstack
async def test_a_message_that_is_not_polytransit_stays_parked_and_a_gone_source_is_reported_by_name():
    topic = _unique()
    ids = await _park_faults(topic, 1)
    source = queue_for("pt-", APP, topic)
    async with _Raw() as raw, AwsFailedMessageAdmin(_options()) as admin:
        parking_url = (await raw.sqs.get_queue_url(QueueName=parking_queue_for(source)))["QueueUrl"]
        await raw.sqs.send_message(QueueUrl=parking_url, MessageBody="not a polytransit message", MessageAttributes={PARKED_REASON_ATTRIBUTE: {"DataType": "String", "StringValue": "unrecognized"}})
        await asyncio.sleep(1)
        report = await admin.replay_events(topic, APP, ReplayOptions(limit=10))
        assert report.message_ids == ids and len(report.unreplayable) == 1
        await asyncio.sleep(1)
        assert await _parking_depth(topic) == 1                                      # the foreign message is still there
        await raw.sqs.delete_queue(QueueUrl=(await raw.sqs.get_queue_url(QueueName=source))["QueueUrl"])
        with pytest.raises(TransportResourceMissingError, match="nowhere to replay to"):
            await admin.replay_events(topic, APP)


@localstack
async def test_the_subscription_dead_letter_queue_is_inspected_and_counted_apart_from_the_parking_queue():
    topic = _unique()
    queue = queue_for("pt-", APP, topic)
    sdl = subscription_dead_letter_queue_for(queue)
    async with _Raw() as raw, AwsFailedMessageAdmin(_options()) as admin:
        url = (await raw.sqs.create_queue(QueueName=sdl))["QueueUrl"]
        mid = str(uuid.uuid4())
        await raw.sqs.send_message(QueueUrl=url, MessageBody='{"x":1}', MessageAttributes={"ERROR_CODE": {"DataType": "String", "StringValue": "AccessDenied"},
                                                                                          "ERROR_MESSAGE": {"DataType": "String", "StringValue": "queue policy forbids SNS"},
                                                                                          HEADERS_ATTRIBUTE: {"DataType": "String", "StringValue": json.dumps({"x-message-id": mid})}})
        await asyncio.sleep(1)
        (record,) = await admin.inspect_subscription_failures(topic, APP)
        assert record.message_id == mid and record.failure_stage is FailureStage.PUBLISH_TO_SUBSCRIPTION and record.native_reason == "AccessDenied"
        assert record.native_description == "queue policy forbids SNS" and record.native_address == sdl
        assert (await admin.count_subscription_failures(topic, APP)).count == 1
        with pytest.raises(TransportResourceMissingError, match="parking queue"):
            await admin.inspect_events(topic, APP)                                   # the consumer parking queue is a different place, and absent here
        await raw.sqs.delete_queue(QueueUrl=url)
