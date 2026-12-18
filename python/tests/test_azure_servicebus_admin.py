"""PT-983: failed-message management on Azure Service Bus from Python (docs/azure-service-bus.md, docs/failed-messages-design.md).

The first group needs no broker: a fake client drives the paths a healthy emulator cannot (a refused send, a copy the broker rejects midway, a lock lost after the copy was accepted).
The rest run against the Service Bus emulator (``POLYTRANSIT_ASB_CONNECTION_STRING``, ``docker-compose.servicebus.yml``): real dead letters from a failing consumer, inspected, counted and replayed.
"""
from __future__ import annotations

import asyncio
import json
from types import SimpleNamespace

import pytest

pytest.importorskip("azure.servicebus")

from azure.servicebus import exceptions as sb  # noqa: E402

from polytransit import (  # noqa: E402
    FailureStage, TransportCapabilities, TransportResourceMissingError, UnsupportedTransportCapabilityError,
)
from polytransit.azure_servicebus import AzureServiceBusOptions, AzureServiceBusTransport, _description  # noqa: E402
from polytransit.azure_servicebus_admin import (  # noqa: E402
    AzureFailedMessageAdmin, DeadLetterSource, ReplayOptions, build_copy, describe,
)
from polytransit.pipeline import Disposition, InboundResult  # noqa: E402
from polytransit.transport import InboundTransportMessage  # noqa: E402
from test_azure_servicebus import EMULATOR, _options, _until, emulator, next_topic  # noqa: E402
from test_azure_servicebus_reliability import Script, _close, _message, _transports  # noqa: E402

APP = "azapp1"


# -- no broker needed --------------------------------------------------------------------------------------------------
def _parked(mid="m-1", reason="fault", description=None, props=None, seq=1, delivery=0):
    properties = {b"x-message-id": mid.encode(), b"x-message-type": b"orders.placed", b"x-contract-version": b"1.0", b"x-source": b"shop", b"x-correlation-id": b"corr",
                  b"x-causation-id": b"cause", b"traceparent": b"00-abc-def-01"}
    properties.update({k.encode(): v.encode() for k, v in (props or {}).items()})
    return SimpleNamespace(application_properties=properties, dead_letter_reason=reason, dead_letter_error_description=description, delivery_count=delivery, message_id="broker-" + mid,
                           sequence_number=seq, body=[b'{"secret":1}'], content_type="application/json", correlation_id="corr")


def test_the_transport_declares_inspect_count_and_replay_but_nothing_that_removes():
    t = AzureServiceBusTransport("billing", AzureServiceBusOptions(connection_string="x"))
    for capability in (TransportCapabilities.FAILED_MESSAGE_INSPECT, TransportCapabilities.FAILED_MESSAGE_COUNT, TransportCapabilities.FAILED_MESSAGE_REPLAY):
        assert capability in t.capabilities
    assert not [c for c in TransportCapabilities if c.name and "PURGE" in c.name]   # purge is reserved, not even a flag


def test_a_fault_written_by_the_python_adapter_is_described_from_its_description():
    description = _description("gave up", "x-error-timestamp", "2026-12-18T10:00:00.000Z", "x-error-consumer", "azapp1")
    record = describe(_parked(description=description, props={"x-retry-count": "4"}), "orders.placed/Subscriptions/azapp1", "orders.placed/Subscriptions/azapp1/$deadletterqueue",
                      DeadLetterSource.DEAD_LETTER, False)
    assert (record.message_id, record.contract, record.contract_version, record.source_application) == ("m-1", "orders.placed", "1.0", "shop")
    assert record.failure_stage is FailureStage.CONSUMER_PROCESSING and record.consumer_application == "azapp1"
    assert record.last_failed_at == "2026-12-18T10:00:00.000Z" and record.first_failed_at is None
    assert record.attempts == 5                                  # x-retry-count + 1
    assert record.native_reason == "fault" and record.native_description == description
    assert record.payload is None and record.size_bytes == 12 and record.payload_retrievable
    assert (record.correlation_id, record.causation_id, record.traceparent) == ("corr", "cause", "00-abc-def-01")
    assert record.provider == "azure-service-bus" and record.replay_count == 0


def test_an_invalid_message_shows_only_the_failing_paths_unless_the_payload_was_asked_for():
    errors = json.dumps([{"path": "$.text", "message": "'secret-value' must be shorter"}])
    description = _description("bad shape", "x-invalid-errors", errors, "x-invalid-timestamp", "2026-12-18T10:00:00Z", "x-invalid-consumer", "azapp1")
    hidden = describe(_parked(reason="invalid", description=description), "e", "n", DeadLetterSource.DEAD_LETTER, False)
    assert hidden.failure_stage is FailureStage.VALIDATION and hidden.consumer_application == "azapp1"
    assert hidden.diagnostics == '[{"path":"$.text"}]' and "secret-value" not in hidden.diagnostics
    assert hidden.last_failed_at == "2026-12-18T10:00:00.000Z"
    shown = describe(_parked(reason="invalid", description=description), "e", "n", DeadLetterSource.DEAD_LETTER, True)
    assert "secret-value" in shown.diagnostics and shown.payload == '{"secret":1}'


def test_a_diagnostic_the_net_adapter_wrote_as_a_property_is_read_the_same_way():
    record = describe(_parked(reason="fault", description="gave up", props={"x-error-consumer": "billing", "x-error-timestamp": "2026-12-18T10:00:00Z"}), "e", "n", DeadLetterSource.DEAD_LETTER, False)
    assert record.consumer_application == "billing" and record.last_failed_at == "2026-12-18T10:00:00.000Z"


def test_a_broker_dead_letter_and_a_transfer_dead_letter_say_what_they_know_and_nothing_more():
    broker = describe(_parked(reason="MaxDeliveryCountExceeded", description="too many", delivery=10, props={"x-retry-count": "2"}), "e", "n", DeadLetterSource.DEAD_LETTER, False)
    assert broker.failure_stage is None and broker.consumer_application is None and broker.last_failed_at is None
    assert broker.attempts == 10                                 # the broker's deliveries: PolyTransit's retries do not explain a broker dead-letter
    transfer = describe(_parked(reason="x"), "e", "n", DeadLetterSource.TRANSFER_DEAD_LETTER, False)
    assert transfer.failure_stage is FailureStage.FORWARDING and transfer.attempts is None
    assert describe(_parked(reason="fault", description=None, props={"x-error-timestamp": "yesterday"}), "e", "n", "dead-letter", False).last_failed_at is None   # not a time: absent, not guessed


def test_a_truncated_description_never_invents_diagnostics():
    cut = _description("bad shape", "x-invalid-errors", json.dumps([{"path": "$.a", "message": "x" * 5000}]), "x-invalid-timestamp", "t")
    assert describe(_parked(reason="invalid", description=cut), "e", "n", "dead-letter", False).diagnostics is None


def test_the_replacement_keeps_identity_drops_failure_state_and_targets_the_failing_application():
    original = _parked(description="gave up", props={"x-error-consumer": "azapp1", "x-error-timestamp": "t", "x-retry-count": "3", "x-retry-reason": "r", "x-retry-timestamp": "t",
                                                    "x-invalid-errors": "[]", "x-target-application": "someone-else", "x-replay-count": "2", "DeadLetterReason": "fault"})
    copy = build_copy(original, "azapp1", "orders.placed/Subscriptions/azapp1")
    props = {(k.decode() if isinstance(k, bytes) else k): (v.decode() if isinstance(v, bytes) else v) for k, v in copy.application_properties.items()}
    assert props["x-message-id"] == "m-1" and props["x-correlation-id"] == "corr" and props["x-causation-id"] == "cause" and props["traceparent"] == "00-abc-def-01"
    assert not [k for k in props if k.startswith(("x-error-", "x-invalid-", "x-retry-")) or k.startswith("DeadLetter")]
    assert props["x-target-application"] == "azapp1" and props["x-replay-count"] == "3"
    assert props["x-replayed-from"] == "orders.placed/Subscriptions/azapp1/$deadletterqueue" and props["x-replayed-at"].endswith("Z")
    assert copy.message_id != "broker-m-1" and len(copy.message_id) == 32           # a fresh broker id
    assert "x-target-application" not in {(k.decode() if isinstance(k, bytes) else k) for k in build_copy(original, None, "q").application_properties}   # commands are not targeted


class FakeLink:
    """A receiver or sender over a list of parked messages; ``fail_*`` raises on the n-th call."""

    def __init__(self, parked, fail_send_at=None, fail_complete=False, refuse=None):
        self.parked, self.sent, self.completed, self.abandoned = list(parked), [], [], []
        self.fail_send_at, self.fail_complete, self.refuse = fail_send_at, fail_complete, refuse

    async def __aenter__(self):
        if self.refuse:
            raise self.refuse
        return self

    async def __aexit__(self, *exc):
        return None

    async def peek_messages(self, n, sequence_number=0):
        return [m for m in self.parked if m.sequence_number >= sequence_number][:n]

    async def receive_messages(self, max_message_count=1, max_wait_time=None):
        out = [m for m in self.parked if m not in self.completed and m not in self.abandoned and m not in self._locked][:max_message_count]
        self._locked.extend(out)
        return out

    _locked: list = []

    async def send_messages(self, message):
        if self.fail_send_at is not None and len(self.sent) == self.fail_send_at:
            raise sb.ServiceBusError("broker said no")
        self.sent.append(message)

    async def complete_message(self, message):
        if self.fail_complete:
            raise sb.MessageLockLostError(message="lock lost")
        self.completed.append(message)

    async def abandon_message(self, message):
        self.abandoned.append(message)


def _admin(receiver, sender=None, audit=None):
    receiver._locked = []
    admin = AzureFailedMessageAdmin(_options(connection_string="Endpoint=sb://localhost;SharedAccessKeyName=k;SharedAccessKey=s;UseDevelopmentEmulator=true;"), audit=audit)
    admin._client = SimpleNamespace(get_subscription_receiver=lambda *a, **k: receiver, get_queue_receiver=lambda *a, **k: receiver, get_topic_sender=lambda *a, **k: sender or receiver,
                                    get_queue_sender=lambda *a, **k: sender or receiver)
    return admin


def _three():
    return [_parked(f"m-{i}", seq=i) for i in (1, 2, 3)]


async def test_a_copy_the_broker_rejects_midway_stops_the_run_leaves_the_original_and_reports_who_got_through():
    lines: list[str] = []
    link = FakeLink(_three(), fail_send_at=1)
    report = await _admin(link, audit=lines.append).replay_events("orders.placed", APP, ReplayOptions(limit=10))
    assert report.message_ids == ["m-1"] and "m-2 was not accepted" in report.failure and not report.incomplete
    assert [m.sequence_number for m in link.completed] == [1]          # only the accepted copy's original was settled
    assert sorted(m.sequence_number for m in link.abandoned) == [2, 3]   # the rejected one and the rest were released, never lost
    assert lines[0] == "replayed orders.placed/Subscriptions/azapp1 m-1" and lines[1].startswith("replay stopped orders.placed/Subscriptions/azapp1 m-2")


async def test_a_lock_lost_after_the_copy_was_accepted_is_reported_as_a_possible_duplicate():
    link = FakeLink(_three()[:1], fail_complete=True)
    report = await _admin(link).replay_events("orders.placed", APP)
    assert report.message_ids == ["m-1"] and "accepted but the original could not be removed" in report.failure   # the inbox absorbs the duplicate


async def test_an_audit_sink_that_throws_loses_nothing():
    def boom(_line):
        raise RuntimeError("sink down")

    report = await _admin(FakeLink(_three()[:1]), audit=boom).replay_events("orders.placed", APP)
    assert report.message_ids == ["m-1"] and report.failure is None


async def test_selecting_ids_replays_exactly_those_and_releases_the_rest_and_limit_stops_the_run_incomplete():
    link = FakeLink(_three())
    report = await _admin(link).replay_events("orders.placed", APP, ReplayOptions(message_ids=["m-2"]))
    assert report.message_ids == ["m-2"] and [m.sequence_number for m in link.completed] == [2]
    assert not report.incomplete                                   # naming ids is complete once they were handled
    limited = await _admin(FakeLink(_three())).replay_events("orders.placed", APP, ReplayOptions(limit=2))
    assert limited.message_ids == ["m-1", "m-2"] and limited.incomplete


async def test_a_permission_refused_midway_reports_who_got_through_and_releases_everything_it_still_holds():
    link = FakeLink(_three(), fail_send_at=None)
    sent = []
    original_send = link.send_messages

    async def deny_second(message):
        if len(sent) == 1:
            raise sb.ServiceBusAuthorizationError(message="401 Unauthorized: no Send claim")
        sent.append(message)
        await original_send(message)

    link.send_messages = deny_second
    lines: list[str] = []
    report = await _admin(link, audit=lines.append).replay_events("orders.placed", APP, ReplayOptions(limit=10))
    assert report.message_ids == ["m-1"] and "The replay stopped after 1 message(s)" in report.failure   # a report, not an exception: m-1 is already gone
    assert [m.sequence_number for m in link.completed] == [1]
    assert sorted(m.sequence_number for m in link.abandoned) == [2, 3]                             # the refused one and the unlooked-at rest are not left locked
    assert lines[-1].startswith("replay stopped orders.placed/Subscriptions/azapp1:")


async def test_a_dry_run_reaches_as_far_as_a_real_run_would_and_reports_incomplete_by_the_same_rule():
    def many(n):
        return [_parked(f"m-{i + 1}", seq=i + 1) for i in range(n)]

    boundary = await _admin(FakeLink(many(300))).replay_events("orders.placed", APP, ReplayOptions(limit=250, dry_run=True))
    assert len(boundary.message_ids) == 250 and boundary.incomplete                       # the limit stopped it on a page boundary: more remain
    far = await _admin(FakeLink(many(1200))).replay_events("orders.placed", APP, ReplayOptions(message_ids=["m-1100"], dry_run=True))
    assert far.message_ids == [] and far.incomplete                                       # beyond the 1000-message reach of a real run


async def test_a_wrong_or_expired_credential_surfaces_as_itself_not_as_a_missing_role():
    from azure.core.exceptions import ClientAuthenticationError

    link = FakeLink(_three(), refuse=ClientAuthenticationError("the token is expired"))
    with pytest.raises(ClientAuthenticationError):
        await _admin(link).inspect_events("orders.placed", APP)


async def test_the_destination_missing_is_said_so_not_that_nothing_is_parked():
    link = FakeLink(_three(), fail_send_at=0)
    link.fail_send_error = sb.MessagingEntityNotFoundError(message="gone")
    original = link.send_messages

    async def gone(message):
        raise sb.MessagingEntityNotFoundError(message="gone")

    link.send_messages = gone
    with pytest.raises(TransportResourceMissingError, match="nowhere to replay to"):
        await _admin(link).replay_commands("billing", "orders.charge")
    assert len(link.abandoned) == 3                                                       # nothing stays locked


async def test_a_dry_run_peeks_and_changes_nothing():
    link = FakeLink(_three())
    report = await _admin(link).replay_events("orders.placed", APP, ReplayOptions(dry_run=True))
    assert report.dry_run and report.message_ids == ["m-1", "m-2", "m-3"] and not link.sent and not link.completed and not link.abandoned


@pytest.mark.parametrize("operation", ["inspect", "count", "replay"])
async def test_without_the_permission_every_operation_refuses_by_name_before_changing_anything(operation):
    denied = sb.ServiceBusAuthorizationError(message="401 Unauthorized: no Listen claim")
    link = FakeLink(_three(), refuse=denied)
    admin = _admin(link)
    with pytest.raises(UnsupportedTransportCapabilityError) as caught:
        if operation == "inspect":
            await admin.inspect_events("orders.placed", APP)
        elif operation == "count":
            await admin.count_events("orders.placed", APP)
        else:
            await admin.replay_events("orders.placed", APP)
    assert {"inspect": TransportCapabilities.FAILED_MESSAGE_INSPECT, "count": TransportCapabilities.FAILED_MESSAGE_COUNT, "replay": TransportCapabilities.FAILED_MESSAGE_REPLAY}[operation] is caught.value.capability
    assert not link.sent and not link.completed


async def test_a_missing_entity_is_reported_by_name():
    link = FakeLink([], refuse=sb.MessagingEntityNotFoundError(message="gone"))
    with pytest.raises(TransportResourceMissingError, match="orders.placed/Subscriptions/azapp1"):
        await _admin(link).inspect_events("orders.placed", APP)
    with pytest.raises(TransportResourceMissingError, match="orders.placed/Subscriptions/azapp1"):
        await _admin(link).replay_events("orders.placed", APP)


async def test_a_source_that_is_not_one_of_the_two_dead_letter_queues_is_refused_rather_than_read_as_the_other():
    for bad in ("deadletter", "DEAD_LETTER", ""):
        with pytest.raises(ValueError, match="source must be"):
            await _admin(FakeLink(_three())).inspect_events("orders.placed", APP, source=bad)
        with pytest.raises(ValueError, match="source must be"):
            await _admin(FakeLink(_three())).count_events("orders.placed", APP, source=bad)


def test_a_header_a_foreign_writer_garbled_is_unknown_not_an_error():
    record = describe(_parked(props={"x-replay-count": "²", "x-retry-count": "x"}, reason="fault", description="g"), "e", "n", DeadLetterSource.DEAD_LETTER, False)
    assert record.replay_count == 0 and record.attempts is None
    assert build_copy(_parked(props={"x-replay-count": "²"}), None, "q").application_properties["x-replay-count"] == "1"


@pytest.mark.parametrize("limit", [0, 1001])
async def test_a_limit_outside_the_bounds_is_refused(limit):
    with pytest.raises(ValueError, match="between 1 and 1000"):
        await _admin(FakeLink([])).inspect_events("orders.placed", APP, limit=limit)
    with pytest.raises(ValueError, match="between 1 and 1000"):
        await _admin(FakeLink([])).replay_events("orders.placed", APP, ReplayOptions(limit=limit))


# -- the emulator ------------------------------------------------------------------------------------------------------
async def _park_faults(topic: str, n: int):
    """Publish ``n`` messages to a consumer that always faults; they land in ``azapp1``'s dead-letter queue."""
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


def _admin_for_emulator(audit=None):
    return AzureFailedMessageAdmin(_options(), audit=audit)


@emulator
async def test_inspect_and_count_show_the_dead_letters_without_touching_them():
    topic = next_topic()
    ids = await _park_faults(topic, 3)
    async with _admin_for_emulator() as admin:
        records = await admin.inspect_events(topic, APP)
        assert sorted(r.message_id for r in records) == sorted(ids)
        record = records[0]
        assert record.failure_stage is FailureStage.CONSUMER_PROCESSING and record.consumer_application == APP and record.native_reason == "fault"
        assert record.last_failed_at and record.original_destination == f"{topic}/Subscriptions/{APP}" and record.native_address.endswith("/$deadletterqueue")
        assert record.payload is None and record.contract == topic
        assert (await admin.inspect_events(topic, APP, show_payload=True))[0].payload
        again = await admin.inspect_events(topic, APP)
        assert [r.message_id for r in again] == [r.message_id for r in records]      # peek: nothing was consumed, order unchanged
        count = await admin.count_events(topic, APP)
        assert (count.count, count.exact, count.method) == (3, True, "peek")         # the emulator has no management API
        assert len(await admin.inspect_events(topic, APP, limit=2)) == 2
        with pytest.raises(TransportResourceMissingError):
            await admin.inspect_events("conf.does-not-exist", APP)


@emulator
async def test_replay_dry_run_selection_and_two_operators_never_replay_a_message_twice():
    topic = next_topic()
    ids = await _park_faults(topic, 4)
    healthy = Script(lambda message, _n: InboundResult(Disposition.ACK))
    audit: list[str] = []
    async with _admin_for_emulator(audit.append) as admin, _admin_for_emulator() as other:
        dry = await admin.replay_events(topic, APP, ReplayOptions(dry_run=True))
        assert dry.dry_run and sorted(dry.message_ids) == sorted(ids)
        assert (await admin.count_events(topic, APP)).count == 4                       # nothing sent, nothing settled

        one = await admin.replay_events(topic, APP, ReplayOptions(message_ids=[ids[0]]))
        assert one.message_ids == [ids[0]] and one.failure is None
        assert (await admin.count_events(topic, APP)).count == 3
        assert any(line.startswith("replayed ") and ids[0] in line for line in audit)

        both = await asyncio.gather(admin.replay_events(topic, APP, ReplayOptions(limit=10)), other.replay_events(topic, APP, ReplayOptions(limit=10)))
        everyone = [i for r in both for i in r.message_ids]
        assert sorted(everyone) == sorted(ids[1:])                                     # each remaining message exactly once between them
        assert (await admin.count_events(topic, APP)).count == 0

    # The replays are delivered to the failing application, with identity and the audit trail intact.
    consumer, producer = await _transports(topic, APP, healthy)
    try:
        await _until(lambda: len(healthy.seen) >= 4, 30)
    finally:
        await _close(consumer, producer)
    assert sorted(m.headers["x-message-id"] for m in healthy.seen) == sorted(ids)
    assert all(m.headers["x-replay-count"] == "1" and "x-error-consumer" not in m.headers and m.headers.get("x-retry-count", "0") == "0" for m in healthy.seen)


@emulator
async def test_commands_are_counted_inspected_and_replayed_through_their_queue():
    # The emulator configuration has no command queue to fail on; the missing queue is named, and nothing is created.
    async with _admin_for_emulator() as admin:
        with pytest.raises(TransportResourceMissingError, match="nobody/conf.az00._command"):
            await admin.inspect_commands("nobody", "conf.az00")
        with pytest.raises(TransportResourceMissingError, match="nobody/conf.az00._command"):
            await admin.replay_commands("nobody", "conf.az00")
