"""PT-925: the pluggable transport abstraction. Needs no broker: an in-process transport stands in for RabbitMQ."""
import pytest

from polytransit import (
    EndpointNotFoundError, InMemoryTransport, Messaging, PublishOutcome, PublishOutcomeUnknownError, PublishRejectedError, RabbitMqTransport,
    TransportCapabilities, TransportUnavailableError, UnroutableMessageError, UnsupportedTransportCapabilityError, classify_publish_outcome,
)


def test_outcomes_are_classified_for_every_provider_the_same_way():
    assert classify_publish_outcome(None) is PublishOutcome.ACCEPTED
    assert classify_publish_outcome(TransportUnavailableError("x")) is PublishOutcome.NOT_SENT
    assert classify_publish_outcome(PublishOutcomeUnknownError("x")) is PublishOutcome.UNKNOWN        # a subclass of unavailable: not NOT_SENT
    assert classify_publish_outcome(PublishRejectedError("x")) is PublishOutcome.REJECTED
    assert classify_publish_outcome(UnroutableMessageError("x")) is PublishOutcome.UNROUTABLE
    assert classify_publish_outcome(EndpointNotFoundError("e", "x")) is PublishOutcome.UNROUTABLE
    with pytest.raises(ValueError):
        classify_publish_outcome(ValueError("a bug is not an outcome"))


def test_amqp_url_and_transport_are_mutually_exclusive():
    with pytest.raises(ValueError, match="not both"):
        Messaging("app", amqp_url="amqp://x", transport=InMemoryTransport())


def test_amqp_url_builds_the_rabbitmq_adapter_and_declares_its_capabilities():
    m = Messaging("app", amqp_url="amqp://x")
    assert isinstance(m.transport, RabbitMqTransport) and m.transport.provider == "rabbitmq"
    for capability in (TransportCapabilities.EVENTS, TransportCapabilities.COMMANDS, TransportCapabilities.REQUEST_REPLY, TransportCapabilities.NOTIFICATIONS):
        assert capability in m.transport.capabilities


def test_an_unsupported_capability_fails_when_declared_not_at_runtime():
    m = Messaging("app", transport=InMemoryTransport())
    with pytest.raises(UnsupportedTransportCapabilityError) as ex:
        m.requests("a.ask:1.0", "a.answer:1.0", validate=False)
    assert ex.value.provider == "memory" and ex.value.capability is TransportCapabilities.REQUEST_REPLY


async def test_events_round_trip_through_a_custom_transport():
    transport = InMemoryTransport("app")
    m = Messaging("app", transport=transport)
    got = []

    async def handler(ctx):
        got.append(ctx.payload)

    m.publishes("scratch.note:1.0", validate=False)
    m.consumes("scratch.note:1.0", handler, validate=False)
    await m.start()
    try:
        await m.publish("scratch.note", {"text": "hi"})
    finally:
        await m.stop()
    assert got == [{"text": "hi"}]
    assert transport.published[0].headers["x-message-id"] == transport.published[0].message_id


async def test_a_command_to_an_unknown_endpoint_is_unroutable():
    m = Messaging("app", transport=InMemoryTransport("app"))
    m.sends("scratch.do:1.0", validate=False)
    await m.start()
    try:
        with pytest.raises(EndpointNotFoundError):
            await m.send("scratch.do", "nobody", {"x": 1})
    finally:
        await m.stop()


async def test_publishing_before_start_is_not_sent():
    m = Messaging("app", transport=InMemoryTransport())
    m.publishes("scratch.note:1.0", validate=False)
    with pytest.raises(TransportUnavailableError):
        await m.publish("scratch.note", {"text": "x"})


def test_rabbitmq_options_conflict_with_a_custom_transport_and_names_must_match():
    with pytest.raises(ValueError, match="RabbitMQ adapter"):
        Messaging("app", transport=InMemoryTransport("app"), fail_on_unroutable=True)
    with pytest.raises(ValueError, match="serves application"):
        Messaging("orders", transport=InMemoryTransport("billing"))


async def test_a_message_nobody_consumes_is_unroutable_on_the_memory_transport():
    from polytransit import UnroutableMessageError
    m = Messaging("app", transport=InMemoryTransport("app"))
    m.publishes("scratch.note:1.0", validate=False)
    await m.start()
    try:
        with pytest.raises(UnroutableMessageError):
            await m.publish("scratch.note", {"text": "x"})
    finally:
        await m.stop()
