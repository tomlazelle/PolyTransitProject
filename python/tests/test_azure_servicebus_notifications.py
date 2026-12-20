"""Contract notifications on Azure Service Bus (docs/contract-notifications-cloud-design.md).

The listener tests need an emulator of their own, because the shared one is at its 50-entity limit:
``POLYTRANSIT_ASB_CONFIG=./conformance/servicebus/notifications-emulator-config.json POLYTRANSIT_ASB_AMQP_PORT=5674 docker compose -p ptnotify -f docker-compose.servicebus.yml up -d --wait``
and ``POLYTRANSIT_ASB_NOTIFICATIONS_CONNECTION_STRING`` with that port. The emulator has no management API, so only a named subscription is exercised;
creating a subscription per process needs a real namespace (#295).
"""
from __future__ import annotations

import asyncio
import json
import os
import uuid

import pytest

pytest.importorskip("azure.servicebus")

from azure.servicebus import ServiceBusMessage  # noqa: E402
from azure.servicebus.aio import ServiceBusClient  # noqa: E402

from polytransit import StartupError, TransportCapabilities, TransportProvisioningMode, TransportResourceMissingError  # noqa: E402
from polytransit.azure_servicebus import NOTIFICATION_TOPIC, AzureServiceBusOptions, AzureServiceBusTransport  # noqa: E402
from polytransit.notifications import parse_notification  # noqa: E402

CONNECTION = os.environ.get("POLYTRANSIT_ASB_NOTIFICATIONS_CONNECTION_STRING")
emulator = pytest.mark.skipif(not CONNECTION, reason="needs the notifications Service Bus emulator (POLYTRANSIT_ASB_NOTIFICATIONS_CONNECTION_STRING)")
SUBSCRIPTION = "listener1"


def _body(version: str = "1.1") -> bytes:
    return json.dumps({"eventId": str(uuid.uuid4()), "type": "contract.published", "name": "orders.order-submitted", "version": version,
                       "hash": "sha256:" + "a" * 64, "publishedAt": "2026-12-20T10:00:00Z"}).encode()


def _transport(**kw) -> AzureServiceBusTransport:
    options = dict(connection_string=CONNECTION or "Endpoint=sb://localhost;SharedAccessKeyName=k;SharedAccessKey=v;UseDevelopmentEmulator=true;", use_management_api=False,
                   receive_wait=1.0, operation_timeout=10.0, max_retries=1)
    options.update(kw)
    return AzureServiceBusTransport("notifyapp", AzureServiceBusOptions(**options))


async def _announce(body: bytes) -> None:
    async with ServiceBusClient.from_connection_string(CONNECTION) as client, client.get_topic_sender(NOTIFICATION_TOPIC) as sender:
        await sender.send_messages(ServiceBusMessage(body, message_id=json.loads(body)["eventId"]))


async def _until(predicate, timeout: float = 30.0) -> None:
    deadline = asyncio.get_running_loop().time() + timeout
    while not predicate():
        assert asyncio.get_running_loop().time() < deadline, "timed out waiting"
        await asyncio.sleep(0.1)


def test_the_transport_declares_notifications_and_validates_the_subscription_name():
    assert TransportCapabilities.NOTIFICATIONS in _transport().capabilities
    with pytest.raises(ValueError):
        _transport(notification_subscription="x" * 51)
    with pytest.raises(ValueError):
        _transport(notification_subscription="bad name")


async def test_without_a_named_subscription_and_without_provisioning_the_start_says_what_is_needed():
    transport = _transport()   # VERIFY_EXISTING, no management API: nothing may be created
    await transport.start()
    try:
        with pytest.raises(TransportResourceMissingError, match="notification_subscription"):
            await transport.start_notifications(lambda body: asyncio.sleep(0))
    finally:
        await transport.stop()


@emulator
async def test_an_announcement_reaches_the_handler_and_the_resync_runs_after_the_listener_starts():
    transport = _transport(notification_subscription=SUBSCRIPTION)
    received: list[bytes] = []
    resynced: list[int] = []

    async def on_notification(body: bytes) -> None:
        received.append(body)

    async def on_resync() -> None:
        resynced.append(1)

    transport.on_reconnect(on_resync)
    await transport.start()
    try:
        await transport.start_notifications(on_notification)
        body = _body()
        await _announce(body)
        await _until(lambda: body in received)
        assert parse_notification(received[0])[1].version == "1.1"
        await _until(lambda: resynced)   # anything announced while no listener existed is repaired by reconciling
    finally:
        await transport.stop()


@emulator
async def test_a_missing_subscription_fails_startup_naming_it():
    transport = _transport(notification_subscription="nosuchsubscription")
    await transport.start()
    try:
        with pytest.raises(TransportResourceMissingError, match="nosuchsubscription"):
            await transport.start_notifications(lambda body: asyncio.sleep(0))
    finally:
        await transport.stop()


@emulator
async def test_stopping_and_starting_again_listens_again():
    transport = _transport(notification_subscription=SUBSCRIPTION)
    received: list[bytes] = []

    async def on_notification(body: bytes) -> None:
        received.append(body)

    await transport.start()
    await transport.start_notifications(on_notification)
    await transport.stop()
    await transport.start()
    try:
        await transport.start_notifications(on_notification)
        body = _body("1.2")
        await _announce(body)
        await _until(lambda: body in received)
    finally:
        await transport.stop()
