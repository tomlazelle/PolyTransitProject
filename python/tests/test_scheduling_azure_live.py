"""A Python scheduling client against a gateway that dispatches to Azure Service Bus (Gateway:Transport=azureservicebus).

    POLYTRANSIT_ASB_CONFIG=./conformance/servicebus/gateway-emulator-config.json POLYTRANSIT_ASB_AMQP_PORT=5673 \
      docker compose -f docker-compose.servicebus.yml up -d --wait
    # then the registry and the gateway (docs/scheduling-gateway.md, "Try it on Azure Service Bus"), and:
    POLYTRANSIT_SCHEDULING_GATEWAY_URL=http://localhost:5052 POLYTRANSIT_REGISTRY_URL=http://localhost:5050 \
      POLYTRANSIT_ASB_CONNECTION_STRING="Endpoint=sb://localhost:5673;SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;" \
      pytest tests/test_scheduling_azure_live.py

The gateway fronts the entities of conformance/servicebus/gateway-emulator-config.json. Without the variables these tests are skipped.
"""
import asyncio
import os
import uuid
from datetime import datetime, timedelta, timezone

import pytest
import pytest_asyncio

from polytransit import CancelOutcome, CreateOutcome, ScheduleStatus, Scheduler, SchedulerTransportMismatchError, create_provider

GATEWAY = os.environ.get("POLYTRANSIT_SCHEDULING_GATEWAY_URL")
REGISTRY = os.environ.get("POLYTRANSIT_REGISTRY_URL")
CONNECTION = os.environ.get("POLYTRANSIT_ASB_CONNECTION_STRING")
TOKEN = os.environ.get("POLYTRANSIT_SCHEDULING_TOKEN")
PROVIDER = os.environ.get("POLYTRANSIT_SCHEDULING_PROVIDER", "native")
pytestmark = [pytest.mark.asyncio(loop_scope="module"), pytest.mark.skipif(not (GATEWAY and REGISTRY and CONNECTION), reason="no Azure-backed scheduling gateway / registry / emulator configured")]

TOPIC = "orders.order-cancelled"
SUBSCRIPTION = "gwapp1"
REAL = os.environ.get("POLYTRANSIT_ASB_REAL") == "1"   # a real, disposable namespace: this test makes and removes the topic orders.order-cancelled


@pytest_asyncio.fixture(scope="module", loop_scope="module", autouse=True)
async def _entities():
    """On a real namespace there are no pre-made entities (the emulator config makes them): create the subscription with its target rule (and the topic when the gateway has not yet) and remove what this test created. The gateway runs with Manage rights in CreateIfMissing mode, so it normally creates the topic."""
    if not REAL:
        yield
        return
    from azure.core.exceptions import ResourceNotFoundError
    from azure.servicebus.management import SqlRuleFilter
    from azure.servicebus.aio.management import ServiceBusAdministrationClient
    async with ServiceBusAdministrationClient.from_connection_string(CONNECTION) as admin:
        async def remove() -> None:
            try:
                await admin.delete_topic(TOPIC)
            except ResourceNotFoundError:
                pass
        try:
            await remove()   # a clean slate: a cancelled run may have left the topic and its subscription behind
            await admin.create_topic(TOPIC)
            await admin.create_subscription(TOPIC, SUBSCRIPTION)
            await admin.delete_rule(TOPIC, SUBSCRIPTION, "$Default")
            await admin.create_rule(TOPIC, SUBSCRIPTION, "polytransit-target", filter=SqlRuleFilter(f"[x-target-application] IS NULL OR [x-target-application] = '{SUBSCRIPTION}'"))
            yield
        finally:   # the namespace is disposable (docs/live-cloud.md): the topic is this test's, whoever created it
            await remove()


def _scheduler(expected: str = "azureservicebus") -> Scheduler:
    s = Scheduler(create_provider(PROVIDER, base_url=GATEWAY, token=TOKEN, expected_transport=expected), registry_url=REGISTRY)
    s.events(f"{TOPIC}:1.0")
    return s


def _order() -> dict:
    return {"orderId": str(uuid.uuid4()), "reason": "payment window expired", "cancelledAt": "2031-01-01T00:00:00Z"}


async def _receive(order_id: str, timeout: float):
    from azure.servicebus.aio import ServiceBusClient
    async with ServiceBusClient.from_connection_string(CONNECTION) as client, client.get_subscription_receiver(TOPIC, SUBSCRIPTION) as receiver:
        end = asyncio.get_running_loop().time() + timeout
        while asyncio.get_running_loop().time() < end:
            for message in await receiver.receive_messages(max_message_count=10, max_wait_time=2):
                await receiver.complete_message(message)
                if order_id in b"".join(message.body).decode():
                    return message
    return None


async def test_the_gateway_reports_azure_and_a_scheduled_event_arrives_with_the_scheduled_message_id() -> None:
    async with _scheduler() as s:
        assert s.capabilities.cancel and s.capabilities.reschedule
        payload = _order()
        result = await s.schedule_event(TOPIC, payload, due_at_utc=datetime.now(timezone.utc) + timedelta(seconds=3),
                                        idempotency_key=str(uuid.uuid4()), correlation_id="corr-azure")
        assert result.outcome is CreateOutcome.CREATED and result.status is ScheduleStatus.SCHEDULED
        message = await _receive(payload["orderId"], 60)
        assert message is not None
        assert message.message_id == str(result.message_id)
        assert payload["orderId"] in b"".join(message.body).decode()
        assert message.application_properties[b"x-correlation-id"].decode() == "corr-azure"


async def test_a_cancel_before_the_due_time_publishes_nothing() -> None:
    async with _scheduler() as s:
        payload = _order()
        result = await s.schedule_event(TOPIC, payload, due_at_utc=datetime.now(timezone.utc) + timedelta(seconds=15))
        assert (await s.cancel(result.id)) is CancelOutcome.CANCELLED
        assert await _receive(payload["orderId"], 20) is None


async def test_a_client_expecting_another_transport_refuses_to_start() -> None:
    s = _scheduler(expected="rabbitmq")
    try:
        with pytest.raises(SchedulerTransportMismatchError):
            await s.start()
    finally:
        await s.close()
