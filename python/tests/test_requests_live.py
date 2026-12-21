"""Request/response on a real Service Bus namespace and a real AWS account (#402, #295, docs/live-cloud.md, docs/request-response-cloud-design.md).

Azure: the requesting application creates its session-enabled ``<app>._reply`` queue (create-if-missing), the responder owns the command queue. AWS: the requesting process creates its own short-lived ``__reply__<32 hex>`` queue and deletes it at a graceful stop. A deliberate rejection is reported, not retried, and
concurrent requests each get their own answer. Gated by ``POLYTRANSIT_ASB_REAL_CONNECTION_STRING`` and ``POLYTRANSIT_AWS_REAL=1``.
"""
from __future__ import annotations

import asyncio
import contextlib
import os
import time
import uuid

import pytest

from polytransit import EndpointNotFoundError, Messaging, RequestFailedError, RequestFailure, TransportProvisioningMode

AZURE = os.environ.get("POLYTRANSIT_ASB_REAL_CONNECTION_STRING")
AWS = os.environ.get("POLYTRANSIT_AWS_REAL")
azure_real = pytest.mark.skipif(not AZURE, reason="needs a disposable real namespace (POLYTRANSIT_ASB_REAL_CONNECTION_STRING)")
aws_real = pytest.mark.skipif(not AWS, reason="needs a disposable AWS account (POLYTRANSIT_AWS_REAL=1)")


async def _answer(ctx):
    if ctx.payload.get("reject"):
        raise RequestFailure("not-allowed", "nope")
    return {"doubled": ctx.payload["n"] * 2}


def _names(stem: str) -> tuple[str, str, str]:
    run = uuid.uuid4().hex[:8]
    return f"smoke.{stem}." + "".join(chr(ord("a") + int(c, 16)) for c in run), f"smoke-{stem}-srv-{run}", f"smoke-{stem}-cal-{run}"


def _bus(app: str, transport, contract: str, *, ask: bool = False, answer=None) -> Messaging:
    m = Messaging(app, transport=transport, retry_initial_delay=0.0, retry_jitter=False, max_consumer_attempts=1, shutdown_timeout=10.0)
    if ask:
        m.requests(f"{contract}:1.0", f"{contract}.answer:1.0", validate=False)
    if answer is not None:
        m.responds(f"{contract}:1.0", f"{contract}.answer:1.0", answer, validate=False)
    return m


async def _first_request(asker: Messaging, contract: str, endpoint: str, payload: dict, deadline: float = 90.0):
    """A just-created command queue is not immediately found by a sender on a real service: retry the first request until it is."""
    t0 = time.monotonic()
    while True:
        try:
            return await asker.request(contract, endpoint, payload, correlation_id="c-ask", timeout=30)
        except EndpointNotFoundError:
            assert time.monotonic() - t0 < deadline, "the command queue the responder created was not found within the deadline"
            await asyncio.sleep(1)


@azure_real
async def test_real_azure_a_request_gets_its_answer_through_the_callers_reply_session():
    pytest.importorskip("azure.servicebus")
    from azure.servicebus.aio.management import ServiceBusAdministrationClient

    from polytransit.azure_servicebus import AzureServiceBusOptions, AzureServiceBusTransport, command_queue_for, reply_queue_for

    contract, server, caller = _names("req")
    options = AzureServiceBusOptions(connection_string=AZURE, provisioning_mode=TransportProvisioningMode.CREATE_IF_MISSING, use_management_api=True, receive_wait=2.0)
    responder = _bus(server, AzureServiceBusTransport(server, options), contract, answer=_answer)
    asker = _bus(caller, AzureServiceBusTransport(caller, options), contract, ask=True)
    try:
        await responder.start()
        await asker.start()
        assert await _first_request(asker, contract, server, {"n": 21}) == {"doubled": 42}
        with pytest.raises(RequestFailedError) as failed:   # a deliberate rejection is reported and not retried
            await asker.request(contract, server, {"n": 1, "reject": True}, timeout=30)
        assert failed.value.code == "not-allowed"
        answers = await asyncio.gather(*(asker.request(contract, server, {"n": n}, timeout=60) for n in range(1, 6)))
        assert answers == [{"doubled": n * 2} for n in range(1, 6)]
    finally:
        for m in (asker, responder):
            with contextlib.suppress(Exception):
                await m.stop()
        async with ServiceBusAdministrationClient.from_connection_string(AZURE) as admin:
            for queue in (reply_queue_for(caller), command_queue_for(server, contract)):
                with contextlib.suppress(Exception):
                    await admin.delete_queue(queue)


@aws_real
async def test_real_aws_a_request_gets_its_answer_and_the_reply_queue_lives_only_while_the_process_runs():
    pytest.importorskip("aioboto3")
    import aioboto3

    from polytransit.aws_sns_sqs import AwsSnsSqsOptions, AwsSnsSqsTransport, command_queue_for, parking_queue_for

    prefix = "ptsmoke-"
    region = os.environ.get("AWS_REGION") or os.environ.get("AWS_DEFAULT_REGION") or "us-east-2"
    contract, server, caller = _names("req")
    server, caller = server.replace("-", ""), caller.replace("-", "")
    options = AwsSnsSqsOptions(region=region, name_prefix=prefix, provisioning_mode=TransportProvisioningMode.CREATE_IF_MISSING, wait_time_seconds=2, visibility_timeout=30.0)
    responder = _bus(server, AwsSnsSqsTransport(server, options), contract, answer=_answer)
    asker = _bus(caller, AwsSnsSqsTransport(caller, options), contract, ask=True)
    session = aioboto3.Session(region_name=region)
    command_queue = command_queue_for(prefix, server, contract)
    reply_prefix = f"{prefix}{caller}__reply__"
    async with session.client("sqs") as sqs:
        async def reply_queues() -> list[str]:
            listed = (await sqs.list_queues(QueueNamePrefix=prefix + caller)).get("QueueUrls", [])   # the shorter prefix: a listing by the whole reply prefix has missed a fresh queue
            return [u for u in listed if u.rsplit("/", 1)[-1].startswith(reply_prefix)]

        try:
            await responder.start()
            await asker.start()
            # No listing before the first request: a ListQueues by a prefix that matches nothing yet keeps answering empty for over a minute on a real account.
            assert await _first_request(asker, contract, server, {"n": 21}) == {"doubled": 42}
            seen = 0
            for _ in range(40):   # listings are eventually consistent: a fresh queue can take a moment to show, and may flicker
                seen = len(await reply_queues())
                if seen == 1:
                    break
                await asyncio.sleep(1)
            assert seen == 1
            with pytest.raises(RequestFailedError) as failed:
                await asker.request(contract, server, {"n": 1, "reject": True}, timeout=30)
            assert failed.value.code == "not-allowed"
            answers = await asyncio.gather(*(asker.request(contract, server, {"n": n}, timeout=60) for n in range(1, 6)))
            assert answers == [{"doubled": n * 2} for n in range(1, 6)]
            with pytest.raises(EndpointNotFoundError):   # an endpoint nobody provisioned: reported, never created
                await asker.request(contract, "nobodyhome", {"n": 1}, timeout=5)
        finally:
            for m in (asker, responder):
                with contextlib.suppress(Exception):
                    await m.stop()
            left: list[str] = ["?"]
            for _ in range(40):   # SQS keeps listing a deleted queue for up to a minute
                left = await reply_queues()
                if not left:
                    break
                await asyncio.sleep(3)
            for name in (command_queue, parking_queue_for(command_queue)):
                with contextlib.suppress(Exception):
                    await sqs.delete_queue(QueueUrl=(await sqs.get_queue_url(QueueName=name))["QueueUrl"])
        assert left == [], "the reply queue is deleted at a graceful stop"
