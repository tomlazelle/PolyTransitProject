#!/usr/bin/env python3
"""Cross-SDK outbox interop CLI, Python side (test tooling; see interop/outbox/run.py).

    python interop/outbox/python/cli.py write    --scope S --contract C --text T
    python interop/outbox/python/cli.py dispatch --scope S
    python interop/outbox/python/cli.py consume  --contract C --app A

Environment: POLYTRANSIT_POSTGRES_URL, POLYTRANSIT_TRANSPORT (rabbitmq | azure | aws), and per transport POLYTRANSIT_AMQP_URL,
POLYTRANSIT_ASB_CONNECTION_STRING, AWS_REGION + the default credential chain, POLYTRANSIT_AWS_NAME_PREFIX (default "ptsmoke-"),
POLYTRANSIT_AWS_ENDPOINT_URL (or AWS_ENDPOINT_URL). Needs `pip install polytransit[postgres,azure,aws]` (only the extras of the chosen
transport are imported). Output: one line per item on stdout (WROTE / READY / RECEIVED), logs on stderr. Connection strings are never printed.
"""
from __future__ import annotations

import argparse
import asyncio
import json
import logging
import os
import signal
import sys
import uuid
from datetime import datetime, timedelta, timezone

from polytransit import (ContractIdentity, OutboundTransportMessage, OutboxDispatcher, OutboxOptions, PostgresOutboxStore, PostgresOutboxWriter,
                         RabbitMqTransport, TransportProvisioningMode)
from polytransit.envelope import H_CONTRACT_VERSION, H_MESSAGE_ID, H_MESSAGE_TYPE, H_PROTOCOL, H_SOURCE, PROTOCOL_VERSION
from polytransit.pipeline import Disposition, InboundResult
from polytransit.retry import RetrySchedule
from polytransit.transport import ConsumerEndpoint, ConsumeSettings, InboundTransportMessage

SDK = "python"
log = logging.getLogger("interop-outbox")


def out(line: str) -> None:
    print(line, flush=True)


def env(name: str, default: str | None = None) -> str:
    value = os.environ.get(name) or default
    if not value:
        raise SystemExit(f"{name} is required")
    return value


def make_transport(app: str):
    kind = env("POLYTRANSIT_TRANSPORT", "rabbitmq").lower()
    if kind == "rabbitmq":
        return RabbitMqTransport(app, env("POLYTRANSIT_AMQP_URL", "amqp://guest:guest@localhost:5672/"))
    if kind == "azure":
        from polytransit.azure_servicebus import AzureServiceBusOptions, AzureServiceBusTransport
        return AzureServiceBusTransport(app, AzureServiceBusOptions(
            connection_string=env("POLYTRANSIT_ASB_CONNECTION_STRING"), provisioning_mode=TransportProvisioningMode.CREATE_IF_MISSING,
            receive_wait=1.0))
    if kind == "aws":
        from polytransit.aws_sns_sqs import AwsSnsSqsOptions, AwsSnsSqsTransport
        return AwsSnsSqsTransport(app, AwsSnsSqsOptions(
            region=os.environ.get("AWS_REGION") or os.environ.get("AWS_DEFAULT_REGION") or "us-east-1",
            service_url=os.environ.get("POLYTRANSIT_AWS_ENDPOINT_URL") or os.environ.get("AWS_ENDPOINT_URL") or None,
            name_prefix=os.environ.get("POLYTRANSIT_AWS_NAME_PREFIX", "ptsmoke-"),
            provisioning_mode=TransportProvisioningMode.CREATE_IF_MISSING, wait_time_seconds=2))
    raise SystemExit(f"unknown POLYTRANSIT_TRANSPORT {kind!r} (rabbitmq | azure | aws)")


def stop_event() -> asyncio.Event:
    event, loop = asyncio.Event(), asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(sig, event.set)
    return event


async def write(args: argparse.Namespace) -> None:
    import asyncpg
    store = PostgresOutboxStore(args.scope, env("POLYTRANSIT_POSTGRES_URL"))
    try:
        await store.create_schema()
    finally:
        await store.close()
    message_id = uuid.uuid4()
    correlation = str(uuid.uuid4())
    headers = {H_MESSAGE_ID: str(message_id), H_MESSAGE_TYPE: args.contract, H_CONTRACT_VERSION: "1.0", H_PROTOCOL: PROTOCOL_VERSION,
               H_SOURCE: "interop-py", "x-correlation-id": correlation}
    body = json.dumps({"text": args.text, "writer": SDK}, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
    message = OutboundTransportMessage(ContractIdentity(args.contract, "1.0"), body, headers)
    conn = await asyncpg.connect(env("POLYTRANSIT_POSTGRES_URL"))
    try:
        async with conn.transaction():
            await PostgresOutboxWriter(args.scope).enqueue(conn, message)
    finally:
        await conn.close()
    out(f"WROTE {message_id}")


async def dispatch(args: argparse.Namespace) -> None:
    store = PostgresOutboxStore(args.scope, env("POLYTRANSIT_POSTGRES_URL"))
    stop = stop_event()
    try:
        await store.create_schema()
        options = OutboxOptions(poll_interval=0.2, retry_initial_delay=1.0, retry_max_delay=10.0, shutdown_timeout=10.0, startup_retry_timeout=30.0)
        async with OutboxDispatcher(store, make_transport("interop-dispatch"), options):
            out("READY")
            await stop.wait()
    finally:
        await store.close()


class _Receiver:
    async def handle(self, message: InboundTransportMessage) -> InboundResult:
        try:
            body = json.loads(message.body)
            payload = body.get("payload", body) if isinstance(body, dict) else {}   # a raw body, or a canonical envelope
            writer = payload.get("writer", "unknown") if isinstance(payload, dict) else "unknown"
        except ValueError:
            writer = "unknown"
        out(f"RECEIVED {message.headers.get(H_MESSAGE_ID, '')} {writer}")
        return InboundResult(Disposition.ACK)


async def consume(args: argparse.Namespace) -> None:
    transport = make_transport(args.app)
    stop = stop_event()
    contract = ContractIdentity(args.contract, "1.0")
    deadline = asyncio.get_running_loop().time() + 30
    delay = 0.5
    while True:   # the broker may still be starting
        try:
            await transport.start()
            await transport.start_consuming([ConsumerEndpoint(contract, _Receiver())],
                                            ConsumeSettings(RetrySchedule(3, 0.5, 2.0, 2.0, False), shutdown_timeout=5.0))
            break
        except Exception as ex:  # noqa: BLE001
            if asyncio.get_running_loop().time() >= deadline:
                raise
            log.warning("consume: not ready (%s); retrying", type(ex).__name__)
            await transport.stop()
            await asyncio.sleep(delay)
    try:
        out("READY")
        await stop.wait()
    finally:
        try:
            await transport.stop_consuming()
        finally:
            await transport.stop()


def main() -> None:
    logging.basicConfig(level=logging.WARNING, stream=sys.stderr, format="%(levelname)s %(name)s: %(message)s")
    parser = argparse.ArgumentParser(prog="cli.py")
    sub = parser.add_subparsers(dest="command", required=True)
    w = sub.add_parser("write")
    w.add_argument("--scope", required=True); w.add_argument("--contract", required=True); w.add_argument("--text", required=True)
    d = sub.add_parser("dispatch")
    d.add_argument("--scope", required=True)
    c = sub.add_parser("consume")
    c.add_argument("--contract", required=True); c.add_argument("--app", required=True)
    args = parser.parse_args()
    if args.command in ("write", "dispatch") and not args.scope.strip():
        raise SystemExit("--scope must be non-empty")
    asyncio.run({"write": write, "dispatch": dispatch, "consume": consume}[args.command](args))


if __name__ == "__main__":
    main()
