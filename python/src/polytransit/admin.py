"""Operator tools: inspect and replay the ``_error`` / ``_invalid`` queues (protocol section 6.4, docs/operations.md).

Everything here talks AMQP with the credentials you give it; there is deliberately no HTTP endpoint. Run it with a RabbitMQ user
allowed to read ``*._error`` / ``*._invalid`` and to publish to the consumer queues, nothing more.
"""
from __future__ import annotations

import argparse
import asyncio
import json
import sys
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any

import aio_pika
from aiormq.abc import DeliveredMessage

from .envelope import H_ORIGINAL_QUEUE, H_RETRY_COUNT

H_REPLAY_COUNT = "x-replay-count"
H_REPLAYED_AT = "x-replayed-at"
H_REPLAYED_FROM = "x-replayed-from"
MAX_BATCH = 1000
MAX_SCAN = 10_000
_SUFFIXES = {"._error": "error", "._invalid": "invalid"}


class AdminError(Exception):
    pass


def kind_of(queue: str) -> str:
    for suffix, kind in _SUFFIXES.items():
        if queue.endswith(suffix):
            return kind
    raise AdminError(f"'{queue}' is not an error or invalid queue (expected a name ending in ._error or ._invalid)")


def target_queue(queue: str, headers: dict[str, Any]) -> str:
    original = headers.get(H_ORIGINAL_QUEUE)
    if isinstance(original, str) and original:
        return original
    return queue[: -len(next(s for s in _SUFFIXES if queue.endswith(s)))]


def _text(v: Any) -> str | None:
    if v is None:
        return None
    return v.decode("utf-8", "replace") if isinstance(v, (bytes, bytearray)) else str(v)


def _int(v: Any) -> int:
    try:
        return int(_text(v) or 0)
    except ValueError:
        return 0


def describe(queue: str, message: Any, show_payload: bool = False) -> dict[str, Any]:
    """A summary of a failed message. The payload is only included when asked for: it may hold sensitive data."""
    h = {k: v for k, v in (message.headers or {}).items()}
    kind = kind_of(queue)
    out: dict[str, Any] = {
        "messageId": message.message_id or _text(h.get("x-message-id")),
        "kind": kind,
        "queue": queue,
        "originalQueue": target_queue(queue, h),
        "contract": _text(h.get("x-message-type")),
        "contractVersion": _text(h.get("x-contract-version")),
        "reason": _text(h.get("x-error-reason" if kind == "error" else "x-invalid-reason")),
        "failedAt": _text(h.get("x-error-timestamp" if kind == "error" else "x-invalid-timestamp")),
        "consumer": _text(h.get("x-error-consumer" if kind == "error" else "x-invalid-consumer")),
        "retryCount": _int(h.get(H_RETRY_COUNT)),
        "replayCount": _int(h.get(H_REPLAY_COUNT)),
        "sizeBytes": len(message.body),
    }
    if kind == "invalid":
        errors = _text(h.get("x-invalid-errors"))
        try:
            parsed = json.loads(errors) if errors else []
        except ValueError:
            parsed = errors
        # The validation text can quote payload values: by default only say *where* it failed.
        if show_payload or not isinstance(parsed, list):
            out["errors"] = parsed if show_payload else []
        else:
            out["errors"] = [{"path": e.get("path")} for e in parsed if isinstance(e, dict)]
    if show_payload:
        out["payload"] = message.body.decode("utf-8", "replace")
    return out


def replay_headers(queue: str, headers: dict[str, Any], now: datetime | None = None) -> dict[str, Any]:
    """Headers for the replayed copy: failure and retry metadata dropped (so the message gets its full attempts again),
    ``x-replay-*`` recorded, everything else (message id, contract, protocol, correlation, source) untouched."""
    out = {k: v for k, v in headers.items()
           if not k.startswith(("x-error-", "x-invalid-", "x-retry-", "x-death", "x-first-death-"))}
    out[H_ORIGINAL_QUEUE] = target_queue(queue, headers)
    out[H_REPLAY_COUNT] = str(_int(headers.get(H_REPLAY_COUNT)) + 1)
    out[H_REPLAYED_AT] = (now or datetime.now(timezone.utc)).strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z"
    out[H_REPLAYED_FROM] = queue
    return out


@dataclass
class ReplayReport:
    dry_run: bool
    replayed: list[dict[str, Any]] = field(default_factory=list)
    not_found: list[str] = field(default_factory=list)
    failed: dict[str, Any] | None = None
    cancelled: bool = False
    incomplete: bool = False   # the scan limit was reached before the whole queue was searched

    def to_json(self) -> dict[str, Any]:
        return {"dryRun": self.dry_run, "replayed": self.replayed, "notFound": self.not_found,
                "failed": self.failed, "cancelled": self.cancelled, "incomplete": self.incomplete}


def _check_limit(limit: int) -> None:
    if not 1 <= limit <= MAX_BATCH:
        raise AdminError(f"limit must be between 1 and {MAX_BATCH}")


async def inspect(amqp_url: str, queue: str, *, limit: int = 20, show_payload: bool = False) -> list[dict[str, Any]]:
    """Peek at up to ``limit`` messages. They are put back (requeued) afterwards; nothing is consumed."""
    kind_of(queue)
    _check_limit(limit)
    connection = await aio_pika.connect_robust(amqp_url, timeout=15)
    async with connection:
        channel = await connection.channel()
        q = await channel.get_queue(queue, ensure=True)
        taken, out = [], []
        for _ in range(limit):
            m = await q.get(no_ack=False, fail=False)
            if m is None:
                break
            taken.append(m)
            out.append(describe(queue, m, show_payload))
        for m in taken:
            await m.nack(requeue=True)
        return out


async def replay(
    amqp_url: str, queue: str, *, ids: list[str] | None = None, limit: int = 10, dry_run: bool = False,
    cancel: asyncio.Event | None = None,
) -> ReplayReport:
    """Move failed messages back to the queue they came from.

    Each message is republished (confirmed, mandatory) *before* the original is acknowledged, so a failure never loses it.
    ``ids`` selects by message id; otherwise the first ``limit`` messages are taken. ``dry_run`` reports what would happen
    and leaves every message where it is.
    """
    kind_of(queue)
    _check_limit(limit)
    wanted = set(ids) if ids else None
    report = ReplayReport(dry_run=dry_run)
    connection = await aio_pika.connect_robust(amqp_url, timeout=15)
    async with connection:
        channel = await connection.channel(publisher_confirms=True)
        q = await channel.get_queue(queue, ensure=True)
        held: list[Any] = []
        seen: set[str] = set()
        try:
            budget = limit
            # Scan the queue once; messages we don't want go back untouched when the channel is done.
            scanned = 0
            exhausted = False
            while budget > 0:
                if scanned >= MAX_SCAN:
                    report.incomplete = True
                    break
                if cancel is not None and cancel.is_set():
                    report.cancelled = True
                    break
                m = await q.get(no_ack=False, fail=False)
                if m is None:
                    exhausted = True
                    break
                scanned += 1
                held.append(m)
                mid = m.message_id or _text((m.headers or {}).get("x-message-id")) or ""
                if (wanted is not None and mid not in wanted) or mid in seen:   # seen: a running consumer bounced it straight back
                    continue
                budget -= 1
                seen.add(mid)
                summary = describe(queue, m)
                target = target_queue(queue, dict(m.headers or {}))
                if dry_run:
                    report.replayed.append({**summary, "target": target})
                    continue
                try:
                    result = await channel.default_exchange.publish(
                        aio_pika.Message(m.body, content_type=m.content_type, message_id=m.message_id,
                                         delivery_mode=aio_pika.DeliveryMode.PERSISTENT,
                                         headers=replay_headers(queue, dict(m.headers or {}))),
                        routing_key=target, mandatory=True)
                    if isinstance(result, DeliveredMessage):
                        raise AdminError(f"queue '{target}' does not exist (message returned)")
                except Exception as ex:  # noqa: BLE001 - leave this and every later message in place
                    report.failed = {"messageId": mid, "target": target, "error": str(ex)}
                    break
                await m.ack()
                held.remove(m)
                report.replayed.append({**summary, "target": target})
            if wanted is not None and exhausted:   # only certain once the whole queue was scanned
                report.not_found = sorted(wanted - seen)
        finally:
            for m in held:
                try:
                    await m.nack(requeue=True)
                except Exception:  # noqa: BLE001 - channel gone: the broker requeues unacknowledged messages itself
                    pass
    return report


async def _replay_with_sigint(url: str, args: argparse.Namespace) -> ReplayReport:
    """Ctrl+C asks the replay to stop *between* messages (never between the confirmed publish and the ack)."""
    import signal
    cancel = asyncio.Event()
    loop = asyncio.get_running_loop()
    try:
        loop.add_signal_handler(signal.SIGINT, cancel.set)
    except (NotImplementedError, RuntimeError):   # e.g. Windows: fall back to the default behaviour
        pass
    try:
        return await replay(url, args.queue, ids=args.ids, limit=args.limit, dry_run=args.dry_run, cancel=cancel)
    finally:
        try:
            loop.remove_signal_handler(signal.SIGINT)
        except (NotImplementedError, RuntimeError):
            pass


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(prog="polytransit-admin", description="Inspect and replay PolyTransit error/invalid queues.")
    p.add_argument("--amqp-url", default=None, help="default: $POLYTRANSIT_AMQP_URL")
    sub = p.add_subparsers(dest="command", required=True)
    pi = sub.add_parser("inspect", help="list failed messages without consuming them")
    pi.add_argument("queue")
    pi.add_argument("--limit", type=int, default=20)
    pi.add_argument("--show-payload", action="store_true", help="include message bodies (may contain sensitive data)")
    pr = sub.add_parser("replay", help="move failed messages back to their original queue")
    pr.add_argument("queue")
    pr.add_argument("--id", action="append", dest="ids", help="message id to replay (repeatable); default: first --limit messages")
    pr.add_argument("--limit", type=int, default=10)
    pr.add_argument("--dry-run", action="store_true")
    args = p.parse_args(argv)
    import os
    url = args.amqp_url or os.environ.get("POLYTRANSIT_AMQP_URL")
    if not url:
        print("error: no broker URL (use --amqp-url or POLYTRANSIT_AMQP_URL)", file=sys.stderr)
        return 2
    try:
        if args.command == "inspect":
            result: Any = asyncio.run(inspect(url, args.queue, limit=args.limit, show_payload=args.show_payload))
            code = 0
        else:
            report = asyncio.run(_replay_with_sigint(url, args))
            result, code = report.to_json(), (1 if report.failed or report.incomplete else 0)
    except AdminError as ex:
        print(f"error: {ex}", file=sys.stderr)
        return 2
    print(json.dumps(result, indent=2, ensure_ascii=False))
    return code


if __name__ == "__main__":
    raise SystemExit(main())
