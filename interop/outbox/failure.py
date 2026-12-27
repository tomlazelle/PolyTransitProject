#!/usr/bin/env python3
"""Cross-SDK outbox failure windows: what each SDK's dispatcher does when another dispatcher crashed, stalled or left a poison row.

For every dispatcher language D (dotnet, python, typescript, go) and each scenario, with a Python consumer subscribed first:

  crash_after_publish   a dispatcher X claimed the row, published it and died before recording the result (simulated: X is this script, claiming through the
                        shared stored functions and publishing through the Python transport). D leaves the row alone while X's lease lasts, takes it over when
                        the lease ends (the script ends it on the database clock) and publishes it again:
                        the consumer sees the SAME message id twice (at-least-once), the row ends `sent`, nothing is lost.
  stale_claim_fenced    X claimed the row and stalled; Y took it over. X's late results (complete, fail) with its old fencing token are refused while Y holds
                        the row. Y stalls too: D must not touch the row while Y's lease lasts, publishes it once afterwards, and the stale results are still
                        refused.
  poison_blocks_key     two rows share an ordering key and the first is poison (failed). D must not publish the second while the first is poison; after the
                        operator requeues the first (polytransit_outbox_requeue_failed_v1) D publishes both, in key order (sent_at; the received order too on RabbitMQ).

The rows are written by D's own SDK writer where the scenario has no ordering key (crash_after_publish, stale_claim_fenced); the keyed rows are written
through polytransit_outbox_enqueue_v1 directly, because only the .NET writer sets ordering keys. Needs the CLIs built (interop/outbox/README.md).

  python interop/outbox/failure.py --transport rabbitmq|azure|aws [--sdks a,b] [--scenarios a,b] [--timeout 90]

Environment: as interop/outbox/run.py. Exit code 0 only if every selected scenario passed for every dispatcher.
"""
from __future__ import annotations

import argparse
import asyncio
import importlib.util
import json
import os
import subprocess
import sys
import time
import uuid
from datetime import timedelta
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
import run as pairs  # noqa: E402  (the pair driver's process helper, CLI paths and name generator)

SCENARIOS = ["crash_after_publish", "stale_claim_fenced", "poison_blocks_key"]
LEASE = timedelta(seconds=120)   # long enough that a slow-starting dispatcher (.NET takes ~15 s) is up before X's lease is ended on purpose
MAX_ATTEMPTS = 10
SETTLE = 4   # seconds the consumer is watched for a late duplicate after a row is sent


class Db:
    """The stored functions, called the way a (crashed or stalled) dispatcher of any SDK calls them."""

    def __init__(self, url: str, scope: str):
        self.url, self.scope = url, scope

    def _run(self, fn):
        async def go():
            import asyncpg  # type: ignore
            c = await asyncpg.connect(self.url)
            try:
                return await fn(c)
            finally:
                await c.close()
        return asyncio.run(go())

    def claim(self, token: str, lease: timedelta = LEASE):
        return self._run(lambda c: c.fetch("SELECT * FROM polytransit_outbox_claim_v1($1, 1, $2, $3, $4, true)", self.scope, lease, token, MAX_ATTEMPTS))

    def expire_lease(self, mid: str) -> None:
        """End X's lease now (what the passing of the lease time does), on the database clock."""
        self._run(lambda c: c.execute("UPDATE polytransit_outbox SET lease_until = now() - interval '1 second' WHERE message_id = $1::uuid", mid))

    def complete(self, mid: str, token: str) -> bool:
        return self._run(lambda c: c.fetchval("SELECT polytransit_outbox_complete_v1($1, $2::uuid, $3)", self.scope, mid, token))

    def fail(self, mid: str, token: str, permanent: bool):
        return self._run(lambda c: c.fetchval("SELECT polytransit_outbox_fail_v1($1, $2::uuid, $3, $4, false, $5, 1.0, 10.0, 2.0, $6)",
                                              self.scope, mid, token, permanent, MAX_ATTEMPTS, "simulated"))

    def requeue(self, mid: str) -> bool:
        return self._run(lambda c: c.fetchval("SELECT polytransit_outbox_requeue_failed_v1($1, $2::uuid)", self.scope, mid))

    def state(self, mid: str) -> str:
        return self._run(lambda c: c.fetchval("SELECT state FROM polytransit_outbox WHERE message_id = $1::uuid", mid)) or "missing"

    def sent_at(self, mid: str):
        return self._run(lambda c: c.fetchval("SELECT sent_at FROM polytransit_outbox WHERE message_id = $1::uuid", mid))

    def enqueue(self, contract: str, key: str, text: str) -> str:
        from polytransit.envelope import H_CONTRACT_VERSION, H_MESSAGE_ID, H_MESSAGE_TYPE, H_PROTOCOL, H_SOURCE, PROTOCOL_VERSION
        mid = str(uuid.uuid4())
        headers = {H_MESSAGE_ID: mid, H_MESSAGE_TYPE: contract, H_CONTRACT_VERSION: "1.0", H_PROTOCOL: PROTOCOL_VERSION, H_SOURCE: "interop-sql"}
        body = json.dumps({"text": text, "writer": "sql"}, separators=(",", ":"))
        self._run(lambda c: c.fetchval("SELECT polytransit_outbox_enqueue_v1($1, $2::uuid, $3, NULL, $4, $5::jsonb, $6)", self.scope, mid, contract, key, json.dumps(headers), body))
        return mid

    def create_schema(self):
        from polytransit import PostgresOutboxStore

        async def go():
            store = PostgresOutboxStore(self.scope, self.url)
            try:
                await store.create_schema()
            finally:
                await store.close()
        asyncio.run(go())


def python_cli():
    spec = importlib.util.spec_from_file_location("interop_outbox_python_cli", HERE / "python" / "cli.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def publish_as_crashed_dispatcher(row, contract: str) -> None:
    """What X did before it died: send the claimed row, with its stored message id, through the transport."""
    from polytransit import ContractIdentity, OutboundTransportMessage
    cli_mod = python_cli()

    async def go():
        transport = cli_mod.make_transport("interop-crashed")
        await transport.start()
        try:
            headers = row["headers"] if isinstance(row["headers"], dict) else json.loads(row["headers"])
            await transport.publish(OutboundTransportMessage(ContractIdentity(contract, "1.0"), row["body"].encode("utf-8"), headers))
        finally:
            await transport.stop()
    asyncio.run(go())


def received(consumer: "pairs.Proc", seconds: float, until: int | None = None, grace: float = 0) -> list[tuple[str, str]]:
    """Every RECEIVED (message id, writer) in the next `seconds`; with `until`, stop `grace` seconds after that many have arrived."""
    out, end = [], time.time() + seconds
    while time.time() < end:
        line = consumer.wait_for("RECEIVED", max(0.1, min(0.5, end - time.time())))
        if line:
            parts = line.split()
            out.append((parts[1], parts[2] if len(parts) > 2 else ""))
            if until is not None and len(out) >= until:
                end = min(end, time.time() + grace)
    return out


def claim_one(db: Db, token: str, expect: str, lease: timedelta = LEASE):
    rows = db.claim(token, lease)
    if len(rows) != 1 or str(rows[0]["message_id"]) != expect:
        raise AssertionError(f"claim '{token}' returned {[str(r['message_id']) for r in rows]}, expected [{expect}]")
    return rows[0]


def wait_state(db: Db, mid: str, want: str, timeout: float) -> str:
    end, state = time.time() + timeout, db.state(mid)
    while state != want and time.time() < end:
        time.sleep(0.5)
        state = db.state(mid)
    return state


def write_row(sdk: str, scope: str, contract: str, timeout: float) -> str:
    w = subprocess.run(pairs.cli(sdk) + ["write", "--scope", scope, "--contract", contract, "--text", f"{sdk} failure"], capture_output=True, text=True, timeout=timeout)
    wrote = next((l for l in w.stdout.splitlines() if l.startswith("WROTE ")), None)
    if w.returncode != 0 or wrote is None:
        raise AssertionError(f"{sdk} write failed ({w.returncode}): {w.stderr[-400:]}")
    return wrote.split()[1]


def scenario(name: str, dispatcher: str, timeout: float, pg: str) -> tuple[bool, str]:
    tag = pairs.letters(8)
    scope, contract, app = f"ix-{tag}", f"smoke.{tag}", f"smoke-{tag}"
    db = Db(pg, scope)
    procs: list = []
    try:
        db.create_schema()
        consumer = pairs.Proc(pairs.cli("python") + ["consume", "--contract", contract, "--app", app], "consume")
        procs.append(consumer)
        if consumer.wait_for("READY", timeout) is None:
            return False, f"consumer not ready: {consumer.tail()}"

        def start_dispatcher():
            d = pairs.Proc(pairs.cli(dispatcher) + ["dispatch", "--scope", scope], f"dispatch-{dispatcher}")
            procs.append(d)
            if d.wait_for("READY", timeout) is None:
                raise AssertionError(f"{dispatcher} dispatcher not ready: {d.tail()}")
            return d

        if name == "crash_after_publish":
            mid = write_row(dispatcher, scope, contract, timeout)
            row = claim_one(db, "crashed-x", mid)
            publish_as_crashed_dispatcher(row, contract)
            first = received(consumer, 20, until=1, grace=1)
            if [m for m, _ in first] != [mid]:
                return False, f"expected the first delivery of {mid} from X, got {first}"
            d = start_dispatcher()
            early = received(consumer, 3)
            if early or db.state(mid) != "pending":
                return False, f"{dispatcher} acted on the row while X's lease lasted: {early}, row {db.state(mid)}"
            db.expire_lease(mid)
            got = received(consumer, timeout, until=1, grace=3)
            if [m for m, _ in got].count(mid) != 1:
                return False, f"{dispatcher} never published the row again after X's lease ended; dispatcher: {d.tail()}"
            state = wait_state(db, mid, "sent", 15)
            if state != "sent":
                return False, f"row {mid} is {state}"
            late = received(consumer, SETTLE)
            if late:
                return False, f"{dispatcher} published again after recording the row sent: {late}"
            return True, f"{mid} delivered twice under one id (X, then {dispatcher}), row sent"

        if name == "stale_claim_fenced":
            mid = write_row(dispatcher, scope, contract, timeout)
            claim_one(db, "stalled-x", mid)
            # X stalls past its lease; another dispatcher Y takes the row over. X wakes up while Y holds it: both of X's results carry the old token.
            db.expire_lease(mid)
            claim_one(db, "takeover-y", mid)
            if db.complete(mid, "stalled-x") is not False:
                return False, "X's late complete with a stale token was accepted while Y held the row"
            if db.fail(mid, "stalled-x", True) is not None:
                return False, "X's late fail with a stale token was accepted while Y held the row"
            if db.state(mid) != "pending":
                return False, f"X's stale result changed the row held by Y to {db.state(mid)}"
            # Y stalls too. The dispatcher under test must leave the row alone while Y's lease lasts, then publish it once.
            d = start_dispatcher()
            early = received(consumer, 3)
            if early:
                return False, f"{dispatcher} published {early} while Y still held the lease"
            db.expire_lease(mid)
            got = received(consumer, timeout, until=1, grace=1)
            if [m for m, _ in got] != [mid]:
                return False, f"expected one delivery of {mid} after the lease ended, got {got}; dispatcher: {d.tail()}"
            state = wait_state(db, mid, "sent", 15)
            if state != "sent":
                return False, f"row {mid} is {state}"
            if db.complete(mid, "takeover-y") is not False or db.fail(mid, "takeover-y", True) is not None:
                return False, "Y's late results with its stale token were accepted after the dispatcher sent the row"
            late = received(consumer, SETTLE)
            if late:
                return False, f"{dispatcher} published again: {late}"
            return True, f"{mid}: stale results refused while held and after, published once"

        if name == "poison_blocks_key":
            first, second = db.enqueue(contract, "k1", "first"), db.enqueue(contract, "k1", "second")
            claim_one(db, "poison-x", first, timedelta(seconds=30))
            if db.fail(first, "poison-x", True) != "failed":
                return False, "the first row did not become poison"
            d = start_dispatcher()
            blocked = received(consumer, 6)
            if blocked or db.state(second) != "pending":
                return False, f"{dispatcher} published past a poison row: {blocked}, second is {db.state(second)}"
            if not db.requeue(first):
                return False, "requeue of the poison row was refused"
            got, end = [], time.time() + timeout
            while {first, second} - set(got) and time.time() < end:  # a duplicate delivery of one id must not end the wait early
                got += [m for m, _ in received(consumer, min(5, max(0.1, end - time.time()))) if m in (first, second)]
            if set(got) != {first, second}:
                return False, f"after the requeue expected both {first} and {second}, got {got}; dispatcher: {d.tail()}"
            for m in (first, second):
                if wait_state(db, m, "sent", 15) != "sent":
                    return False, f"row {m} is {db.state(m)}"
            # The dispatcher's own order is what the key rule controls: the second row is claimable only once the first is `sent`. The order a
            # consumer *receives* them is the broker's: a standard SQS queue (SNS to SQS) and a topic subscription do not guarantee it
            # (issue #461), so the received order is asserted only on RabbitMQ, whose queue is FIFO.
            t1, t2 = db.sent_at(first), db.sent_at(second)
            if t1 is None or t2 is None or t1 > t2:
                return False, f"{dispatcher} recorded the second row as sent before the first: sent_at {t1} then {t2}"
            if os.environ.get("POLYTRANSIT_TRANSPORT") == "rabbitmq" and got[:2] != [first, second]:
                return False, f"after the requeue expected {first} then {second}, got {got}; dispatcher: {d.tail()}"
            return True, "blocked while poison, then both published in key order"

        raise AssertionError(f"unknown scenario {name}")
    except Exception as e:  # any failure is this scenario's FAIL line, never the end of the run
        return False, f"{type(e).__name__}: {e}"
    finally:
        for p in procs:
            p.stop()


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--transport", required=True, choices=["rabbitmq", "azure", "aws"])
    ap.add_argument("--sdks", default=",".join(pairs.SDKS))
    ap.add_argument("--scenarios", default=",".join(SCENARIOS))
    ap.add_argument("--timeout", type=float, default=90)
    a = ap.parse_args()
    pg = os.environ.get("POLYTRANSIT_POSTGRES_URL")
    if not pg:
        ap.error("POLYTRANSIT_POSTGRES_URL is required")
    os.environ["POLYTRANSIT_TRANSPORT"] = a.transport
    sdks, names = a.sdks.split(","), a.scenarios.split(",")
    for chosen, allowed, what in ((sdks, pairs.SDKS, "--sdks"), (names, SCENARIOS, "--scenarios")):
        unknown = [c for c in chosen if c not in allowed]
        if unknown:
            ap.error(f"{what}: unknown {', '.join(unknown)} (choose from {', '.join(allowed)})")
    failed = 0
    for name in names:
        for d in sdks:
            t0 = time.time()
            ok, info = scenario(name, d, a.timeout, pg)
            failed += not ok
            print(f"{'PASS' if ok else 'FAIL'} {a.transport} {name} dispatcher={d} ({time.time() - t0:.1f}s) {info}", flush=True)
    total = len(sdks) * len(names)
    print(f"{total - failed}/{total} scenarios passed on {a.transport}")
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
