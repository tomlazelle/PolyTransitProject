#!/usr/bin/env python3
"""Cross-SDK outbox interop: every writer x every dispatcher, per transport.

For each pair a unique scope and contract are used. A Python `consume` process
subscribes first, then the dispatcher of SDK D starts, then SDK W writes one row.
The pair passes when the consumer receives the same message id and the row ends
`sent`. Needs the CLIs built (see interop/outbox/README.md).

  python interop/outbox/run.py --transport rabbitmq|azure|aws [--sdks a,b] [--timeout 90]

Environment: POLYTRANSIT_POSTGRES_URL plus the transport variables of the CLIs.
Exit code 0 only if every selected pair passed.
"""
from __future__ import annotations

import argparse
import os
import queue
import random
import signal
import string
import subprocess
import sys
import threading
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
SDKS = ["dotnet", "python", "typescript", "go"]


def cli(sdk: str) -> list[str]:
    if sdk == "python":
        return [sys.executable, str(ROOT / "interop/outbox/python/cli.py")]
    if sdk == "typescript":
        return ["node", str(ROOT / "interop/outbox/typescript/cli.mjs")]
    if sdk == "go":
        return [str(ROOT / "interop/outbox/go/interop-outbox-go")]
    dll = ROOT / "dotnet/samples/Outbox.Interop/bin/Debug/net10.0/Outbox.Interop.dll"
    dotnet = os.environ.get("DOTNET", "dotnet")
    return [dotnet, str(dll)]


class Proc:
    """A long-running CLI whose stdout lines are collected."""

    def __init__(self, argv: list[str], name: str):
        self.name = name
        self.lines: "queue.Queue[str]" = queue.Queue()
        self.p = subprocess.Popen(argv, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                                  text=True, env=os.environ)
        self.err: list[str] = []
        threading.Thread(target=self._pump, args=(self.p.stdout, self.lines), daemon=True).start()
        threading.Thread(target=lambda: [self.err.append(l) for l in self.p.stderr], daemon=True).start()

    @staticmethod
    def _pump(stream, q):
        for line in stream:
            q.put(line.strip())

    def wait_for(self, prefix: str, timeout: float) -> str | None:
        end = time.time() + timeout
        while time.time() < end:
            try:
                line = self.lines.get(timeout=0.5)
            except queue.Empty:
                if self.p.poll() is not None and self.lines.empty():
                    return None
                continue
            if line.startswith(prefix):
                return line
        return None

    def stop(self) -> int | None:
        if self.p.poll() is None:
            self.p.send_signal(signal.SIGTERM)
            try:
                self.p.wait(40)   # the .NET launcher waits up to 30 s for its worker
            except subprocess.TimeoutExpired:
                self.p.kill()
                self.p.wait()
        return self.p.returncode

    def tail(self) -> str:
        return "".join(self.err[-15:])


def letters(n: int) -> str:
    return "".join(random.choice(string.ascii_lowercase) for _ in range(n))


def row_state(pg: str, message_id: str) -> str:
    import asyncio
    import asyncpg  # type: ignore

    async def q() -> str:
        c = await asyncpg.connect(pg)
        try:
            r = await c.fetchval("SELECT state FROM polytransit_outbox WHERE message_id = $1::uuid", message_id)
            return r or "missing"
        finally:
            await c.close()

    return asyncio.run(q())


def run_pair(writer: str, dispatcher: str, timeout: float, pg: str) -> tuple[bool, str]:
    tag = letters(8)
    scope, contract, app = f"ix-{tag}", f"smoke.{tag}", f"smoke-{tag}"
    procs: list[Proc] = []
    try:
        consumer = Proc(cli("python") + ["consume", "--contract", contract, "--app", app], "consume")
        procs.append(consumer)
        if consumer.wait_for("READY", timeout) is None:
            return False, f"consumer not ready: {consumer.tail()}"
        disp = Proc(cli(dispatcher) + ["dispatch", "--scope", scope], f"dispatch-{dispatcher}")
        procs.append(disp)
        if disp.wait_for("READY", timeout) is None:
            return False, f"{dispatcher} dispatcher not ready: {disp.tail()}"
        w = subprocess.run(cli(writer) + ["write", "--scope", scope, "--contract", contract, "--text", f"{writer}->{dispatcher}"],
                           capture_output=True, text=True, timeout=timeout, env=os.environ)
        wrote = next((l for l in w.stdout.splitlines() if l.startswith("WROTE ")), None)
        if w.returncode != 0 or wrote is None:
            return False, f"{writer} write failed ({w.returncode}): {w.stderr[-600:]}"
        mid = wrote.split()[1]
        got = consumer.wait_for("RECEIVED", timeout)
        if got is None:
            return False, f"nothing received for {mid}; dispatcher: {disp.tail()}"
        parts = got.split()
        if parts[1] != mid:
            return False, f"received {parts[1]}, wrote {mid}"
        if len(parts) > 2 and parts[2] != writer:
            return False, f"writer in body is {parts[2]}, expected {writer}"
        state = row_state(pg, mid)
        end = time.time() + 15
        while state != "sent" and time.time() < end:
            time.sleep(0.5)
            state = row_state(pg, mid)
        if state != "sent":
            return False, f"row {mid} is {state}"
        return True, mid
    finally:
        for p in procs:
            p.stop()


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--transport", required=True, choices=["rabbitmq", "azure", "aws"])
    ap.add_argument("--sdks", default=",".join(SDKS))
    ap.add_argument("--timeout", type=float, default=90)
    a = ap.parse_args()
    pg = os.environ["POLYTRANSIT_POSTGRES_URL"]
    os.environ["POLYTRANSIT_TRANSPORT"] = a.transport
    sdks = a.sdks.split(",")
    failed = 0
    for w in sdks:
        for d in sdks:
            t0 = time.time()
            ok, info = run_pair(w, d, a.timeout, pg)
            failed += not ok
            print(f"{'PASS' if ok else 'FAIL'} {a.transport} writer={w} dispatcher={d} "
                  f"({time.time() - t0:.1f}s) {info}", flush=True)
    print(f"{len(sdks) ** 2 - failed}/{len(sdks) ** 2} pairs passed on {a.transport}")
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
