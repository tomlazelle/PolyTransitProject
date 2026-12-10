"""Benchmark program of the Python SDK (PT-402). Driven by bench/run.py; see docs/benchmarks.md.

  bench.py --scenario publish-confirm|consume|concurrency|validation --variant sdk|raw|validate|parse
           --profile small|full --run-id <id> --workloads bench/workloads.json

Prints one JSON object on the last line of stdout. `raw` variants use aio-pika directly (the library the SDK is built on), with the same
queue type, persistence, publisher confirms and prefetch as the SDK, so the difference is what the SDK adds: contract validation, the
envelope, headers, tracing and its consumer pipeline.
"""
from __future__ import annotations

import argparse
import asyncio
import json
import os
import platform
import resource
import sys
import time
import uuid
from importlib import metadata

import aio_pika

from polytransit import Messaging
from polytransit.contracts import SchemaValidator

AMQP = os.environ.get("POLYTRANSIT_AMQP_URL", "amqp://guest:guest@localhost:5672/")
REGISTRY = os.environ.get("POLYTRANSIT_REGISTRY_URL", "http://localhost:5050")
CONTRACT = "bench.event:1.0"
EXCHANGE = "message.bench.event"   # protocol section 4: message.<contract-name>, durable fanout


# ------------------------------------------------------------------------------------------------------------- measuring

def percentiles(ms: list[float]) -> dict | None:
    """Nearest-rank percentiles of per-message latencies in milliseconds."""
    if not ms:
        return None
    s = sorted(ms)

    def rank(p: float) -> float:
        return s[min(len(s) - 1, max(0, int(-(-p * len(s) // 100)) - 1))]

    return {"p50": round(rank(50), 3), "p95": round(rank(95), 3), "p99": round(rank(99), 3), "max": round(s[-1], 3)}


def peak_rss_mb() -> float:
    return round(resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1024, 1)   # kilobytes on Linux


def environment() -> dict:
    mem = 0
    try:
        with open("/proc/meminfo") as f:
            mem = next(int(l.split()[1]) // 1024 for l in f if l.startswith("MemTotal:"))
    except OSError:
        pass
    return {"runtime": f"CPython {platform.python_version()}, polytransit {metadata.version('polytransit')}, aio-pika {metadata.version('aio-pika')}",
            "os": f"{platform.system()} {platform.release()}", "cpus": os.cpu_count(), "memoryMb": mem}


def case_result(params: dict, messages: int, failures: int, seconds: float, cpu: float, latencies: list[float]) -> dict:
    return {"params": params, "messages": messages, "failures": failures, "durationSec": round(seconds, 4),
            "throughput": round(messages / seconds, 1) if seconds > 0 else 0.0, "latencyMs": percentiles(latencies),
            "cpuSec": round(cpu, 3), "peakRssMb": peak_rss_mb()}


def payload_for(seq: int, size: int) -> dict:
    return {"id": str(uuid.uuid4()), "seq": seq, "body": "x" * size}


def queue_args(queue_type: str) -> dict:
    return {"x-queue-type": "quorum"} if queue_type == "quorum" else {}   # classic = no argument, exactly like the SDK (docs/topology.md)


async def queue_depth(conn, name: str) -> int:
    # A passive declare of a missing queue closes its channel, so ask on a channel of its own.
    ch = await conn.channel()
    try:
        return (await ch.declare_queue(name, passive=True)).declaration_result.message_count
    finally:
        await ch.close()


async def wait_depth(conn, name: str, expected: int) -> None:
    deadline = time.monotonic() + 120
    depth = 0
    while time.monotonic() < deadline:
        depth = await queue_depth(conn, name)
        if depth >= expected:
            return
        await asyncio.sleep(0.1)
    raise RuntimeError(f"{name} holds {depth} of the {expected} messages it should have been filled with")


async def delete_queue(conn, name: str) -> None:
    """Drop a case's queue so it stops receiving the shared exchange's later traffic. Best effort: run.py also deletes by prefix."""
    try:
        ch = await conn.channel()
        await ch.queue_delete(name)
        await ch.close()
    except Exception:   # noqa: BLE001
        pass


def split(total: int, parts: int) -> list[int]:
    return [total // parts + (1 if i < total % parts else 0) for i in range(parts)]


# --------------------------------------------------------------------------------------------------------- publish-confirm

async def publish_confirm(variant: str, spec: dict, case: dict, name: str) -> dict:
    size, in_flight, messages, warmup = case["payloadBytes"], case["inFlight"], spec["messages"], spec["warmup"]
    conn = await aio_pika.connect_robust(AMQP)
    try:
        ch = await conn.channel()
        sink = f"{name}-sink"
        await ch.declare_queue(sink, durable=True, arguments=queue_args(case["queueType"]))
        failures, latencies = 0, []

        if variant == "sdk":
            exchange = await ch.declare_exchange(EXCHANGE, aio_pika.ExchangeType.FANOUT, durable=True)
            await (await ch.get_queue(sink)).bind(exchange)
            m = Messaging(name, registry_url=REGISTRY, amqp_url=AMQP)
            m.publishes(CONTRACT)

            async def send(seq):
                await m.publish("bench.event", payload_for(seq, size))
            starter, stopper = m.start, m.stop
        else:
            exchange = await ch.declare_exchange(f"{name}-x", aio_pika.ExchangeType.FANOUT, durable=True)
            await (await ch.get_queue(sink)).bind(exchange)
            pub_ch = await conn.channel()   # confirms on by default
            pub_ex = await pub_ch.get_exchange(f"{name}-x", ensure=False)

            async def send(seq):
                body = json.dumps(payload_for(seq, size)).encode()
                await pub_ex.publish(aio_pika.Message(body, content_type="application/json", delivery_mode=aio_pika.DeliveryMode.PERSISTENT,
                                                      message_id=str(uuid.uuid4())), routing_key="")

            async def starter(): ...
            async def stopper(): ...

        await starter()
        try:
            for i in range(warmup):
                await send(i)

            async def worker(count: int, offset: int):
                nonlocal failures
                for i in range(count):
                    t = time.perf_counter()
                    try:
                        await send(offset + i)
                        latencies.append((time.perf_counter() - t) * 1000)
                    except Exception:   # noqa: BLE001 - every failure kind counts the same here
                        failures += 1

            counts = split(messages, in_flight)
            offsets = [sum(counts[:i]) for i in range(in_flight)]
            cpu0, t0 = time.process_time(), time.perf_counter()
            await asyncio.gather(*(worker(c, o) for c, o in zip(counts, offsets)))
            seconds, cpu = time.perf_counter() - t0, time.process_time() - cpu0
        finally:
            await stopper()
        return case_result(case, messages, failures, seconds, cpu, latencies)
    finally:
        await delete_queue(conn, f"{name}-sink")
        await conn.close()


# ------------------------------------------------------------------------------------------------------ consume, concurrency

async def consume(variant: str, spec: dict, case: dict, name: str) -> dict:
    size, prefetch, handler_ms, messages = case["payloadBytes"], case["prefetch"], case["handlerMs"], spec["messages"]
    conn = await aio_pika.connect_robust(AMQP)
    state = {"done": 0, "first": None, "last": None, "cpu0": 0.0, "cpu1": 0.0, "failures": 0}
    done = asyncio.Event()

    async def work():
        t = time.perf_counter()
        if state["first"] is None:
            state["first"], state["cpu0"] = t, time.process_time()
        if handler_ms:
            await asyncio.sleep(handler_ms / 1000)
        end = time.perf_counter()
        state["done"] += 1
        state["last"] = end
        if state["done"] >= messages:
            state["cpu1"] = time.process_time()
            done.set()

    async def wait_done():
        try:
            await asyncio.wait_for(done.wait(), 120)
        except asyncio.TimeoutError:
            raise RuntimeError(f"only {state['done']} of {messages} messages were handled in 120 s") from None

    try:
        ch = await conn.channel()
        queue_name = f"{name}.bench.event" if variant == "sdk" else f"{name}-q"
        exchange_name = EXCHANGE if variant == "sdk" else f"{name}-x"
        exchange = await ch.declare_exchange(exchange_name, aio_pika.ExchangeType.FANOUT, durable=True)
        queue = await ch.declare_queue(queue_name, durable=True, arguments=queue_args(case["queueType"]))
        await queue.bind(exchange)

        # Fill the queue first, so the measured window contains only consuming.
        if variant == "sdk":
            pub = Messaging(f"{name}-pub", registry_url=REGISTRY, amqp_url=AMQP)
            pub.publishes(CONTRACT)
            async with pub:
                for i in range(messages):
                    await pub.publish("bench.event", payload_for(i, size))
        else:
            ex = await (await conn.channel()).get_exchange(exchange_name, ensure=False)
            for i in range(messages):
                await ex.publish(aio_pika.Message(json.dumps(payload_for(i, size)).encode(), content_type="application/json",
                                                  delivery_mode=aio_pika.DeliveryMode.PERSISTENT, message_id=str(uuid.uuid4())), routing_key="")
        await wait_depth(conn, queue_name, messages)

        if variant == "sdk":
            m = Messaging(name, registry_url=REGISTRY, amqp_url=AMQP, prefetch=prefetch, queue_type=case["queueType"])

            async def handler(ctx):
                await work()
            m.consumes(CONTRACT, handler)
            async with m:
                await wait_done()
        else:
            rch = await conn.channel()
            await rch.set_qos(prefetch_count=prefetch)
            rq = await rch.get_queue(queue_name)

            async def on_message(message: aio_pika.abc.AbstractIncomingMessage):
                try:
                    await work()
                    await message.ack()
                except Exception:   # noqa: BLE001
                    state["failures"] += 1
                    await message.nack(requeue=False)
            tag = await rq.consume(on_message)
            await wait_done()
            await rq.cancel(tag)
        # The window runs from the first handler's start to the last handler's end. Per-message latency is not reported: the queue is filled
        # beforehand, so a message's wait is the backlog, and the handler's own time is the configured handlerMs (docs/benchmarks.md).
        window = (state["last"] - state["first"]) if state["done"] else 0.0
        return case_result(case, messages, state["failures"] + max(0, messages - state["done"]), window, state["cpu1"] - state["cpu0"], [])
    finally:
        await delete_queue(conn, f"{name}.bench.event" if variant == "sdk" else f"{name}-q")
        await conn.close()


# ------------------------------------------------------------------------------------------------------------- validation

async def validation(variant: str, spec: dict, case: dict, wl: dict) -> dict:
    validator = SchemaValidator(wl["contract"]["schema"])
    text = json.dumps(payload_for(0, case["payloadBytes"]))
    validate = variant == "validate"
    failures, latencies = 0, []

    def once() -> bool:
        instance = json.loads(text)           # both variants parse what arrived ...
        return not validate or not validator.validate(instance)   # ... only one validates it

    for _ in range(spec["warmup"]):
        once()
    n = spec["messages"]
    cpu0, t0 = time.process_time(), time.perf_counter()
    for _ in range(n):
        t = time.perf_counter()
        if not once():
            failures += 1
        latencies.append((time.perf_counter() - t) * 1000)
    seconds, cpu = time.perf_counter() - t0, time.process_time() - cpu0
    return case_result(case, n, failures, seconds, cpu, latencies)


# ------------------------------------------------------------------------------------------------------------------ main

def expand(values) -> list[float]:
    if isinstance(values, str):   # "range:1..200"
        lo, hi = values.removeprefix("range:").split("..")
        return [float(i) for i in range(int(lo), int(hi) + 1)]
    return values


def selftest(path: str) -> int:
    """Percentiles of the shared fixture vectors, one JSON array on stdout (checked by bench/run.py --selftest)."""
    with open(path, encoding="utf-8") as f:
        vectors = json.load(f)["vectors"]
    print(json.dumps([percentiles(expand(v["values"])) for v in vectors]))
    return 0


async def main() -> int:
    if "--selftest" in sys.argv:
        return selftest(sys.argv[sys.argv.index("--selftest") + 1])
    ap = argparse.ArgumentParser()
    ap.add_argument("--scenario", required=True)
    ap.add_argument("--variant", required=True)
    ap.add_argument("--profile", required=True)
    ap.add_argument("--run-id", required=True)
    ap.add_argument("--workloads", required=True)
    a = ap.parse_args()
    with open(a.workloads, encoding="utf-8") as f:
        wl = json.load(f)
    spec = wl["profiles"][a.profile]["scenarios"][a.scenario]
    if a.variant not in spec["variants"]:
        raise SystemExit(f"variant {a.variant} is not part of {a.scenario}")

    cases = []
    for n, case in enumerate(spec["cases"]):
        name = f"{a.run_id}-py-{a.scenario[:4]}-{a.variant[:3]}-{n}"
        print(f"  case {n + 1}/{len(spec['cases'])}: {case}", file=sys.stderr, flush=True)
        if a.scenario == "publish-confirm":
            cases.append(await publish_confirm(a.variant, spec, case, name))
        elif a.scenario in ("consume", "concurrency"):
            cases.append(await consume(a.variant, spec, case, name))
        elif a.scenario == "validation":
            cases.append(await validation(a.variant, spec, case, wl))
        else:
            raise SystemExit(f"unknown scenario {a.scenario}")
    print(json.dumps({"sdk": "python", "scenario": a.scenario, "variant": a.variant, "profile": a.profile,
                      "environment": environment(), "cases": cases}))
    return 0


if __name__ == "__main__":
    sys.exit(asyncio.run(main()))
