"""PyPI: pip install polytransit==<pep440> from the public index into fresh virtual environments and use it.

- core install: no cloud SDK is installed or imported, the optional adapters fail with the documented "pip install polytransit[...]" message, the
  `polytransit-admin` entry point runs;
- each extra ([postgres], [azure], [aws]) installed on its own makes its adapter importable;
- a validated publish/consume round trip (an invalid payload is refused) against the pinned registry image and RabbitMQ (the shared first-use fixture).
"""
import ast

from .. import fixture
from ..core import FAIL, PASS, Result

NAME = "pypi"
CLOUD_PREFIXES = ("azure", "boto", "aioboto", "aiobotocore", "botocore", "asyncpg")

CORE_PROBE = f"""
import sys, importlib
import polytransit
loaded = sorted({{m.split('.')[0] for m in sys.modules if m.startswith({CLOUD_PREFIXES!r})}})
print("LOADED", loaded)
for mod, hint in (("polytransit.azure_servicebus", 'pip install "polytransit[azure]"'), ("polytransit.aws_sns_sqs", 'pip install "polytransit[aws]"')):
    try:
        importlib.import_module(mod)
        print("NOERROR", mod)
    except ImportError as e:
        print("HINT", mod, hint in str(e))
"""

EXTRAS = {
    "postgres": "import asyncpg, polytransit; from polytransit import PostgresOutboxStore",
    "azure": "import azure.servicebus, polytransit.azure_servicebus as m; print(m.__name__)",
    "aws": "import aioboto3, polytransit.aws_sns_sqs as m; print(m.__name__)",
}

ROUNDTRIP = """
import asyncio, os, uuid
from datetime import datetime, timezone
from polytransit import Messaging

async def main():
    registry, amqp = os.environ["REGISTRY_URL"], os.environ["AMQP_URL"]
    got = []
    async def on_order(ctx):
        got.append(ctx.payload["orderId"])
    consumer = Messaging("smoke-consumer", registry_url=registry, amqp_url=amqp)
    consumer.consumes("orders.order-submitted:1.0", on_order)
    producer = Messaging("smoke-producer", registry_url=registry, amqp_url=amqp)
    producer.publishes("orders.order-submitted:1.0")
    async with consumer, producer:
        order_id = str(uuid.uuid4())
        await producer.publish("orders.order-submitted", {"orderId": order_id, "total": 125.5, "submittedAt": datetime.now(timezone.utc).isoformat()})
        refused = False
        try:
            await producer.publish("orders.order-submitted", {"orderId": "not-a-uuid", "total": -5, "submittedAt": "nope"})
        except Exception:
            refused = True
        for _ in range(100):
            if order_id in got:
                break
            await asyncio.sleep(0.1)
    print("RESULT", order_id in got, refused, len(got))
    raise SystemExit(0 if (order_id in got and refused and len(got) == 1) else 1)

asyncio.run(main())
"""


def _venv(ctx, name):
    work = ctx.scratch(f"pypi-{name}")
    code, log = ctx.run(["python3", "-m", "venv", str(work / "venv")], work, f"pypi-{name}-venv")
    return work, work / "venv" / "bin", code, log


def _pip(ctx, work, py_bin, name, requirement):
    cmd = [str(py_bin / "pip"), "install", "--disable-pip-version-check", "--no-cache-dir", requirement]
    code, log = ctx.run(cmd, work, f"pypi-{name}-install", timeout=900)
    return code, log, " ".join(["pip", "install", requirement])


def parse_probe(text: str):
    loaded = []
    hints = {}
    for line in text.splitlines():
        if line.startswith("LOADED"):
            loaded = ast.literal_eval(line.split(" ", 1)[1])
        elif line.startswith("HINT"):
            _, mod, ok = line.split()
            hints[mod] = ok == "True"
        elif line.startswith("NOERROR"):
            hints[line.split()[1]] = False
    return loaded, hints


def run(ctx):
    v = ctx.versions.pypi
    req = f"polytransit=={v}"
    url = f"https://pypi.org/project/polytransit/{v}/"
    out = []

    work, bin_, code, log = _venv(ctx, "core")
    try:
        if code != 0:
            return [Result("pypi", "venv", "polytransit", v, FAIL, detail="could not create a virtual environment (is python3-venv installed?)", log=str(log))]
        code, log, cmd = _pip(ctx, work, bin_, "core", req)
        if code != 0:
            return [Result("pypi", "install", req, v, FAIL, url, commands=[cmd], detail=f"pip install from the public index failed (exit {code})", log=str(log))]
        out.append(Result("pypi", "install", "polytransit", v, PASS, url, commands=[cmd], log=str(log)))

        code, log = ctx.run([str(bin_ / "python"), "-c", CORE_PROBE], work, "pypi-core-probe")
        loaded, hints = parse_probe(log.read_text())
        out.append(Result("pypi", "core loads no cloud SDK", "polytransit", v, PASS if code == 0 and not loaded else FAIL,
                          detail="" if code == 0 and not loaded else f"import polytransit loaded {loaded}", log=str(log)))
        listing_code, listing_log = ctx.run([str(bin_ / "pip"), "list", "--format=freeze"], work, "pypi-core-list")
        installed = [ln.split("==")[0].lower() for ln in listing_log.read_text().splitlines() if "==" in ln]
        cloud = sorted(n for n in installed if n.startswith(("azure-", "boto", "aioboto", "asyncpg")))
        out.append(Result("pypi", "core installs no cloud package", "polytransit", v, PASS if not cloud else FAIL,
                          detail="" if not cloud else "a core install pulled " + ", ".join(cloud), log=str(listing_log)))
        for mod in ("polytransit.azure_servicebus", "polytransit.aws_sns_sqs"):
            ok = hints.get(mod) is True
            out.append(Result("pypi", f"{mod} without its extra", mod, v, PASS if ok else FAIL,
                              detail="" if ok else "importing the adapter without its extra did not raise the documented 'pip install polytransit[...]' ImportError", log=str(log)))
        code, log = ctx.run([str(bin_ / "polytransit-admin"), "--help"], work, "pypi-core-admin")
        out.append(Result("pypi", "polytransit-admin entry point", "polytransit-admin", v, PASS if code == 0 else FAIL, commands=["polytransit-admin --help"],
                          detail="" if code == 0 else f"exit {code}", log=str(log)))
    finally:
        ctx.cleanup(work)

    for extra, probe in EXTRAS.items():
        work, bin_, code, log = _venv(ctx, extra)
        try:
            icode, ilog, cmd = _pip(ctx, work, bin_, extra, f"polytransit[{extra}]=={v}") if code == 0 else (code, log, "")
            if icode != 0:
                out.append(Result("pypi", f"extra [{extra}]", f"polytransit[{extra}]", v, FAIL, url, commands=[cmd], detail="install failed", log=str(ilog)))
                continue
            pcode, plog = ctx.run([str(bin_ / "python"), "-c", probe], work, f"pypi-{extra}-probe")
            out.append(Result("pypi", f"extra [{extra}]", f"polytransit[{extra}]", v, PASS if pcode == 0 else FAIL, url, commands=[cmd, "python -c " + repr(probe)],
                              detail="" if pcode == 0 else f"the extra's modules did not import (exit {pcode})", log=str(plog)))
        finally:
            ctx.cleanup(work)

    work, bin_, code, log = _venv(ctx, "roundtrip")
    try:
        icode, ilog, cmd = _pip(ctx, work, bin_, "roundtrip", req) if code == 0 else (code, log, "")
        with fixture.running(ctx) as (fx, err):
            if err or icode != 0:
                out.append(Result("pypi", "round trip", "polytransit", v, FAIL, commands=[cmd], detail=err or "install failed", log=str(ilog)))
            else:
                (work / "roundtrip.py").write_text(ROUNDTRIP)
                rcode, rlog = ctx.run([str(bin_ / "python"), "roundtrip.py"], work, "pypi-roundtrip", env={"REGISTRY_URL": fx.registry_url, "AMQP_URL": fx.amqp_url}, timeout=180)
                out.append(Result("pypi", "round trip", "polytransit", v, PASS if rcode == 0 else FAIL,
                                  commands=["docker compose up (first-use fixture)", "python roundtrip.py"], log=str(rlog),
                                  detail="" if rcode == 0 else "the validated publish/consume round trip did not complete (see the log)"))
    finally:
        ctx.cleanup(work)
    return out
