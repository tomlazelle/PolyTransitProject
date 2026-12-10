#!/usr/bin/env python3
"""Cross-language interop matrix: every SDK publishes both sample contracts and every SDK consumes them.

Needs the Compose stack running (`docker compose up -d --build --wait`), the Python SDK installed, the TypeScript SDK
built (`npm ci && npm run build` in typescript/) and Go on the PATH (the Go interop CLI is built here). Python 3 standard
library only here; the Python SDK is run as a child.

Producers : .NET sample producer (HTTP), Python SDK, TypeScript SDK, Go SDK
Consumers : .NET sample consumer (container logs), Python SDK, TypeScript SDK, Go SDK
Pass: all 4 consumers saw all 4 producers' messages, for both contracts, with the right `source`; and one W3C trace runs
.NET -> Python -> TypeScript with the correlation/causation chain of docs/observability.md (PT-304; the Go SDK is covered by
the shared conformance/tracing vectors and its own propagation test, not by this span-exporter check); and every SDK sends a
command to every SDK's endpoint, exactly one delivery each, with a missing endpoint an error everywhere (PT-301); and every SDK
asks every SDK's responder and gets the typed answer (PT-302). The Go SDK is the fourth language (PT-405, ADR 006).
"""
import json
import os
import re
import shutil
import subprocess
import sys
import tempfile
import time
import urllib.error
import urllib.request
import uuid
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
PY = os.environ.get("POLYTRANSIT_PYTHON", sys.executable)
PRODUCER_URL = os.environ.get("POLYTRANSIT_SAMPLE_PRODUCER_URL", "http://localhost:5051")
SOURCES = {"dotnet": "sample-producer", "python": "interop-py", "typescript": "interop-ts", "go": "interop-go"}
_GO_BIN: list[str] = []


def go_bin() -> str:
    """The Go interop CLI, built once per run."""
    if not _GO_BIN:
        go = os.environ.get("POLYTRANSIT_GO") or shutil.which("go")
        if not go:
            raise SystemExit("Go is required for the interop matrix (install it or set POLYTRANSIT_GO)")
        out = Path(tempfile.mkdtemp(prefix="polytransit-interop-")) / "interop-go"
        subprocess.run([go, "build", "-o", str(out), "./examples/interop"], cwd=ROOT / "go", check=True)
        _GO_BIN.append(str(out))
    return _GO_BIN[0]


def child(cmd, cwd):
    return subprocess.Popen(cmd, cwd=cwd, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, bufsize=1)


def wait_ready(p, label):
    end = time.time() + 60
    while time.time() < end:
        line = p.stdout.readline()
        if line.strip() == "READY":
            return
        if not line and p.poll() is not None:
            raise SystemExit(f"{label} consumer exited early")
    raise SystemExit(f"{label} consumer did not become ready")


def http(method, path, body=None):
    req = urllib.request.Request(PRODUCER_URL + path, method=method, data=json.dumps(body).encode(),
                                 headers={"content-type": "application/json"})
    with urllib.request.urlopen(req, timeout=15) as r:
        return json.loads(r.read())


def wait_for_producer() -> None:
    """The stack may have just been disturbed (e.g. a broker restart): wait until the .NET producer reports ready."""
    end = time.time() + 90
    while time.time() < end:
        try:
            with urllib.request.urlopen(PRODUCER_URL + "/health/ready", timeout=5) as r:
                if r.status == 200:
                    return
        except OSError:
            pass
        time.sleep(1)
    raise SystemExit("sample producer did not become ready")


def send_commands(run_id: str) -> dict:
    """Every SDK sends a cancel-order command to every receiver's endpoint, and to an endpoint that does not exist."""
    endpoints = {"dotnet": "sample-consumer", "python": f"interop-py-c-{run_id}", "typescript": f"interop-ts-c-{run_id}", "go": f"interop-go-c-{run_id}"}
    sent: dict = {"orders": {}, "missing": {}}
    for sender, source in SOURCES.items():
        for target, endpoint in endpoints.items():
            order_id = str(uuid.uuid4())
            sent["orders"][(sender, target)] = order_id
            sent_result = send_one(sender, source, endpoint, order_id)
            if sent_result.get("orderId") != order_id:
                print(f"command {sender} -> {target} failed: {sent_result}")
        sent["missing"][sender] = send_one(sender, source, f"nobody-{run_id}", str(uuid.uuid4()))
    return sent


def send_one(sender: str, source: str, endpoint: str, order_id: str) -> dict:
    if sender == "dotnet":
        req = urllib.request.Request(PRODUCER_URL + "/commands/cancel-order", method="POST",
                                     data=json.dumps({"endpoint": endpoint, "orderId": order_id, "reason": "interop"}).encode(),
                                     headers={"content-type": "application/json"})
        try:
            with urllib.request.urlopen(req, timeout=15) as r:
                return {"orderId": json.loads(r.read())["orderId"]}
        except urllib.error.HTTPError as ex:
            return {"error": "EndpointNotFound"} if ex.code == 404 else {"error": f"HTTP {ex.code}"}
    cmd = {"python": ([PY, "python/examples/interop.py", "send", source, endpoint, order_id], ROOT),
           "typescript": (["node", "examples/interop.mjs", "send", source, endpoint, order_id], ROOT / "typescript"),
           "go": ([go_bin(), "send", source, endpoint, order_id], ROOT)}[sender]
    out = subprocess.run(cmd[0], cwd=cmd[1], check=True, capture_output=True, text=True).stdout
    return json.loads(out.strip().splitlines()[-1])


def check_commands(sent: dict, received: dict, logs: str) -> bool:
    """Each receiver got each sender's command exactly once, with the sender as `source`; a missing endpoint is an error everywhere."""
    got = {
        "python": re.findall(r"COMMAND (\S+) (\S+)", received["python_raw"]),
        "typescript": re.findall(r"COMMAND (\S+) (\S+)", received["typescript_raw"]),
        "go": re.findall(r"COMMAND (\S+) (\S+)", received["go_raw"]),
        "dotnet": [(m.group(1), m.group(2)) for m in re.finditer(r"Command cancel-order (\S+) \(\S+, \S+\) from (\S+)", logs)],
    }
    ok = True
    print(f"{'command receiver \\ sender':26}" + "".join(f"{p:>14}" for p in SOURCES))
    for target in SOURCES:
        cells = []
        for sender, source in SOURCES.items():
            order = sent["orders"][(sender, target)]
            n = got[target].count((order, source))
            cells.append("ok" if n == 1 else f"x{n}")
            ok &= n == 1
        print(f"{target:26}" + "".join(f"{x:>14}" for x in cells))
    for sender, result in sent["missing"].items():
        passed = result == {"error": "EndpointNotFound"}
        ok &= passed
        print(f"  {'ok' if passed else 'FAIL':5}{sender}: a command to a missing endpoint is an error ({result})")
    print("COMMANDS PASS" if ok else "COMMANDS FAIL")
    return ok


REQ, RESP = "interop.double-request:1.0", "interop.double-response:1.0"
REGISTRY_URL = os.environ.get("POLYTRANSIT_REGISTRY_URL", "http://localhost:5050")
DOTNET_CLI = ["dotnet", "run", "--project", "dotnet/samples/Interop.Cli", "-c", "Release", "--"]


def register_double_contracts() -> None:
    base = {"$schema": "https://json-schema.org/draft/2020-12/schema", "type": "object", "additionalProperties": False}
    for name, schema in (("interop.double-request", {**base, "required": ["n"], "properties": {"n": {"type": "integer"}}}),
                         ("interop.double-response", {**base, "required": ["doubled"], "properties": {"doubled": {"type": "integer"}}})):
        body = json.dumps({"name": name, "version": "1.0", "schemaType": "json-schema", "schemaVersion": "2020-12", "schema": schema}).encode()
        try:
            urllib.request.urlopen(urllib.request.Request(REGISTRY_URL + "/contracts", data=body, method="POST",
                                                          headers={"content-type": "application/json"}), timeout=15).close()
        except urllib.error.HTTPError:
            pass   # already registered (identical schema)


def request_one(caller: str, source: str, endpoint: str) -> str:
    env = {**os.environ, "REQ_CONTRACT": REQ, "RESP_CONTRACT": RESP}
    cmd = {"python": ([PY, "python/examples/interop.py", "request", source, endpoint], ROOT),
           "typescript": (["node", "examples/interop.mjs", "request", source, endpoint], ROOT / "typescript"),
           "go": ([go_bin(), "request", source, endpoint], ROOT),
           "dotnet": (DOTNET_CLI + ["request", source, endpoint], ROOT)}[caller]
    out = subprocess.run(cmd[0], cwd=cmd[1], env=env, capture_output=True, text=True, timeout=120).stdout.strip().splitlines()
    return out[-1] if out else "NO OUTPUT"


def request_matrix(run_id: str) -> bool:
    """Every SDK asks every SDK's responder (PT-302): the typed answer comes back, and a missing endpoint is an error everywhere."""
    register_double_contracts()
    env = {**os.environ, "REQ_CONTRACT": REQ, "RESP_CONTRACT": RESP}
    apps = {"dotnet": f"interop-net-r-{run_id}", "python": f"interop-py-r-{run_id}", "typescript": f"interop-ts-r-{run_id}", "go": f"interop-go-r-{run_id}"}
    cmds = {"dotnet": (DOTNET_CLI + ["respond", apps["dotnet"]], ROOT), "python": ([PY, "python/examples/interop.py", "respond", apps["python"]], ROOT),
            "typescript": (["node", "examples/interop.mjs", "respond", apps["typescript"]], ROOT / "typescript"),
            "go": ([go_bin(), "respond", apps["go"]], ROOT)}
    procs = []
    ok = True
    try:
        for name, (cmd, cwd) in cmds.items():   # .NET first: it registers the contracts if the HTTP call above did not
            p = subprocess.Popen(cmd, cwd=cwd, env=env, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, bufsize=1)
            procs.append(p)
            wait_ready(p, f"{name} responder")
        print(f"{'responder \\ caller':26}" + "".join(f"{c:>14}" for c in SOURCES))
        for target, endpoint in apps.items():
            cells = []
            for caller, source in SOURCES.items():
                got = request_one(caller, source, endpoint)
                good = got == 'RESPONSE {"doubled": 42}' or got == 'RESPONSE {"doubled":42}'
                cells.append("ok" if good else got[:12])
                ok &= good
            print(f"{target:26}" + "".join(f"{x:>14}" for x in cells))
        for caller, source in SOURCES.items():
            got = request_one(caller, source, f"nobody-{run_id}")
            passed = got == "ENDPOINT-NOT-FOUND"
            ok &= passed
            print(f"  {'ok' if passed else 'FAIL':5}{caller}: a request to a missing endpoint is an error ({got})")
    finally:
        for p in procs:
            if p.poll() is None:
                p.terminate()
    print("REQUESTS PASS" if ok else "REQUESTS FAIL")
    return ok


def span_lines(text: str) -> list[dict]:
    return [json.loads(m.group(1)) for m in re.finditer(r"SPAN (\{.*\})\s*$", text, re.MULTILINE)]


def trace_chain(run_id: str) -> bool:
    """One W3C trace through all three SDKs: .NET (HTTP request with a traceparent) -> Python (handler republishes) -> TypeScript.

    Passes when every span is in the caller's trace, each receive span is a child of the previous publish span, the handler spans
    nest inside the receive spans, and correlation/causation follow docs/observability.md (the trace id is never the correlation id)."""
    trace_id, caller_span = uuid.uuid4().hex, uuid.uuid4().hex[:16]
    py_r = child([PY, "python/examples/interop.py", "relay", f"interop-py-r-{run_id}"], ROOT)
    ts_r = child(["node", "examples/interop.mjs", "trace", f"interop-ts-r-{run_id}"], ROOT / "typescript")
    try:
        wait_ready(py_r, "python relay")
        wait_ready(ts_r, "typescript trace")
        req = urllib.request.Request(PRODUCER_URL + "/orders", method="POST", data=json.dumps({"total": 5.0}).encode(),
                                     headers={"content-type": "application/json", "traceparent": f"00-{trace_id}-{caller_span}-01"})
        urllib.request.urlopen(req, timeout=15).read()
        time.sleep(5)
        py_r.terminate(); ts_r.terminate()
        logs = subprocess.run(["docker", "compose", "logs", "--no-color", "sample-producer"], cwd=ROOT, capture_output=True, text=True).stdout
        spans = [s for s in span_lines(logs) + span_lines(py_r.communicate(timeout=20)[0]) + span_lines(ts_r.communicate(timeout=20)[0])
                 if s["trace"] == trace_id]

        def one(sdk: str, kind: str):
            found = [s for s in spans if s["sdk"] == sdk and s["kind"] == kind]
            if len(found) != 1:
                print(f"trace chain: expected one {sdk} {kind} span in trace {trace_id}, found {len(found)}")
                return None
            return found[0]

        dn_pub, py_proc, py_handle, py_pub, ts_proc, ts_handle = (
            one("dotnet", "producer"), one("python", "consumer"), one("python", "internal"),
            one("python", "producer"), one("typescript", "consumer"), one("typescript", "internal"))
        if not all((dn_pub, py_proc, py_handle, py_pub, ts_proc, ts_handle)):
            print("FAIL trace chain: missing spans")
            return False
        checks = {
            ".NET publish -> Python receive": py_proc["parent"] == dn_pub["span"],
            "Python receive -> Python handler": py_handle["parent"] == py_proc["span"],
            "Python handler -> Python publish": py_pub["parent"] == py_handle["span"],
            "Python publish -> TypeScript receive": ts_proc["parent"] == py_pub["span"],
            "TypeScript receive -> TypeScript handler": ts_handle["parent"] == ts_proc["span"],
            "Python publish inherits correlation": py_pub["correlation"] == dn_pub["message"],
            "Python publish names its cause": py_pub["causation"] == dn_pub["message"],
            "TypeScript sees the same message": ts_proc["message"] == py_pub["message"],
            "TypeScript sees correlation and cause": ts_proc["correlation"] == dn_pub["message"] and ts_proc["causation"] == dn_pub["message"],
            "trace id is not the correlation id": trace_id not in (py_pub["correlation"], ts_proc["correlation"]),
        }
        print("trace chain (.NET -> Python -> TypeScript), trace " + trace_id)
        for name, passed in checks.items():
            print(f"  {'ok' if passed else 'FAIL':5}{name}")
        return all(checks.values())
    finally:
        for p in (py_r, ts_r):
            if p.poll() is None:
                p.kill()


def main() -> int:
    wait_for_producer()
    run_id = uuid.uuid4().hex[:6]
    py_c = child([PY, "python/examples/interop.py", "consume", f"interop-py-c-{run_id}"], ROOT)
    ts_c = child(["node", "examples/interop.mjs", "consume", f"interop-ts-c-{run_id}"], ROOT / "typescript")
    go_c = child([go_bin(), "consume", f"interop-go-c-{run_id}"], ROOT)
    try:
        wait_ready(py_c, "python")
        wait_ready(ts_c, "typescript")
        wait_ready(go_c, "go")

        orders = {}
        o = http("POST", "/orders", {"total": 19.99})
        http("POST", f"/orders/{o['orderId']}/cancel", {"reason": "interop"})
        orders["dotnet"] = o["orderId"]
        out = subprocess.run([PY, "python/examples/interop.py", "produce", SOURCES["python"]], cwd=ROOT, check=True, capture_output=True, text=True).stdout
        orders["python"] = json.loads(out.strip().splitlines()[-1])["orderId"]
        out = subprocess.run(["node", "examples/interop.mjs", "produce", SOURCES["typescript"]], cwd=ROOT / "typescript", check=True, capture_output=True, text=True).stdout
        orders["typescript"] = json.loads(out.strip().splitlines()[-1])["orderId"]
        out = subprocess.run([go_bin(), "produce", SOURCES["go"]], cwd=ROOT, check=True, capture_output=True, text=True).stdout
        orders["go"] = json.loads(out.strip().splitlines()[-1])["orderId"]

        commands = send_commands(run_id)
        time.sleep(3)
        py_c.terminate(); ts_c.terminate(); go_c.terminate()
        py_out, ts_out, go_out = py_c.communicate(timeout=20)[0], ts_c.communicate(timeout=20)[0], go_c.communicate(timeout=20)[0]
        received = {
            "python": set(re.findall(r"RECEIVED (\S+) (\S+) (\S+)", py_out)),
            "typescript": set(re.findall(r"RECEIVED (\S+) (\S+) (\S+)", ts_out)),
            "go": set(re.findall(r"RECEIVED (\S+) (\S+) (\S+)", go_out)),
        }
        logs = subprocess.run(["docker", "compose", "logs", "--no-color", "sample-consumer"], cwd=ROOT, capture_output=True, text=True).stdout
        dn = set()
        for m in re.finditer(r"Received order (\S+) message \S+ \((\S+):\d[\d.]*\) from (\S+)", logs):
            dn.add((m.group(2), m.group(1), m.group(3)))
        for m in re.finditer(r"Order (\S+) cancelled \(message \S+, (\S+):\d[\d.]*\) from (\S+)", logs):
            dn.add((m.group(2), m.group(1), m.group(3)))
        received["dotnet"] = dn

        ok = True
        print(f"{'consumer \\ producer':22}" + "".join(f"{p:>14}" for p in SOURCES))
        for c, got in received.items():
            cells = []
            for p, src in SOURCES.items():
                both = {("orders.order-submitted", orders[p], src), ("orders.order-cancelled", orders[p], src)} <= got
                ok &= both
                cells.append("ok" if both else "MISSING")
            print(f"{c:22}" + "".join(f"{x:>14}" for x in cells))
        print("PASS" if ok else "FAIL")
        cmd_ok = check_commands(commands, {"python_raw": py_out, "typescript_raw": ts_out, "go_raw": go_out}, logs)
        chain = trace_chain(run_id)
        print("TRACE PASS" if chain else "TRACE FAIL")
        req_ok = request_matrix(run_id)
        return 0 if ok and chain and cmd_ok and req_ok else 1
    finally:
        for p in (py_c, ts_c, go_c):
            if p.poll() is None:
                p.kill()


if __name__ == "__main__":
    sys.exit(main())
