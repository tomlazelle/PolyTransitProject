#!/usr/bin/env python3
"""Cross-version interop: a published release against the current checkout, both directions, for every producer/consumer language pair.

  python3 -m interop.versions.run <version> [--out DIR]       (from the repository root; run by hand, it installs published packages and takes minutes)

Needs Docker, .NET 10, Node 22, Python 3.12 (venv) and Go. It starts the first-use fixture (RabbitMQ and the published registry image of the same
version, on free loopback ports), builds four runners from the published <version> and four from this checkout, and then for each direction starts the
four consumers of one side and lets the four producers of the other publish `orders.order-submitted:1.0` and `orders.order-cancelled:1.0`:

  released producers -> current consumers, current producers -> released consumers, and two controls (current -> current, released -> released)
  so a failure of the harness itself shows up in a control, not as a version incompatibility.

A cell passes when the consumer received both messages of the producer's order id with the producer's `source` (validated against the registry on both
sides). The report is written like the public-feed smoke report. Not covered: message-id stability and schema versions beyond 1.0 (the consumer CLIs print
the order id, contract and source only), commands, requests and scheduling.
"""
import argparse
import json
import os
import re
import shutil
import subprocess
import sys
import tempfile
import threading
import time
import urllib.error
import urllib.request
import uuid
from pathlib import Path

from tools.public_smoke import fixture as fixture_mod
from tools.public_smoke.core import FAIL, PASS, ROOT, Context, Result, Versions, write_report

LANGS = ["dotnet", "python", "typescript", "go"]
HERE = ROOT / "interop" / "versions"
RECEIVED = re.compile(r"RECEIVED (\S+) (\S+) (\S+)")
CONTRACTS = ["orders.order-submitted", "orders.order-cancelled"]   # what a cell checks
REGISTERED = [*CONTRACTS, "orders.cancel-order"]   # the Python and TypeScript consumer CLIs also declare the command


class Lines:
    """Reads a child's output on a thread, so a child that prints nothing can never block the run past a deadline."""

    def __init__(self, proc):
        self.proc, self.lines, self.ready = proc, [], threading.Event()
        self.thread = threading.Thread(target=self._read, daemon=True)
        self.thread.start()

    def _read(self):
        for line in self.proc.stdout:
            self.lines.append(line.rstrip("\n"))
            if line.strip() == "READY":
                self.ready.set()

    def text(self) -> str:
        return "\n".join(self.lines)

    def stop(self) -> str:
        if self.proc.poll() is None:
            self.proc.terminate()
            try:
                self.proc.wait(timeout=20)
            except subprocess.TimeoutExpired:
                self.proc.kill()
        self.thread.join(timeout=10)
        return self.text()


class Runner:
    """consume/produce commands of one language built against one source ('current' or the released version)."""

    def __init__(self, lang: str, side: str, consume: list[str], produce: list[str], cwd: Path):
        self.lang, self.side, self._consume, self._produce, self.cwd = lang, side, consume, produce, cwd

    def consume(self, app, env):
        return subprocess.Popen([*self._consume, app], cwd=self.cwd, env=env, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, bufsize=1)

    def produce(self, source, env):
        try:
            p = subprocess.run([*self._produce, source], cwd=self.cwd, env=env, capture_output=True, text=True, timeout=120)
            return p.returncode, p.stdout, p.stderr
        except (subprocess.TimeoutExpired, OSError) as e:   # one hung producer must not lose the report
            return 124, "", f"{type(e).__name__}: {e}"


def sh(ctx: Context, argv, cwd, name, env=None, timeout=900):
    code, log = ctx.run([str(a) for a in argv], Path(cwd), name, env=env, timeout=timeout)
    return code == 0, log


def go_argv(args: list, cwd: Path, work: Path) -> list:
    """`go <args>` on the host, or in a golang container (static binary, same paths) when Go is not installed."""
    if shutil.which("go"):
        return ["go", *args]
    mounts = sorted({str(m) for m in [ROOT, cwd, work]})
    mount_args = [a for m in mounts for a in ("-v", f"{m}:{m}")]
    return ["docker", "run", "--rm", "--network", "host", "-u", f"{os.getuid()}:{os.getgid()}", "-e", "HOME=/tmp", "-e", "CGO_ENABLED=0",
            "-e", "GOFLAGS=-buildvcs=false", "-e", f"GOMODCACHE={work}/gomod", "-e", f"GOCACHE={work}/gocache", *mount_args, "-w", str(cwd), "golang:1.26", "go", *args]


def build_runners(ctx: Context, side: str, versions: Versions | None, work: Path) -> tuple[dict[str, Runner], dict[str, str]]:
    """Build one runner per language; the second result maps a language to why it could not be built."""
    runners, failed = {}, {}
    rel = versions is not None

    def attempt(lang, fn):
        try:
            runners[lang] = fn()
        except Exception as e:  # a build failure is a result, never a crash of the whole run
            failed[lang] = f"{type(e).__name__}: {e}"

    def need(ok_log, what):
        ok, log = ok_log
        if not ok:
            raise RuntimeError(f"{what} failed (log {log})")

    def dotnet():
        out = work / "dotnet"
        extra = ["-p:PolyTransitSource=nuget", f"-p:PolyTransitVersion={versions.semver}"] if rel else []
        proj = HERE / "dotnet"
        if rel:  # build in a copy so a restore never sees the checkout's projects or its Directory.Build.props
            proj = work / "dotnet-src"
            shutil.copytree(HERE / "dotnet", proj, ignore=shutil.ignore_patterns("bin", "obj"))
        need(sh(ctx, ["dotnet", "build", proj / "Cli.csproj", "-c", "Release", "-o", out, *extra, "--nologo"], proj, f"{side}-dotnet-build"), "dotnet build")
        return Runner("dotnet", side, ["dotnet", str(out / "Cli.dll"), "consume"], ["dotnet", str(out / "Cli.dll"), "produce"], ROOT)

    def python():
        venv = work / "venv"
        need(sh(ctx, [sys.executable, "-m", "venv", venv], work, f"{side}-python-venv"), "venv")
        pip = [venv / "bin" / "pip", "install", "-q", f"polytransit=={versions.pypi}" if rel else str(ROOT / "python")]
        need(sh(ctx, pip, work, f"{side}-python-pip"), "pip install")
        script = work / "interop.py"
        shutil.copy(ROOT / "python" / "examples" / "interop.py", script)
        py = str(venv / "bin" / "python")
        return Runner("python", side, [py, str(script), "consume"], [py, str(script), "produce"], work)

    def typescript():
        if rel:
            proj = work / "ts"
            proj.mkdir()
            (proj / "package.json").write_text('{"name":"interop-ts","private":true,"type":"module"}')
            need(sh(ctx, ["npm", "install", "--no-audit", "--no-fund", f"polytransit@{versions.semver}"], proj, f"{side}-ts-npm"), "npm install")
            src = (ROOT / "typescript" / "examples" / "interop.mjs").read_text().replace('"../dist/index.js"', '"polytransit"')
            (proj / "interop.mjs").write_text(src)
        else:
            proj = ROOT / "typescript"
            if not (proj / "node_modules").exists():
                need(sh(ctx, ["npm", "ci", "--no-audit", "--no-fund", "--no-bin-links"], proj, f"{side}-ts-ci"), "npm ci")
            # Always rebuilt: an old dist/ would test old code and call it "this checkout".
            need(sh(ctx, ["node", "node_modules/typescript/bin/tsc", "-p", "."], proj, f"{side}-ts-build"), "tsc build")
        script = "interop.mjs" if rel else "examples/interop.mjs"
        return Runner("typescript", side, ["node", script, "consume"], ["node", script, "produce"], proj)

    def go():
        out = work / "interop-go"
        if rel:
            proj = work / "go"
            proj.mkdir()
            (proj / "go.mod").write_text("module interopcli\n\ngo 1.22\n")
            shutil.copy(ROOT / "go" / "examples" / "interop" / "main.go", proj / "main.go")
            need(sh(ctx, go_argv(["get", f"github.com/tomlazelle/PolyTransitProject/go@{versions.go}"], proj, work), proj, f"{side}-go-get"), "go get")
            need(sh(ctx, go_argv(["mod", "tidy"], proj, work), proj, f"{side}-go-tidy"), "go mod tidy")
            need(sh(ctx, go_argv(["build", "-o", str(out), "."], proj, work), proj, f"{side}-go-build"), "go build")
        else:
            need(sh(ctx, go_argv(["build", "-o", str(out), "./examples/interop"], ROOT / "go", work), ROOT / "go", f"{side}-go-build"), "go build")
        return Runner("go", side, [str(out), "consume"], [str(out), "produce"], ROOT)

    for lang, fn in (("dotnet", dotnet), ("python", python), ("typescript", typescript), ("go", go)):
        attempt(lang, fn)
    return runners, failed


def register_contracts(registry_url: str) -> None:
    for name in REGISTERED:
        schema = json.loads((ROOT / "contracts" / name.replace(".", "/", 1) / "1.0.json").read_text())
        body = json.dumps({"name": name, "version": "1.0", "schemaType": "json-schema", "schemaVersion": "2020-12", "schema": schema}).encode()
        try:
            urllib.request.urlopen(urllib.request.Request(registry_url + "/contracts", data=body, method="POST", headers={"content-type": "application/json"}), timeout=20).close()
        except urllib.error.HTTPError as e:
            if e.code != 200 and e.code != 409:  # 409/200: already seeded with the same content
                raise


def wait_ready(reader: Lines, label: str, timeout: int = 90) -> str:
    if reader.ready.wait(timeout):
        return ""
    return f"{label} consumer did not become ready within {timeout}s: {' | '.join(reader.lines[-5:])}"


def direction(name, producers: dict[str, Runner], consumers: dict[str, Runner], env, run_id, missing, settle: float = 30) -> list[Result]:
    """One direction: start the consumers, let each producer publish once, read what each consumer received."""
    results, readers, orders, errors, ready = [], {}, {}, {}, {}
    try:
        for lang, r in consumers.items():
            readers[lang] = Lines(r.consume(f"iv-{lang}-{run_id}", env))
        ready = {lang: wait_ready(rd, lang) for lang, rd in readers.items()}
        for lang, r in producers.items():
            code, out, err = r.produce(f"iv-{lang}", env)
            try:
                orders[lang] = json.loads(out.strip().splitlines()[-1])["orderId"]
            except (IndexError, ValueError, KeyError):
                errors[lang] = f"producer exited {code}: {(out + err).strip()[-300:]}"
        # Delivery is asynchronous: wait until every ready consumer has seen every order, up to `settle` seconds.
        end = time.time() + settle
        while time.time() < end and not all(
                {(n, o, f"iv-{p}") for p, o in orders.items() for n in CONTRACTS} <= set(RECEIVED.findall(readers[c].text()))
                for c in readers if not ready[c]):
            time.sleep(0.5)
    finally:
        outputs = {lang: rd.stop() for lang, rd in readers.items()}
    got = {lang: set(RECEIVED.findall(out)) for lang, out in outputs.items()}
    for lang in readers:
        if ready.get(lang):
            errors.setdefault("consumer:" + lang, ready[lang])
    for c in LANGS:
        for p in LANGS:
            cell = f"{name}: {p} producer -> {c} consumer"
            if p in missing["producers"] or c in missing["consumers"]:
                why = missing["producers"].get(p) or missing["consumers"].get(c)
                results.append(Result("interop", cell, "-", "", FAIL, detail=f"not built: {why}"))
                continue
            order = orders.get(p)
            want = {(n, order, f"iv-{p}") for n in CONTRACTS}
            ok = order is not None and want <= got.get(c, set())
            detail = "" if ok else (errors.get(p) or errors.get("consumer:" + c)
                                    or f"consumer received {sorted(x[0] for x in got.get(c, set()) if x[1] == order)} of the two contracts")
            results.append(Result("interop", cell, "-", "", PASS if ok else FAIL, detail=detail))
    return results


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("version", help="the published release to test against this checkout, for example 0.1.0-alpha.1")
    ap.add_argument("--out", help="report directory (default interop-version-reports/<version>)")
    args = ap.parse_args(argv)
    try:
        versions = Versions.parse(args.version)
    except ValueError as e:
        print(f"error: {e}", file=sys.stderr)
        return 2
    out = Path(args.out) if args.out else ROOT / "interop-version-reports" / versions.semver
    ctx = Context(versions, out)
    work = Path(tempfile.mkdtemp(prefix="polytransit-interop-versions-"))
    results: list[Result] = []
    try:
        print("building the current and the released runners (this takes minutes)", flush=True)
        (work / "cur").mkdir()
        (work / "rel").mkdir()
        current, cur_failed = build_runners(ctx, "current", None, work / "cur")
        released, rel_failed = build_runners(ctx, "released", versions, work / "rel")
        for side, failed in (("current", cur_failed), ("released", rel_failed)):
            for lang, why in failed.items():
                print(f"BUILD FAIL {side} {lang}: {why}", flush=True)
        with fixture_mod.running(ctx) as (fx, error):
            if not error:
                try:
                    register_contracts(fx.registry_url)
                except (OSError, urllib.error.URLError) as e:
                    error = f"registering the contracts failed: {type(e).__name__}: {e}"
            if error:
                results.append(Result("interop", "fixture", "-", versions.semver, FAIL, detail=error))
            else:
                env = {**os.environ, "POLYTRANSIT_REGISTRY_URL": fx.registry_url, "POLYTRANSIT_AMQP_URL": fx.amqp_url}
                run_id = uuid.uuid4().hex[:6]
                plan = [("released producers -> current consumers", released, current, rel_failed, cur_failed),
                        ("current producers -> released consumers", current, released, cur_failed, rel_failed),
                        ("control: current -> current", current, current, cur_failed, cur_failed),
                        ("control: released -> released", released, released, rel_failed, rel_failed)]
                for name, prod, cons, pf, cf in plan:
                    print(f"== {name}", flush=True)
                    found = direction(name, prod, cons, env, run_id + str(len(results)), {"producers": pf, "consumers": cf})
                    results += found
                    for r in found:
                        print(f"{'PASS' if r.outcome == PASS else 'FAIL'}  {r.check}" + ("" if r.outcome == PASS else f"  -- {r.detail}"), flush=True)
    finally:
        shutil.rmtree(work, ignore_errors=True)
    doc = write_report(out, args.version, versions, results)
    print(f"\nreport: {out / 'report.md'}\n{doc['overall'].upper()}: {sum(r.outcome == PASS for r in results)}/{len(results)} cells passed")
    return 0 if doc["overall"] == PASS else 1


if __name__ == "__main__":
    sys.exit(main())
