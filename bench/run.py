#!/usr/bin/env python3
"""PolyTransit benchmark orchestrator (PT-402). Python 3 standard library only.

Runs every SDK's benchmark program, one OS process per (language, scenario, variant), against a running broker and Contract Registry
(`docker compose up -d --build --wait rabbitmq contract-registry`), then writes one JSON report and one Markdown summary.

    python bench/run.py --profile small                         # CI smoke run, all three languages
    python bench/run.py --profile full --repeat 3 --out bench/results/my-laptop
    python bench/run.py --profile full --languages python --scenarios publish-confirm

Read docs/benchmarks.md before quoting any number: these are comparisons under controlled conditions, not capacity claims.
"""
from __future__ import annotations

import argparse
import base64
import datetime as dt
import json
import os
import platform
import signal
import statistics
import subprocess
import sys
import urllib.error
import urllib.parse
import urllib.request
import uuid
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
BENCH = Path(__file__).resolve().parent
WORKLOADS = BENCH / "workloads.json"
LANGUAGES = ("dotnet", "python", "typescript")
REPORT_VERSION = 1
LATENCY_KEYS = ("p50", "p95", "p99", "max")


# --------------------------------------------------------------------------------------------- workloads and results

def load_workloads(path: Path = WORKLOADS) -> dict:
    return json.loads(path.read_text(encoding="utf-8"))


def plan(workloads: dict, profile: str, scenarios: list[str] | None = None) -> list[tuple[str, str]]:
    """The (scenario, variant) pairs of a profile, in file order, optionally limited to some scenarios."""
    if profile not in workloads["profiles"]:
        raise SystemExit(f"unknown profile '{profile}'; the workloads file has: {', '.join(workloads['profiles'])}")
    out = []
    for name, spec in workloads["profiles"][profile]["scenarios"].items():
        if scenarios and name not in scenarios:
            continue
        out.extend((name, variant) for variant in spec["variants"])
    if scenarios:
        unknown = set(scenarios) - set(workloads["profiles"][profile]["scenarios"])
        if unknown:
            raise SystemExit(f"unknown scenario(s) in profile '{profile}': {', '.join(sorted(unknown))}")
    return out


SDKS = ("dotnet", "python", "typescript")
VARIANT_NAMES = ("sdk", "raw", "validate", "parse")


def validate_result(result: dict, expected_params: list[dict] | None = None) -> list[str]:
    """Problems with one language program's output (an empty list = well-formed). Mirrors bench/result.schema.json; when
    `expected_params` (the workload's cases) is given, the cases must be exactly those, in order."""
    problems: list[str] = []

    def need(obj, key, kind, where):
        if key not in obj:
            problems.append(f"{where}: missing '{key}'")
            return None
        if not isinstance(obj[key], kind) or (isinstance(obj[key], bool) and kind is not bool):
            problems.append(f"{where}: '{key}' must be {kind}")
            return None
        return obj[key]

    for key, kind in (("sdk", str), ("scenario", str), ("variant", str), ("profile", str), ("environment", dict), ("cases", list)):
        need(result, key, kind, "result")
    if result.get("sdk") not in SDKS:
        problems.append(f"result: 'sdk' must be one of {SDKS}")
    if result.get("variant") not in VARIANT_NAMES:
        problems.append(f"result: 'variant' must be one of {VARIANT_NAMES}")
    env = result.get("environment")
    if isinstance(env, dict):
        for key, kind in (("runtime", str), ("os", str), ("cpus", int), ("memoryMb", int)):
            need(env, key, kind, "environment")
    for i, case in enumerate(result.get("cases") or []):
        where = f"cases[{i}]"
        if not isinstance(case, dict):
            problems.append(f"{where}: must be an object")
            continue
        need(case, "params", dict, where)
        for key in ("messages", "failures"):
            need(case, key, int, where)
        for key in ("durationSec", "throughput", "cpuSec", "peakRssMb"):
            need(case, key, (int, float), where)
        latency = case.get("latencyMs")
        if latency is not None:
            if not isinstance(latency, dict):
                problems.append(f"{where}: 'latencyMs' must be an object or null")
            else:
                for key in LATENCY_KEYS:
                    need(latency, key, (int, float), f"{where}.latencyMs")
        elif "latencyMs" not in case:
            problems.append(f"{where}: missing 'latencyMs' (use null when a case has no per-message latency)")
    if not result.get("cases"):
        problems.append("result: no cases")
    elif expected_params is not None and [c.get("params") for c in result["cases"] if isinstance(c, dict)] != expected_params:
        problems.append("result: the cases do not match the workload's cases (missing, extra or reordered)")
    return problems


def median(values: list[float]) -> float:
    return statistics.median(values) if values else 0.0


def aggregate(runs: list[dict]) -> dict:
    """Merge repeated runs of one case into one row: every metric is the median across runs; the raw per-run numbers are kept."""
    first = runs[0]
    row = {
        "params": first["params"],
        "runs": len(runs),
        "messages": first["messages"],
        "failures": sum(r["failures"] for r in runs),
        "durationSec": round(median([r["durationSec"] for r in runs]), 4),
        "throughput": round(median([r["throughput"] for r in runs]), 1),
        "cpuSec": round(median([r["cpuSec"] for r in runs]), 3),
        "peakRssMb": round(max(r["peakRssMb"] for r in runs), 1),
        "throughputRuns": [round(r["throughput"], 1) for r in runs],
    }
    with_latency = [r["latencyMs"] for r in runs if r.get("latencyMs")]
    row["latencyMs"] = {k: round(median([l[k] for l in with_latency]), 3) for k in LATENCY_KEYS} if with_latency else None
    return row


def case_key(params: dict) -> str:
    return json.dumps(params, sort_keys=True)


def build_report(meta: dict, outputs: list[dict]) -> dict:
    """outputs: every validated language-program result of the whole run (all repeats)."""
    groups: dict[tuple, dict] = {}
    for out in outputs:
        key = (out["sdk"], out["scenario"], out["variant"])
        entry = groups.setdefault(key, {"sdk": out["sdk"], "scenario": out["scenario"], "variant": out["variant"],
                                        "environment": out["environment"], "byCase": {}})
        for case in out["cases"]:
            entry["byCase"].setdefault(case_key(case["params"]), []).append(case)
    results = []
    for entry in groups.values():
        results.append({
            "sdk": entry["sdk"], "scenario": entry["scenario"], "variant": entry["variant"],
            "runtime": entry["environment"].get("runtime"),
            "cases": [aggregate(runs) for runs in entry["byCase"].values()],
        })
    return {"reportVersion": REPORT_VERSION, **meta, "results": results}


# ------------------------------------------------------------------------------------------------------------ markdown

def fmt(value, digits=1):
    return "-" if value is None else f"{value:,.{digits}f}"


def params_text(params: dict) -> str:
    return ", ".join(f"{k}={v}" for k, v in params.items())


def overhead(sdk_value, raw_value):
    if not sdk_value or not raw_value:
        return None
    return sdk_value / raw_value


def render_markdown(report: dict) -> str:
    env = report["environment"]
    lines = [
        f"# PolyTransit benchmark report ({report['profile']} profile)",
        "",
        "> **Read this first.** These numbers compare the SDKs with a direct RabbitMQ client on one machine, one broker node and one workload."
        " They are not production capacity claims. See docs/benchmarks.md for what each scenario does and does not measure.",
        "",
        "## Environment",
        "",
        f"* Date (UTC): {report['startedAt']}   Git commit: `{report['gitCommit']}`   Runs per case: {report['repeat']}",
        f"* Host: {env['os']}, {env['cpus']} CPUs, {env['memoryMb']:,} MB RAM, Python {env['python']} (orchestrator)",
        f"* Broker: {env['broker']}",
    ]
    for sdk, runtime in sorted(report["runtimes"].items()):
        lines.append(f"* {sdk}: {runtime}")
    lines.append("")
    failures = sum(c["failures"] for r in report["results"] for c in r["cases"])
    if report.get("errors"):
        lines += ["## Programs that failed (their rows are missing below; this report is incomplete)", "", *(f"* {e.splitlines()[0]}" for e in report["errors"]), ""]
    lines += [f"**Failures across all cases: {failures}**" + ("" if failures == 0 else " (a case with failures is not a valid measurement)"), ""]

    scenarios = []
    for r in report["results"]:
        if r["scenario"] not in scenarios:
            scenarios.append(r["scenario"])
    for scenario in scenarios:
        lines += [f"## {scenario}", ""]
        rows = [r for r in report["results"] if r["scenario"] == scenario]
        keys: list[str] = []
        for r in rows:
            for c in r["cases"]:
                k = case_key(c["params"])
                if k not in keys:
                    keys.append(k)
        lines += ["| case | SDK | variant | msg/s | p50 ms | p95 ms | p99 ms | CPU s | peak RSS MB | failures |", "| --- | --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |"]
        for k in keys:
            for r in rows:
                for c in r["cases"]:
                    if case_key(c["params"]) != k:
                        continue
                    lat = c["latencyMs"] or {}
                    lines.append(f"| {params_text(c['params'])} | {r['sdk']} | {r['variant']} | {fmt(c['throughput'], 0)} | {fmt(lat.get('p50'), 3)} | "
                                 f"{fmt(lat.get('p95'), 3)} | {fmt(lat.get('p99'), 3)} | {fmt(c['cpuSec'], 2)} | {fmt(c['peakRssMb'], 0)} | {c['failures']} |")
        lines.append("")
        # SDK versus the direct client, same case and language.
        compare = [(r, c) for r in rows if r["variant"] in ("sdk", "validate") for c in r["cases"]]
        base_variant = "raw" if any(r["variant"] == "raw" for r in rows) else "parse"
        shown = []
        for r, c in compare:
            base = next((b for b in rows if b["sdk"] == r["sdk"] and b["variant"] == base_variant), None)
            bc = next((x for x in base["cases"] if case_key(x["params"]) == case_key(c["params"])), None) if base else None
            ratio = overhead(c["throughput"], bc["throughput"]) if bc else None
            if ratio is not None:
                shown.append(f"| {params_text(c['params'])} | {r['sdk']} | {fmt(c['throughput'], 0)} | {fmt(bc['throughput'], 0)} | {ratio:.2f}x |")
        if shown:
            label = "direct client" if base_variant == "raw" else "JSON parse only"
            lines += [f"Throughput relative to the {label} (same language, same case):", "", f"| case | SDK | SDK msg/s | {label} msg/s | ratio |", "| --- | --- | ---: | ---: | ---: |", *shown, ""]
    return "\n".join(lines)


# ----------------------------------------------------------------------------------------------------- environment, I/O

def git_commit() -> str:
    try:
        sha = subprocess.run(["git", "rev-parse", "--short", "HEAD"], cwd=ROOT, capture_output=True, text=True, check=True).stdout.strip()
        dirty = subprocess.run(["git", "status", "--porcelain"], cwd=ROOT, capture_output=True, text=True, check=True).stdout.strip()
        return sha + ("-dirty" if dirty else "")
    except (OSError, subprocess.CalledProcessError):
        return "unknown"


def host_memory_mb() -> int:
    try:
        for line in Path("/proc/meminfo").read_text().splitlines():
            if line.startswith("MemTotal:"):
                return int(line.split()[1]) // 1024
    except OSError:
        pass
    return 0


class Broker:
    """The management API: only used to describe the broker and to delete what a run created. The SDKs never need it."""

    def __init__(self, amqp_url: str, mgmt_url: str):
        parts = urllib.parse.urlsplit(amqp_url)
        self.vhost = urllib.parse.unquote(parts.path[1:]) if len(parts.path) > 1 else "/"
        user = urllib.parse.unquote(parts.username or "guest")
        password = urllib.parse.unquote(parts.password or "guest")
        self.mgmt = mgmt_url.rstrip("/")
        self.auth = "Basic " + base64.b64encode(f"{user}:{password}".encode()).decode()

    def call(self, method: str, path: str):
        req = urllib.request.Request(self.mgmt + path, method=method, headers={"Authorization": self.auth})
        with urllib.request.urlopen(req, timeout=15) as r:
            body = r.read()
            return json.loads(body) if body else None

    def describe(self) -> str:
        try:
            o = self.call("GET", "/api/overview")
            return f"RabbitMQ {o.get('rabbitmq_version')} on Erlang/OTP {o.get('erlang_version')}, {o.get('cluster_name')}"
        except (OSError, ValueError) as ex:
            return f"unknown (management API not reachable: {ex})"

    def delete_prefixed(self, prefix: str) -> int:
        v = urllib.parse.quote(self.vhost, safe="")
        deleted = 0
        for kind in ("queues", "exchanges"):
            try:
                for item in self.call("GET", f"/api/{kind}/{v}"):
                    if item["name"].startswith(prefix):
                        self.call("DELETE", f"/api/{kind}/{v}/{urllib.parse.quote(item['name'], safe='')}")
                        deleted += 1
            except (OSError, ValueError) as ex:
                print(f"warning: could not clean up {kind} named {prefix}*: {ex}", file=sys.stderr)
        return deleted


def register_contract(registry_url: str, contract: dict) -> None:
    body = json.dumps({"name": contract["name"], "version": contract["version"], "schemaType": "json-schema",
                       "schemaVersion": "2020-12", "schema": contract["schema"]}).encode()
    req = urllib.request.Request(registry_url.rstrip("/") + "/contracts", method="POST", data=body, headers={"content-type": "application/json"})
    try:
        urllib.request.urlopen(req, timeout=15).read()
    except urllib.error.HTTPError as ex:   # 200 = new or identical; 409 = the registry holds a different schema under this version
        raise SystemExit(f"could not register {contract['name']}:{contract['version']} in the registry: HTTP {ex.code} {ex.read().decode()[:300]}\n"
                         "If the schema in bench/workloads.json changed, bump the contract version there (and in the three programs).")
    except OSError as ex:
        raise SystemExit(f"the Contract Registry at {registry_url} is not reachable: {ex}")


def program_for(language: str) -> list[str]:
    """The command that starts one language's benchmark program (arguments are appended by the caller)."""
    if language == "python":
        return [os.environ.get("POLYTRANSIT_PYTHON", sys.executable), str(ROOT / "python" / "bench" / "bench.py")]
    if language == "typescript":
        return ["node", str(ROOT / "typescript" / "bench" / "bench.mjs")]
    if language == "dotnet":
        # The built program is started directly (not through `dotnet run`), so a timeout kills the benchmark itself.
        dll = os.environ.get("POLYTRANSIT_BENCH_DOTNET") or str(ROOT / "dotnet" / "samples" / "Bench.Cli" / "bin" / "Release" / "net10.0" / "Bench.Cli.dll")
        if not Path(dll).exists():
            raise SystemExit(f"{dll} not found; build it first: dotnet build dotnet/samples/Bench.Cli --configuration Release")
        return ["dotnet", dll]
    raise SystemExit(f"unknown language {language}")


def command_for(language: str, scenario: str, variant: str, profile: str, run_id: str, workloads: Path) -> list[str]:
    return [*program_for(language), "--scenario", scenario, "--variant", variant, "--profile", profile, "--run-id", run_id, "--workloads", str(workloads)]


def run_one(cmd: list[str], timeout: float) -> dict:
    """Run one benchmark program and return its result (the last line of stdout). On timeout the whole process group is killed."""
    try:
        proc = subprocess.Popen(cmd, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True, start_new_session=True)
    except OSError as ex:
        raise RuntimeError(f"could not start {cmd[0]}: {ex}") from ex
    try:
        stdout, stderr = proc.communicate(timeout=timeout)
    except subprocess.TimeoutExpired:
        os.killpg(proc.pid, signal.SIGKILL)
        proc.communicate()
        raise
    if proc.returncode != 0:
        raise RuntimeError(f"exit code {proc.returncode}\n{stderr[-2000:]}")
    lines = [l for l in stdout.splitlines() if l.strip()]
    if not lines:
        raise RuntimeError(f"no output\n{stderr[-2000:]}")
    return json.loads(lines[-1])   # the result is the last line; anything before it is ignored


def selftest(languages: list[str], fixture: Path = BENCH / "percentile-fixture.json") -> list[str]:
    """Run every language's percentile self-test against the shared fixture; returns the mismatches (empty = all agree)."""
    vectors = json.loads(fixture.read_text(encoding="utf-8"))["vectors"]
    problems = []
    for language in languages:
        try:
            got = run_one([*program_for(language), "--selftest", str(fixture)], 120)
        except (RuntimeError, OSError, subprocess.TimeoutExpired, ValueError) as ex:
            problems.append(f"{language}: could not run the self-test: {ex}")
            continue
        for i, (vector, actual) in enumerate(zip(vectors, got)):
            if actual != vector["expected"]:
                problems.append(f"{language}: vector {i}: expected {vector['expected']}, got {actual}")
        if len(got) != len(vectors):
            problems.append(f"{language}: returned {len(got)} results for {len(vectors)} vectors")
    return problems


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--profile", default="small")
    ap.add_argument("--languages", default=",".join(LANGUAGES), help="comma separated: dotnet,python,typescript")
    ap.add_argument("--scenarios", default="", help="comma separated; default all of the profile")
    ap.add_argument("--repeat", type=int, default=1, help="runs per case; the report shows the median")
    ap.add_argument("--workloads", default=str(WORKLOADS))
    ap.add_argument("--out", default="", help="path without extension; writes <out>.json and <out>.md (default: bench/results/<timestamp>)")
    ap.add_argument("--timeout", type=float, default=900, help="seconds allowed for one language program")
    ap.add_argument("--keep-going", action="store_true", help="record a failing program and continue instead of stopping")
    ap.add_argument("--selftest", action="store_true", help="check every language's percentile maths against bench/percentile-fixture.json and exit (no broker needed)")
    ap.add_argument("--allow-failures", action="store_true", help="exit 0 even if a case reports failed messages")
    args = ap.parse_args(argv)

    workloads_path = Path(args.workloads).resolve()
    workloads = load_workloads(workloads_path)
    languages = [l for l in args.languages.split(",") if l]
    if not set(languages) <= set(LANGUAGES):
        raise SystemExit(f"--languages: choose from {', '.join(LANGUAGES)}")
    if args.selftest:
        problems = selftest(languages)
        for problem in problems:
            print(problem, file=sys.stderr)
        print("percentile self-test: " + ("FAILED" if problems else "ok for " + ", ".join(languages)), file=sys.stderr)
        return 1 if problems else 0
    todo = plan(workloads, args.profile, [s for s in args.scenarios.split(",") if s])
    amqp = os.environ.get("POLYTRANSIT_AMQP_URL", "amqp://guest:guest@localhost:5672/")
    registry = os.environ.get("POLYTRANSIT_REGISTRY_URL", "http://localhost:5050")
    mgmt = os.environ.get("POLYTRANSIT_MGMT_URL", "http://localhost:15672")

    register_contract(registry, workloads["contract"])
    broker = Broker(amqp, mgmt)
    # Every program publishes to the shared exchange message.bench.event; a queue left bound to it by an interrupted run would receive
    # (and persist) every message and skew the SDK variants. All names starting with "bench-" belong to this harness.
    stale = broker.delete_prefixed("bench-")
    if stale:
        print(f"removed {stale} queue(s)/exchange(s) left behind by an earlier benchmark run", file=sys.stderr)
    run_id = "bench-" + uuid.uuid4().hex[:8]
    started = dt.datetime.now(dt.timezone.utc)
    outputs: list[dict] = []
    errors: list[str] = []
    jobs = [(repeat, language, scenario, variant) for repeat in range(args.repeat) for language in languages for scenario, variant in todo]
    try:
        for repeat, language, scenario, variant in jobs:
            label = f"{language}/{scenario}/{variant} (run {repeat + 1}/{args.repeat})"
            print(f"running {label} ...", file=sys.stderr, flush=True)
            try:
                out = run_one(command_for(language, scenario, variant, args.profile, f"{run_id}-{repeat}", workloads_path), args.timeout)
                problems = validate_result(out, workloads["profiles"][args.profile]["scenarios"][scenario]["cases"])
                if problems:
                    raise RuntimeError("malformed result: " + "; ".join(problems))
                outputs.append(out)
            except (RuntimeError, OSError, subprocess.TimeoutExpired, ValueError) as ex:
                errors.append(f"{label}: {ex}")
                print(f"FAILED {label}: {ex}", file=sys.stderr)
                if not args.keep_going:
                    break   # stop, but still write what was measured, with the failure listed
    finally:
        broker.delete_prefixed(run_id)

    meta = {
        "profile": args.profile,
        "repeat": args.repeat,
        "startedAt": started.strftime("%Y-%m-%dT%H:%M:%SZ"),
        "gitCommit": git_commit(),
        "environment": {"os": f"{platform.system()} {platform.release()}", "cpus": os.cpu_count() or 1, "memoryMb": host_memory_mb(),
                        "python": platform.python_version(), "broker": broker.describe()},
        "runtimes": {o["sdk"]: o["environment"].get("runtime", "?") for o in outputs},
        "errors": errors,
    }
    report = build_report(meta, outputs)
    out_base = Path(args.out) if args.out else BENCH / "results" / started.strftime("%Y%m%dT%H%M%SZ")
    out_base.parent.mkdir(parents=True, exist_ok=True)
    json_path, md_path = Path(str(out_base) + ".json"), Path(str(out_base) + ".md")
    json_path.write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
    md_path.write_text(render_markdown(report) + "\n", encoding="utf-8")
    print(f"wrote {json_path} and {md_path}", file=sys.stderr)

    failed = sum(c["failures"] for r in report["results"] for c in r["cases"])
    if errors:
        return 1
    if failed and not args.allow_failures:
        print(f"{failed} failed message(s) across the run; the numbers are not a valid measurement", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
