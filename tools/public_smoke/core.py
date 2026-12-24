"""Public-feed smoke harness: shared pieces (version mapping, results, report).

Local only, never run from CI: it checks what the public registries serve for ONE pinned release, from a clean directory,
and can take many minutes. See docs/releasing.md ("Public-feed smoke").
"""
from __future__ import annotations

import dataclasses
import json
import os
import re
import shutil
import subprocess
import tempfile
import time
import urllib.error
import urllib.parse
import urllib.request
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent.parent
GITHUB = "tomlazelle/PolyTransitProject"
DOCKER_IMAGE = "tomlazellegmail/polytransit-registry"
PASS, FAIL = "pass", "fail"

_VERSION = re.compile(r"^(\d+)\.(\d+)\.(\d+)(?:-(alpha|beta|rc)\.(\d+))?$")
_PEP440 = {"alpha": "a", "beta": "b", "rc": "rc"}


@dataclass(frozen=True)
class Versions:
    """The one pinned release, spelled for each ecosystem. `latest` and ranges are refused on purpose."""
    semver: str  # NuGet, npm, the Docker tag
    pypi: str  # PEP 440
    go: str  # module tag version, with the v

    @staticmethod
    def parse(version: str) -> "Versions":
        v = version[1:] if version.startswith("v") else version
        m = _VERSION.match(v)
        if not m:
            raise ValueError(f"'{version}' is not an exact release version such as 0.1.0-alpha.4 (latest and ranges are refused)")
        major, minor, patch, pre, n = m.groups()
        pypi = f"{major}.{minor}.{patch}" + (f"{_PEP440[pre]}{n}" if pre else "")
        return Versions(semver=v, pypi=pypi, go="v" + v)


@dataclass
class Result:
    ecosystem: str
    check: str
    package: str
    version: str
    outcome: str  # pass | fail
    url: str = ""
    digest: str = ""
    commands: list[str] = field(default_factory=list)
    detail: str = ""
    log: str = ""


class Context:
    """What a check gets: the versions, a scratch directory per check, a log directory and helpers."""

    def __init__(self, versions: Versions, out: Path, offline_fixture: dict | None = None):
        self.versions = versions
        self.out = out
        self.logs = out / "logs"
        self.logs.mkdir(parents=True, exist_ok=True)
        self.fixture = offline_fixture  # tests replace the network with canned answers

    def scratch(self, name: str) -> Path:
        """A fresh empty directory outside the repository, so no checkout source or local package source is reachable."""
        return Path(tempfile.mkdtemp(prefix=f"polytransit-smoke-{name}-"))

    def http_json(self, url: str):
        """(status, parsed JSON or None). A 200 whose body is not JSON (an HTML error page) is reported as status 502."""
        status, body = self.http(url)
        if status != 200 or not body:
            return status, None
        try:
            return status, json.loads(body)
        except ValueError:
            return 502, None

    def http(self, url: str, timeout: int = 30, attempts: int = 4):
        """(status, body). 404 and 410 mean 'not served'; 0, 429 and 5xx are retried with backoff because the public registries flake."""
        if self.fixture is not None:
            return self.fixture.get(url, (404, b""))
        status, body = 0, b""
        for attempt in range(attempts):
            req = urllib.request.Request(url, headers={"User-Agent": "polytransit-public-smoke"})
            try:
                with urllib.request.urlopen(req, timeout=timeout) as r:
                    return r.status, r.read()
            except urllib.error.HTTPError as e:
                status, body = e.code, b""
            except OSError:
                status, body = 0, b""
            if status not in (0, 429) and status < 500:
                return status, body
            if attempt + 1 < attempts:
                time.sleep(2 ** attempt)
        return status, body

    def request(self, method: str, url: str, headers: dict | None = None, body: bytes | None = None, timeout: int = 20):
        """One HTTP call with any method, no retries: (status, body); status 0 when nothing answered."""
        req = urllib.request.Request(url, data=body, method=method, headers={"User-Agent": "polytransit-public-smoke", **(headers or {})})
        try:
            with urllib.request.urlopen(req, timeout=timeout) as r:
                return r.status, r.read()
        except urllib.error.HTTPError as e:
            return e.code, e.read()
        except OSError:
            return 0, b""

    def run(self, argv: list[str], cwd: Path, name: str, env: dict | None = None, timeout: int = 900) -> tuple[int, Path]:
        """Run a command, keep its full output in logs/<name>.log and return (exit code, log path)."""
        log = self.logs / f"{re.sub(r'[^A-Za-z0-9._-]+', '_', name)}.log"
        with log.open("w") as f:
            f.write("$ " + " ".join(argv) + "\n")
            f.flush()
            try:
                p = subprocess.run(argv, cwd=cwd, stdout=f, stderr=subprocess.STDOUT, env={**os.environ, **(env or {})}, timeout=timeout)
                return p.returncode, log
            except subprocess.TimeoutExpired:
                f.write(f"\n[timed out after {timeout}s]\n")
                return 124, log
            except FileNotFoundError as e:
                f.write(f"\n[{e}]\n")
                return 127, log

    def cleanup(self, path: Path):
        shutil.rmtree(path, ignore_errors=True)


def go_proxy_escape(module: str) -> str:
    """The module proxy encodes each capital letter as '!' plus the lower-case letter."""
    return re.sub(r"[A-Z]", lambda m: "!" + m.group(0).lower(), module)


def report_json(version: str, versions: Versions, results: list[Result]) -> dict:
    return {
        "schema": 1,
        "release": version,
        "generated": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "repository": f"https://github.com/{GITHUB}",
        "overall": PASS if results and all(r.outcome == PASS for r in results) else FAIL,
        "versions": dataclasses.asdict(versions),
        "results": [dataclasses.asdict(r) for r in results],
    }


def _cell(value) -> str:
    return str(value).replace("|", "/").replace("\n", " ")


def report_markdown(doc: dict) -> str:
    lines = [f"# Public-feed smoke report: {doc['release']}", "",
             f"Generated {doc['generated']}. Overall: **{doc['overall'].upper()}**.", "",
             "| Ecosystem | Check | Package | Version | Outcome | Digest | Detail |", "| --- | --- | --- | --- | --- | --- | --- |"]
    for r in doc["results"]:
        pkg = f"[{_cell(r['package'])}]({_cell(r['url'])})" if r["url"] else _cell(r["package"])
        lines.append(f"| {_cell(r['ecosystem'])} | {_cell(r['check'])} | {pkg} | {_cell(r['version'])} | {r['outcome'].upper()} | {_cell(r['digest'])} | {_cell(r['detail'])} |")
    cmds = [(r, c) for r in doc["results"] for c in r["commands"]]
    if cmds:
        lines += ["", "## Commands", ""]
        for r, c in cmds:
            lines.append(f"- {r['ecosystem']} / {r['check']}: `{c}`" + (f" (log: `{r['log']}`)" if r["log"] else ""))
    return "\n".join(lines) + "\n"


def write_report(out: Path, version: str, versions: Versions, results: list[Result]) -> dict:
    out.mkdir(parents=True, exist_ok=True)
    doc = report_json(version, versions, results)
    (out / "report.json").write_text(json.dumps(doc, indent=2) + "\n")
    (out / "report.md").write_text(report_markdown(doc))
    return doc
