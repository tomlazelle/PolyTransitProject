"""Run the public-feed smoke checks for one released version. Usage: run.sh <version> [check ...]  (see docs/releasing.md)."""
import argparse
import importlib
import sys
from pathlib import Path

from .core import FAIL, PASS, ROOT, Context, Result, Versions, write_report

CHECKS = ["published", "nuget", "npm", "pypi"]  # more are added by the per-ecosystem issues (go, registry-image)


def load(names):
    return {n: importlib.import_module(f"tools.public_smoke.checks.{n}") for n in names}


def main(argv=None, fixture=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("version", help="the exact release, for example 0.1.0-alpha.2 (latest is refused)")
    ap.add_argument("checks", nargs="*", help=f"checks to run (default: all of {', '.join(CHECKS)})")
    ap.add_argument("--out", help="report directory (default public-smoke-reports/<version>)")
    args = ap.parse_args(argv)
    try:
        versions = Versions.parse(args.version)
    except ValueError as e:
        print(f"error: {e}", file=sys.stderr)
        return 2
    names = args.checks or CHECKS
    unknown = [n for n in names if n not in CHECKS]
    if unknown:
        print(f"error: unknown check(s) {', '.join(unknown)}; available: {', '.join(CHECKS)}", file=sys.stderr)
        return 2
    out = Path(args.out) if args.out else ROOT / "public-smoke-reports" / versions.semver
    ctx = Context(versions, out, fixture)
    results: list[Result] = []
    for name, mod in load(names).items():
        print(f"== {name}", flush=True)
        try:
            found = mod.run(ctx)
        except Exception as e:  # a crashing check is a failure with its reason, never a silent pass
            found = [Result(name, name, "-", versions.semver, FAIL, detail=f"the check crashed: {type(e).__name__}: {e}")]
        for r in found:
            print(f"{'PASS' if r.outcome == PASS else 'FAIL'}  {r.ecosystem:7} {r.check}: {r.package} {r.version}" + ("" if r.outcome == PASS else f"  -- {r.detail}"), flush=True)
        results += found
    doc = write_report(out, args.version, versions, results)
    print(f"\nreport: {out / 'report.md'}\n{doc['overall'].upper()}: {sum(r.outcome == PASS for r in results)}/{len(results)} checks passed")
    return 0 if doc["overall"] == PASS else 1


if __name__ == "__main__":
    sys.exit(main())
