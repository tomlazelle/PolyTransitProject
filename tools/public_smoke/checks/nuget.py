"""NuGet: what nuget.org serves, consumed from a clean project outside the repository.

1. Every package page has its README (the nuspec says so and the readme is downloadable).
2. One clean console project per transport (RabbitMQ, Azure Service Bus, AWS SNS/SQS) restores PolyTransit.* ONLY from nuget.org, builds, builds the
   DI container, resolves the transport without connecting to anything and proves no other transport's SDK came along. The consumer source is
   packaging/consumer (project and Program.cs), copied next to a nuget.config with nuget.org as the only source.
"""
import shutil

from ..core import FAIL, PASS, ROOT, Result
from .published import nuget_ids

NAME = "nuget"
SCENARIOS = ["rabbitmq", "azure", "aws"]
NUGET_CONFIG = """<?xml version="1.0" encoding="utf-8"?>
<configuration>
  <packageSources>
    <clear />
    <add key="nuget.org" value="https://api.nuget.org/v3/index.json" />
  </packageSources>
</configuration>
"""
MIN_README_BYTES = 500


def check_readmes(ctx):
    out = []
    v = ctx.versions.semver
    for pid in nuget_ids():
        low = pid.lower()
        base = f"https://api.nuget.org/v3-flatcontainer/{low}/{v.lower()}"
        _, nuspec = ctx.http(f"{base}/{low}.nuspec")
        status, body = ctx.http(f"{base}/readme")
        declared = b"<readme>" in (nuspec or b"")
        ok = declared and status == 200 and len(body) >= MIN_README_BYTES and pid.encode() in body
        why = "" if ok else (f"the nuspec has no <readme>" if not declared else f"{base}/readme answered HTTP {status} with {len(body)} bytes (need the package's own README)")
        out.append(Result("nuget", "readme", pid, v, PASS if ok else FAIL, f"https://www.nuget.org/packages/{pid}/{v}#readme-body-tab", detail=why))
    return out


def check_scenario(ctx, scenario):
    v = ctx.versions.semver
    work = ctx.scratch(f"nuget-{scenario}")
    try:
        for name in ("PackageConsumer.csproj", "Program.cs", "Directory.Build.props"):
            shutil.copy(ROOT / "packaging" / "consumer" / name, work / name)
        (work / "nuget.config").write_text(NUGET_CONFIG)
        build = ["dotnet", "build", "-c", "Release", f"-p:Scenario={scenario}", f"-p:PolyTransitVersion={v}", "--nologo"]
        cmds = [" ".join(build)]
        # A private package cache: a PolyTransit package left in ~/.nuget/packages by a local pack must not stand in for the published one.
        env = {"NUGET_PACKAGES": str(work / "packages"), "DOTNET_CLI_TELEMETRY_OPTOUT": "1", "DOTNET_NOLOGO": "1"}
        code, log = ctx.run(build, work, f"nuget-{scenario}-build", env=env)
        if code != 0:
            return Result("nuget", f"consumer-{scenario}", f"PolyTransit.Client + {scenario} transport", v, FAIL, commands=cmds,
                          detail=f"restore or build from nuget.org failed (exit {code})", log=str(log))
        exe = ["dotnet", str(work / "bin" / "Release" / "net10.0" / "PackageConsumer.dll")]
        cmds.append(" ".join(exe[:1]) + " PackageConsumer.dll")
        code, log = ctx.run(exe, work, f"nuget-{scenario}-run", env=env)
        text = log.read_text()
        ok = code == 0 and "isolation: ok" in text
        return Result("nuget", f"consumer-{scenario}", f"PolyTransit.Client + {scenario} transport", v, PASS if ok else FAIL, commands=cmds,
                      detail="" if ok else f"the consumer exited {code}: " + (text.strip().splitlines() or [""])[-1][:200], log=str(log))
    finally:
        ctx.cleanup(work)


def run(ctx):
    return check_readmes(ctx) + [check_scenario(ctx, s) for s in SCENARIOS]
