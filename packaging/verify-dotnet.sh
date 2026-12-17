#!/usr/bin/env bash
# PT-906: pack every library, then build and run a clean external consumer for each transport and outbox/inbox provider against ONLY the packed output.
# Usage: packaging/verify-dotnet.sh            (from anywhere; packs into ./artifacts first unless SKIP_PACK=1)
set -euo pipefail
root="$(cd "$(dirname "$0")/.." && pwd)"
cd "$root"

if [ "${SKIP_PACK:-0}" != "1" ]; then
  rm -rf artifacts
  dotnet pack dotnet/PolyTransit.slnx --configuration Release --output artifacts
fi

version="$(grep -oP '(?<=<Version>)[^<]+' dotnet/Directory.Build.props)"

# 1. Every intended library is in the output (packable projects are the ones that opt in with IsPackable=true).
missing=0
for csproj in dotnet/src/*/*.csproj; do
  grep -q '<IsPackable>true' "$csproj" || continue
  id="$(basename "$csproj" .csproj)"
  if [ ! -f "artifacts/$id.$version.nupkg" ]; then echo "::error::package $id.$version.nupkg was not produced"; missing=1; fi
done
[ "$missing" = 0 ] || exit 1

# 2. Package metadata every published package must carry, and tags must not name a broker the package does not use.
python3 - "$version" <<'PY'
import glob, re, sys, zipfile
version = sys.argv[1]
bad = []
for path in sorted(glob.glob("artifacts/*.nupkg")):
    name = path.split("/")[-1][:-len(f".{version}.nupkg")]
    with zipfile.ZipFile(path) as z:
        nuspec = z.read(next(n for n in z.namelist() if n.endswith(".nuspec"))).decode()
        names = z.namelist()
    for field in ("license", "description", "repository", "projectUrl"):
        if f"<{field}" not in nuspec: bad.append(f"{name}: no <{field}>")
    # The README is the package page on nuget.org; a published version cannot be fixed afterwards.
    if "<readme>README.md</readme>" not in nuspec or "README.md" not in names: bad.append(f"{name}: no README.md in the package")
    tags = re.search(r"<tags>(.*?)</tags>", nuspec).group(1).split() if "<tags>" in nuspec else []
    deps = re.findall(r'<dependency id="([^"]+)"', nuspec)
    # Only the RabbitMQ transport and its tool may advertise RabbitMQ; anything with a cloud SDK must not.
    if "rabbitmq" in tags and name not in ("PolyTransit.RabbitMQ", "PolyTransit.Admin"): bad.append(f"{name}: tagged rabbitmq")
    if "rabbitmq" in tags and any(d.startswith(("Azure.", "AWSSDK")) for d in deps): bad.append(f"{name}: tagged rabbitmq but depends on a cloud SDK")
    if name == "PolyTransit.Client" and any(d.startswith(("RabbitMQ", "Azure.Messaging", "AWSSDK")) for d in deps): bad.append(f"{name}: depends on a broker SDK")
    if "PolyTransit.RabbitMQ" == name and any(d.startswith(("Azure.Messaging", "AWSSDK")) for d in deps): bad.append(f"{name}: depends on a cloud SDK")
    if name in ("PolyTransit.AzureServiceBus", "PolyTransit.AwsSnsSqs") and any(d.startswith("RabbitMQ") for d in deps): bad.append(f"{name}: depends on RabbitMQ")
if bad:
    print("\n".join("::error::" + b for b in bad)); sys.exit(1)
print(f"metadata ok for {len(glob.glob('artifacts/*.nupkg'))} packages")
PY

# 3. A clean consumer per scenario.
scenarios="${SCENARIOS:-rabbitmq azure aws outbox-postgres outbox-sqlserver outbox-mongodb outbox-ravendb inbox-postgres}"
rm -rf packaging/consumer/obj packaging/consumer/bin artifacts/consumer
fail=0
for s in $scenarios; do
  echo "=== consumer: $s"
  if ! dotnet build packaging/consumer -c Release -p:Scenario="$s" -p:PolyTransitVersion="$version" \
       -p:BaseIntermediateOutputPath="$root/artifacts/consumer/obj/$s/" -p:MSBuildProjectExtensionsPath="$root/artifacts/consumer/obj/$s/" \
       -p:OutputPath="$root/artifacts/consumer/bin/$s/" -p:RestorePackagesPath="$root/artifacts/consumer/packages-$s" -v:q -nologo; then echo "::error::consumer '$s' did not build from the packed packages"; fail=1; continue; fi
  if ! dotnet "artifacts/consumer/bin/$s/PackageConsumer.dll"; then echo "::error::consumer '$s' failed at run time"; fail=1; fi
done
exit $fail
