#!/usr/bin/env bash
# PT-956: rehearse the adapter release offline. Serve the current core as a fake module-proxy version, rewrite a COPY of each nested
# adapter module with go-adapter-rewrite.sh (the step release.yml runs before it tags), and prove each builds with no replace directive,
# against the "published" core rather than this checkout. A consumer outside the repository then imports both adapters.
set -euo pipefail
root="$(cd "$(dirname "$0")/.." && pwd)"
work="${VERIFY_WORK:-$root/artifacts}/go-adapter-release"
rm -rf "$work" && mkdir -p "$work"
# A fresh version per run: a module cache restored by CI would otherwise serve an earlier run's zip of the core under the same version.
version="v0.1.0-rehearsal.$(date +%s)"
core=github.com/tomlazelle/PolyTransitProject/go
proxy="$work/proxy/github.com/tomlazelle/!poly!transit!project/go/@v"
mkdir -p "$proxy"
python3 - "$root/go" "$proxy" "$version" <<'PY'
import os, sys, zipfile, json
src, out, v = sys.argv[1:4]
mod = "github.com/tomlazelle/PolyTransitProject/go"
with zipfile.ZipFile(os.path.join(out, v + ".zip"), "w", zipfile.ZIP_DEFLATED) as z:
    for d, dirs, files in os.walk(src):
        # a directory with its own go.mod is another module and is not part of this one
        dirs[:] = [x for x in dirs if x != ".git" and not os.path.exists(os.path.join(d, x, "go.mod"))]
        for f in files:
            p = os.path.join(d, f)
            z.write(p, f"{mod}@{v}/" + os.path.relpath(p, src))
open(os.path.join(out, v + ".mod"), "wb").write(open(os.path.join(src, "go.mod"), "rb").read())
open(os.path.join(out, v + ".info"), "w").write(json.dumps({"Version": v, "Time": "2026-01-01T00:00:00Z"}))
open(os.path.join(out, "list"), "w").write(v + "\n")
PY
export GOPROXY="file://$work/proxy,https://proxy.golang.org" GOSUMDB=off GOFLAGS=-mod=mod
for a in azureservicebus awssnssqs; do
  cp -r "$root/go/$a" "$work/$a"
  "$root/packaging/go-adapter-rewrite.sh" "$work/$a" "$version"
  echo "go/$a rewrites and builds against the published core $version"
done
mkdir "$work/consumer" && cd "$work/consumer"
go mod init example.com/adapter-consumer >/dev/null
cat > main.go <<'GO'
package main

import (
	"fmt"

	polytransit "github.com/tomlazelle/PolyTransitProject/go"
	"github.com/tomlazelle/PolyTransitProject/go/awssnssqs"
	"github.com/tomlazelle/PolyTransitProject/go/azureservicebus"
)

func main() { fmt.Println(polytransit.VerifyExisting, awssnssqs.Provider, azureservicebus.Provider) }
GO
go mod edit -require="$core@$version" -require="$core/awssnssqs@v0.0.0" -require="$core/azureservicebus@v0.0.0" \
  -replace="$core/awssnssqs=$work/awssnssqs" -replace="$core/azureservicebus=$work/azureservicebus"
go mod tidy && go vet ./... && go run .
