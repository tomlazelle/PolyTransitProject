#!/usr/bin/env bash
# PT-956: from outside the repository, `go get` the core and both adapters at one released version and build a program that imports them.
# Retries while the module proxy learns the new tags. usage: verify-go-published.sh <version>
set -euo pipefail
version="${1:?version}"
mod=github.com/tomlazelle/PolyTransitProject/go
work="$(mktemp -d)"; cd "$work"
go mod init example.com/published-check >/dev/null
cat > main.go <<'GO'
package main

import (
	"fmt"

	_ "github.com/tomlazelle/PolyTransitProject/go/awssnssqs"
	_ "github.com/tomlazelle/PolyTransitProject/go/azureservicebus"
	polytransit "github.com/tomlazelle/PolyTransitProject/go"
)

func main() { fmt.Println(polytransit.ProvisioningMode(0)) }
GO
# proxy.golang.org caches a 404 for a tag it is asked about before it can see it; asking for the
# .mod file first makes it fetch the tag (PT release 0.1.0-alpha.3). Module paths escape capitals as !x.
for attempt in $(seq 1 30); do
  for m in "$mod" "$mod/azureservicebus" "$mod/awssnssqs"; do
    e=$(printf '%s' "$m" | sed 's/[A-Z]/!\L&/g')
    curl -s -o /dev/null "https://proxy.golang.org/$e/@v/$version.mod" || true
  done
  if GOPROXY=https://proxy.golang.org GOFLAGS=-mod=mod go get "$mod@$version" "$mod/azureservicebus@$version" "$mod/awssnssqs@$version" \
     && GOFLAGS=-mod=mod go build ./... ; then echo "published modules ok at $version"; exit 0; fi
  echo "module proxy not ready (attempt $attempt)"; sleep 30
done
echo "the modules are not fetchable at $version" >&2; exit 1
