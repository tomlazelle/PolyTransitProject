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
for attempt in 1 2 3 4 5 6; do
  if GOPROXY=https://proxy.golang.org GOFLAGS=-mod=mod go get "$mod@$version" "$mod/azureservicebus@$version" "$mod/awssnssqs@$version" \
     && GOFLAGS=-mod=mod go build ./... ; then echo "published modules ok at $version"; exit 0; fi
  echo "module proxy not ready (attempt $attempt)"; sleep 20
done
echo "the modules are not fetchable at $version" >&2; exit 1
