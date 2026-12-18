#!/usr/bin/env bash
# PT-906: build a clean external Go module that depends on the SDK (through a replace directive to this checkout) and uses its public API.
set -euo pipefail
root="$(cd "$(dirname "$0")/.." && pwd)"
work="${VERIFY_WORK:-$root/artifacts}/go-verify"
rm -rf "$work" && mkdir -p "$work"
goversion="$(awk '/^go /{print $2}' "$root/go/go.mod")"
cd "$work"
cat > go.mod <<GO
module example.com/consumer

go $goversion

require github.com/tomlazelle/PolyTransitProject/go v0.0.0

replace github.com/tomlazelle/PolyTransitProject/go => "$root/go"
GO
cat > main.go <<'GO'
package main

import (
	"fmt"

	polytransit "github.com/tomlazelle/PolyTransitProject/go"
)

func main() {
	// Construction validates the configuration without connecting to anything.
	m, err := polytransit.New(polytransit.Config{
		ApplicationName: "package-consumer",
		RegistryURL:     "http://localhost:5050",
		AMQPURL:         "amqp://guest:guest@localhost:5672/",
	})
	if err != nil {
		panic(err)
	}
	_ = m
	fmt.Println("go module ok")
}
GO
go mod tidy
go vet ./...
go run .
# The module's own manifest must be tidy, or a consumer's `go mod tidy` rewrites it.
cd "$root/go" && go mod tidy -diff
# PT-936: the core module must list no cloud SDK (the Azure adapter is its own module, go/azureservicebus).
if grep -qi "azure" "$root/go/go.mod" "$root/go/go.sum"; then
  echo "go/go.mod or go.sum lists an Azure module: the Azure adapter belongs in go/azureservicebus" >&2
  exit 1
fi
hits="$(grep -rln --include='*.go' -e 'github.com/Azure/' "$root/go" | grep -v '/azureservicebus/' || true)"   # captured first: grep -q would SIGPIPE the writer under pipefail
if [ -n "$hits" ]; then
  echo "a core Go file imports an Azure SDK" >&2
  exit 1
fi
# The adapter module builds, is tidy and vets against this checkout.
cd "$root/go/azureservicebus" && go mod tidy -diff && { go env GOOS GOARCH CGO_ENABLED GOEXPERIMENT GOFLAGS GOMOD; go list -deps -f '{{if eq .ImportPath "github.com/tomlazelle/PolyTransitProject/go"}}DIAG {{.Dir}} {{.GoFiles}}{{end}}' . ; go doc github.com/tomlazelle/PolyTransitProject/go FailedMessageRecord | head -3; go build . 2>&1 | head -3; cat go.mod | head -8; } >&2 && go vet ./...
# PT-946: the same for the AWS adapter (go/awssnssqs): the core lists no AWS SDK.
if grep -qi "aws-sdk-go" "$root/go/go.mod" "$root/go/go.sum"; then
  echo "go/go.mod or go.sum lists an AWS module: the AWS adapter belongs in go/awssnssqs" >&2
  exit 1
fi
hits="$(grep -rln --include='*.go' -e 'github.com/aws/' "$root/go" | grep -v '/awssnssqs/' || true)"
if [ -n "$hits" ]; then
  echo "a core Go file imports an AWS SDK" >&2
  exit 1
fi
cd "$root/go/awssnssqs" && go mod tidy -diff && go vet ./...

# PT-956: the adapters can be released: rewritten against a published core they build with no replace directive.
"$root/packaging/verify-go-adapter-release.sh"
