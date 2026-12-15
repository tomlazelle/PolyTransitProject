#!/usr/bin/env bash
# PT-956: turn a nested Go adapter module (go/azureservicebus, go/awssnssqs) into its releasable form.
# In the repository an adapter develops against the checkout through `replace ... => ../`. A published tag must instead
# require a published core version and carry no replace (a consumer's build ignores a dependency's replace, and a pseudo-version
# of the unpublished core cannot be fetched). usage: go-adapter-rewrite.sh <adapter-dir> <core-version, e.g. v0.1.0-alpha.1>
set -euo pipefail
dir="${1:?adapter directory}"; version="${2:?core version}"
core="github.com/tomlazelle/PolyTransitProject/go"
cd "$dir"
go mod edit -dropreplace="$core" -require="$core@$version"
GOFLAGS=-mod=mod go mod tidy
if grep -q '^replace\|^	.*=>' go.mod; then echo "$dir/go.mod still has a replace directive" >&2; exit 1; fi
grep -q "$core $version" go.mod || { echo "$dir/go.mod does not require $core $version" >&2; exit 1; }
# Build, vet and compile the tests (running none) against the published core, not the checkout.
GOFLAGS=-mod=mod go build ./... && GOFLAGS=-mod=mod go vet ./... && GOFLAGS=-mod=mod go test -count=1 -run '^$' ./...
