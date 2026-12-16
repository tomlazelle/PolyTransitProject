#!/usr/bin/env bash
# Builds the four interop CLIs (test tooling, not shipped). Run from anywhere; needs dotnet, node and go.
set -euo pipefail
root="$(cd "$(dirname "$0")/../.." && pwd)"
(cd "$root/dotnet" && dotnet build samples/Outbox.Interop --configuration Debug -v quiet)
(cd "$root/typescript" && npm ci --silent --no-bin-links && node node_modules/typescript/bin/tsc -p tsconfig.build.json)
(cd "$root/interop/outbox/go" && go build -o interop-outbox-go .)
(cd "$root/python" && python -m pip install -q -e ".[test,azure,aws]" asyncpg)
