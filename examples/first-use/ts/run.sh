#!/usr/bin/env bash
# Starts the shared fixture, installs the PUBLISHED polytransit npm package into a throwaway copy of this folder, runs the sample, asserts the output and
# tears the fixture down. Needs Docker, bash, Node 20+ and npm. Layout: <dir>/compose.yaml, <dir>/contracts/ and this folder as <dir>/ts/.
set -euo pipefail
here="$(cd "$(dirname "$0")" && pwd)"
compose="$here/../compose.yaml"
export POLYTRANSIT_VERSION="${POLYTRANSIT_VERSION:-0.1.0-alpha.4}"
pick_ports() { # three distinct unused loopback ports, with no tool but bash
  local p; ports=()
  while [ "${#ports[@]}" -lt 3 ]; do
    p=$((20000 + RANDOM % 20000))
    if ! (exec 3<>"/dev/tcp/127.0.0.1/$p") 2>/dev/null && [[ " ${ports[*]:-} " != *" $p "* ]]; then ports+=("$p"); fi
  done
}
pick_ports
export POLYTRANSIT_REGISTRY_PORT="${ports[0]}" POLYTRANSIT_AMQP_PORT="${ports[1]}" POLYTRANSIT_RABBITMQ_UI_PORT="${ports[2]}"
export COMPOSE_PROJECT_NAME="polytransit-first-use-ts"
export REGISTRY_URL="http://127.0.0.1:$POLYTRANSIT_REGISTRY_PORT" AMQP_URL="amqp://guest:guest@127.0.0.1:$POLYTRANSIT_AMQP_PORT/"
work="$(mktemp -d)"
cleanup() { docker compose -f "$compose" down -v >/dev/null 2>&1 || true; rm -rf "$work"; }
trap cleanup EXIT
node -e 'process.exit(Number(process.versions.node.split(".")[0]) >= 20 ? 0 : 1)' || { echo "FAILED: Node 20 or newer is required"; exit 1; }
docker compose -f "$compose" up -d --wait
cp "$here/package.json" "$here/tsconfig.json" "$here/app.ts" "$work/"
(cd "$work" && npm install --silent --no-audit --no-fund && npx --no-install tsc) || { echo "FAILED: npm install or tsc failed"; exit 1; }
out="$((cd "$work" && node dist/app.js) 2>&1)" || { echo "$out"; echo "FAILED: the sample exited non-zero"; exit 1; }
echo "$out"
for want in "PUBLISHED order" "CONSUMED order" "REFUSED invalid message before sending"; do
  grep -q "$want" <<<"$out" || { echo "FAILED: missing '$want' in the output"; exit 1; }
done
echo "OK: validated publish, consume and refusal all observed"
