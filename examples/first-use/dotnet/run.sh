#!/usr/bin/env bash
# Starts the shared fixture, runs the sample against the PUBLISHED NuGet packages, asserts the output, tears the fixture down.
# Needs Docker and the .NET 10 SDK (and bash). Layout: <dir>/compose.yaml, <dir>/contracts/ and this folder as <dir>/dotnet/. Set POLYTRANSIT_VERSION to use another release (default: the fixture's).
set -euo pipefail
here="$(cd "$(dirname "$0")" && pwd)"
compose="$here/../compose.yaml"
export POLYTRANSIT_VERSION="${POLYTRANSIT_VERSION:-0.1.0-alpha.3}"
# Its own project name and free loopback ports, so it never touches a fixture you already started.
pick_ports() { # three distinct unused loopback ports, with no tool but bash
  local p; ports=()
  while [ "${#ports[@]}" -lt 3 ]; do
    p=$((20000 + RANDOM % 20000))
    if ! (exec 3<>"/dev/tcp/127.0.0.1/$p") 2>/dev/null && [[ " ${ports[*]:-} " != *" $p "* ]]; then ports+=("$p"); fi
  done
}
pick_ports
export POLYTRANSIT_REGISTRY_PORT="${ports[0]}" POLYTRANSIT_AMQP_PORT="${ports[1]}" POLYTRANSIT_RABBITMQ_UI_PORT="${ports[2]}"
export COMPOSE_PROJECT_NAME="polytransit-first-use-dotnet"
export Messaging__ContractRegistry__BaseUrl="http://127.0.0.1:$POLYTRANSIT_REGISTRY_PORT" RABBITMQ_PORT="$POLYTRANSIT_AMQP_PORT"
cleanup() { docker compose -f "$compose" down -v >/dev/null 2>&1 || true; }
trap cleanup EXIT
docker compose -f "$compose" up -d --wait
cd "$here"
out="$(dotnet run -p:PolyTransitVersion="$POLYTRANSIT_VERSION" 2>&1)" || { echo "$out"; echo "FAILED: the sample exited non-zero"; exit 1; }
echo "$out"
for want in "PUBLISHED order" "CONSUMED order" "REFUSED invalid message before sending"; do
  grep -q "$want" <<<"$out" || { echo "FAILED: missing '$want' in the output"; exit 1; }
done
echo "OK: validated publish, consume and refusal all observed"
