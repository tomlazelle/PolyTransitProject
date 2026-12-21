#!/usr/bin/env bash
# Starts the shared fixture, fetches the PUBLISHED Go module into a throwaway copy of this folder, runs the sample, asserts the output and
# tears the fixture down. Needs Docker and bash, plus Go 1.26+ on the host or (when there is none) the golang Docker image. Layout: <dir>/compose.yaml, <dir>/contracts/ and this folder as <dir>/go/.
set -euo pipefail
here="$(cd "$(dirname "$0")" && pwd)"
compose="$here/../compose.yaml"
export POLYTRANSIT_VERSION="${POLYTRANSIT_VERSION:-0.1.0-alpha.3}"
pick_ports() { # three distinct unused loopback ports, with no tool but bash
  local p; ports=()
  while [ "${#ports[@]}" -lt 3 ]; do
    p=$((20000 + RANDOM % 20000))
    if ! (exec 3<>"/dev/tcp/127.0.0.1/$p") 2>/dev/null && [[ " ${ports[*]:-} " != *" $p "* ]]; then ports+=("$p"); fi
  done
}
pick_ports
export POLYTRANSIT_REGISTRY_PORT="${ports[0]}" POLYTRANSIT_AMQP_PORT="${ports[1]}" POLYTRANSIT_RABBITMQ_UI_PORT="${ports[2]}"
export COMPOSE_PROJECT_NAME="polytransit-first-use-go"
export REGISTRY_URL="http://127.0.0.1:$POLYTRANSIT_REGISTRY_PORT" AMQP_URL="amqp://guest:guest@127.0.0.1:$POLYTRANSIT_AMQP_PORT/"
work="$(mktemp -d)"
cleanup() { docker compose -f "$compose" down -v >/dev/null 2>&1 || true; rm -rf "$work"; }
trap cleanup EXIT
docker compose -f "$compose" up -d --wait
cp "$here/go.mod" "$here/main.go" "$work/"
# With no host Go the sample builds in a golang container on the host network (it reaches the fixture's loopback ports, which works on a Linux Docker engine only; on macOS or Windows install Go 1.26+); modules are cached in a named volume.
host_go_ok() { # a host Go of 1.26 or newer; anything older falls back to the golang image
  command -v go >/dev/null 2>&1 && go env GOVERSION | sed 's/^go//' | awk -F. '{exit !($1 > 1 || ($1 == 1 && $2 >= 26))}'
}
gocmd() {
  if host_go_ok; then (cd "$work" && GOFLAGS=-mod=mod GOTOOLCHAIN=local GOWORK=off go "$@")
  else docker run --rm --network host -v "$work:/work" -w /work -v ptfirstuse-gomod:/go/pkg/mod -e GOFLAGS=-mod=mod -e GOTOOLCHAIN=local -e REGISTRY_URL -e AMQP_URL golang:1.26 go "$@"; fi
}
sed -i "s|^require github.com/tomlazelle/PolyTransitProject/go .*|require github.com/tomlazelle/PolyTransitProject/go v$POLYTRANSIT_VERSION|" "$work/go.mod"
tidy_log="$work/tidy.log"
gocmd mod tidy >"$tidy_log" 2>&1 || { cat "$tidy_log"; echo "FAILED: could not fetch the module (go mod tidy)"; exit 1; }
out="$(gocmd run . 2>&1)" || { echo "$out"; echo "FAILED: the sample exited non-zero"; exit 1; }
echo "$out"
for want in "PUBLISHED order" "CONSUMED order" "REFUSED invalid message before sending"; do
  grep -q "$want" <<<"$out" || { echo "FAILED: missing '$want' in the output"; exit 1; }
done
echo "OK: validated publish, consume and refusal all observed"
