#!/usr/bin/env bash
# Starts the shared fixture, installs the PUBLISHED polytransit package into a fresh virtual environment, runs the sample, asserts the output and
# tears the fixture down. Needs Docker, bash and Python 3.11+. Layout: <dir>/compose.yaml, <dir>/contracts/ and this folder as <dir>/python/.
set -euo pipefail
here="$(cd "$(dirname "$0")" && pwd)"
compose="$here/../compose.yaml"
export POLYTRANSIT_VERSION="${POLYTRANSIT_VERSION:-0.1.0-alpha.2}"
pick_ports() { # three distinct unused loopback ports, with no tool but bash
  local p; ports=()
  while [ "${#ports[@]}" -lt 3 ]; do
    p=$((20000 + RANDOM % 20000))
    if ! (exec 3<>"/dev/tcp/127.0.0.1/$p") 2>/dev/null && [[ " ${ports[*]:-} " != *" $p "* ]]; then ports+=("$p"); fi
  done
}
pick_ports
export POLYTRANSIT_REGISTRY_PORT="${ports[0]}" POLYTRANSIT_AMQP_PORT="${ports[1]}" POLYTRANSIT_RABBITMQ_UI_PORT="${ports[2]}"
export COMPOSE_PROJECT_NAME="polytransit-first-use-python"
export REGISTRY_URL="http://127.0.0.1:$POLYTRANSIT_REGISTRY_PORT" AMQP_URL="amqp://guest:guest@127.0.0.1:$POLYTRANSIT_AMQP_PORT/"
venv="$(mktemp -d)"
cleanup() { docker compose -f "$compose" down -v >/dev/null 2>&1 || true; rm -rf "$venv"; }
trap cleanup EXIT
docker compose -f "$compose" up -d --wait
python3 -c 'import sys; sys.exit(0 if sys.version_info >= (3, 11) else 1)' || { echo "FAILED: Python 3.11 or newer is required"; exit 1; }
python3 -m venv "$venv" || { echo "FAILED: could not create a virtual environment (on Debian or Ubuntu: apt install python3-venv)"; exit 1; }
"$venv/bin/pip" install --quiet --disable-pip-version-check --no-cache-dir -r "$here/requirements.txt"
out="$("$venv/bin/python" "$here/app.py" 2>&1)" || { echo "$out"; echo "FAILED: the sample exited non-zero"; exit 1; }
echo "$out"
for want in "PUBLISHED order" "CONSUMED order" "REFUSED invalid message before sending"; do
  grep -q "$want" <<<"$out" || { echo "FAILED: missing '$want' in the output"; exit 1; }
done
echo "OK: validated publish, consume and refusal all observed"
