#!/usr/bin/env bash
# Starts the fixture, proves it is healthy and seeded, and tears it down. usage: bash examples/first-use/check.sh
set -euo pipefail
cd "$(dirname "$0")"
export POLYTRANSIT_REGISTRY_PORT="${POLYTRANSIT_REGISTRY_PORT:-5050}"
trap 'docker compose down -v >/dev/null 2>&1 || true' EXIT
docker compose up -d --wait
curl -fsS "http://127.0.0.1:${POLYTRANSIT_REGISTRY_PORT}/health" >/dev/null
body="$(curl -fsS "http://127.0.0.1:${POLYTRANSIT_REGISTRY_PORT}/contracts/orders.order-submitted/1.0")"
case "$body" in *'"orders.order-submitted"'*) echo "ok: registry healthy and orders.order-submitted:1.0 is registered";; *) echo "contract not registered: $body" >&2; exit 1;; esac
