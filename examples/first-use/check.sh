#!/usr/bin/env bash
# Starts the fixture, proves it is healthy and seeded, and tears it down. usage: bash examples/first-use/check.sh
set -euo pipefail
cd "$(dirname "$0")"
# Its own project name and ports, so it never touches a fixture you already have running (and never deletes its volume).
export POLYTRANSIT_REGISTRY_PORT="${POLYTRANSIT_REGISTRY_PORT:-15050}" POLYTRANSIT_AMQP_PORT="${POLYTRANSIT_AMQP_PORT:-25671}" POLYTRANSIT_RABBITMQ_UI_PORT="${POLYTRANSIT_RABBITMQ_UI_PORT:-25672}"
compose() { docker compose -p polytransit-first-use-check "$@"; }
trap 'compose down -v >/dev/null 2>&1 || true' EXIT
compose up -d --wait
curl -fsS "http://127.0.0.1:${POLYTRANSIT_REGISTRY_PORT}/health" >/dev/null
body="$(curl -fsS "http://127.0.0.1:${POLYTRANSIT_REGISTRY_PORT}/contracts/orders.order-submitted/1.0")"
case "$body" in *'"orders.order-submitted"'*) echo "ok: registry healthy and orders.order-submitted:1.0 is registered";; *) echo "contract not registered: $body" >&2; exit 1;; esac
