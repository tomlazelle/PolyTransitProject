#!/usr/bin/env bash
# Development only: puts one failed message (with a card number the dev environment redacts, and markup that must stay text) into the failure queue of
# docker-compose.dashboard.yml, through RabbitMQ's management API (guest/guest on loopback). Run it as often as you like: each run adds one message.
set -euo pipefail
api="${RABBITMQ_API:-http://127.0.0.1:15672/api}"
rabbit_login="${RABBITMQ_USER:-guest}"; rabbit_login+=":${RABBITMQ_PASSWORD:-guest}"
curl_rabbit() { curl -fsS --user "$rabbit_login" -H 'content-type: application/json' "$@"; }
id="seed-$(date +%s)-$RANDOM"
curl_rabbit -X PUT "$api/queues/%2F/billing.OrderPlaced" -d '{"durable":true}' >/dev/null           # where a replay sends the message back to
curl_rabbit -X PUT "$api/queues/%2F/billing.OrderPlaced._error" -d '{"durable":true}' >/dev/null   # the failure queue the dashboard looks at
payload='{"orderId":"o-1042","card":{"number":"4111-1111-1111-1111"},"note":"<b>not bold</b>, <script>alert(1)</script>"}'
body="$(python3 - "$id" "$payload" <<'PY'
import json, sys
print(json.dumps({
    "properties": {"message_id": sys.argv[1], "content_type": "application/json", "headers": {
        "x-message-id": sys.argv[1], "x-message-type": "billing.order-placed", "x-error-reason": "Handler failed: NullReferenceException in PaymentHandler",
        "x-retry-count": "5", "x-original-queue": "billing.OrderPlaced"}},
    "routing_key": "billing.OrderPlaced._error", "payload": sys.argv[2], "payload_encoding": "string"}))
PY
)"
routed="$(curl_rabbit -X POST "$api/exchanges/%2F/amq.default/publish" -d "$body")"
echo "$routed" | grep -q '"routed":true' || { echo "the message was not routed: $routed" >&2; exit 1; }
echo "Put failed message $id in billing.OrderPlaced._error. Open https://localhost:8443 and choose Failed messages."
