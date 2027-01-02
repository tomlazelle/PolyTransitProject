#!/usr/bin/env bash
# The dashboard image works from documented parameters alone. Builds the one dashboard Dockerfile, then checks that
#  - the OCI labels carry the build arguments, and the process is not root,
#  - with no configuration the container exits fast and names the settings it lacks (the host has no defaults for sign-in, environments or the audit store),
#  - with only documented parameters it becomes healthy (its own HEALTHCHECK), serves /health and the web app with its security headers, and refuses an anonymous /api/session.
# No broker, database or sign-in provider is contacted at start-up, so none is needed here; docker-compose.dashboard.yml is the full stack.
set -euo pipefail
root="$(cd "$(dirname "$0")/.." && pwd)"
tag="polytransit-dashboard:verify-$$"
names=(); cleanup() { for n in "${names[@]:-}"; do [ -n "$n" ] && docker rm -f "$n" >/dev/null 2>&1 || true; done; docker rmi -f "$tag" >/dev/null 2>&1 || true; }
trap cleanup EXIT

docker build -q -f "$root/dotnet/src/PolyTransit.Dashboard.Api/Dockerfile" \
  --build-arg VERSION=0.0.0-verify --build-arg REVISION=verify123 -t "$tag" "$root" >/dev/null

[ "$(docker image inspect "$tag" --format '{{index .Config.Labels "org.opencontainers.image.revision"}}')" = verify123 ] \
  || { echo "::error::the OCI revision label does not carry the build argument"; exit 1; }
[ "$(docker image inspect "$tag" --format '{{.Config.User}}')" != "" ] && [ "$(docker image inspect "$tag" --format '{{.Config.User}}')" != "0" ] \
  || { echo "::error::the image runs as root"; exit 1; }

# 1. No configuration: fail fast, naming what is missing and never a value.
name="dash-noconfig-$$"; names+=("$name")
docker run -d --name "$name" "$tag" >/dev/null
for _ in $(seq 30); do [ "$(docker inspect -f '{{.State.Running}}' "$name")" = false ] && break; sleep 1; done
[ "$(docker inspect -f '{{.State.Running}}' "$name")" = false ] || { echo "::error::the dashboard kept running without any configuration"; docker logs "$name"; exit 1; }
logs="$(docker logs "$name" 2>&1)"   # captured first: grep -q closing the pipe early would make docker logs fail under pipefail
for setting in Dashboard:Auth:Authority Dashboard:Audit:ConnectionString Dashboard:Environments; do
  grep -q "$setting" <<<"$logs" || { echo "::error::the startup failure does not name $setting"; echo "$logs"; exit 1; }
done

# 2. Only documented parameters: healthy by its own health check, serving.
name="dash-run-$$"; names+=("$name")
key="$(head -c 32 /dev/urandom | base64)"
docker run -d --name "$name" -p 127.0.0.1::8080 \
  -e Dashboard__Auth__Authority=https://login.example.test -e Dashboard__Auth__ClientId=dashboard -e Dashboard__Auth__ClientSecret=verify-client-secret-value \
  -e Dashboard__Auth__RoleClaim=groups -e Dashboard__Auth__RoleMap__viewer__0=ops-viewers \
  -e "Dashboard__Audit__ConnectionString=Host=audit.test;Database=dashboard;Username=writer;Password=verify-writer-password" \
  -e "Dashboard__Audit__RetentionConnectionString=Host=audit.test;Database=dashboard;Username=retention;Password=verify-retention-password" \
  -e Dashboard__Audit__RetentionDays=30 -e Dashboard__Audit__CurrentKeyId=k1 -e "Dashboard__Audit__Keys__k1=$key" \
  -e Dashboard__Environments__0__Name=verify -e Dashboard__Environments__0__Providers__0__Type=rabbitmq \
  -e Dashboard__Environments__0__Providers__0__AmqpUri=amqp://user:verify-broker-password@rabbit.test:5672/ \
  -e Dashboard__Environments__0__Providers__0__Destinations__0__Id=errors -e Dashboard__Environments__0__Providers__0__Destinations__0__Kind=event \
  -e Dashboard__Environments__0__Providers__0__Destinations__0__Queue=billing.OrderPlaced._error \
  "$tag" >/dev/null
for _ in $(seq 40); do [ "$(docker inspect -f '{{.State.Health.Status}}' "$name")" = healthy ] && break; sleep 2; done
[ "$(docker inspect -f '{{.State.Health.Status}}' "$name")" = healthy ] || { echo "::error::the dashboard did not become healthy"; docker logs "$name"; exit 1; }
port="$(docker port "$name" 8080/tcp | head -1 | sed 's/.*://')"
curl -sf "http://127.0.0.1:$port/health" >/dev/null || { echo "::error::/health did not answer"; docker logs "$name"; exit 1; }
page="$(curl -s -D - "http://127.0.0.1:$port/")"
grep -q "200" <<<"$(head -n1 <<<"$page")" && grep -q 'id="root"' <<<"$page" || { echo "::error::the web app is not served at /"; echo "$page"; exit 1; }
grep -qi "^content-security-policy: default-src 'self'" <<<"$page" || { echo "::error::the web app is served without its content-security policy"; echo "$page"; exit 1; }
[ "$(curl -s -o /dev/null -w '%{http_code}' "http://127.0.0.1:$port/api/session")" = 401 ] || { echo "::error::an anonymous /api/session is not refused with 401"; exit 1; }
echo "dashboard image OK"
