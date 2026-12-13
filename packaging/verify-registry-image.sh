#!/usr/bin/env bash
# PT-953: the registry image works from documented parameters alone. Builds the one registry Dockerfile, then checks that
#  - with no storage setting the container exits fast and names Registry:Storage:Provider (storage is a parameter, never a baked-in default),
#  - with only documented parameters it becomes healthy (its own HEALTHCHECK) and serves /health and /contracts,
#  - the OCI labels carry the build arguments, and the process is not root.
set -euo pipefail
root="$(cd "$(dirname "$0")/.." && pwd)"
tag="polytransit-registry:verify-$$"
names=(); cleanup() { for n in "${names[@]:-}"; do [ -n "$n" ] && docker rm -f "$n" >/dev/null 2>&1 || true; done; docker volume rm "pt953-data-$$" >/dev/null 2>&1 || true; docker rmi -f "$tag" >/dev/null 2>&1 || true; }
trap cleanup EXIT

docker build -q -f "$root/dotnet/src/PolyTransit.ContractRegistry.Api/Dockerfile" \
  --build-arg VERSION=0.0.0-verify --build-arg REVISION=verify123 -t "$tag" "$root" >/dev/null

[ "$(docker image inspect "$tag" --format '{{index .Config.Labels "org.opencontainers.image.revision"}}')" = verify123 ] \
  || { echo "::error::the OCI revision label does not carry the build argument"; exit 1; }
[ "$(docker image inspect "$tag" --format '{{.Config.User}}')" != "" ] && [ "$(docker image inspect "$tag" --format '{{.Config.User}}')" != "0" ] \
  || { echo "::error::the image runs as root"; exit 1; }

# 1. No storage setting (Production, a valid Jwt auth setup): fail fast, naming the setting.
name="pt953-nostorage-$$"; names+=("$name")
docker run -d --name "$name" -e Auth__Mode=Jwt -e Auth__Jwt__SymmetricKey=verify-signing-key-verify-signing-key-0123456789 \
  -e Auth__Jwt__Issuer=https://issuer.test -e Auth__Jwt__Audience=verify "$tag" >/dev/null
for _ in $(seq 30); do [ "$(docker inspect -f '{{.State.Running}}' "$name")" = false ] && break; sleep 1; done
[ "$(docker inspect -f '{{.State.Running}}' "$name")" = false ] || { echo "::error::the registry kept running without a storage setting"; docker logs "$name"; exit 1; }
logs="$(docker logs "$name" 2>&1)"   # captured first: grep -q closing the pipe early would make docker logs fail under pipefail
grep -q "Registry:Storage:Provider" <<<"$logs" || { echo "::error::the startup failure does not name Registry:Storage:Provider"; docker logs "$name"; exit 1; }

# 2. Only documented parameters: healthy by its own health check, serving.
name="pt953-run-$$"; names+=("$name")
docker run -d --name "$name" -p 127.0.0.1::8080 -e ASPNETCORE_ENVIRONMENT=Development -e Auth__Mode=Disabled \
  -e Registry__Storage__Provider=sqlite -e Registry__Storage__ConnectionString="Data Source=/data/contracts.db" -v "pt953-data-$$:/data" "$tag" >/dev/null
for _ in $(seq 40); do [ "$(docker inspect -f '{{.State.Health.Status}}' "$name")" = healthy ] && break; sleep 2; done
[ "$(docker inspect -f '{{.State.Health.Status}}' "$name")" = healthy ] || { echo "::error::the registry did not become healthy"; docker logs "$name"; exit 1; }
port="$(docker port "$name" 8080/tcp | head -1 | sed 's/.*://')"
curl -sf "http://127.0.0.1:$port/health" >/dev/null && curl -sf "http://127.0.0.1:$port/contracts" >/dev/null \
  || { echo "::error::/health or /contracts did not answer"; docker logs "$name"; exit 1; }
echo "registry image OK"
