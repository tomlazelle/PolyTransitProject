# Run the PolyTransit Contract Registry with Docker

This is a minimal, standalone Docker setup for the **Contract Registry API**, not the entire PolyTransit broker/demo stack. The existing root `Dockerfile` and `docker-compose.yml` still support all sample applications.

## Quickstart (development only)

From the repository root:

```sh
docker compose -f docker-compose.registry.yml up -d --build
curl -f http://localhost:5050/health
```

- Registry API: http://localhost:5050/contracts
- Contract catalog: http://localhost:5050/catalog/
- The compose setup seeds canonical JSON Schemas from the repository's `contracts/` directory at startup.
- SQLite data persists in the named `registry-data` Docker volume across restarts.
- The HTTP port binds to **127.0.0.1**, not all host interfaces.

Follow logs with `docker compose -f docker-compose.registry.yml logs -f registry`. Stop with `docker compose -f docker-compose.registry.yml down` (keeps the volume). To intentionally delete local registry data, use `docker compose -f docker-compose.registry.yml down -v` (destructive).

## Build and run without Compose

Build from the **repository root** (the project uses references under `dotnet/src`):

```sh
docker build -f dotnet/src/PolyTransit.ContractRegistry.Api/Dockerfile -t polytransit-registry:local .
docker volume create polytransit-registry-data
docker run --rm --name polytransit-registry \
  -p 127.0.0.1:5050:8080 \
  -e ASPNETCORE_ENVIRONMENT=Development \
  -e Auth__Mode=Disabled \
  -e Catalog__Enabled=true \
  -v polytransit-registry-data:/data \
  polytransit-registry:local
```

This standalone `docker run` does not seed the repository's schema files. To seed, also mount `$(pwd)/contracts:/contracts:ro` and set `Seeding__Directory=/contracts` (or use Compose).

## Production configuration

**Do not use `Auth__Mode=Disabled` outside development.** The registry refuses disabled authentication in Production. For a shared deployment, set `Auth__Mode=Jwt` with the required issuer, audience, and signing/authority configuration described in [registry security](registry-security.md). Use HTTPS through a reverse proxy or ingress and restrict which clients can publish contracts.

The image deliberately does not embed development credentials, JWT secrets, or repository contracts. It runs as the unprivileged .NET `app` user, exposes port 8080, and stores its SQLite database under `/data`. Mount durable storage; ensure permissions match the runtime UID when using a bind mount.

Schema seeding is a local bootstrap convenience. For production, publish versioned contracts through the governed contract CI lifecycle instead. RabbitMQ notifications are optional and disabled unless `Notifications__AmqpUrl` is set.

## Existing full-stack Compose

For RabbitMQ, producer/consumer samples, and the registry together, continue to use:

```sh
docker compose up -d --build
```

That existing setup uses the root, parameterized Dockerfile; the dedicated API image does not replace it.
