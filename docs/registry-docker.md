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

## Pull the published image (Docker Hub)

Each release publishes the registry image for linux/amd64 and linux/arm64 as `thomaslazelle/polytransit-registry` (tags: the version, for example `0.1.0-alpha.1`, and `latest`). Development settings (no authentication, SQLite in a volume):


```sh
docker volume create polytransit-registry-data
docker run -d --name polytransit-registry -p 127.0.0.1:5050:8080 \
  -e ASPNETCORE_ENVIRONMENT=Development -e Auth__Mode=Disabled \
  -e Registry__Storage__Provider=sqlite -e Registry__Storage__ConnectionString="Data Source=/data/contracts.db" \
  -v polytransit-registry-data:/data \
  thomaslazelle/polytransit-registry:latest
curl -f http://localhost:5050/health
```

> Versions up to `0.1.0-alpha.3`, and the first `0.1.0-alpha.4`, were published as `tomlazellegmail/polytransit-registry`. That repository receives no new releases (Docker Hub cannot rename a repository); pull `thomaslazelle/polytransit-registry`.

For anything shared, configure authentication and storage as described in [registry-security.md](registry-security.md); the image holds no storage or auth default. The image is published by the workflow `publish-registry-image.yml` (on every GitHub Release, or by hand from the Actions tab) after `packaging/verify-registry-image.sh` has passed; its Docker Hub overview page is [`DOCKERHUB.md`](../dotnet/src/PolyTransit.ContractRegistry.Api/DOCKERHUB.md), synced by the same workflow (that step needs a token with Read, Write & Delete; with a Read & Write token it warns and you can paste the file into the repository's Overview on hub.docker.com). It needs the `release` environment's secret `DOCKERHUB_PUSH_TOKEN` (a Docker Hub token with Read, Write & Delete; Read & Write is enough for the image alone) and variable `DOCKERHUB_USERNAME`.

## Build and run without Compose

There is **one** way to build the registry image: `dotnet/src/PolyTransit.ContractRegistry.Api/Dockerfile`. `docker-compose.registry.yml`, the full-stack `docker-compose.yml` and CI (`packaging/verify-registry-image.sh`) all use it. Build from the **repository root** (the project uses references under `dotnet/src`):

```sh
docker build -f dotnet/src/PolyTransit.ContractRegistry.Api/Dockerfile \
  --build-arg VERSION=0.1.0 --build-arg REVISION=$(git rev-parse HEAD) --build-arg CREATED=$(date -u +%FT%TZ) \
  -t polytransit-registry:local .
docker volume create polytransit-registry-data
docker run --rm --name polytransit-registry \
  -p 127.0.0.1:5050:8080 \
  -e ASPNETCORE_ENVIRONMENT=Development \
  -e Auth__Mode=Disabled \
  -e Catalog__Enabled=true \
  -e Registry__Storage__Provider=sqlite \
  -e Registry__Storage__ConnectionString="Data Source=/data/contracts.db" \
  -v polytransit-registry-data:/data \
  polytransit-registry:local
```

This standalone `docker run` does not seed the repository's schema files. To seed, also mount `$(pwd)/contracts:/contracts:ro` and set `Seeding__Directory=/contracts` (or use Compose).

## Storage is a parameter

The image contains no storage decision. Choose the data store when you run it:

| Setting | Meaning |
| --- | --- |
| `Registry__Storage__Provider` | `sqlite` (a database file), `postgres` (shared PostgreSQL) or `memory` (lost on restart; allowed only in Development). **Required** outside Development: the registry fails startup naming the setting. |
| `Registry__Storage__ConnectionString` | For `sqlite`: for example `Data Source=/data/contracts.db`. For `postgres`: an Npgsql connection string such as `Host=db;Database=registry;Username=registry;Password=...`. **Required** outside Development. The older `ConnectionStrings__Registry` is still read. |

In the Development environment only, an unset provider falls back to a local `contracts.db` so `dotnet run` works. The image provides an empty `/data` directory owned by its unprivileged user, so a volume mounted there is writable; nothing uses it unless you point a file-based provider at it, and there is no `VOLUME`, so mounting nothing creates no anonymous volume. SQLite is single-node storage: run one replica. To run several, use `postgres`: every replica points at the same database, the `contracts` table is created idempotently at startup (under an advisory lock, so replicas starting together do not race), and the same version published by two replicas at once is stored once and reported as a duplicate to the other. Schemas are stored as text exactly as published. Supply the password from a secret or an orchestrator, never from the image or the repository; a failure names only the error type, never the connection string. If the database already holds an unrelated `contracts` table the registry refuses to start: give it its own database or schema (`Search Path=registry`). Back up the `contracts` table like any other (`pg_dump -t contracts`).

**Limit:** the compatibility and alias checks that run when a contract is registered read the stored versions and then insert, without cross-replica serialization. Two replicas accepting *different* versions of the same contract at the same instant could each pass the check against a snapshot that lacks the other's version. Publish through one governed pipeline (the [contract CI](contract-ci.md)) rather than from several writers at once; reads are unaffected.

## Parameter reference

Everything the registry needs at run time is an environment variable (or any ASP.NET Core configuration source; `__` stands for `:`). The image contains none of these values. The image runs as an unprivileged user, has a built-in `HEALTHCHECK` (`GET /health`), and labels itself with the OCI keys `title`, `description`, `source`, `licenses`, `version`, `revision` and `created` (the last three from the `VERSION`, `REVISION` and `CREATED` build arguments).

| Setting | Required | Default | Meaning |
| --- | --- | --- | --- |
| `ASPNETCORE_HTTP_PORTS` | no | `8080` | Port the registry listens on inside the container (the health check follows it; do not use `ASPNETCORE_URLS` instead, the probe would not follow). |
| `Registry__Limits__MaxBodyBytes` | no | `1048576` | The largest request body (`413` above it). See [Request limits](registry-security.md#request-limits). |
| `Registry__Limits__MaxSchemaNodes` | no | `20000` | The most JSON values in one schema (`400` above it). |
| `ASPNETCORE_ENVIRONMENT` | no | `Production` | `Development` allows `Auth__Mode=Disabled`, a local `contracts.db` default and `memory` storage; none of them is allowed in Production. |
| `Registry__Storage__Provider` | **yes** outside Development | none | The data store; the providers are listed in [Storage is a parameter](#storage-is-a-parameter). |
| `Registry__Storage__ConnectionString` | **yes** for every file or server store outside Development | none | The store's connection string (see [Storage is a parameter](#storage-is-a-parameter)). `ConnectionStrings__Registry` alone still selects `sqlite`. |
| `Auth__Mode` | **yes** | none | `Jwt`, or `Disabled` (Development only). With `Jwt`: `Auth__Jwt__Audience` plus `Auth__Jwt__Authority` or `Auth__Jwt__SymmetricKey` (and `Auth__Jwt__Issuer`); see [registry security](registry-security.md). |
| `Notifications__Transport` | no | unset | Where to announce published contracts: `rabbitmq`, `azureservicebus` or `awssnssqs`. Unset means `rabbitmq` when `Notifications__AmqpUrl` is set, otherwise no announcements. A wrong value stops startup. |
| `Notifications__AmqpUrl` | no | unset (off) | RabbitMQ: announce on the broker's control exchange `polytransit.contracts`; best effort, the registry starts without the broker. |
| `Notifications__AzureServiceBus__ConnectionString` or `__FullyQualifiedNamespace` | with `azureservicebus` | none | Exactly one: a connection string, or a namespace host name (a managed identity through `DefaultAzureCredential`). The registry needs **Send** on the topic only and never creates it. |
| `Notifications__AzureServiceBus__Topic` | no | `polytransit.contracts` | The topic every application subscribes to. |
| `Notifications__AwsSnsSqs__Region`, `__ServiceUrl`, `__AccountId`, `__TopicArn`, `__NamePrefix` | with `awssnssqs` | prefix `pt-` | A region (or `AWS_REGION`), a `ServiceUrl` for an emulator, or a `TopicArn`. The topic is `pt-polytransit_pcontracts` (the adapters' naming); the registry needs `sns:Publish` on it (and `sts:GetCallerIdentity`, which needs no permission, unless `AccountId` or `TopicArn` is set) and never creates it. Credentials come from the default AWS chain. |
| `Seeding__Directory` | no | unset (off) | Folder of canonical schemas published at startup (idempotent; a changed existing version fails loudly). A local convenience, not for production. |
| `Catalog__Enabled` | no | `false` | Serve the contract catalog UI under `/catalog/`. |
| `Compatibility__Mode` | no | `none` | Compatibility enforced when a version is registered (`none`, `backward`, ...; per-contract `Compatibility__Contracts__<name>`). |

## Production configuration

**Do not use `Auth__Mode=Disabled` outside development.** The registry refuses disabled authentication in Production. For a shared deployment, set `Auth__Mode=Jwt` with the required issuer, audience, and signing/authority configuration described in [registry security](registry-security.md). Use HTTPS through a reverse proxy or ingress and restrict which clients can publish contracts.

The image deliberately does not embed development credentials, JWT secrets, or repository contracts. It runs as the unprivileged .NET `app` user, exposes port 8080, and keeps its data wherever `Registry__Storage__ConnectionString` points. Mount durable storage; ensure permissions match the runtime UID when using a bind mount.

Schema seeding is a local bootstrap convenience. For production, publish versioned contracts through the governed contract CI lifecycle instead. Notifications are optional and off unless a transport is configured (`Notifications__AmqpUrl`, or `Notifications__Transport` with its settings). The Azure and AWS announcers use their SDKs only when selected; their listeners in the SDKs are described in [contract-notifications-cloud-design.md](contract-notifications-cloud-design.md).

A production-shaped run (Jwt, durable storage; `Auth__Jwt__*` as in [registry security](registry-security.md)):

```sh
docker run -d --name polytransit-registry -p 8080:8080 \
  -e Auth__Mode=Jwt -e Auth__Jwt__Authority=https://idp.example -e Auth__Jwt__Audience=polytransit-registry \
  -e Registry__Storage__Provider=sqlite \
  -e Registry__Storage__ConnectionString="Data Source=/data/contracts.db" \
  -v polytransit-registry-data:/data \
  polytransit-registry:local
```

**Upgrading from an image that baked in the storage default:** a container that mounted `/data` and set nothing else must now add the two `Registry__Storage__*` settings (or set `ConnectionStrings__Registry`, which alone still selects sqlite).

## Existing full-stack Compose

For RabbitMQ, producer/consumer samples, and the registry together, continue to use:

```sh
docker compose up -d --build
```

The registry in that stack is built from the same dedicated registry Dockerfile; the root, parameterized Dockerfile builds the sample applications. Because the registry image runs as an unprivileged user, a `registry-data` volume created by an older, root-run image may not be writable: remove it with `docker compose down -v` (it only holds a development database that is re-seeded at startup).
