# Contract registry

You can run the contract registry in a container, pick where it keeps contracts, secure it with tokens and let your services and pipeline use it. The registry stores the JSON Schema of each contract version. Services read it once at startup; the pipeline writes to it.

## At a glance

- **Containerised:** one Docker image with a health check on `GET /health`, running as an unprivileged user.
- **Choose your storage:** `sqlite` for one replica, `postgres` for several, `memory` for tests.
- **Secured with JWT:** `contracts:read`, `contracts:publish` and `contracts:manage` scopes, with ownership by namespace.
- **Read once at startup:** services fetch their contracts when they start; nothing calls the registry per message.
- **Fails safe:** outside Development it refuses to start until storage and authentication are configured.

## Run it locally

From the repository root:

```bash
docker compose -f docker-compose.registry.yml up -d --build
curl -f http://localhost:5050/health
```

- API: `http://localhost:5050/contracts`
- Catalog UI: `http://localhost:5050/catalog/` (see [Contract catalog](/tooling/catalog))
- It seeds the repository's `contracts/` folder at startup and keeps data in the `registry-data` volume.
- The port binds to `127.0.0.1` only, and authentication is disabled. This setup is for development only.

Stop it with `docker compose -f docker-compose.registry.yml down`. Add `-v` only if you want to delete the data.

## Run it for real

Build the image from the repository root (there is one registry Dockerfile), then run it with JWT authentication and durable storage:

```bash
docker build -f dotnet/src/PolyTransit.ContractRegistry.Api/Dockerfile -t polytransit-registry:local .

docker run -d --name polytransit-registry -p 8080:8080 \
  -e Auth__Mode=Jwt \
  -e Auth__Jwt__Authority=https://idp.example \
  -e Auth__Jwt__Audience=polytransit-registry \
  -e Registry__Storage__Provider=sqlite \
  -e Registry__Storage__ConnectionString="Data Source=/data/contracts.db" \
  -v polytransit-registry-data:/data \
  polytransit-registry:local
```

The image holds no storage choice, no credentials and no contracts. It runs as an unprivileged user and has a health check on `GET /health`. Settings are environment variables; `__` stands for `:` in ASP.NET Core configuration.

| Setting | Required | Meaning |
| --- | --- | --- |
| `Registry__Storage__Provider` | outside Development | `sqlite`, `postgres` or `memory` (memory is for Development only) |
| `Registry__Storage__ConnectionString` | outside Development | For sqlite `Data Source=/data/contracts.db`; for postgres an Npgsql string such as `Host=db;Database=registry;Username=registry;Password=...` |
| `Auth__Mode` | yes | `Jwt`, or `Disabled` in Development only |
| `ASPNETCORE_HTTP_PORTS` | no | Port inside the container, default `8080` |
| `ASPNETCORE_ENVIRONMENT` | no | `Production` by default. `Development` allows disabled auth and memory storage |
| `Notifications__Transport` | no | Where new contracts are announced: `rabbitmq`, `azureservicebus` or `awssnssqs` (best effort, off when unset). `rabbitmq` needs `Notifications__AmqpUrl` |
| `Notifications__AmqpUrl` | with `rabbitmq` | The RabbitMQ connection the announcements use |
| `Notifications__AzureServiceBus__ConnectionString` or `__FullyQualifiedNamespace` | with `azureservicebus` | Exactly one of the two (a namespace uses a managed identity); optional `__Topic` (default `polytransit.contracts`). The registry only needs Send on the topic and never creates it |
| `Notifications__AwsSnsSqs__Region` | with `awssnssqs` | The region (or set `AWS_REGION`); optional `__ServiceUrl`, `__NamePrefix`, `__AccountId` and `__TopicArn`. The registry needs only `sns:Publish` on the topic and never creates it |
| `Catalog__Enabled` | no | `true` serves the catalog UI under `/catalog/` |
| `Compatibility__Mode` | no | Compatibility enforced when a version is registered: `none`, `backward`, and so on |
| `Compatibility__Contracts__<name>` | no | The mode for one contract, overriding `Compatibility__Mode` (for example `Compatibility__Contracts__orders.order-submitted=full`) |
| `Registry__Limits__MaxBodyBytes` | no | The largest request body in bytes, default 1 MiB; a larger one gets a `413` that names this setting |
| `Registry__Limits__MaxSchemaNodes` | no | The most JSON values one schema may contain, default 20,000; a larger one is refused with a message that names this setting |
| `Seeding__Directory` | no | Folder of schemas published at startup. A local convenience; leave it off in production |

Outside Development the registry refuses to start until the provider, connection string and authentication mode are set, and the failure names the setting.

## Storage

| Provider | Use it for |
| --- | --- |
| `sqlite` | One replica. Mount a volume at `/data` and back it up. |
| `postgres` | Several replicas on one database. The `contracts` table is created at startup under an advisory lock. Give it its own database or schema. Back it up with `pg_dump -t contracts`. |
| `memory` | Tests. Everything is lost on restart. |

Pass the database password from a secret, never in the image. If two replicas accept different versions of the same contract at the very same instant, the compatibility check can miss the other version. Publish through one pipeline (see [Contract CI](/tooling/contract-ci)) rather than from several writers.

::: warning Support
The registry security guide still says the registry stores contracts in SQLite and should run as a single instance, while the Docker guide describes PostgreSQL storage with several replicas. Follow the Docker guide (PostgreSQL for several replicas); the security guide's sentence predates it.
:::

## Security

Callers send `Authorization: Bearer <JWT>`. Tokens are checked for signature, audience and lifetime. Use your identity provider through `Auth__Jwt__Authority`, or for a small deployment a shared key through `Auth__Jwt__SymmetricKey` (at least 32 bytes, with `Auth__Jwt__Issuer`). `Auth__Jwt__Audience` is always required, so a token issued for another service is not accepted. `Auth__Jwt__RequireHttpsMetadata` (default `true`) makes the registry insist on an HTTPS authority; set it to `false` only for a development identity provider.

| Scope | Allows |
| --- | --- |
| `contracts:read` | Reading contracts, examples and changes; running a compatibility check |
| `contracts:publish` | Publishing, including `?dryRun=true`. Does not imply read. |
| `contracts:manage` | Everything, in every namespace |

Ownership is by namespace: the part of a contract name before the first dot. A token carries a `namespaces` claim (space separated, `*` for all). A token for `orders` cannot publish `payments.anything`, and lists show only the caller's namespaces.

Give each identity the least it needs:

| Identity | Holds |
| --- | --- |
| A service | `contracts:read` for the namespaces it uses |
| The publishing pipeline | `contracts:publish` and `contracts:read` for the namespaces it owns |
| An operator | `contracts:manage`, kept out of pipelines |

Rules for running it:

- The registry speaks plain HTTP. Put TLS in front of it (reverse proxy, ingress or mesh) and keep `RequireHttpsMetadata` on.
- `Auth__Mode=Disabled` is refused in Production. Never copy the Compose demo settings to a shared environment.
- Do not expose the registry to the internet. Keep it on a private network or behind a gateway.
- Use short-lived tokens. SDKs can ask for a fresh token before every request, so rotation needs no restart.
- Keep keys and tokens in a secret store. The registry and SDKs never log them.
- Seeding skips token checks. Only use it for local bootstrap.

## Giving a service its token

::: code-group

```csharp [.NET]
// configuration: Messaging:ContractRegistry:Token, or in code:
options.UseContractRegistryTokenProvider(ct => ValueTask.FromResult<string?>(Environment.GetEnvironmentVariable("REGISTRY_TOKEN")));
```

```python [Python]
m = Messaging("orders", registry_url="https://registry.example.com", registry_token=lambda: os.environ["REGISTRY_TOKEN"])  # a string or a (async) callable
```

```ts [TypeScript]
new Messaging({ applicationName: "orders", registryUrl: "https://registry.example.com", registryToken: () => process.env.REGISTRY_TOKEN! });
```

```go [Go]
polytransit.Config{ApplicationName: "orders", RegistryURL: "https://registry.example.com", RegistryTokenFunc: func(ctx context.Context) (string, error) { return os.Getenv("REGISTRY_TOKEN"), nil }}
```

:::

The CLI reads `POLYTRANSIT_REGISTRY_TOKEN` or `--token-file`. A `401` or `403` at startup stops the service with a clear error that never contains the token.

## Next

- [Contract lifecycle](/tooling/contract-lifecycle)
- [Contract CI](/tooling/contract-ci)
- [Running in production](/operations/running)

## Going deeper

- [Run the registry with Docker](https://github.com/tomlazelle/PolyTransitProject/blob/main/docs/registry-docker.md)
- [Registry security](https://github.com/tomlazelle/PolyTransitProject/blob/main/docs/registry-security.md)
