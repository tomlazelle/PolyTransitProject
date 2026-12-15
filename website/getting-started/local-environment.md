# Local environment

After this page you have RabbitMQ and the Contract Registry running on your machine, seeded with the sample contracts, and you know the three settings every program needs.

Prerequisite: Docker. From the repository root:

```bash
docker compose up -d rabbitmq contract-registry
```

| Service | URL |
| --- | --- |
| RabbitMQ (AMQP) | `amqp://guest:guest@localhost:5672/` |
| RabbitMQ management UI | `http://localhost:15672` (guest / guest) |
| Contract Registry | `http://localhost:5050/contracts` |
| Contract catalog | `http://localhost:5050/catalog/` |

## The three settings

Every program uses these (all SDKs read the same values):

| Setting | Local value |
| --- | --- |
| Registry URL | `http://localhost:5050` |
| AMQP URL | `amqp://guest:guest@localhost:5672/` |
| Application name | any name unique to your app; it names your queues (`<app>.<contract>`) |

::: code-group

```json [.NET]
{ "Messaging": {
    "ApplicationName": "order-service",
    "ContractRegistry": { "BaseUrl": "http://localhost:5050" },
    "RabbitMq": { "Host": "localhost", "Port": 5672, "UserName": "guest", "Password": "guest" } } }
```

```python [Python]
from polytransit import Messaging

m = Messaging("order-service", registry_url="http://localhost:5050",
              amqp_url="amqp://guest:guest@localhost:5672/")
```

```ts [TypeScript]
import { Messaging } from "polytransit";

const m = new Messaging({
  applicationName: "order-service",
  registryUrl: "http://localhost:5050",
  amqpUrl: "amqp://guest:guest@localhost:5672/",
});
```

```go [Go]
m, err := polytransit.New(polytransit.Config{
	ApplicationName: "order-service",
	RegistryURL:     "http://localhost:5050",
	AMQPURL:         "amqp://guest:guest@localhost:5672/",
})
```

:::

.NET also reads these from environment variables with the usual double underscore, for example `Messaging__ApplicationName` and `Messaging__ContractRegistry__BaseUrl`.

## Seeded contracts

For local development the registry seeds every schema in `contracts/` (the `orders` and `coffee` contracts) at startup. Seeding is
idempotent: registering identical content again is fine, but changing an already-registered version fails loudly. Versions are immutable,
so you change a contract by adding a new file such as `2.0.json`.

To add your own contract, put a file at `contracts/<domain>/<name>/<version>.json` and restart the registry, or `POST /contracts` with
`{"name": "...", "version": "1.0", "schemaType": "json-schema", "schemaVersion": "2020-12", "schema": { ... }}`.

::: warning Local only
Seeding from a folder is a bootstrap. The Compose registry runs with authentication disabled and is for development only. In a real
system contracts are reviewed in a pull request and registered by CI ([Contract lifecycle](/tooling/contract-lifecycle),
[Contract registry](/operations/registry)).
:::

## Everything at once

`docker compose up --build` also starts a sample producer on `http://localhost:5051` and a sample consumer:

```bash
curl -H 'content-type: application/json' -d '{"total":125.50}' http://localhost:5051/orders   # 202
docker compose logs -f sample-consumer
curl -H 'content-type: application/json' -d '{"total":-5}' http://localhost:5051/orders        # 422, never reaches the broker
```

## Next

- [Quickstart](/getting-started/quickstart)
- [The coffee shop sample](/getting-started/coffee-shop)
- [Contract registry](/operations/registry)

## Going deeper

- [Run the registry with Docker](https://github.com/tomlazelle/PolyTransitProject/blob/main/docs/registry-docker.md)
- [Registry security](https://github.com/tomlazelle/PolyTransitProject/blob/main/docs/registry-security.md)
