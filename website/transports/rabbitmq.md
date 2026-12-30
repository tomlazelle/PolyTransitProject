# RabbitMQ

You can connect a service to RabbitMQ in any of the four SDKs, set the connection and the queue type, and know which exchanges and queues it creates. RabbitMQ is the default transport and the only one that supports every feature.

## At a glance

- **The complete transport:** events, commands, request and response, registry notifications and the failed-message tooling.
- **Built into every SDK:** .NET, Python, TypeScript and Go need no extra package.
- **Predictable topology:** durable exchanges and queues with documented names; the SDK never deletes or alters a queue.
- **Queue type is your choice:** `classic` by default, `quorum` globally or per contract when messages must survive node loss.
- **Self-healing connection:** it reconnects and restores topology and consumers; publishes fail at once while it is down.
- **TLS gap:** Python, TypeScript and Go can use an `amqps://` URL (not tested in the repository); .NET has no TLS setting.

## Connect

::: code-group

```csharp [.NET]
using PolyTransit.Client.Hosting;
using PolyTransit.RabbitMQ.Configuration;

builder.Services.AddMessaging(builder.Configuration.GetSection("Messaging"), options =>
{
    options.UseRabbitMq(r =>
    {
        r.Host = "rabbit.internal";
        r.Port = 5672;
        r.VirtualHost = "/";
        r.UserName = "orders";
        r.Password = builder.Configuration["Rabbit:Password"]!;
    });
});
```

```python [Python]
from polytransit import Messaging

m = Messaging(
    "orders-service",
    registry_url="http://registry:5050",
    amqp_url="amqp://orders:secret@rabbit.internal:5672/",
)
```

```ts [TypeScript]
import { Messaging } from "polytransit";

const m = new Messaging({
  applicationName: "orders-service",
  registryUrl: "http://registry:5050",
  amqpUrl: "amqp://orders:secret@rabbit.internal:5672/",
});
```

```go [Go]
import polytransit "github.com/tomlazelle/PolyTransitProject/go"

m, err := polytransit.New(polytransit.Config{
    ApplicationName: "orders-service",
    RegistryURL:     "http://registry:5050",
    AMQPURL:         "amqp://orders:secret@rabbit.internal:5672/",
})
```

:::

In .NET the same settings come from the `Messaging:RabbitMq` configuration section (`Host`, `Port`, `VirtualHost`, `UserName`, `Password`), and `UseRabbitMq` code overrides them. A value that is present but cannot be used (a port that is not a number, a prefetch of 0) fails startup instead of being ignored.

Keep passwords out of source: read them from environment variables or your secret store.

## Connection and consumer settings

| Setting | Default | .NET | Python | TypeScript | Go |
| --- | --- | --- | --- | --- | --- |
| Prefetch (unacknowledged deliveries) | 16 | `PrefetchCount` | `prefetch` | `prefetch` | `Prefetch` |
| Queue type | `classic` | `QueueType` | `queue_type` | `queueType` | `QueueType` |
| Queue type per contract | none | `ContractQueueTypes` | `contract_queue_types` | `contractQueueTypes` | `ContractQueueTypes` |
| Wait for a publish confirm | 30 s | `ConfirmTimeout` | `confirm_timeout` | `confirmTimeoutMs` | `ConfirmTimeout` |
| Fail a publish nobody received | off | `FailOnUnroutable` | `fail_on_unroutable` | `failOnUnroutable` | `FailOnUnroutable` |
| Handler concurrency per queue | 1 | `ConsumerConcurrency` | not an option | not an option | not an option |
| Wait for in-flight handlers on stop | 30 s | `ShutdownTimeout` | `shutdown_timeout` | `shutdownTimeoutMs` | `ShutdownTimeout` |

The prefetch must be from 1 to 65535. In .NET `ConsumerConcurrency` cannot exceed `PrefetchCount`. Retry settings (attempts, delays, backoff) are described in [Retries and error queues](/guide/error-handling).

### Quorum queues

Set `quorum` when messages must survive the loss of a broker node and you run at least three nodes. The default `classic` declares no queue type, so the broker's own default applies and an upgrade never changes an existing queue.

::: code-group

```csharp [.NET]
options.UseRabbitMq(r =>
{
    r.QueueType = "quorum";
    r.ContractQueueTypes["orders.order-submitted"] = "classic";   // per-contract override; key is the lower-case contract name
});
```

```python [Python]
m = Messaging("orders-service", amqp_url=url, queue_type="quorum",
              contract_queue_types={"orders.order-submitted": "classic"})
```

```ts [TypeScript]
new Messaging({ applicationName: "orders-service", amqpUrl: url, queueType: "quorum",
                contractQueueTypes: { "orders.order-submitted": "classic" } });
```

```go [Go]
polytransit.Config{ApplicationName: "orders-service", AMQPURL: url, QueueType: "quorum",
    ContractQueueTypes: map[string]string{"orders.order-submitted": "classic"}}
```

:::

A queue's type cannot change in place. If the configured type differs from the existing queue, startup fails with a topology conflict error that names the queue, and nothing is modified. See [RabbitMQ: queues and topology](/transports/rabbitmq-topology) for the migration steps.

## What it creates

For each contract and application, the SDK declares an exchange `message.<contract>` and the queues `<application>.<contract>`, `._error`, `._invalid` and the retry wait queues. Commands use `<endpoint>.<contract>._command`. All of them are durable, and the SDK never deletes or alters a queue. It is one queue per application and contract, created when the application starts. Names, creation, queue types and migration are on [RabbitMQ: queues and topology](/transports/rabbitmq-topology).

The RabbitMQ user needs configure, write and read rights on those names. A dedicated operator user for [replaying failures](/operations/replay) needs far less.

## TLS

The connection URL is passed to the RabbitMQ client library of each SDK, so Python, TypeScript and Go can use an `amqps://` URL.

::: code-group

```python [Python]
amqp_url="amqps://orders:secret@rabbit.internal:5671/"
```

```ts [TypeScript]
amqpUrl: "amqps://orders:secret@rabbit.internal:5671/"
```

```go [Go]
AMQPURL: "amqps://orders:secret@rabbit.internal:5671/"
```

:::

::: warning Support
`RabbitMqOptions` in .NET has no TLS setting: the connection factory is built from host, port, virtual host and credentials only (`dotnet/src/PolyTransit.RabbitMQ/Connections/RabbitMqConnection.cs`). The repository does not test `amqps://` in any SDK, and no custom CA or client-certificate option is exposed. If you need TLS from .NET, terminate it in front of the broker or raise an issue.
:::

## What it supports

RabbitMQ carries events, commands, [request and response](/guide/request-response), registry notifications and the failed-message tooling. It reconnects on its own and restores topology and consumers. While the connection is down, publishes fail immediately and readiness is false (see [Health checks](/guide/health)).

## Next

- [RabbitMQ: queues and topology](/transports/rabbitmq-topology)
- [Running in production](/operations/running)
- [Inspecting and replaying failures](/operations/replay)

## Going deeper

- [Protocol, section 4: RabbitMQ topology](https://github.com/tomlazelle/PolyTransitProject/blob/main/docs/protocol.md)
