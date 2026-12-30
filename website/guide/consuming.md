# Consuming events

After this page you can write an event consumer in .NET, Python, TypeScript or Go, run several workers that share the load, tune how many messages are handled at once, and shut down without losing work.

## At a glance

- **Validated first:** a handler sees a message only after it passed validation; return to acknowledge, throw to retry.
- **Fan-out by application name:** every consuming application gets its own durable queue per contract and a copy of each event.
- **Competing workers:** copies of one application share a queue, so each message goes to exactly one worker.
- **Bounded parallelism:** prefetch defaults to 16; only .NET has a separate `ConsumerConcurrency` (default 1).
- **Graceful stop:** in-flight handlers finish within a 30 s default timeout, and the SDK reconnects by itself after a broker drop.

## A consumer

A handler receives a message only after it has passed validation. Return normally to acknowledge it. Throw (or, in Go, return an error) to have it retried, then moved to the error queue. See [Retries and error queues](/guide/error-handling).

::: code-group

```csharp [.NET]
using PolyTransit.Client.Hosting;
using PolyTransit.Consumers;
using PolyTransit.RabbitMQ.Configuration;

public sealed class OrderSubmittedConsumer(ILogger<OrderSubmittedConsumer> logger) : IMessageConsumer<OrderSubmitted>
{
    public Task ConsumeAsync(MessageContext<OrderSubmitted> context, CancellationToken cancellationToken)
    {
        logger.LogInformation("Order {OrderId} total {Total} from {Source}",
            context.Message.OrderId, context.Message.Total, context.Source);
        return Task.CompletedTask;
    }
}

// Program.cs
var builder = Host.CreateApplicationBuilder(args);
builder.Services.AddMessaging(builder.Configuration.GetSection("Messaging"), options =>
{
    options.UseRabbitMq();
    options.AddConsumer<OrderSubmitted, OrderSubmittedConsumer>();   // a new DI scope per message
});
await builder.Build().RunAsync();
```

```python [Python]
import asyncio
from polytransit import Messaging

async def on_order(ctx):
    print("order", ctx.payload["orderId"], "total", ctx.payload["total"], "from", ctx.source)

async def main():
    m = Messaging("order-audit", registry_url="http://localhost:5050", amqp_url="amqp://guest:guest@localhost/")
    m.consumes("orders.order-submitted:1.0", on_order)
    async with m:                       # fetches contracts, connects, starts consumers
        await asyncio.Event().wait()    # run until cancelled

asyncio.run(main())
```

```ts [TypeScript]
import { Messaging } from "polytransit";

const m = new Messaging({
  applicationName: "order-audit",
  registryUrl: "http://localhost:5050",
  amqpUrl: "amqp://guest:guest@localhost/",
});
m.consumes("orders.order-submitted:1.0", async (ctx) => {
  console.log("order", ctx.payload.orderId, "total", ctx.payload.total, "from", ctx.source);
});
await m.start(); // fetches contracts, connects, starts consumers

process.on("SIGTERM", async () => { await m.stop(); process.exit(0); });
```

```go [Go]
package main

import (
	"context"
	"fmt"
	"log"
	"os/signal"
	"syscall"

	polytransit "github.com/tomlazelle/PolyTransitProject/go"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	m, err := polytransit.New(polytransit.Config{
		ApplicationName: "order-audit",
		RegistryURL:     "http://localhost:5050",
		AMQPURL:         "amqp://guest:guest@localhost/",
	})
	if err != nil {
		log.Fatal(err)
	}
	err = m.Consumes("orders.order-submitted:1.0", func(ctx context.Context, msg *polytransit.Message) error {
		var order struct {
			OrderID string  `json:"orderId"`
			Total   float64 `json:"total"`
		}
		if err := msg.Decode(&order); err != nil {
			return err
		}
		fmt.Println("order", order.OrderID, order.Total, "from", msg.Source)
		return nil
	})
	if err != nil {
		log.Fatal(err)
	}
	if err := m.Start(ctx); err != nil { // fetches contracts, connects, starts consumers
		log.Fatal(err)
	}
	<-ctx.Done()
	_ = m.Stop(context.Background()) // lets running handlers finish
}
```

:::

An application consumes a given contract with one handler. A contract is an event consumer or a [command](/guide/commands) handler in one application, not both.

## What the handler receives

| Field | .NET (`MessageContext<T>`) | Python (`ctx`) | TypeScript (`ctx`) | Go (`*polytransit.Message`) |
| --- | --- | --- | --- | --- |
| Validated payload | `Message` (your type) | `payload` (dict) | `payload` | `Payload` (raw JSON), `Decode(&v)` |
| Message id | `MessageId` (`Guid`) | `message_id` (`UUID`) | `messageId` | `MessageID` |
| Contract | `Contract` (`Name`, `Version`) | `contract` (`name`, `version`) | `contract` | `Contract` (`Name`, `Version`) |
| Publisher's application name | `Source` | `source` | `source` | `Source` |
| Publish time (UTC) | `Timestamp` | `timestamp` | `timestamp` | `Timestamp` |
| Correlation id | `CorrelationId` | `correlation_id` | `correlationId` | `CorrelationID` |
| Causation id | `CausationId` | `causation_id` | `causationId` | `CausationID` |
| Transport headers | `Headers` | `headers` | `headers` | `Headers` |

Correlation and causation ids are empty when the publisher set none. `headers` includes `x-retry-count` on a redelivery, which tells you which attempt this is. Anything you publish from inside the handler inherits the correlation and causation ids; see [Publishing events](/guide/publishing#correlation-causation-and-the-message-id).

Payloads are not logged by the SDK. Log ids and the contract, as the samples do.

## Application name, queues and fan-out

The application name is the identity of a consumer. On RabbitMQ every consuming application gets its own durable queue per contract:

```text
<application>.<contract-name>             e.g. order-audit.orders.order-submitted
<application>.<contract-name>._retry.<ms>   waiting for a retry
<application>.<contract-name>._error        gave up after the last attempt
<application>.<contract-name>._invalid      failed validation
```

An event is copied to every application's queue, so a new consumer sees every message from the moment its queue exists, and adding one changes nothing for the others. Set the name in `Messaging:ApplicationName` (.NET), the first argument to `Messaging(...)` (Python), `applicationName` (TypeScript) or `ApplicationName` (Go). It is also the `source` on everything the application publishes. Queue names on Azure Service Bus and AWS SNS/SQS differ; see [Transports](/transports/overview).

This is one queue per contract, not one per domain: `commerce-accounting.commerce.procurement.supplier-invoice-received` is the application `commerce-accounting` consuming the contract `commerce.procurement.supplier-invoice-received`, and the dots inside a contract name are only part of it. RabbitMQ declares these queues when the application starts. On Azure Service Bus (a subscription per application on the contract's topic) and AWS SNS/SQS the transport checks them by default and creates them only when you ask it to; each transport page says how and what rights that needs. See [Topology](/operations/topology) for the three transports side by side.

Queues outlive the application. The SDK never deletes, purges or alters a queue, and a queue of another type that already exists fails startup with a topology conflict rather than being changed. See [changing the type of an existing queue](/transports/rabbitmq-topology#changing-the-type-of-an-existing-queue).

## Competing workers

Run as many copies of an application as you like under the same name. They share one queue, so each message goes to exactly one worker: this is how you scale a consumer. Different applications never compete; each has its own queue.

## Concurrency and prefetch

Prefetch is how many unacknowledged messages the broker hands a consumer at once (default 16, allowed 1 to 65535). The SDK handles messages as deliveries arrive, so prefetch bounds how many run in parallel.

::: code-group

```csharp [.NET]
options.UseRabbitMq(r =>
{
    r.PrefetchCount = 32;        // unacknowledged deliveries per consumer
    r.ConsumerConcurrency = 8;   // handlers running in parallel per queue; 1 to PrefetchCount
});
```

```python [Python]
m = Messaging("order-audit", registry_url=..., amqp_url=..., prefetch=32)
```

```ts [TypeScript]
const m = new Messaging({ applicationName: "order-audit", registryUrl, amqpUrl, prefetch: 32 });
```

```go [Go]
m, _ := polytransit.New(polytransit.Config{
	ApplicationName: "order-audit", RegistryURL: registry, AMQPURL: amqp,
	Prefetch: 32,
})
```

:::

.NET defaults to a `ConsumerConcurrency` of 1, so messages on a queue are handled one at a time unless you raise it, and it cannot exceed `PrefetchCount`. Python, TypeScript and Go have no separate concurrency setting: with RabbitMQ their handlers run as deliveries arrive, up to the prefetch. Write handlers that are safe to run in parallel, and lower the prefetch if they are not. Ordering is not guaranteed once more than one message is in flight, and never across workers.

The cloud adapters have their own settings (for example `MaxConcurrentCalls`). See [Azure Service Bus](/transports/azure-service-bus) and [AWS SNS/SQS](/transports/aws-sns-sqs).

## Graceful shutdown

Stopping lets in-flight handlers finish, bounded by a shutdown timeout (default 30 seconds), then closes the connection. A handler still running when the timeout ends is abandoned, and its message goes back to the broker and is delivered again. Handlers therefore need to tolerate running twice; see [Idempotent consumers](/guide/idempotency).

| | .NET | Python | TypeScript | Go |
| --- | --- | --- | --- | --- |
| Start | host start (`RunAsync`) | `async with m:` | `await m.start()` | `m.Start(ctx)` |
| Stop | host shutdown | leaving the `async with` | `await m.stop()` | `m.Stop(ctx)` |
| Timeout | `RabbitMq:ShutdownTimeout` or `UseRabbitMq(r => r.ShutdownTimeout = ...)` | `shutdown_timeout` | `shutdownTimeoutMs` | `ShutdownTimeout` |

While the broker connection is down the application reports not ready (`is_ready` in Python, `isReady` in TypeScript, `IsReady()` in Go, the messaging health check in .NET), and the SDK reconnects by itself, restoring topology and consumers. Wire that to a readiness probe; see [Health checks](/guide/health).

## Next

- [Retries and error queues](/guide/error-handling)
- [Idempotent consumers](/guide/idempotency)
- [Commands](/guide/commands)

## Going deeper

- [Protocol: topology and consumer rules](https://github.com/tomlazelle/PolyTransitProject/blob/main/docs/protocol.md)
- [Queue topology policies](https://github.com/tomlazelle/PolyTransitProject/wiki/Topology)
