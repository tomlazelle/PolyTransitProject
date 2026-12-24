# Quickstart

After this page you have defined a message, published it and consumed it, in the language of your choice, using the `orders.order-submitted:1.0` contract. Because every SDK uses the same contract, a message published by one language is consumed by any other.

## Fastest path: run a ready-made sample

Each sample uses only the **published** package for its language, publishes one validated message, shows the consumer processing it as a separate step, and shows a payload that breaks the contract being refused before it is sent. They share one fixture (RabbitMQ and the Contract Registry from the published image, with `orders.order-submitted:1.0` already registered). You need Docker, bash and the language toolchain; you do not need the whole repository, only the `examples/first-use` folder:

```bash
git clone --depth 1 --filter=blob:none --sparse https://github.com/tomlazelle/PolyTransitProject.git
cd PolyTransitProject && git sparse-checkout set examples/first-use
```

::: code-group

```bash [.NET]
bash examples/first-use/dotnet/run.sh      # needs the .NET 10 SDK
```

```bash [Python]
bash examples/first-use/python/run.sh      # needs Python 3.11+ with venv (Debian/Ubuntu: apt install python3-venv)
```

```bash [TypeScript]
bash examples/first-use/ts/run.sh          # needs Node 20+ and npm
```

```bash [Go]
bash examples/first-use/go/run.sh          # Go 1.26+, or the golang Docker image on Linux
```

:::

Each `run.sh` starts its own copy of the fixture on free loopback ports, runs the sample against the pinned release (`0.1.0-alpha.4`; the SDK version is pinned in the sample itself: `FirstUse.csproj`, `requirements.txt`, `package.json` or `go.mod`, and `POLYTRANSIT_VERSION` selects the registry image, and for .NET and Go the package too), asserts that it saw `PUBLISHED`, `CONSUMED` and `REFUSED`, and removes everything again. The sources are in [`examples/first-use`](https://github.com/tomlazelle/PolyTransitProject/tree/main/examples/first-use).

::: warning Development only
The fixture runs the registry with `Auth__Mode=Disabled` (the registry refuses that outside the `Development` environment) and RabbitMQ with its default `guest` account, so every port is bound to `127.0.0.1`. Never expose this configuration. For a shared deployment run the registry with `Auth__Mode=Jwt` behind TLS and give RabbitMQ a user of your own ([Contract registry](/operations/registry)).
:::

The rest of this page builds the same thing step by step.

Prerequisites: [install the SDK](/getting-started/installation) and start the [local environment](/getting-started/local-environment) (`docker compose up -d rabbitmq contract-registry`). **The Contract Registry must be running**: it is a separate service, not part of the SDK package, and the services below fetch their contract from it at startup (see [what you also need to run](/getting-started/installation#what-you-also-need-to-run)).

## 1. The contract

The contract is a JSON Schema file, the same for every language (`contracts/orders/order-submitted/1.0.json`). The registry already has it.

```json
{
  "$schema": "https://json-schema.org/draft/2020-12/schema",
  "$id": "orders.order-submitted:1.0",
  "type": "object",
  "additionalProperties": false,
  "required": ["orderId", "total", "submittedAt"],
  "properties": {
    "orderId": { "type": "string", "format": "uuid" },
    "total": { "type": "number", "minimum": 0 },
    "submittedAt": { "type": "string", "format": "date-time" }
  }
}
```

## 2. Define the message

In .NET a C# type *implements* the contract: the attribute only names it and never goes on the wire. In the other languages you work with the
JSON directly, so declaring the contract in the next step is the definition.

::: code-group

```csharp [.NET]
using PolyTransit.Contracts;

[MessageContract("orders.order-submitted", Version = "1.0")]
public sealed record OrderSubmitted(Guid OrderId, decimal Total, DateTimeOffset SubmittedAt);
```

```python [Python]
# Nothing to define: the payload is a dict that must satisfy the contract.
# m.publishes("orders.order-submitted:1.0") in the next step declares it.
```

```ts [TypeScript]
// Nothing to define: the payload is a plain object that must satisfy the contract.
// m.publishes("orders.order-submitted:1.0") in the next step declares it.
```

```go [Go]
package main

import "time"

type OrderSubmitted struct {
	OrderID     string    `json:"orderId"`
	Total       float64   `json:"total"`
	SubmittedAt time.Time `json:"submittedAt"`
}
```

:::

Startup fails with a clear message if what you declare does not match the registered contract's name and version.

## 3. Publish

The publish call returns once the broker has confirmed the message. A payload that breaks the contract (for example a negative total) is refused before anything is sent.

::: code-group

```csharp [.NET]
using PolyTransit.Client.Hosting;
using PolyTransit.Publishing;
using PolyTransit.RabbitMQ.Configuration;

var builder = WebApplication.CreateBuilder(args);

builder.Services.AddMessaging(builder.Configuration.GetSection("Messaging"), options =>
{
    options.UseRabbitMq();
    options.AddPublisher<OrderSubmitted>();               // declare what this app publishes
});

var app = builder.Build();

app.MapPost("/orders", async (decimal total, IMessagePublisher publisher, CancellationToken ct) =>
{
    await publisher.PublishAsync(new OrderSubmitted(Guid.NewGuid(), total, DateTimeOffset.UtcNow), ct);
    return Results.Accepted();                            // returned once the broker confirmed it
});

app.Run();
```

```python [Python]
import asyncio
import uuid
from datetime import datetime, timezone
from polytransit import Messaging

async def main():
    m = Messaging("order-producer", registry_url="http://localhost:5050",
                  amqp_url="amqp://guest:guest@localhost:5672/")
    m.publishes("orders.order-submitted:1.0")            # declare the contract (name:version)

    async with m:                                         # fetch contracts, connect, declare topology
        await m.publish("orders.order-submitted", {
            "orderId": str(uuid.uuid4()),
            "total": 125.50,
            "submittedAt": datetime.now(timezone.utc).isoformat(),
        })                                                # returns once the broker confirmed it

asyncio.run(main())
```

```ts [TypeScript]
import { randomUUID } from "node:crypto";
import { Messaging } from "polytransit";

const m = new Messaging({
  applicationName: "order-producer",
  registryUrl: "http://localhost:5050",
  amqpUrl: "amqp://guest:guest@localhost:5672/",
});
m.publishes("orders.order-submitted:1.0");               // declare the contract (name:version)

await m.start();                                          // fetch contracts, connect, declare topology
await m.publish("orders.order-submitted", {
  orderId: randomUUID(),
  total: 125.5,
  submittedAt: new Date().toISOString(),
});                                                       // resolves once the broker confirmed it
await m.stop();
```

```go [Go]
package main

import (
	"context"
	"fmt"
	"time"

	"github.com/google/uuid"
	polytransit "github.com/tomlazelle/PolyTransitProject/go"
)

func main() {
	ctx := context.Background()
	m, err := polytransit.New(polytransit.Config{
		ApplicationName: "order-producer",
		RegistryURL:     "http://localhost:5050",
		AMQPURL:         "amqp://guest:guest@localhost:5672/",
	})
	if err != nil { panic(err) }
	if err := m.Publishes("orders.order-submitted:1.0"); err != nil { panic(err) }
	if err := m.Start(ctx); err != nil { panic(err) } // fetches the contract, connects, declares topology
	defer m.Stop(ctx)

	id, err := m.Publish(ctx, "orders.order-submitted", OrderSubmitted{
		OrderID: uuid.NewString(), Total: 125.50, SubmittedAt: time.Now().UTC(),
	})
	if err != nil { panic(err) } // nil means the broker confirmed it
	fmt.Println("published", id)
}
```

:::

## 4. Consume

Only validated messages reach your handler. If the handler throws (returns an error in Go), the message is retried with a delay, then moved to `<queue>._error`. Run the consumer first so its queue exists, then run the producer.

::: code-group

```csharp [.NET]
using PolyTransit.Client.Hosting;
using PolyTransit.Consumers;
using PolyTransit.RabbitMQ.Configuration;

public sealed class OrderSubmittedConsumer(ILogger<OrderSubmittedConsumer> logger) : IMessageConsumer<OrderSubmitted>
{
    public Task ConsumeAsync(MessageContext<OrderSubmitted> context, CancellationToken ct)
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

async def on_order(ctx):                                  # only validated messages arrive here
    print("order", ctx.payload["orderId"], "total", ctx.payload["total"], "from", ctx.source)
    # raise an exception to have the message retried, then moved to the error queue

async def main():
    m = Messaging("order-consumer", registry_url="http://localhost:5050",
                  amqp_url="amqp://guest:guest@localhost:5672/")
    m.consumes("orders.order-submitted:1.0", on_order)
    async with m:
        await asyncio.Event().wait()                      # run until cancelled

asyncio.run(main())
```

```ts [TypeScript]
import { Messaging } from "polytransit";

const m = new Messaging({
  applicationName: "order-consumer",
  registryUrl: "http://localhost:5050",
  amqpUrl: "amqp://guest:guest@localhost:5672/",
});
m.consumes("orders.order-submitted:1.0", async (ctx) => {   // only validated messages arrive here
  console.log("order", ctx.payload.orderId, "total", ctx.payload.total, "from", ctx.source);
  // throw to have the message retried, then moved to the error queue
});

await m.start();
process.on("SIGTERM", async () => { await m.stop(); process.exit(0); });   // lets in-flight handlers finish
```

```go [Go]
package main

import (
	"context"
	"fmt"
	"os"
	"os/signal"

	polytransit "github.com/tomlazelle/PolyTransitProject/go"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()
	m, err := polytransit.New(polytransit.Config{
		ApplicationName: "order-consumer",
		RegistryURL:     "http://localhost:5050",
		AMQPURL:         "amqp://guest:guest@localhost:5672/",
	})
	if err != nil { panic(err) }
	err = m.Consumes("orders.order-submitted:1.0", func(ctx context.Context, msg *polytransit.Message) error {
		var order OrderSubmitted
		if err := msg.Decode(&order); err != nil {
			return err // retried, then moved to the error queue
		}
		fmt.Println("order", order.OrderID, "total", order.Total, "from", msg.Source)
		return nil
	})
	if err != nil { panic(err) }
	if err := m.Start(ctx); err != nil { panic(err) }
	<-ctx.Done()
	m.Stop(context.Background())
}
```

:::

In .NET, `Messaging` settings come from configuration (see [Local environment](/getting-started/local-environment)); the other languages pass them in code.

## Without a registered contract

Validation needs a contract that exists in the registry. You can opt out per contract, explicitly: nothing is fetched, nothing is validated, the registry URL becomes optional, and a warning is logged at startup for each such contract. The wire format is the same, so validated and unvalidated applications interoperate. Use it for prototypes, then register the contract and remove the opt-in.

::: code-group

```csharp [.NET]
options.AddPublisher<Note>().AddConsumer<Note, NoteConsumer>().AllowUnvalidated<Note>();
```

```python [Python]
m.publishes("scratch.note:1.0", validate=False)
m.consumes("scratch.note:1.0", handler, validate=False)
```

```ts [TypeScript]
m.publishes("scratch.note:1.0", { validate: false });
m.consumes("scratch.note:1.0", async (ctx) => { /* ctx.payload is whatever was sent */ }, { validate: false });
```

```go [Go]
m.Publishes("scratch.note:1.0", polytransit.Unvalidated())
m.Consumes("scratch.note:1.0", handler, polytransit.Unvalidated())
```

:::

## Try the failure paths

- Publish `total: -5`: the publish call raises and nothing reaches the broker.
- Publish garbage straight to the exchange `message.orders.order-submitted` in the RabbitMQ UI: it lands in `order-consumer.orders.order-submitted._invalid` with `x-invalid-*` headers explaining why.
- Make the handler throw: after the maximum attempts the message lands in `order-consumer.orders.order-submitted._error`.

## Next

- [Publishing events](/guide/publishing) and [Consuming events](/guide/consuming)
- [The coffee shop sample](/getting-started/coffee-shop)
- [Retries and error queues](/guide/error-handling)

## Going deeper

- [Delivery semantics](https://github.com/tomlazelle/PolyTransitProject/blob/main/docs/delivery-semantics.md)
- [Wire protocol](https://github.com/tomlazelle/PolyTransitProject/blob/main/docs/protocol.md)
