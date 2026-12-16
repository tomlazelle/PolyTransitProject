# Commands

After this page you can send a command to one named endpoint and handle it in .NET, Python, TypeScript or Go, and you can decide whether a message should be a command or an event.

An event is published to whoever subscribed. A command is sent to one logical endpoint, the name of the receiving application, and exactly one worker of that application handles it. Both use the same contracts, envelope, validation, retry, error queues and tracing.

## At a glance

- **One named receiver:** a command goes to one endpoint, the name of the receiving application, and exactly one worker of it handles it.
- **Same machinery as events:** contracts, envelope, validation, retry, error queues and tracing are shared.
- **No silent loss:** a command to an endpoint nobody has started always raises an endpoint-not-found error.
- **Confirmed send:** `send` validates locally and returns once the broker has the command, not when it is handled.
- **Native on every transport:** RabbitMQ, Azure Service Bus and AWS SNS/SQS in .NET, Python, TypeScript and Go.

## Send a command

The example uses `orders.cancel-order:1.0` (`orderId` uuid, `reason` string of 1 to 200 characters). The sender targets the endpoint `order-service`.

::: code-group

```csharp [.NET]
using PolyTransit.Publishing;
using PolyTransit.Transport;

// Program.cs
options.UseRabbitMq();
options.AddCommandSender<CancelOrderCommand>();

// where you send
try
{
    await sender.SendAsync("order-service", new CancelOrderCommand(orderId, "changed my mind"), ct);
}
catch (EndpointNotFoundException ex)
{
    // nobody has ever started "order-service": nothing was delivered
}
```

```python [Python]
from polytransit import EndpointNotFoundError

m.sends("orders.cancel-order:1.0")
# after start:
try:
    message_id = await m.send("orders.cancel-order", "order-service",
                              {"orderId": "f779d3b7-7792-4e25-b93f-90eac0658ef4", "reason": "changed my mind"})
except EndpointNotFoundError as ex:
    print("no such endpoint:", ex.endpoint)
```

```ts [TypeScript]
import { EndpointNotFoundError } from "polytransit";

m.sends("orders.cancel-order:1.0");
// after start:
try {
  const messageId = await m.send("orders.cancel-order", "order-service", {
    orderId: "f779d3b7-7792-4e25-b93f-90eac0658ef4", reason: "changed my mind",
  });
} catch (err) {
  if (err instanceof EndpointNotFoundError) console.error("no such endpoint:", err.endpoint);
  else throw err;
}
```

```go [Go]
_ = m.Sends("orders.cancel-order:1.0")
// after Start:
id, err := m.Send(ctx, "orders.cancel-order", "order-service", map[string]any{
	"orderId": "f779d3b7-7792-4e25-b93f-90eac0658ef4", "reason": "changed my mind",
})
if errors.Is(err, polytransit.ErrEndpointNotFound) {
	// nobody has ever started "order-service": nothing was delivered
}
```

:::

`send` validates the payload locally, then publishes persistent, confirmed and mandatory. It returns once the broker has the command, not when it has been handled. The message carries two extra headers, `x-message-kind: command` and `x-endpoint`.

## Handle a command

Register a handler in the application that owns the endpoint. Its application name is the endpoint name.

::: code-group

```csharp [.NET]
using PolyTransit.Consumers;

public sealed class CancelOrderHandler(ILogger<CancelOrderHandler> logger) : IMessageConsumer<CancelOrderCommand>
{
    public Task ConsumeAsync(MessageContext<CancelOrderCommand> context, CancellationToken ct)
    {
        logger.LogInformation("Cancel {OrderId} ({MessageId}) from {Source}",
            context.Message.OrderId, context.MessageId, context.Source);
        return Task.CompletedTask;
    }
}

// Program.cs, application name "order-service"
options.UseRabbitMq();
options.AddCommandHandler<CancelOrderCommand, CancelOrderHandler>();
```

```python [Python]
async def on_cancel(ctx):
    print("cancel", ctx.payload["orderId"], ctx.payload["reason"], "from", ctx.source)

m = Messaging("order-service", registry_url=..., amqp_url=...)
m.handles("orders.cancel-order:1.0", on_cancel)
```

```ts [TypeScript]
const m = new Messaging({ applicationName: "order-service", registryUrl, amqpUrl });
m.handles("orders.cancel-order:1.0", async (ctx) => {
  console.log("cancel", ctx.payload.orderId, ctx.payload.reason, "from", ctx.source);
});
```

```go [Go]
m, _ := polytransit.New(polytransit.Config{ApplicationName: "order-service", RegistryURL: registry, AMQPURL: amqp})
_ = m.Handles("orders.cancel-order:1.0", func(ctx context.Context, msg *polytransit.Message) error {
	var cmd struct {
		OrderID string `json:"orderId"`
		Reason  string `json:"reason"`
	}
	if err := msg.Decode(&cmd); err != nil {
		return err
	}
	fmt.Println("cancel", cmd.OrderID, cmd.Reason, "from", msg.Source)
	return nil
})
```

:::

At startup the SDK declares the command queue and its retry, error and invalid queues and consumes from the command queue. It never binds a command handler to the event exchange. The handler context and the failure rules are the same as for an event consumer: see [Consuming events](/guide/consuming) and [Retries and error queues](/guide/error-handling).

Run as many workers as you like under the same application name; each command goes to one of them.

## When the endpoint does not exist

A command to an endpoint nobody has ever started is **always an error**: `EndpointNotFoundException` (.NET), `EndpointNotFoundError` (Python and TypeScript), `ErrEndpointNotFound` (Go). It is a kind of *unroutable*, and nothing was delivered. Unlike an event with no subscriber, it never vanishes silently. The usual fix is to start the receiving application or correct the endpoint name; retrying will not help.

In .NET `EndpointNotFoundException` derives from `UnroutableMessageException`, so catch it first if you also catch the base type. In Go, `errors.Is(err, ErrUnroutable)` is also true for it.

A queue exists once some worker of the endpoint has started and declared it. A sender never creates the queue; on the cloud transports the receiving application creates or verifies it.

## Command or event?

| | Event | Command |
| --- | --- | --- |
| Meaning | "This happened" | "Do this" |
| Addressed to | Whoever subscribed | One application, by name |
| Who processes it | Every subscribing application, once each | One worker of one application |
| Sender knows the receiver | No | Yes |
| Nobody there | Dropped (error only with `fail_on_unroutable`) | Always `EndpointNotFound` |

Use an event when the publisher should not know or care who reacts, and new consumers should be able to join without touching it. Use a command when you want one specific application to act and want to know at send time that it exists. Never turn a command into an event to get around a missing endpoint: fix the deployment.

If you need an answer, see [Request and response](/guide/request-response). To deliver a command later, see [Scheduling](/guide/scheduling).

## Endpoint names

An endpoint name is 1 to 128 characters of ASCII letters, digits, `.`, `_` and `-`, starting with a letter or digit. It may not start with `amq.` (RabbitMQ reserves that prefix). The command queue is `<endpoint>.<contract-name>._command`; because both parts may contain dots, `a.b` with contract `c.d` and `a` with contract `b.c.d` would share a queue. Avoid dotted endpoint names that are prefixes of one another.

## Other transports

| | RabbitMQ | Azure Service Bus | AWS SNS/SQS |
| --- | --- | --- | --- |
| Command destination | `<endpoint>.<contract>._command` | queue `<endpoint>/<contract>._command` | SQS queue `<prefix><endpoint>__<contract>__cmd` (no SNS) |
| Missing endpoint | `EndpointNotFound` | `EndpointNotFound`; a sender never creates the queue | `EndpointNotFound`; a sender never creates the queue |

Commands are native on all three transports in all four languages. See [Transports](/transports/overview).

::: warning Support
Commands are `native` for .NET, Python, TypeScript and Go on RabbitMQ, Azure Service Bus and AWS SNS/SQS in `docs/feature-matrix.json`. Request/response is not available on the cloud transports; see [Request and response](/guide/request-response).
:::

## Next

- [Request and response](/guide/request-response)
- [Retries and error queues](/guide/error-handling)
- [Scheduling](/guide/scheduling)

## Going deeper

- [Commands](https://github.com/tomlazelle/PolyTransitProject/blob/main/docs/commands.md): addressing vectors and the .NET API notes.
- [ADR 002: command routing](https://github.com/tomlazelle/PolyTransitProject/blob/main/docs/adr/002-command-routing.md)
