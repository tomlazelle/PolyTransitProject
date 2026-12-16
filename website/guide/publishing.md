# Publishing events

After this page you can publish an event in .NET, Python, TypeScript or Go, say precisely what a successful publish means, and handle each way a publish can fail.

An event is addressed to nobody in particular: every application that subscribed to the contract gets its own copy. To address one application, use a [command](/guide/commands).

## At a glance

- **Validated before sending:** a payload that breaks the contract never reaches the broker.
- **Fan-out:** every subscribed application gets its own copy of the event.
- **Confirmed means accepted:** the message is persistent and routed to the durable queues, not necessarily processed.
- **Typed failures:** each outcome says whether the message might exist, so you know when a retry is safe.
- **Automatic correlation:** a publish inside a handler sets `causationId` and `correlationId` for you.

## Publish an event

::: code-group

```csharp [.NET]
using PolyTransit.Client.Hosting;
using PolyTransit.Publishing;
using PolyTransit.RabbitMQ.Configuration;

builder.Services.AddMessaging(builder.Configuration.GetSection("Messaging"), options =>
{
    options.UseRabbitMq();
    options.AddPublisher<OrderSubmitted>();   // declare what this app publishes
});

app.MapPost("/orders", async (decimal total, IMessagePublisher publisher, CancellationToken ct) =>
{
    await publisher.PublishAsync(new OrderSubmitted(Guid.NewGuid(), total, DateTimeOffset.UtcNow), ct);
    return Results.Accepted();   // returned once the broker confirmed it
});
```

```python [Python]
import asyncio
from polytransit import Messaging

async def main():
    m = Messaging("orders", registry_url="http://localhost:5050", amqp_url="amqp://guest:guest@localhost/")
    m.publishes("orders.order-submitted:1.0")
    async with m:   # fetches contracts, connects, declares topology
        message_id = await m.publish("orders.order-submitted", {
            "orderId": "f779d3b7-7792-4e25-b93f-90eac0658ef4",
            "total": 125.5,
            "submittedAt": "2026-10-02T20:30:00Z",
        })
        print("confirmed", message_id)

asyncio.run(main())
```

```ts [TypeScript]
import { Messaging } from "polytransit";

const m = new Messaging({
  applicationName: "orders",
  registryUrl: "http://localhost:5050",
  amqpUrl: "amqp://guest:guest@localhost/",
});
m.publishes("orders.order-submitted:1.0");
await m.start(); // fetches contracts, connects, declares topology

const messageId = await m.publish("orders.order-submitted", {
  orderId: "f779d3b7-7792-4e25-b93f-90eac0658ef4",
  total: 125.5,
  submittedAt: "2026-10-02T20:30:00Z",
});
console.log("confirmed", messageId);
await m.stop();
```

```go [Go]
package main

import (
	"context"
	"fmt"
	"log"

	polytransit "github.com/tomlazelle/PolyTransitProject/go"
)

func main() {
	ctx := context.Background()
	m, err := polytransit.New(polytransit.Config{
		ApplicationName: "orders",
		RegistryURL:     "http://localhost:5050",
		AMQPURL:         "amqp://guest:guest@localhost/",
	})
	if err != nil {
		log.Fatal(err)
	}
	if err := m.Publishes("orders.order-submitted:1.0"); err != nil {
		log.Fatal(err)
	}
	if err := m.Start(ctx); err != nil { // fetches contracts, connects, declares topology
		log.Fatal(err)
	}
	defer m.Stop(ctx)

	id, err := m.Publish(ctx, "orders.order-submitted", map[string]any{
		"orderId": "f779d3b7-7792-4e25-b93f-90eac0658ef4", "total": 125.5, "submittedAt": "2026-10-02T20:30:00Z",
	})
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println("confirmed", id)
}
```

:::

`publish` validates the payload against the contract, wraps it in the envelope (a fresh `messageId`, the contract name and version, your application name as `source`, a UTC timestamp) and sends it persistent. The Python, TypeScript and Go calls return the new message id; the .NET call returns nothing, and the id is in the message headers a consumer sees.

## What "confirmed" means

When `publish` returns, the broker has accepted responsibility for the message: it is persistent, routed to the durable queue of every subscribed application, and survives a broker restart. It does not mean anyone has processed it. Delivery to consumers is at-least-once, and there is no exactly-once: a consumer can see the same `messageId` twice, so make consumers [idempotent](/guide/idempotency).

## When a publish fails

Every failure is typed. The type tells you whether the message might exist.

| Outcome | .NET | Python | TypeScript | Go | Might it exist? | What to do |
| --- | --- | --- | --- | --- | --- | --- |
| Accepted | returns | returns | resolves | `nil` | yes | Nothing. |
| Invalid payload | `ContractValidationException` | `ContractValidationError` | `ContractValidationError` | `*ContractValidationError` | no | Fix the payload. Retrying cannot help. |
| Not sent | `TransportUnavailableException` | `TransportUnavailableError` | `TransportUnavailableError` | `ErrTransportUnavailable` | no | Safe to retry: no duplicate risk. |
| Rejected | `PublishRejectedException` | `PublishRejectedError` | `PublishRejectedError` | `ErrPublishRejected` | no | The broker refused it (for example a full queue). Back off, retry later. |
| Unroutable | `UnroutableMessageException` | `UnroutableMessageError` | `UnroutableMessageError` | `ErrUnroutable` | dropped | Only with `fail_on_unroutable`. A deployment problem, not a retry. |
| Unknown | `PublishOutcomeUnknownException` | `PublishOutcomeUnknownError` | `PublishOutcomeUnknownError` | `ErrPublishOutcomeUnknown` | maybe | No confirm arrived. Retrying may duplicate; retry only if consumers are idempotent. |

`PublishOutcomeUnknown` derives from `TransportUnavailable` in every SDK (in Go, `errors.Is(err, ErrTransportUnavailable)` is also true for it). Catch the unknown case first if you need to tell them apart.

A timeout does not mean the message was lost. In the SDK's tests the broker is frozen, the publish times out, the broker resumes, and the message arrives anyway.

::: code-group

```csharp [.NET]
using PolyTransit.Transport;
using PolyTransit.Contracts;

try
{
    await publisher.PublishAsync(message, ct);
}
catch (ContractValidationException ex)        { /* 422: the payload is wrong */ }
catch (PublishOutcomeUnknownException)        { /* may exist: retry only if consumers deduplicate */ }
catch (TransportUnavailableException)         { /* 503: not sent, safe to retry */ }
catch (PublishRejectedException)              { /* the broker refused it */ }
```

```python [Python]
from polytransit import (ContractValidationError, PublishOutcomeUnknownError,
                         PublishRejectedError, TransportUnavailableError)

try:
    await m.publish("orders.order-submitted", payload)
except ContractValidationError:
    ...   # the payload is wrong
except PublishOutcomeUnknownError:
    ...   # may exist: retry only if consumers deduplicate
except TransportUnavailableError:
    ...   # not sent, safe to retry
except PublishRejectedError:
    ...   # the broker refused it
```

```ts [TypeScript]
import { ContractValidationError, PublishOutcomeUnknownError,
         PublishRejectedError, TransportUnavailableError } from "polytransit";

try {
  await m.publish("orders.order-submitted", payload);
} catch (err) {
  if (err instanceof ContractValidationError) { /* the payload is wrong */ }
  else if (err instanceof PublishOutcomeUnknownError) { /* may exist: retry only if consumers deduplicate */ }
  else if (err instanceof TransportUnavailableError) { /* not sent, safe to retry */ }
  else if (err instanceof PublishRejectedError) { /* the broker refused it */ }
  else throw err;
}
```

```go [Go]
_, err := m.Publish(ctx, "orders.order-submitted", payload)
var invalid *polytransit.ContractValidationError
switch {
case err == nil:
case errors.As(err, &invalid): // the payload is wrong
case errors.Is(err, polytransit.ErrPublishOutcomeUnknown): // may exist: retry only if consumers deduplicate
case errors.Is(err, polytransit.ErrTransportUnavailable): // not sent, safe to retry
case errors.Is(err, polytransit.ErrPublishRejected): // the broker refused it
default:
	return err
}
```

:::

While the connection is down, a publish fails at once as *not sent*; it is not buffered. A publish in flight when the connection dies fails at once as *unknown*, without waiting out the confirm timeout. Recovery of the connection, topology and consumers is automatic; retrying a failed publish is your decision.

Cancelling (a .NET `CancellationToken`, a TypeScript `AbortSignal`, a Go `context`) before the send means not sent. Cancelling while waiting for the confirm means unknown.

### Settings

| | .NET (`UseRabbitMq(r => ...)`) | Python (`Messaging(...)`) | TypeScript (`new Messaging({...})`) | Go (`polytransit.Config{...}`) |
| --- | --- | --- | --- | --- |
| Confirm timeout (default 30 s) | `ConfirmTimeout` | `confirm_timeout` (seconds) | `confirmTimeoutMs` | `ConfirmTimeout` |
| Fail on unroutable (default off) | `FailOnUnroutable` | `fail_on_unroutable` | `failOnUnroutable` | `FailOnUnroutable` |

### Unroutable events

With publish/subscribe, publishing while nobody is subscribed yet is normal, so by default the publish succeeds and the broker drops the message. If your system needs to know, turn on `fail_on_unroutable` and the publish fails with the *unroutable* type. The message was confirmed and then dropped: nothing is on any queue.

## Correlation, causation and the message id

Each message carries a `messageId`, and optionally a `correlationId` (the business workflow it belongs to) and a `causationId` (the message that caused it). All three travel in the envelope and in the `x-message-id`, `x-correlation-id` and `x-causation-id` headers.

You rarely set them. When you publish inside a handler, the SDK sets `causationId` to the id of the message being handled, and `correlationId` to that message's correlation id (or its own id if it had none). The first handler in a chain therefore starts the workflow and every later hop inherits it. Outside a handler both are unset unless you pass them:

::: code-group

```csharp [.NET]
await publisher.PublishAsync(message, new PublishOptions { CorrelationId = "order-1234" }, ct);
```

```python [Python]
await m.publish("orders.order-submitted", payload, correlation_id="order-1234")
```

```ts [TypeScript]
await m.publish("orders.order-submitted", payload, { correlationId: "order-1234" });
```

```go [Go]
_, err := m.Publish(ctx, "orders.order-submitted", payload, polytransit.WithCorrelationID("order-1234"))
```

:::

A publish from a detached task that does not inherit the handler's context gets no automatic values; pass them explicitly. A retried message keeps its `messageId`, correlation and causation. Two separate publishes of the same business event have different `messageId`s, so deduplicate on a business key (the order id plus the event type) rather than on `messageId` alone.

Tracing is separate: with OpenTelemetry present, the SDKs emit publish spans and carry the W3C `traceparent` header across services and languages. See [Observability](/guide/observability).

## When the database and the message must change together

`publish` only knows about the broker. If you write to a database and then publish, a crash between the two loses the message. The [transactional outbox](/guide/outbox) writes the message in the same transaction as the change and publishes it afterwards.

## Next

- [Consuming events](/guide/consuming)
- [Transactional outbox](/guide/outbox)
- [Delivery guarantees](/guide/delivery-guarantees)

## Going deeper

- [Delivery semantics](https://github.com/tomlazelle/PolyTransitProject/blob/main/docs/delivery-semantics.md): the full outcome table and the at-least-once matrix.
- [Protocol](https://github.com/tomlazelle/PolyTransitProject/blob/main/docs/protocol.md): the envelope and headers.
