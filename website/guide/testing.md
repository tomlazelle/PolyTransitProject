# Testing

After this page you can unit-test code that publishes and consumes without a broker, and know when to switch to a real RabbitMQ for integration tests.

## At a glance

- **No broker for unit tests:** Python, TypeScript and Go ship an `InMemoryTransport` for events and commands.
- **No registry needed:** declare contracts as unvalidated to run without one (outbox tests are the exception: the outbox refuses unvalidated contracts).
- **Fake scheduling in every SDK:** `FakeScheduleProvider` follows the same rules as the real engines.
- **One outbox round:** `run_once()`, `runOnce()` or `RunOnce` runs a single dispatcher round from a test.
- **Gaps:** .NET ships no in-memory transport, and the in-memory transport does not support request/response.

## What you get in each language

| | .NET | Python | TypeScript | Go |
| --- | --- | --- | --- | --- |
| In-memory transport shipped | No | `InMemoryTransport` | `InMemoryTransport` | `InMemoryTransport` |
| Run without a registry | `AllowUnvalidated<T>()` | `validate=False` | `{ validate: false }` | `Unvalidated()` |
| Fake scheduling provider | `FakeScheduleProvider` | `FakeScheduleProvider` | `FakeScheduleProvider` | `FakeScheduleProvider` |
| Run one outbox round | `OutboxDispatcher` is a hosted service | `run_once()` | `runOnce()` | `RunOnce(ctx)` |

::: warning Support
.NET has no in-memory transport in the shipped packages. The test doubles in the repository's own test projects (`FakeTransport`, `FakeRegistryClient`, `FakeOutbox`) are not part of the NuGet packages. Write the three-method fake shown below, or use a real broker.
:::

## Publish and consume with the in-memory transport

The in-memory transport delivers an event to every consumer of the contract, and a command to the endpoint's handler, inside the process. It records what was published. It is a test double, not a messaging system: it never retries or parks a failing message, it only records the handler's outcome.

These tests declare the contracts as unvalidated, so they need no registry. That skips payload validation; use a real registry (below) when validation is what you are testing.

::: code-group

```csharp [.NET]
using PolyTransit.Client.Hosting;
using PolyTransit.Publishing;
using PolyTransit.Transport;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Sample.Contracts;

// a minimal fake: publish just records the message
sealed class CapturingTransport : IMessageTransport
{
    public List<OutboundTransportMessage> Sent { get; } = [];
    public Task StartAsync(CancellationToken ct) => Task.CompletedTask;
    public Task StopAsync(CancellationToken ct) => Task.CompletedTask;
    public Task PublishAsync(OutboundTransportMessage m, CancellationToken ct) { Sent.Add(m); return Task.CompletedTask; }
}

var transport = new CapturingTransport();
var builder = Host.CreateApplicationBuilder();
builder.Services.AddMessaging(o =>
{
    o.ApplicationName = "orders-test";
    o.AddPublisher<OrderSubmitted>();
    o.AllowUnvalidated<OrderSubmitted>();   // no registry needed; nothing is validated
});
builder.Services.AddSingleton<IMessageTransport>(transport);

using var host = builder.Build();
await host.StartAsync();
await host.Services.GetRequiredService<IMessagePublisher>()
    .PublishAsync(new OrderSubmitted(Guid.NewGuid(), 12.5m, DateTimeOffset.UtcNow));

Assert.Equal("orders.order-submitted", Assert.Single(transport.Sent).ContractName);
```

```python [Python]
from polytransit import InMemoryTransport, Messaging

async def test_order_is_published_and_consumed():
    transport = InMemoryTransport("orders")
    messaging = Messaging("orders", transport=transport)
    got = []

    async def on_submitted(ctx):
        got.append(ctx.payload)

    messaging.publishes("orders.order-submitted:1.0", validate=False)
    messaging.consumes("orders.order-submitted:1.0", on_submitted, validate=False)
    await messaging.start()
    try:
        message_id = await messaging.publish("orders.order-submitted", {"orderId": "o-1", "total": 12.5})
    finally:
        await messaging.stop()

    assert got == [{"orderId": "o-1", "total": 12.5}]
    assert transport.published[0].headers["x-message-id"] == str(message_id)
```

```ts [TypeScript]
import { expect, it } from "vitest";
import { InMemoryTransport, Messaging } from "polytransit";

it("publishes and consumes an order", async () => {
  const transport = new InMemoryTransport("orders");
  const messaging = new Messaging({ applicationName: "orders", transport });
  const got: unknown[] = [];

  messaging.publishes("orders.order-submitted:1.0", { validate: false });
  messaging.consumes("orders.order-submitted:1.0", (ctx) => { got.push(ctx.payload); }, { validate: false });
  await messaging.start();
  try {
    const id = await messaging.publish("orders.order-submitted", { orderId: "o-1", total: 12.5 });
    expect(transport.published[0]!.headers["x-message-id"]).toBe(id);
  } finally {
    await messaging.stop();
  }
  expect(got).toEqual([{ orderId: "o-1", total: 12.5 }]);
});
```

```go [Go]
func TestOrderIsPublishedAndConsumed(t *testing.T) {
	tr := polytransit.NewInMemoryTransport("orders")
	m, err := polytransit.New(polytransit.Config{ApplicationName: "orders", Transport: tr})
	if err != nil {
		t.Fatal(err)
	}
	got := make(chan json.RawMessage, 1)
	_ = m.Publishes("orders.order-submitted:1.0", polytransit.Unvalidated())
	_ = m.Consumes("orders.order-submitted:1.0", func(_ context.Context, msg *polytransit.Message) error {
		got <- msg.Payload
		return nil
	}, polytransit.Unvalidated())
	ctx := context.Background()
	if err := m.Start(ctx); err != nil {
		t.Fatal(err)
	}
	defer m.Stop(ctx)

	id, err := m.Publish(ctx, "orders.order-submitted", map[string]any{"orderId": "o-1", "total": 12.5})
	if err != nil {
		t.Fatal(err)
	}
	if pub := tr.Published(); len(pub) != 1 || pub[0].MessageID() != id {
		t.Fatalf("published %+v", pub)
	}
	<-got
}
```

:::

The in-memory transport behaves like the real ones for the failure cases your code should handle:

- Publishing before `start` fails as "not sent" (`TransportUnavailableError`).
- A command to an endpoint nobody serves raises `EndpointNotFoundError`.
- An event nobody consumes raises `UnroutableMessageError` (Python, TypeScript, Go). In .NET your own fake decides.
- It supports events, commands and consuming; it does not support request/response. Declaring a request raises `UnsupportedTransportCapabilityError`, so test request/response against a broker.
- Python, TypeScript and Go refuse to combine `transport` with `amqp_url` (and with the RabbitMQ-only options such as `fail_on_unroutable`), and the transport's application name must match the application name.

## Test a handler on its own

A handler is ordinary code. In .NET a consumer is a class, so call it with a `MessageContext<T>`:

```csharp
using PolyTransit.Consumers;
using PolyTransit.Contracts;

var consumer = new OrderSubmittedConsumer(NullLogger<OrderSubmittedConsumer>.Instance);
await consumer.ConsumeAsync(new MessageContext<OrderSubmitted>
{
    Message = new OrderSubmitted(Guid.NewGuid(), 12.5m, DateTimeOffset.UtcNow),
    MessageId = Guid.NewGuid(),
    Contract = new ContractIdentity("orders.order-submitted", "1.0"),
    Timestamp = DateTimeOffset.UtcNow,
    Source = "tests",
}, CancellationToken.None);
```

In Python, TypeScript and Go the handler is a function, so keep the business logic in a function you can call directly and let the thin handler decode the payload and call it. The in-memory flow above covers the wiring.

## Test with real validation

Validation is the point of contracts, so run at least one test with a real registry and the real contract. With the Compose stack from [Local environment](/getting-started/local-environment) running, point the SDK at it and drop the unvalidated flags. The repository's own SDK tests do this and read the same environment variables:

```bash
export POLYTRANSIT_AMQP_URL=amqp://guest:guest@localhost:5672/
export POLYTRANSIT_REGISTRY_URL=http://localhost:5050
```

A payload that breaks `orders.order-submitted:1.0` (for example a negative `total`) then fails with the contract validation error and is never sent. For .NET without a registry service, `samples/Sample.Scheduling` shows a small `IContractRegistryClient` that serves the schemas straight from the repository's `contracts/` directory, so validation still runs for real with no broker and no registry.

::: tip Skipped is not passed
The repository's broker-backed tests skip themselves when these variables are unset. A skipped test is not evidence, so make sure your CI sets them and fails when the broker is missing.
:::

## Test against a real broker

For integration tests, run RabbitMQ and the registry in containers and use the normal SDK configuration. From the repository root: `docker compose up -d --wait rabbitmq contract-registry`. In your own project start a `rabbitmq:3-management` container (Testcontainers works well) and point `amqp_url` / `AMQPURL` / `RabbitMq:Host` at it. Use a unique application name per test run, or purge queues between tests, so one test does not consume another's messages. Python, TypeScript and Go tests that use the broker are in `python/tests/test_integration.py`, `typescript/test/integration.test.ts` and `go/` (`*_test.go`) if you want a template.

## Test scheduling

Every SDK ships a fake scheduling provider: an in-memory state machine with the same rules as the real engines. Schedule, move time, run what is due, assert. In .NET, `FakeScheduleProvider` has a clock you control and `RunDueAsync(dispatcher)`; the `Sample.Scheduling` project runs it with no broker and no database (`dotnet run --project dotnet/samples/Sample.Scheduling`). In Python, TypeScript and Go use `create_provider("fake")`, `createProvider("fake")` or `FakeScheduleProvider`; its `begin_dispatch`, `complete_dispatch` and `fail_dispatch` methods (`beginDispatch`, `BeginDispatch`, and so on) play the backend's worker so you can test the `tooLate` races. See [Scheduling](/guide/scheduling).

## Test the outbox

The outbox needs PostgreSQL, because atomicity with your business rows is what you are testing. Use a real database (Testcontainers or the Compose `postgres` service). In Python, TypeScript and Go, `run_once()` / `runOnce()` / `RunOnce` runs one dispatcher round with an in-memory or real transport, so a test can enqueue inside a transaction, roll one back, run a round, and assert only the committed message was published. See [Transactional outbox](/guide/outbox).

## Next

- [Local environment](/getting-started/local-environment)
- [Idempotent consumers](/guide/idempotency)
- [Retries and error queues](/guide/error-handling)

## Going deeper

- [Transports and the in-memory test double](https://github.com/tomlazelle/PolyTransitProject/blob/main/docs/transports.md)
- [Transport conformance suite](https://github.com/tomlazelle/PolyTransitProject/blob/main/docs/transport-conformance.md)
