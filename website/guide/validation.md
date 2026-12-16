# Validation

After this page you know exactly when PolyTransit validates a message, what you see when validation fails, where invalid inbound messages go, and how to opt out for one contract.

Validation is always local. At startup each SDK downloads the exact contract versions it declares and compiles their schemas. After that no message causes a registry request, and the registry being down does not stop a running service.

## At a glance

- **Always local:** schemas are compiled at startup, and no message causes a registry request afterwards.
- **Checked both ways:** payloads are validated on publish and again before your handler runs.
- **Invalid messages parked:** they are copied to `<application>.<contract-name>._invalid` with `x-invalid-*` diagnostics and are not retried.
- **Strict start:** a declared contract missing from the registry stops startup and names the contract.
- **Per-contract opt-out:** prototypes can skip validation for one contract; Go on Azure Service Bus and AWS SNS/SQS is listed as unsupported.

## On publish: the payload is checked before anything is sent

A payload that breaks the contract never reaches the broker. The call fails with a typed error that lists each problem with a JSON path:

::: code-group

```csharp [.NET]
using PolyTransit.Contracts;
using PolyTransit.Publishing;

try
{
    await publisher.PublishAsync(new OrderSubmitted(Guid.NewGuid(), -5m, DateTimeOffset.UtcNow), ct);
}
catch (ContractValidationException ex)
{
    // ex.Contract is "orders.order-submitted:1.0"
    foreach (var e in ex.Errors) Console.WriteLine($"{e.Path}: {e.Message}");
}
```

```python [Python]
from polytransit import ContractValidationError

try:
    await m.publish("orders.order-submitted", {
        "orderId": "f779d3b7-7792-4e25-b93f-90eac0658ef4", "total": -5,
        "submittedAt": "2026-10-02T20:30:00Z"})
except ContractValidationError as ex:
    print(ex.contract)
    for e in ex.errors:
        print(e.path, e.message)
```

```ts [TypeScript]
import { ContractValidationError } from "polytransit";

try {
  await m.publish("orders.order-submitted", {
    orderId: "f779d3b7-7792-4e25-b93f-90eac0658ef4", total: -5, submittedAt: "2026-10-02T20:30:00Z",
  });
} catch (err) {
  if (err instanceof ContractValidationError) {
    console.log(err.contract);
    for (const e of err.errors) console.log(e.path, e.message);
  } else throw err;
}
```

```go [Go]
import (
	"errors"
	"fmt"

	polytransit "github.com/tomlazelle/PolyTransitProject/go"
)

_, err := m.Publish(ctx, "orders.order-submitted", map[string]any{
	"orderId": "f779d3b7-7792-4e25-b93f-90eac0658ef4", "total": -5, "submittedAt": "2026-10-02T20:30:00Z",
})
var invalid *polytransit.ContractValidationError
if errors.As(err, &invalid) {
	fmt.Println(invalid.Contract)
	for _, e := range invalid.Errors {
		fmt.Println(e.Path, e.Message)
	}
}
```

:::

This is a programming error, not a transient one: retrying the same payload fails the same way. In a web handler, map it to a 422. Commands (`send`) and requests are validated the same way.

## On receipt: the payload is checked before your handler runs

Every inbound message is checked before your code sees it. A message is invalid when any of these is true:

- the transport headers or the envelope are malformed, or the protocol version is not `1`;
- the contract it names is not loaded in this application (an unknown contract, or a version you did not declare or accept);
- the payload does not satisfy the schema;
- the payload cannot be deserialized.

Your handler is not called for an invalid message and the message is not retried. It is copied to the invalid queue `<application>.<contract-name>._invalid` and the original is acknowledged, so a poison message cannot loop. The copy keeps its original headers and adds:

| Header | Content |
| --- | --- |
| `x-invalid-reason` | Human-readable reason |
| `x-invalid-errors` | JSON array of `{ "path": "$.orderId", "message": "..." }` |
| `x-invalid-timestamp` | When it was rejected (UTC, ISO 8601) |
| `x-invalid-consumer` | The consuming application's name |

On the cloud adapters the same diagnostics travel as message properties on the dead-letter or parking-queue copy. See [Retries and error queues](/guide/error-handling) for how a handler can send a message there on purpose, and [Inspecting and replaying failures](/operations/replay) for what to do with what lands there.

## At startup: an unregistered contract is fatal

If a declared contract is missing from the registry, malformed, or the registry is unreachable, startup fails and names the contract. Nothing is published or consumed with a guess.

::: code-group

```csharp [.NET]
// The host fails to start with MessagingInitializationException; the message names the
// contract, for example: "Required contract was not found. Contract: orders.never-registered:1.0"
await builder.Build().RunAsync();
```

```python [Python]
from polytransit import StartupError

try:
    async with m:   # fetches contracts, connects, declares topology
        ...
except StartupError as ex:
    print(ex)       # names the missing contract
```

```ts [TypeScript]
import { StartupError } from "polytransit";

try {
  await m.start();
} catch (err) {
  if (err instanceof StartupError) console.error(err.message); // names the missing contract
  else throw err;
}
```

```go [Go]
var startup *polytransit.StartupError
if err := m.Start(ctx); errors.As(err, &startup) {
	fmt.Println(startup.Message) // names the missing contract
}
```

:::

To wait for a slow registry or broker during boot (for example while containers start), set a startup retry window: `StartupRetryTimeout` (.NET), `startup_retry_timeout` (Python, seconds), `startupRetryTimeoutMs` (TypeScript), `StartupRetryTimeout` (Go). Only unreachable dependencies are retried; a missing or invalid contract fails at once.

## Publishing and consuming without a contract

For a prototype, or while a contract is not registered yet, opt out per contract. Nothing is fetched from the registry, nothing is validated on publish or receipt (the payload must still be JSON in the standard envelope), a warning is logged at startup, and the registry URL becomes optional if every contract opts out.

::: code-group

```csharp [.NET]
options.AddPublisher<Note>()
       .AddConsumer<Note, NoteConsumer>()
       .AllowUnvalidated<Note>();
```

```python [Python]
m.publishes("scratch.note:1.0", validate=False)
m.consumes("scratch.note:1.0", on_note, validate=False)
```

```ts [TypeScript]
m.publishes("scratch.note:1.0", { validate: false });
m.consumes("scratch.note:1.0", onNote, { validate: false });
```

```go [Go]
_ = m.Publishes("scratch.note:1.0", polytransit.Unvalidated())
_ = m.Consumes("scratch.note:1.0", onNote, polytransit.Unvalidated())
```

:::

Unvalidated contracts cannot use [accepted versions](/guide/versioning#consuming-more-than-one-version) or contract refresh, because there is no registry version to load. A contract declared both ways in one application is validated. The default stays strict: leave the opt-out out and registration is required.

::: warning Support
Validation is native in all four SDKs on RabbitMQ and in .NET, Python and TypeScript on the cloud adapters. `docs/feature-matrix.json` lists validation as `unsupported` for Go on Azure Service Bus and AWS SNS/SQS; its evidence note is the general cloud-parity caveat, and the Go cloud adapters run the same core pipeline. Treat the matrix as the source of truth for what is claimed and tested. See the [feature matrix](/reference/feature-matrix).
:::

## What validation does not cover

The checker is JSON Schema 2020-12 with `format` asserted. It cannot know your business rules (is this order id real? is this customer allowed?). Check those in your handler. It also validates shape only: two services can agree on a contract and still disagree on what a field means, which is what contract review and [versioning](/guide/versioning) are for.

## Next

- [Versioning and compatibility](/guide/versioning)
- [Retries and error queues](/guide/error-handling)
- [Inspecting and replaying failures](/operations/replay)

## Going deeper

- [Protocol, consumer pipeline](https://github.com/tomlazelle/PolyTransitProject/blob/main/docs/protocol.md)
- [Registry security](https://github.com/tomlazelle/PolyTransitProject/blob/main/docs/registry-security.md): tokens for a secured registry.
