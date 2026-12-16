# Defining contracts

After this page you can write a contract, register it, and declare it in a .NET, Python, TypeScript or Go service so the SDK validates every message against it.

A contract is a JSON Schema file in version control. It is the source of truth: not a C# class, not a Python dict, not a Go struct. The SDKs load the schema from the contract registry at startup and validate with it locally.

## At a glance

- **Schema first:** a contract is a JSON Schema file in version control, the source of truth for every language.
- **Fixed identity:** the path `contracts/<domain>/<message-name>/<version>.json` defines `<name>:<version>`, and `$id` must match it.
- **Immutable versions:** a published version never changes; you add a new file instead.
- **Declared roles:** each application declares what it publishes, consumes, sends, handles, requests or answers.
- **Generated types:** `polytransit-contracts generate` writes model types for C#, Python, TypeScript and Go, and `--check` fails CI when they are stale.

## The file

The path is `contracts/<domain>/<message-name>/<version>.json`. This is the running example, `contracts/orders/order-submitted/1.0.json`:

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

Three rules tie the file to its identity:

- The identity is `<name>:<version>`, here `orders.order-submitted:1.0`. The name is lower-case dotted segments (`<domain>.<message-name>`); the version is dotted numbers such as `1.0` or `2.3.1`.
- `$id` must equal the identity the path defines, and `$schema` must be JSON Schema 2020-12.
- `format` is asserted at runtime, so `uuid` and `date-time` are checked, not just documented.

You choose the version yourself; nothing assigns one for you. A published version never changes: to change a contract you add a new file. See [Versioning and compatibility](/guide/versioning).

## Declare it in your service

You declare what each application publishes, consumes, sends or handles. That list decides which contracts the SDK fetches at startup. The same contract is used for events and commands; the declaration says which role you play.

::: code-group

```csharp [.NET]
using PolyTransit.Contracts;

// The attribute says which contract this type implements. It never goes on the wire.
[MessageContract("orders.order-submitted", Version = "1.0")]
public sealed record OrderSubmitted(Guid OrderId, decimal Total, DateTimeOffset SubmittedAt);

// Program.cs
builder.Services.AddMessaging(builder.Configuration.GetSection("Messaging"), options =>
{
    options.UseRabbitMq();
    options.AddPublisher<OrderSubmitted>();
});
```

```python [Python]
from polytransit import Messaging

m = Messaging("orders", registry_url="http://localhost:5050", amqp_url="amqp://guest:guest@localhost/")
m.publishes("orders.order-submitted:1.0")   # declared by name:version
```

```ts [TypeScript]
import { Messaging } from "polytransit";

const m = new Messaging({
  applicationName: "orders",
  registryUrl: "http://localhost:5050",
  amqpUrl: "amqp://guest:guest@localhost/",
});
m.publishes("orders.order-submitted:1.0"); // declared by name:version
```

```go [Go]
import polytransit "github.com/tomlazelle/PolyTransitProject/go"

m, _ := polytransit.New(polytransit.Config{
	ApplicationName: "orders",
	RegistryURL:     "http://localhost:5050",
	AMQPURL:         "amqp://guest:guest@localhost/",
})
_ = m.Publishes("orders.order-submitted:1.0") // declared by name:version
```

:::

In .NET the C# type carries the identity. If the type does not match the registered contract, startup fails with a message that names the contract. In Python, TypeScript and Go the payload is plain JSON (a dict, an object, a map or a struct that marshals to JSON), and the contract identity comes from the string you declare.

The role methods are:

| Role | .NET | Python | TypeScript | Go |
| --- | --- | --- | --- | --- |
| Publish an event | `AddPublisher<T>()` | `publishes(...)` | `publishes(...)` | `Publishes(...)` |
| Consume an event | `AddConsumer<T, TConsumer>()` | `consumes(...)` | `consumes(...)` | `Consumes(...)` |
| Send a command | `AddCommandSender<T>()` | `sends(...)` | `sends(...)` | `Sends(...)` |
| Handle a command | `AddCommandHandler<T, THandler>()` | `handles(...)` | `handles(...)` | `Handles(...)` |
| Ask a request | `AddRequestSender<TReq, TResp>()` | `requests(...)` | `requests(...)` | `Requests(...)` |
| Answer a request | `AddRequestHandler<TReq, TResp, THandler>()` | `responds(...)` | `responds(...)` | `Responds(...)` |

Declare everything before you start the application. Python, TypeScript and Go take the declarations before `start()` / `Start(ctx)`; in .NET they are part of `AddMessaging`.

## Register the contract first

A service never registers contracts and never creates a missing one. Registration is a pipeline step that runs before you deploy: CI lints the file, checks compatibility with the previous version, publishes it and verifies it. If a service declares a contract the registry does not hold, startup fails and names it. See [Contract lifecycle](/tooling/contract-lifecycle) and [Contract CI](/tooling/contract-ci).

On a laptop the Compose registry seeds everything under `contracts/` for you, so the examples on this site work without a pipeline. See [Local environment](/getting-started/local-environment).

To use a message before its contract exists, opt that one contract out of validation. See [Validation](/guide/validation#publishing-and-consuming-without-a-contract).

## Generate the types

Hand-writing a C# record, a Python dataclass or a Go struct that mirrors the schema invites drift. `polytransit-contracts generate` writes model types for C#, Python, TypeScript and Go from the same files, and `--check` fails CI when the generated code is stale. The generated types describe shape only; the SDK still enforces `minimum`, `pattern` and the other keywords at runtime. See [Code generation](/tooling/codegen).

## Next

- [Validation](/guide/validation): what is checked, when, and where rejected messages go.
- [Versioning and compatibility](/guide/versioning): adding `1.1` without breaking `1.0` consumers.
- [Publishing events](/guide/publishing): send your first message.

## Going deeper

- [Protocol](https://github.com/tomlazelle/PolyTransitProject/blob/main/docs/protocol.md): contract identity and the envelope.
- [Contract lifecycle ADR](https://github.com/tomlazelle/PolyTransitProject/blob/main/docs/adr/007-schema-first-contract-lifecycle.md)
