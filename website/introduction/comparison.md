# How it compares

After this page you can judge when PolyTransit is the right tool and when MassTransit or a raw broker client is. This page states only what the repository supports; it is not a feature-by-feature scorecard.

## PolyTransit and MassTransit

MassTransit is an established .NET messaging framework. Rows marked "not described here" are outside what this repository documents; check MassTransit's own docs. PolyTransit borrows its developer experience (declare what you publish and consume,
automatic retries, error queues) but changes where the source of truth lives.

| | MassTransit | PolyTransit |
| --- | --- | --- |
| Languages | .NET | .NET, Python, TypeScript, Go |
| Message definition | a .NET type is the contract | a JSON Schema file is the contract; a C# type only *implements* it |
| Cross-language wire format | not a goal | the point: one documented protocol, one conformance suite |
| Validation | not described here | against the schema, locally, before publish and before your handler |
| Contract governance | not described here | registry, compatibility checks, CI tooling, change notifications |
| Maturity | see its own documentation | alpha (`0.1.0-alpha.3`) |

What PolyTransit does **not** do:

- **Sagas and state machines.** Not planned.
- **Broad .NET feature depth.** PolyTransit's .NET SDK is alpha and does not claim MassTransit's breadth; compare feature lists before you choose.
- **Exactly-once delivery.** Publishing and consuming are at-least-once; consumers deduplicate on the message id (an optional inbox helps).
- **Every transport in every language.** Python, TypeScript and Go speak RabbitMQ and have optional Azure Service Bus and AWS SNS/SQS
  adapters. Events, commands, request/response, registry notifications and failed-message admin work on all three transports in all four SDKs; broker-native scheduling is .NET only (the others schedule through the gateway). See the [feature matrix](/reference/feature-matrix).
- **Replace your broker's features.** The `polytransit-admin` command is RabbitMQ-only; on Azure and AWS inspect, count and replay are a library in every SDK, with no purge.

Choose MassTransit when everything is .NET and you need its breadth. Choose PolyTransit when services in several languages must agree on
message shapes, and a schema-first workflow with a registry is what you want.

## PolyTransit and raw broker clients

Using `amqplib`, `aio-pika`, `RabbitMQ.Client` or `amqp091-go` directly gives you full control and no extra dependency. You then own, in every service and every language:

- the message envelope and the headers
- JSON Schema validation, and what to do with an invalid message
- delayed retry topology and the error queue
- publisher confirms, and telling *not sent* from *unknown outcome*
- queue naming so applications do not collide

PolyTransit packages those decisions once, identically in four languages, and tests them against each other. The cost is a registry to
run and a contract workflow to adopt, and a wire format you do not control. If you have one service, one language and a handful of
queues, a raw client is a reasonable choice.

## Next

- [Core concepts](/introduction/concepts)
- [Quickstart](/getting-started/quickstart)
- [Feature matrix](/reference/feature-matrix)

## Going deeper

- [SDK feature parity](https://github.com/tomlazelle/PolyTransitProject/blob/main/docs/feature-matrix.md)
- [Roadmap](https://github.com/tomlazelle/PolyTransitProject/blob/main/docs/ROADMAP.md)
