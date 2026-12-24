# What is PolyTransit?

After this page you can decide whether PolyTransit fits your system, and you know which SDK, broker and documentation to start with.

PolyTransit is a messaging framework for services written in different languages. You describe each message once as a JSON Schema
**contract**, and the .NET, Python, TypeScript and Go SDKs publish, validate and consume it over one wire protocol. The developer
experience is modelled on MassTransit (declare what you publish and consume, get retries and error queues for free), but nothing on the
wire is tied to .NET.

![PolyTransit data flow. The canonical JSON Schema files in the contracts folder are registered in the Contract Registry. At startup the producer and the consumer each fetch their contracts from the registry once. The producer validates a message locally and publishes it to a fan-out exchange, which routes a copy to each application's queue. The consumer takes it from the queue, validates it locally again, and hands only valid messages to your handler; an invalid one is parked in the queue's _invalid queue with its body kept and the reason attached.](/diagrams/what-is-polytransit.svg)

The diagram is drawn in draw.io: the editable source is [`what-is-polytransit.drawio`](https://github.com/tomlazelle/PolyTransitProject/blob/main/website/public/diagrams/what-is-polytransit.drawio).

## Why it exists

- **One schema, every language.** The contract is a JSON Schema file, not a class. A C# record, a Python dict, a TypeScript object and a
  Go struct all validate against the same file, so a .NET service and a Go service cannot disagree about the shape of an order.
- **Bad messages stop at the edge.** A payload that breaks its contract is refused before it is sent, and again before your handler
  runs. An invalid inbound message is parked in `<queue>._invalid` with the reason attached.
- **Honest delivery semantics.** Publishing is at-least-once, never exactly-once. A publish that is not confirmed is reported as
  *not sent*, *rejected* or *outcome unknown*, never as success. See [Delivery guarantees](/guide/delivery-guarantees).
- **No per-message registry call.** Services read contracts from the registry once at startup and validate locally. The registry is a service you run alongside your broker, not part of an SDK package: see [what you also need to run](/getting-started/installation#what-you-also-need-to-run).

## Who it is for

Teams that run services in more than one language against the same broker and want a shared, reviewed definition of every message. If
you only ever run .NET, PolyTransit still works, but see [How it compares](/introduction/comparison) first: MassTransit has far more
features there.

## The four SDKs

| SDK | Requirement | Status |
| --- | --- | --- |
| .NET (reference implementation) | .NET 10 | alpha |
| Python | 3.11+ | alpha |
| TypeScript | Node 20+ | alpha |
| Go | Go 1.26+ | alpha |

All four pass the same conformance suite and are tested against each other in a 4 x 4 interop matrix. They are **not** at feature
parity: .NET has the most features. The [feature matrix](/reference/feature-matrix) is the authoritative per-SDK list, and every page in
this site calls out gaps where they matter.

## Supported brokers

| Broker | .NET | Python | TypeScript | Go |
| --- | --- | --- | --- | --- |
| RabbitMQ | yes | yes | yes | yes |
| Azure Service Bus (events and commands) | yes | optional extra | optional peer | optional module |
| AWS SNS/SQS (events and commands) | yes | optional extra | optional peers | optional module |

Each broker lives in its own package so you only install what you use. The cloud adapters are verified against the Azure Service Bus
emulator and LocalStack, and the opt-in live-cloud tests have run against real Azure and AWS accounts for every SDK; the
[feature matrix](/reference/feature-matrix) and `docs/live-cloud.md` record which features each run covered. See [Transports](/transports/overview).

## Status

Everything is **alpha** (`0.1.0-alpha.4`). Expect breaking changes, and read [Changelog](/reference/changelog) before upgrading. Not
planned: sagas, and SDKs for further languages beyond the four.

## Two documentation sets

This site is for people who **use** PolyTransit: task-first guides with code in all four languages. The `docs/` folder in the repository
is the **implementation** set: the wire protocol, per-transport mappings and conformance rules, written for
people who build or change PolyTransit or who write an SDK in another language. Pages here link to it under "Going deeper". See
[Implementation documentation](/reference/implementation) for the full map.

## Next

- [Core concepts](/introduction/concepts)
- [Installation](/getting-started/installation)
- [Quickstart](/getting-started/quickstart)

## Going deeper

- [Wire protocol](https://github.com/tomlazelle/PolyTransitProject/blob/main/docs/protocol.md)
- [SDK feature parity](https://github.com/tomlazelle/PolyTransitProject/blob/main/docs/feature-matrix.md)
