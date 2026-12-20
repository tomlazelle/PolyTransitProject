# Feature matrix

You can check, before you pick a language and a transport, which features each SDK really ships. This is a condensed view of `docs/feature-matrix.json`, which is the source of truth; the full matrix with every source file and test link is on [GitHub](https://github.com/tomlazelle/PolyTransitProject/blob/main/docs/feature-matrix.md).

## Legend

| Word | Meaning |
| --- | --- |
| native | Implemented in the SDK, including its in-process providers |
| partial | Implemented with a limit, explained in the note |
| none | No shipped SDK path. The call fails with an unsupported-capability error |

Be careful how you read it. Each cell describes the shipped SDK path for that transport, not protocol compatibility. Source and test links show coverage, not execution results. The cloud adapters are tested against the Service Bus emulator and LocalStack. **Azure Service Bus and AWS SNS/SQS each have a recorded real-cloud run for all four SDKs** (events and commands, plus the outbox identity in .NET; `real_cloud: passed`). The runs cover events, commands, the inbox and the outbox (retry, poison and redelivery identity included); the paused-broker scenarios have no real run, because a cloud cannot be paused. In the generated matrix a cell ends with `live YYYY-MM-DD` only when a recorded run exercised that feature on that transport; no marker means no real-cloud run. Each run also records its commit and cleanup result.

## Messaging

| Feature | Transport | .NET | Python | TypeScript | Go |
| --- | --- | --- | --- | --- | --- |
| Events (publish and subscribe) | RabbitMQ | native | native | native | native |
| Events (publish and subscribe) | Azure Service Bus | native | native | native | native |
| Events (publish and subscribe) | AWS SNS/SQS | native | native | native | native |
| Commands | RabbitMQ | native | native | native | native |
| Commands | Azure Service Bus | native | native | native | native |
| Commands | AWS SNS/SQS | native | native | native | native |
| Request and response | RabbitMQ | native | native | native | native |
| Request and response | Azure Service Bus | native | none | none | none |
| Request and response | AWS SNS/SQS | native | none | none | none |

## Contracts

| Feature | Transport | .NET | Python | TypeScript | Go |
| --- | --- | --- | --- | --- | --- |
| Local schema validation | RabbitMQ | native | native | native | native |
| Local schema validation | Azure Service Bus | native | native | native | native |
| Local schema validation | AWS SNS/SQS | native | native | native | native |
| Contract refresh | RabbitMQ | native | native | native | native (1) |
| Contract refresh | Azure Service Bus | native | none | none | none |
| Contract refresh | AWS SNS/SQS | native | none | none | none |
| Registry notifications | RabbitMQ | native | native | native | native |
| Registry notifications | Azure Service Bus | native | native | native | none |
| Registry notifications | AWS SNS/SQS | native | native | native | none |
| Code generation | Any transport | native (3) | native (3) | native (3) | native (3) |

## Reliability

| Feature | Transport | .NET | Python | TypeScript | Go |
| --- | --- | --- | --- | --- | --- |
| Inbox (duplicate suppression) | RabbitMQ | native | native | native | native |
| Inbox (duplicate suppression) | Azure Service Bus | native | native | native | native |
| Inbox (duplicate suppression) | AWS SNS/SQS | native | native | native | native |
| Transactional outbox | RabbitMQ | native | native | native | native |
| Transactional outbox | Azure Service Bus | native | native | native | native |
| Transactional outbox | AWS SNS/SQS | native | native | native | native |
| Scheduling | RabbitMQ | native | partial (2) | partial (2) | partial (2) |
| Scheduling | Azure Service Bus | native | partial (2) | partial (2) | partial (2) |
| Scheduling | AWS SNS/SQS | native | partial (2) | partial (2) | partial (2) |

## Operations

| Feature | Transport | .NET | Python | TypeScript | Go |
| --- | --- | --- | --- | --- | --- |
| Failed-message admin (inspect, replay) | RabbitMQ | native | native | native | native |
| Failed-message admin (inspect, count, replay) | Azure Service Bus | native (library) | native (library) | native (library) | none |
| Failed-message admin (inspect, count, replay) | AWS SNS/SQS | native (library) | native (library) | native (library) | none |

## Notes

1. **Go contract refresh.** Go supports manual refresh but not accepted versions or the periodic refresh timer. .NET, Python and TypeScript have version policies and periodic refresh as well.
2. **Scheduling through the gateway.** Python, TypeScript and Go schedule through the shipped .NET scheduling gateway, which dispatches to one broker per deployment (RabbitMQ, Azure Service Bus or AWS SNS/SQS, set with `Gateway__Transport`). They have no native durable scheduling engine, and the gateway is not an outbox substitute because it does not join your business transaction. .NET has native in-process providers that dispatch through the neutral transport. The cloud results are tested against the Service Bus emulator and LocalStack; none establishes cloud end-to-end verification, and scheduling is not broker-native delayed delivery.
3. **Code generation** is shared tooling: the .NET `polytransit-contracts` tool generates models for all four languages from your schemas, independently of the transport. It supports a small subset of JSON Schema and refuses the rest. See [Code generation](/tooling/codegen).

## What is not in the table

- **Request and response** works on every transport in all four SDKs. **Registry notifications** work on RabbitMQ in every SDK and on Azure and AWS in .NET, Python and TypeScript (not yet Go). **Failed-message admin** on the clouds is a library in all four SDKs (inspect, count and replay; no `polytransit-admin` command and no purge). See [Inspecting and replaying failures](/operations/replay).
- **Outbox.** All four SDKs have a transactional outbox over PostgreSQL that shares one table and dispatches events and commands through any transport that supports them. .NET also has SQL Server, MongoDB and RavenDB stores. The Python, TypeScript and Go outboxes are PostgreSQL only, write no ordering keys and have no automatic poison replay. The TypeScript and Go outboxes have not yet been run against the .NET writer and worker samples; Python's has. The standalone .NET outbox dispatcher has not been run against the Python, TypeScript or Go cloud adapters. See [Transactional outbox](/guide/outbox).
- **Inbox.** It is opt-in, with in-memory and PostgreSQL stores. Duplicate suppression does not mean exactly-once external side effects. See [Idempotent consumers](/guide/idempotency).
- **AWS** supports Standard topics and queues, not FIFO.
- **Go cloud adapters** are separate modules, tagged with the core at each release; no release has been cut yet, so `go get` does not resolve them until the first one.

## Next

- [Choosing a transport](/transports/overview)
- [Delivery guarantees](/guide/delivery-guarantees)
- [Implementation documentation](/reference/implementation)

## Going deeper

- [Full feature matrix](https://github.com/tomlazelle/PolyTransitProject/blob/main/docs/feature-matrix.md)
- [Machine-readable matrix](https://github.com/tomlazelle/PolyTransitProject/blob/main/docs/feature-matrix.json)
- [Real-cloud evidence rules](https://github.com/tomlazelle/PolyTransitProject/blob/main/docs/live-cloud.md)
