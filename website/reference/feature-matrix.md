# Feature matrix

You can check, before you pick a language and a transport, which features each SDK really ships. This is a condensed view of `docs/feature-matrix.json`, which is the source of truth; the full matrix with every source file and test link is on [GitHub](https://github.com/tomlazelle/PolyTransitProject/blob/main/docs/feature-matrix.md).

## Legend

| Word | Meaning |
| --- | --- |
| native | Implemented in the SDK, including its in-process providers |
| gateway | Works only through the scheduling gateway service, not in the SDK process |
| shared tooling | Provided by the .NET `polytransit-contracts` tool for every language, independently of the transport |
| none | No shipped SDK path. The call fails with an unsupported-capability error |

Be careful how you read it. Each cell describes the shipped SDK path for that transport, not protocol compatibility. Source and test links show coverage, not execution results. The cloud adapters are tested against the Service Bus emulator and LocalStack. **Azure Service Bus and AWS SNS/SQS each have recorded real-cloud runs for all four SDKs** (`real_cloud: passed`). The runs recorded so far cover events, commands, request and response, the inbox, the outbox (retry, poison and redelivery identity included), registry notifications and the failed-message admins; the paused-broker scenarios have no real run, because a cloud cannot be paused. In the [generated matrix](https://github.com/tomlazelle/PolyTransitProject/blob/main/docs/feature-matrix.md) a cell ends with `live YYYY-MM-DD` only when a recorded run exercised that feature on that transport; no marker means no real-cloud run. Each run also records its commit and cleanup result.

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
| Request and response | Azure Service Bus | native | native | native | native |
| Request and response | AWS SNS/SQS | native | native | native | native |

## Contracts

| Feature | Transport | .NET | Python | TypeScript | Go |
| --- | --- | --- | --- | --- | --- |
| Local schema validation | RabbitMQ | native | native | native | native |
| Local schema validation | Azure Service Bus | native | native | native | native |
| Local schema validation | AWS SNS/SQS | native | native | native | native |
| Contract refresh | RabbitMQ | native | native | native | native |
| Contract refresh | Azure Service Bus | native | native | native | native |
| Contract refresh | AWS SNS/SQS | native | native | native | native |
| Registry notifications | RabbitMQ | native | native | native | native |
| Registry notifications | Azure Service Bus | native | native | native | native |
| Registry notifications | AWS SNS/SQS | native | native | native | native |
| Code generation | Any transport | shared tooling (2) | shared tooling (2) | shared tooling (2) | shared tooling (2) |

## Reliability

| Feature | Transport | .NET | Python | TypeScript | Go |
| --- | --- | --- | --- | --- | --- |
| Inbox (duplicate suppression) | RabbitMQ | native | native | native | native |
| Inbox (duplicate suppression) | Azure Service Bus | native | native | native | native |
| Inbox (duplicate suppression) | AWS SNS/SQS | native | native | native | native |
| Transactional outbox | RabbitMQ | native | native | native | native |
| Transactional outbox | Azure Service Bus | native | native | native | native |
| Transactional outbox | AWS SNS/SQS | native | native | native | native |
| Scheduling | RabbitMQ | native | gateway (1) | gateway (1) | gateway (1) |
| Scheduling | Azure Service Bus | native | gateway (1) | gateway (1) | gateway (1) |
| Scheduling | AWS SNS/SQS | native | gateway (1) | gateway (1) | gateway (1) |

## Operations

| Feature | Transport | .NET | Python | TypeScript | Go |
| --- | --- | --- | --- | --- | --- |
| Failed-message admin (inspect, replay) | RabbitMQ | native | native | native | native |
| Failed-message admin (inspect, count, replay) | Azure Service Bus | native (library) | native (library) | native (library) | native (library) |
| Failed-message admin (inspect, count, replay) | AWS SNS/SQS | native (library) | native (library) | native (library) | native (library) |

## Notes

1. **Scheduling through the gateway.** Python, TypeScript and Go schedule through the shipped .NET scheduling gateway, which dispatches to one broker per deployment (RabbitMQ, Azure Service Bus or AWS SNS/SQS, set with `Gateway__Transport`). They have no native durable scheduling engine, and the gateway is not an outbox substitute because it does not join your business transaction. .NET has native in-process providers that dispatch through the neutral transport. The cloud results are tested against the Service Bus emulator and LocalStack; none establishes cloud end-to-end verification, and scheduling is not broker-native delayed delivery.
2. **Code generation** is shared tooling: the .NET `polytransit-contracts` tool generates models for all four languages from your schemas, independently of the transport. It supports a small subset of JSON Schema and refuses the rest. See [Code generation](/tooling/codegen).

## What is not in the table

- **Request and response** works on every transport in all four SDKs. **Registry notifications** work on RabbitMQ in every SDK and on Azure and AWS in every SDK. **Failed-message admin** on the clouds is a library in all four SDKs (inspect, count and replay; no `polytransit-admin` command and no purge). See [Inspecting and replaying failures](/operations/replay).
- **Outbox.** All four SDKs have a transactional outbox over PostgreSQL that shares one table and dispatches events and commands through any transport that supports them. .NET also has SQL Server, MongoDB and RavenDB stores. The Python, TypeScript and Go outboxes are PostgreSQL only, write no ordering keys and have no automatic poison replay. The TypeScript and Go outboxes have not yet been run against the .NET writer and worker samples; Python's has. The standalone .NET outbox dispatcher has not been run against the Python, TypeScript or Go cloud adapters. See [Transactional outbox](/guide/outbox).
- **Inbox.** It is opt-in, with in-memory and PostgreSQL stores. Duplicate suppression does not mean exactly-once external side effects. See [Idempotent consumers](/guide/idempotency).
- **AWS** supports Standard topics and queues, not FIFO.
- **Go cloud adapters** are separate modules, tagged with the core at each release (`go/azureservicebus/v0.1.0-alpha.4`, `go/awssnssqs/v0.1.0-alpha.4`).

## Next

- [Choosing a transport](/transports/overview)
- [Delivery guarantees](/guide/delivery-guarantees)
- [Implementation documentation](/reference/implementation)

## Going deeper

- [Full feature matrix](https://github.com/tomlazelle/PolyTransitProject/blob/main/docs/feature-matrix.md)
- [Machine-readable matrix](https://github.com/tomlazelle/PolyTransitProject/blob/main/docs/feature-matrix.json)
- [Real-cloud evidence rules](https://github.com/tomlazelle/PolyTransitProject/blob/main/docs/live-cloud.md)
