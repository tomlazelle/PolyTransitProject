# Contract-change notifications beyond RabbitMQ: design

**Status: draft, awaiting the maintainer's decision (#302).** Nothing in #303 to #307 should start until the decision at the end is recorded here.

## The problem

When a contract version is published, the registry can announce it, and SDKs that listen refresh their contract cache at once. Today this exists only on RabbitMQ: the registry publishes `ContractPublished` (event id, name, version, hash, time; references only, transient, best effort) to the durable fanout exchange `polytransit.contracts` when `Notifications__AmqpUrl` is set, and the SDK listeners bind a queue to it. A cloud application has no listener, so the matrix cells `notifications` for Azure Service Bus and AWS SNS/SQS are `unsupported` and the SDKs refuse the capability explicitly (`UnsupportedTransportCapabilityError` or its equivalent); nothing degrades silently.

## What already covers the need without a listener

A notification only shortens the time until a running service learns of a new contract version. It is never the only way: the registry's own contract states that **a lost notification is repaired by reconciliation**, and every SDK reconciles over registry HTTP, independent of the broker:

* a manual refresh (`refresh` in .NET, Python, TypeScript and Go);
* a periodic reconcile timer (`ContractRefreshInterval` in Go, `contractRefreshIntervalMs` in TypeScript, `contract_refresh_interval` in Python and the periodic policy of the .NET client), off by default;
* a refresh after a broker reconnect;
* accepted versions, so a consumer can already accept a version it has not loaded yet and retry rather than drop it.

These paths are tested on a transport that is not RabbitMQ (matrix cell `refresh`, native on both clouds for all four SDKs). So the real question is only: *is a delay of one refresh interval (minutes) acceptable for cloud users when a new contract version is rolled out?* For the intended rollout order (consumers first for `backward`, see [compatibility.md](compatibility.md)) it is: a consumer that does not yet know a version retries it (it is not dropped) until the next refresh, and a producer only starts after the consumers are deployed.

## Options

| | A. Pluggable notifier in the registry | B. Webhook | C. No listener; refresh only |
| --- | --- | --- | --- |
| Source | `IContractNotifier` gains a Service Bus topic publisher and an SNS publisher next to the RabbitMQ one | the registry POSTs to URLs applications register | none |
| Listener | one per SDK per cloud: a subscription (Azure) or a queue subscribed to the topic (AWS), same payload | an HTTP endpoint in every application | the periodic timer |
| New operational surface | a topic and a subscription or queue per application, permissions for the registry (Send) and each listener (Listen / `sqs:ReceiveMessage`...), cost of one more poller per application | inbound network paths, authentication of the caller, retries | none |
| Cloud adapters already built | no (the adapters refuse the capability) | n/a | n/a |
| Work | #303 (registry), #304 (.NET), #305 (Python), #306 (TypeScript), #307 (Go), plus emulator and LocalStack tests and the matrix | not planned | documentation only |

### If A is chosen

* **Azure Service Bus.** The registry sends the canonical payload to a topic `polytransit.contracts`; each listening application has a subscription named after the application. Names, properties and the permission model follow [azure-service-bus.md](azure-service-bus.md): the registry identity needs Send on the topic, a listener needs Listen on its subscription, and under `VerifyExisting` nothing is created by the application. The Service Bus emulator is at its 50-entity limit (`conformance/servicebus/emulator-config.json`), so adding the topic and subscriptions needs entities to be freed or a second emulator configuration.
* **AWS.** The registry publishes to an SNS topic `<prefix>polytransit-contracts`; each listener has a queue `<prefix><application>__polytransit-contracts` subscribed with raw delivery, parking queue and retention as for events ([aws-sns-sqs.md](aws-sns-sqs.md)). The registry identity needs `sns:Publish`; a listener `sqs:ReceiveMessage`, `DeleteMessage` and the usual verification calls.
* The payload and its stable fields do not change. The registry still must not fail a registration because of a notification (best effort, bounded time).
* The registry runs one notifier at a time, chosen by configuration (`Notifications__Transport`, with the RabbitMQ setting unchanged), consistent with the one-transport-per-deployment rule of the scheduling gateway.

## Recommendation

**C for now.** Cloud users get the same eventual behaviour from the periodic reconcile timer, which already works on every SDK and both clouds, at no new entity, permission or cost. The exact behaviour is already documented (the transport pages' Support notes and the feature matrix: `unsupported`, explicit refusal); the follow-up is one sentence in the cloud operations page telling cloud deployments to set the refresh interval. Build A only if a concrete deployment needs sub-interval propagation; then implement #303 first with the Azure and AWS publishers and listeners in the order .NET, Python, TypeScript, Go.

## Decision needed

Record one of these here and on #302:

1. **C (recommended):** notifications stay RabbitMQ-only; close #303 to #307 as not planned; the periodic refresh is the documented cloud mechanism.
2. **A:** build the pluggable notifier and the listeners; keep #303 to #307; a separate decision on whether the Azure emulator entity limit is solved by freeing entities or a second configuration.
