# Choosing a transport

You can pick a broker for each service, see what each one supports, and know what to expect when a publish does not go through. The application code stays the same: you change how `Messaging` is built, not how you publish or consume.

PolyTransit has three broker adapters. RabbitMQ is built into every SDK. Azure Service Bus and AWS SNS/SQS are separate, optional packages, so a RabbitMQ-only service pulls in no cloud SDK.

## At a glance

- **Same application code:** for events and commands, switching broker changes how `Messaging` is built, not how you publish or consume.
- **Three adapters:** RabbitMQ is built into every SDK; Azure Service Bus and AWS SNS/SQS are optional packages, so a RabbitMQ-only service pulls in no cloud SDK.
- **RabbitMQ does the most:** all three carry events and commands; request and response also works on Azure and AWS in all four SDKs, and scheduling reaches all three through the [scheduling gateway](/guide/scheduling), while registry notifications also reach every SDK on Azure and AWS and `polytransit-admin` is RabbitMQ only.
- **Fail loudly, never emulate:** a missing capability raises an unsupported-capability error; a command is never published as an event.
- **One provisioning model:** `CreateIfMissing` or `VerifyExisting` on the Azure and AWS adapters, defaulting to `VerifyExisting`; RabbitMQ always declares its topology.
- **Five publish outcomes:** accepted, not sent, rejected, unroutable and unknown are the same everywhere, except that unroutable is only reported where the broker can tell (RabbitMQ).

## Capabilities

| Capability | RabbitMQ | Azure Service Bus | AWS SNS/SQS (Standard) |
| --- | --- | --- | --- |
| Events (publish and subscribe) | yes | yes | yes |
| Commands (one queue per endpoint and contract) | yes | yes | yes |
| Request and response | yes | all four SDKs | all four SDKs |
| Scheduling (a message delivered later) | yes, through the gateway | yes, through the gateway | yes, through the gateway |
| Registry change notifications | yes | yes | yes |
| Delayed retry (retry delays) | yes, in broker wait queues | yes, scheduled copies | yes, delivery delay, at most 15 minutes |
| Report a publish nobody received (`FailOnUnroutable`) | yes, opt-in | no | no |
| Creates what it needs (`CreateIfMissing`) | yes | yes | yes |
| Works over pre-created resources (`VerifyExisting`) | the topology is always declared | yes, the default | yes, the default |
| Failed-message tooling in the SDKs | yes, the `polytransit-admin` command and a library | a library in all four SDKs (inspect, count, replay; no command) | a library in all four SDKs (inspect, count, replay; no command) |

A feature the transport lacks fails loudly: at startup when you register a command or request handler, otherwise at the call, with an "unsupported capability" error that names the adapter and the capability. Nothing is emulated. A command is never published as an event, and a scheduled message is never delivered immediately.

::: warning Support
The `polytransit-admin` command works on RabbitMQ only (on Azure and AWS the same operations are a library); registry notifications work on RabbitMQ in every SDK and on Azure and AWS in every SDK. Request and response works on RabbitMQ in every SDK and on Azure Service Bus and AWS SNS/SQS in every SDK. See the [feature matrix](/reference/feature-matrix) (`docs/feature-matrix.json`, rows `replies`, `notifications`, `admin`).
:::

## Which adapter exists in which SDK

| SDK | RabbitMQ | Azure Service Bus | AWS SNS/SQS |
| --- | --- | --- | --- |
| .NET | `PolyTransit.RabbitMQ` | `PolyTransit.AzureServiceBus` | `PolyTransit.AwsSnsSqs` |
| Python | built in | `pip install --pre "polytransit[azure]"` | `pip install --pre "polytransit[aws]"` |
| TypeScript | built in | `polytransit/azure-servicebus` (peer `@azure/service-bus`) | `polytransit/aws-sns-sqs` (peers `@aws-sdk/client-sns`, `client-sqs`, `client-sts`) |
| Go | built in | own module `go/azureservicebus` | own module `go/awssnssqs` |

::: warning Support
The Go cloud adapters live in their own modules, tagged with the core at each release, so `go get` resolves them at the same version as the core ([Installation](/getting-started/installation#go)). Recorded runs against real Azure Service Bus and AWS SNS/SQS accounts exist for every SDK (`docs/feature-matrix.json`, `real_cloud: passed`); the scenarios each run covered, and the ones that still have only emulator or LocalStack coverage, are in [live-cloud evidence](https://github.com/tomlazelle/PolyTransitProject/blob/main/docs/live-cloud.md).
:::

The three adapters speak the same wire format across SDKs. A Python producer and a .NET consumer on the same Service Bus namespace exchange real messages.

## Choosing

- Pick **RabbitMQ** when you run the broker yourself, need request and response, registry notifications or the admin tooling, or want the simplest local setup.
- Pick **Azure Service Bus** or **AWS SNS/SQS** when the platform team already runs the broker for you. Events, commands, request and response, registry notifications and failed-message inspection and replay all work there; only broker-native scheduling does not (schedule through the gateway).
- A service uses one transport. Two services on different brokers do not exchange messages; bridge them yourself.

## Provisioning modes

Every adapter takes the same two modes. They decide whether the application creates broker resources or only checks that they exist.

| Mode | Behaviour | Permissions |
| --- | --- | --- |
| `VerifyExisting` | Creates nothing. Startup fails and names any missing topic, queue or subscription. | Send and receive only |
| `CreateIfMissing` | Creates what is missing. Idempotent. An incompatible existing resource is a conflict and is never altered. | Create rights (Manage on Azure, create and subscribe on AWS) |

The cloud adapters default to `VerifyExisting`: create the entities in your infrastructure code and give the applications least privilege. Use `CreateIfMissing` in development. The mode names per language:

::: code-group

```csharp [.NET]
using PolyTransit.Transport;

b.ProvisioningMode = TransportProvisioningMode.VerifyExisting;   // or CreateIfMissing
```

```python [Python]
from polytransit.transport import TransportProvisioningMode
AzureServiceBusOptions(..., provisioning_mode=TransportProvisioningMode.VERIFY_EXISTING)  # or CREATE_IF_MISSING
```

```ts [TypeScript]
import { TransportProvisioningMode } from "polytransit";
{ provisioningMode: TransportProvisioningMode.VerifyExisting }   // "verify-existing" or "create-if-missing"
```

```go [Go]
azureservicebus.Options{ProvisioningMode: polytransit.VerifyExisting} // or polytransit.CreateIfMissing
```

:::

## Publish outcomes

A publish ends in one of five outcomes. They mean the same on every transport.

| Outcome | Meaning | Retrying |
| --- | --- | --- |
| Accepted | The broker took responsibility. It does not mean anyone handled the message. | n/a |
| Not sent | The contract was invalid, or the broker was unreachable or a resource was missing. | No duplicate risk, but fix the cause first: an invalid payload or a missing topic fails again |
| Rejected | The broker refused it (for example, not authorized or too large). | Decide first |
| Unroutable | The broker accepted it but nowhere to deliver it. Only where the broker can tell. | Decide first |
| Unknown | No answer arrived. The message may exist. | May duplicate; make consumers idempotent |

A direct retry of an unknown outcome is a new message with a new message id, so make consumers deduplicate on a business key with the [inbox](/guide/idempotency). The message id is preserved only when the [outbox](/guide/outbox) dispatcher, scheduling or a replay republishes the stored message. The outcome errors and the delivery rules are in [Delivery guarantees](/guide/delivery-guarantees).

## Next

- [Topology across transports](/operations/topology)
- [RabbitMQ](/transports/rabbitmq)
- [Azure Service Bus](/transports/azure-service-bus)
- [AWS SNS/SQS](/transports/aws-sns-sqs)

## Going deeper

- [Transports (implementation)](https://github.com/tomlazelle/PolyTransitProject/blob/main/docs/transports.md)
- [Transport conformance suite](https://github.com/tomlazelle/PolyTransitProject/blob/main/docs/transport-conformance.md)
