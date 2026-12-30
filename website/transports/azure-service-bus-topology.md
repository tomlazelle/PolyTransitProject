# Azure Service Bus: entities and topology

You can see which topics, subscriptions and queues PolyTransit uses on Azure Service Bus, decide whether the SDK creates them or your infrastructure code does, and give each identity only the rights it needs. For the connection settings see [Azure Service Bus](/transports/azure-service-bus). For the other transports see [RabbitMQ](/transports/rabbitmq-topology) and [AWS SNS/SQS](/transports/aws-sns-sqs#how-names-map).

## At a glance

- **One topic per contract, one subscription per application and contract:** the topic is named for the contract and the subscription for the application. The contract is part of the topic name; there is no topic per domain.
- **Verify by default:** `VerifyExisting` creates nothing and fails at start naming what is missing. `CreateIfMissing` creates what is missing and never alters what exists.
- **Commands use queues:** `<endpoint>/<contract>._command`, created by the receiving application, never by a sender.
- **Least privilege:** applications need Send and Listen on their own entities; only `CreateIfMissing` needs Manage.
- **Same names in every SDK:** .NET, Python, TypeScript and Go use the same entities and headers.

## One subscription per application and contract

Each event contract has one topic. Each application that consumes the contract has one subscription on it, named after the application. Contract names are dotted, so a topic such as `commerce.procurement.supplier-invoice-received` is one contract, and the subscription `commerce-accounting` on it is that application's copy. The dots in a contract name are only part of its name: a topic `commerce.procurement` that carries every procurement contract does not exist.

Every application gets its own copy of each event, and workers that share an application name compete on that application's subscription. Keeping one topic per contract keeps each contract's dead letters, delivery counts and filters separate.

## Names

For the contract `orders.order-submitted` consumed by the application `billing`:

| PolyTransit | Service Bus | Limit |
| --- | --- | --- |
| Event contract `orders.order-submitted` | topic `orders.order-submitted` | 260 characters |
| Application `billing` consuming it | subscription `billing` on that topic | 50 characters |
| The subscription's failures | the subscription's dead-letter queue, with reason `fault` or `invalid` | |
| Command contract `orders.cancel-order` to endpoint `billing` | queue `billing/orders.cancel-order._command` | 260 characters |
| Replies to requests from `billing` | session-enabled queue `billing._reply`, one session per process | |
| Registry announcements | topic `polytransit.contracts`, and a subscription `ntf-<32 hex>` for each listening process | 50 characters |

Headers travel as application properties. The message id is the broker `MessageId` and the `x-message-id` property.

## What creates each entity

| Entity | Created by | `VerifyExisting` (default) | `CreateIfMissing` |
| --- | --- | --- | --- |
| Topic of an event contract | the application that publishes or consumes it | a publisher that declared the contract fails at start naming the topic when the management API is on; otherwise a send to a missing topic is reported as not sent | created if missing |
| Subscription | the consuming application, at start | start fails and names the subscription | created with the `polytransit-target` rule; never altered afterwards |
| Command queue | the receiving application, at start | start fails and names the queue | created if missing |
| Reply queue `<application>._reply` | the requesting application, at start | start fails if it is missing or does not require sessions | created with sessions on |
| Topic `polytransit.contracts` | your infrastructure code | never created by the SDK | never created by the SDK |
| Notification subscription `ntf-<32 hex>` | each listening process | starts only if the notification-subscription option names a subscription you created (`NotificationSubscription` in .NET and Go, `notification_subscription` in Python, `notificationSubscription` in TypeScript) | created with Manage on the topic; removed at a graceful stop, and after an hour idle |

A command sender never creates a queue: a mistyped command endpoint is an error, not a new queue. Under `VerifyExisting` nothing is created by anyone.

A publisher checks or creates its topics when it starts, for the contracts it says it publishes. A contract it did not declare is checked on its first publish.

## Provisioning and permissions

| Mode | What happens | What the identity needs |
| --- | --- | --- |
| `VerifyExisting` (default) | Creates nothing. Startup fails and names a missing subscription or command queue. | Send on topics and command queues it sends to; Listen on its subscriptions and its own command queues (roles *Azure Service Bus Data Sender* and *Receiver*) |
| `CreateIfMissing` | Creates missing topics, subscriptions and command queues. Never alters existing ones. Needs the management API. | Manage on the namespace |

Beyond that table:

- **Requests and replies:** a requester needs Listen on its own `<application>._reply` queue (Manage to create it); a responder needs only Send on the requester's reply queue and never creates it.
- **Registry notifications:** Manage on the topic `polytransit.contracts` to create the process's `ntf-` subscription, or Listen on a subscription you created.
- **Dead letters:** reading or replaying them needs Listen on the entity's dead-letter queue; see [Failed messages on Azure and AWS](/operations/failed-messages-cloud) for what the admin tools need.

An application that consumes and retries needs both Sender and Receiver on its own entities, because a retry is a send. Use `CreateIfMissing` in development or in a provisioning job, not in production application identities.

The Service Bus emulator has no management API. Turn the management API off and use `VerifyExisting` there.

### The subscription rule and settings

When you create subscriptions yourself, add this rule to each one and remove the default rule, so retry copies reach only the application that failed:

```
rule name   polytransit-target
SQL filter  [x-target-application] IS NULL OR [x-target-application] = '<application name>'
```

Recommended subscription settings: lock duration 30 to 60 seconds, max delivery count 10, dead-lettering on. Command queues use the same lock duration and delivery count; keep dead-lettering on expiry off on queues that serve requests, so an expired request is not replayed later for a caller that has gone. The reply queue needs sessions, a time to live of one hour, a max delivery count of 1 and no dead-lettering on expiry.

## A new queue is not sendable at once

On a real namespace, a sender that was already refused for a command queue can keep getting "not found" for a while after the receiving application creates the queue. In the live-cloud runs, 9 seconds (Go) and 13 seconds (.NET) were measured from a developer machine; Python and TypeScript were quicker. This is the service, not the SDKs, and these figures are observations, not a limit: allow for more. The sender sees the endpoint-not-found error for that long, which is what that error means. If you create queues in infrastructure code, create them before the senders start.

## Changing an entity

The SDK never alters an entity. To change one (a lock duration, a rule, a name), create the new entity next to the old one, deploy consumers that read it, switch the publishers, drain the old entity (no active or scheduled messages, dead letters handled), then delete it. Renaming an application renames its subscription and its command queue, so treat it as a migration, and never delete a subscription that still holds messages you need.

## Next

- [Azure Service Bus](/transports/azure-service-bus)
- [Cloud operations: permissions, costs and shutdown](/operations/cloud-operations)
- [Inspecting and replaying failures](/operations/replay)

## Going deeper

- [Azure Service Bus (.NET)](https://github.com/tomlazelle/PolyTransitProject/blob/main/docs/azure-service-bus.md)
- [Request and response design](https://github.com/tomlazelle/PolyTransitProject/blob/main/docs/request-response-cloud-design.md)
- [Contract notifications design](https://github.com/tomlazelle/PolyTransitProject/blob/main/docs/contract-notifications-cloud-design.md)
