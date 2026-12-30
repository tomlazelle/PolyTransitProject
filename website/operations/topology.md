# Topology

You can see which queues, topics and subscriptions PolyTransit uses on each transport, why there is one per contract, and which page describes the one you run.

## At a glance

- **One queue (RabbitMQ, AWS) or subscription (Azure) per application and contract.** The contract name is part of the name. There is no shared queue or topic per domain.
- **Created for you, or checked:** RabbitMQ always declares what it needs. Azure and AWS check by default (`VerifyExisting`) and create the shared entities only when you ask (`CreateIfMissing`). AWS processes still create their own reply and notification queues under the default.
- **Never deleted or altered:** the SDK never deletes or alters an application's queue, topic or subscription. Only per-process entities (reply queues, and notification queues and subscriptions) are cleaned up when the process stops.
- **Each transport has its own pages** for names, who creates what, and permissions.

## The rule

Contract names are dotted, such as `commerce.procurement.supplier-invoice-received`. The application that consumes it, `commerce-accounting`, gets one queue (or subscription) for exactly that contract. A name like `commerce-accounting.commerce.procurement` that receives every procurement contract does not exist: the dots inside a contract name are only part of its name.

Every application that consumes a contract gets its own copy of each event. Workers that share an application name compete for one queue or subscription.

## The same example on each transport

The contract `orders.order-submitted` consumed by the application `billing`:

| | RabbitMQ | Azure Service Bus | AWS SNS/SQS (prefix `pt-`) |
| --- | --- | --- | --- |
| Where the contract is published | exchange `message.orders.order-submitted` | topic `orders.order-submitted` | SNS topic `pt-orders_porder-submitted` |
| What `billing` consumes from | queue `billing.orders.order-submitted` | subscription `billing` on that topic | SQS queue `pt-billing__orders_porder-submitted` |
| Where its failures go | `billing.orders.order-submitted._error` and `._invalid` | the subscription's dead-letter queue | parking queue `pt-billing__orders_porder-submitted__dlq` |
| Retries | `._retry.<ms>` wait queues | a copy sent back to the topic, addressed to `billing` | a copy sent back to the queue with a delay |
| A command to `billing` | queue `billing.orders.cancel-order._command` | queue `billing/orders.cancel-order._command` | SQS queue `pt-billing__orders_pcancel-order__cmd` |
| Replies to its requests | an exclusive queue per process | session queue `billing._reply` | a short-lived queue per process |
| Default when starting | declares everything | `VerifyExisting`: checks, creates nothing | `VerifyExisting`: checks; creates only its own reply and notification queues |
| Details | [RabbitMQ: queues and topology](/transports/rabbitmq-topology) | [Azure Service Bus: entities and topology](/transports/azure-service-bus-topology) | [AWS SNS/SQS: queues and topology](/transports/aws-sns-sqs-topology) |

## Why one per contract

- **Failures stay apart.** A poison message in one contract fills that contract's error or dead-letter queue and cannot hold up another contract.
- **One schema per consumer.** The consumer on a queue validates against exactly one contract.
- **Independent settings.** Retries, invalid handling, duplicate checks (the inbox keys on the queue name) and queue type are per contract.
- **Adding a contract adds an entity, not a change to a shared one.** A new consumer sees every message from the moment its queue exists, and adding it changes nothing for the others.

A shared queue per domain is not supported. It would put the error handling, retries and validation of several contracts in one place, which this design keeps apart. If you run many contracts in one domain and the number of queues is a problem, [raise an issue](https://github.com/tomlazelle/PolyTransitProject/issues) with what you need.

## Next

- [RabbitMQ: queues and topology](/transports/rabbitmq-topology)
- [Azure Service Bus: entities and topology](/transports/azure-service-bus-topology)
- [AWS SNS/SQS: queues and topology](/transports/aws-sns-sqs-topology)
- [Inspecting and replaying failures](/operations/replay)
- [Retries and error queues](/guide/error-handling)
