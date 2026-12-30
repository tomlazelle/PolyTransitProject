# Topology

You can see which queues, topics and subscriptions PolyTransit uses, and which page describes them for your transport.

## At a glance

- **One queue (RabbitMQ, AWS) or subscription (Azure) per application and contract.** The contract name is part of the name; there is no shared queue per domain.
- **Each transport has its own rules** for names, creation and permissions.

## Per transport

- **RabbitMQ:** [queues and topology](/transports/rabbitmq-topology): names, when each exchange and queue is created, queue types, changing a type, prefetch checks.
- **Azure Service Bus:** [how names map](/transports/azure-service-bus#how-names-map) and [provisioning](/transports/azure-service-bus#provisioning-and-permissions).
- **AWS SNS/SQS:** [how names map](/transports/aws-sns-sqs#how-names-map) and [provisioning](/transports/aws-sns-sqs#provisioning-and-permissions).

## Next

- [RabbitMQ: queues and topology](/transports/rabbitmq-topology)
- [Inspecting and replaying failures](/operations/replay)
- [Retries and error queues](/guide/error-handling)
