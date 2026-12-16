# Features at a glance

After this page you can see what PolyTransit offers in one scroll, and jump to the page that explains each feature. Per-language gaps are listed in the [feature matrix](/reference/feature-matrix).

## Contracts

- **JSON Schema is the source of truth:** one contract file is shared by every language. See [Defining contracts](/guide/contracts).
- **Validated on both sides:** an invalid message is stopped before the broker and before your handler. See [Validation](/guide/validation).
- **Versioned and checked for compatibility:** breaking changes are caught before they ship. See [Versioning](/guide/versioning) and [Contract CI](/tooling/contract-ci).
- **Code generation and a catalog:** typed models from contracts, and an optional web page to browse and search what exists. See [Code generation](/tooling/codegen) and [Contract catalog](/tooling/catalog).

## Messaging patterns

- **Publish and subscribe:** every subscribing application gets its own copy. See [Publishing](/guide/publishing) and [Consuming](/guide/consuming).
- **Commands:** address one application and fail loudly if it does not exist. See [Commands](/guide/commands).
- **Request and response:** ask a question and wait for a reply, where the transport supports it. See [Request and response](/guide/request-response).
- **Scheduled delivery:** deliver a message later, where the transport supports it. See [Scheduling](/guide/scheduling).

## Reliability

- **Retries with delay, error and invalid queues:** failures are kept, not lost. See [Retries and error queues](/guide/error-handling).
- **Idempotent consumers:** an inbox drops duplicates. See [Idempotent consumers](/guide/idempotency).
- **Transactional outbox:** write the message in the same database transaction as your change. See [Transactional outbox](/guide/outbox).
- **Honest delivery semantics:** at-least-once, stated plainly. See [Delivery guarantees](/guide/delivery-guarantees).

## Transports

- **RabbitMQ everywhere:** the reference transport for all four languages. See [RabbitMQ](/transports/rabbitmq).
- **Azure Service Bus and AWS SNS/SQS:** optional adapters, each isolated so nothing unused is installed. See [Azure Service Bus](/transports/azure-service-bus) and [AWS SNS/SQS](/transports/aws-sns-sqs).

## Running it

- **Health checks and observability:** see [Health checks](/guide/health) and [Observability](/guide/observability).
- **Inspect and replay failures:** see [Inspecting and replaying failures](/operations/replay).
- **Contract registry:** stores the JSON Schema of each contract version; services read it once at startup. See [Registry](/operations/registry).
- **Testing:** unit-test publishing and consuming without a broker. See [Testing](/guide/testing).

## Next

- [Core concepts](/introduction/concepts)
- [Quickstart](/getting-started/quickstart)
- [Delivery guarantees](/guide/delivery-guarantees)
