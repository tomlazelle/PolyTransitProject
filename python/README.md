# polytransit (Python)

Python SDK for [PolyTransit](https://github.com/tomlazelle/PolyTransitProject): contract-governed, language-neutral messaging over RabbitMQ, with optional Azure Service Bus and AWS SNS/SQS transports.
It speaks protocol v1 ([`docs/protocol.md`](../docs/protocol.md)) and passes the shared [`conformance/`](../conformance/README.md) suite,
so it interoperates with the .NET SDK.

> **Needs a running Contract Registry.** The SDK is one half of the setup: contracts are fetched from the Contract Registry, a separate service you run (a Docker image, `tomlazellegmail/polytransit-registry`; it is not a package), once at startup, and a service whose contract cannot be fetched does not start. Start it with the `docker run` command in the [installation guide](https://tomlazelle.github.io/PolyTransitProject/getting-started/installation#what-you-also-need-to-run), or from a clone with `docker compose up -d rabbitmq contract-registry`. A contract can opt out explicitly for prototypes (below).

```python
import asyncio
from polytransit import Messaging

async def on_order(ctx):
    print("order", ctx.payload["orderId"], "from", ctx.source)

async def main():
    m = Messaging("py-app", registry_url="http://localhost:5050", amqp_url="amqp://guest:guest@localhost/")
    m.publishes("orders.order-submitted:1.0")
    m.consumes("orders.order-submitted:1.0", on_order)
    async with m:   # fetches contracts, connects, declares topology, starts consumers
        await m.publish("orders.order-submitted",
                        {"orderId": "f779d3b7-7792-4e25-b93f-90eac0658ef4", "total": 125.5,
                         "submittedAt": "2026-10-02T20:30:00Z"})
        await asyncio.sleep(2)

asyncio.run(main())
```

**Validation needs a registered contract**, so register it first ([Contract Lifecycle](https://github.com/tomlazelle/PolyTransitProject/wiki/Contract-Lifecycle)). To publish or consume without one, opt out per
contract with `validate=False` (on `publishes`, `consumes`, `sends`, `handles`, `requests`, `responds`): nothing is fetched, nothing is validated
and `registry_url` is optional. A warning is logged at startup; the default stays validated and fails startup for an unregistered contract.

A secured registry needs `registry_token="…"` (or a callable, asked before every request, for rotation); see [`docs/registry-security.md`](../docs/registry-security.md).

Payloads are validated locally against the contract (JSON Schema 2020-12, `format` asserted) before publishing, and
inbound messages are validated before your handler runs. Invalid messages go to `<queue>._invalid`; a handler that keeps
raising is retried after a delay (`retry_initial_delay`, `retry_max_delay`, `retry_backoff_factor`, `retry_jitter`; `x-retry-count`) up to `max_consumer_attempts`, then moved to `<queue>._error`.

**Scheduling.** `Scheduler` delivers an event or command later, at a UTC instant, through a pluggable `ScheduleProvider` (idempotent create, status, cancel, reschedule, explicit `tooLate` races; naive datetimes are refused). `FakeScheduleProvider` is the in-memory test double; the first-party PostgreSQL scheduler is reached through the scheduling gateway with `create_provider("native", base_url=...)` ([`examples/scheduling_gateway.py`](examples/scheduling_gateway.py)); Hangfire is `create_provider("hangfire", base_url=...)` against a gateway on the Hangfire backend; Quartz is `create_provider("quartz", base_url=...)`. See [`examples/scheduling_fake.py`](examples/scheduling_fake.py) and the [Scheduling wiki](https://github.com/tomlazelle/PolyTransitProject/wiki/Scheduling).

Publishing is at-least-once: a returned `publish()` means the broker confirmed it. Failures are typed (`TransportUnavailableError` = not sent, `PublishRejectedError`, `UnroutableMessageError` with `fail_on_unroutable=True`, `PublishOutcomeUnknownError` = sent but unconfirmed, retrying may duplicate). See [`docs/delivery-semantics.md`](../docs/delivery-semantics.md).

Inside a handler, `publish()` fills `correlation_id` / `causation_id` from the message being handled (override them explicitly if you like), and
`current_message()` returns it. With `opentelemetry-api` installed (`pip install --pre "polytransit[otel]"`) publish, receive and handler spans are
emitted and the W3C `traceparent` header continues the trace across services and SDKs; without it nothing changes. `tracing=False` turns spans
and trace headers off. See [Observability (wiki)](https://github.com/tomlazelle/PolyTransitProject/wiki/Observability).

Commands: `m.sends("name:1.0")` / `await m.send("name", "endpoint", payload)` sends point-to-point to a named endpoint (the receiving application's name), and
`m.handles("name:1.0", handler)` receives them; workers sharing an `application_name` compete, and a missing endpoint raises `EndpointNotFoundError`. See
[`docs/commands.md`](../docs/commands.md).

Request/response: `m.requests("req:1.0", "resp:1.0")` then `await m.request("req", "endpoint", payload, timeout=30)` returns the response payload; `m.responds("req:1.0", "resp:1.0", handler)` answers
(the handler returns the response; `raise RequestFailure("code", "text")` rejects on purpose). Errors: `RequestTimeoutError`, `RequestFailedError`, `InvalidResponseError`. See [`docs/request-response.md`](../docs/request-response.md).

## Try it

[`examples/first-use/python`](https://github.com/tomlazelle/PolyTransitProject/tree/main/examples/first-use/python) installs this package from PyPI and runs a validated publish, consume and refusal against RabbitMQ and the registry with one command (`bash run.sh`).

## Choosing a transport

| Transport | Install | Supports |
| --- | --- | --- |
| RabbitMQ (the default, in the core install) | `pip install --pre polytransit` | Events, commands, request/reply, notifications, scheduling through the gateway, admin and replay |
| Azure Service Bus | `pip install --pre "polytransit[azure]"` | Events, commands, request/reply, registry notifications and the failed-message admin; native scheduling raises `UnsupportedTransportCapabilityError` (schedule through the gateway, which can dispatch to Azure Service Bus) ([guide](https://github.com/tomlazelle/PolyTransitProject/blob/main/docs/azure-service-bus-python.md)) |
| AWS SNS/SQS | `pip install --pre "polytransit[aws]"` | Events, commands, request/response, registry notifications and the failed-message admin; native scheduling and FIFO are refused by the adapter (schedule through the gateway, which can dispatch to AWS SNS/SQS) ([guide](https://github.com/tomlazelle/PolyTransitProject/blob/main/docs/aws-sns-sqs-python.md)) |

Core installs pull no cloud SDK. The transactional outbox and the inbox use PostgreSQL: `pip install --pre "polytransit[postgres]"`. Requires Python 3.11 or newer. The exact capability per transport is in the [feature matrix](https://github.com/tomlazelle/PolyTransitProject/blob/main/docs/feature-matrix.md).

## Transactional outbox (optional)

`pip install --pre "polytransit[postgres]"`. Enqueue messages in your own `asyncpg` transaction with `PostgresOutboxWriter` and publish them reliably with
`OutboxDispatcher`: at-least-once, scoped, with leases, retries and poison handling. It uses the same table as the .NET outbox, separated by scope. See
[`docs/outbox-python.md`](../docs/outbox-python.md).

## Azure Service Bus (optional)

`pip install --pre "polytransit[azure]"`, then `Messaging(app, transport=AzureServiceBusTransport(app, AzureServiceBusOptions(...)))` from `polytransit.azure_servicebus`: events over Service Bus topics and
subscriptions with the .NET adapter's entity names and wire format, `VERIFY_EXISTING` or `CREATE_IF_MISSING` provisioning, and the neutral publish outcomes. Commands (point-to-point queues), request/response, registry notifications (`notification_subscription`) and `polytransit.azure_servicebus_admin.AzureFailedMessageAdmin` (inspect, count, replay) are supported; native scheduling is not and fails explicitly. See [`docs/azure-service-bus-python.md`](../docs/azure-service-bus-python.md).

## AWS SNS/SQS (optional)

`pip install --pre "polytransit[aws]"`, then `Messaging(app, transport=AwsSnsSqsTransport(app, AwsSnsSqsOptions(region=...)))` from `polytransit.aws_sns_sqs`: events over SNS topics fanned out to SQS queues with the .NET adapter's
names and wire format, credentials from the usual AWS chain, `VERIFY_EXISTING` or `CREATE_IF_MISSING` provisioning, and the neutral publish outcomes. Commands (point-to-point SQS queues), request/response, registry notifications (`notification_queue`), `polytransit.aws_sns_sqs_admin.AwsFailedMessageAdmin` (inspect, count, replay), reliability and the Python outbox are supported; native scheduling and FIFO are not and fail
explicitly. See [`docs/aws-sns-sqs-python.md`](../docs/aws-sns-sqs-python.md).

Status: alpha. Python 3.11+.
