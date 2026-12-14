# Azure Service Bus transport (Python)

Contract-governed **events** over Azure Service Bus topics and subscriptions, and point-to-point **commands** over queues, for the Python SDK (PT-930, PT-931). It uses the same entity names, message properties and settlement
behaviour as the .NET adapter ([Azure Service Bus (.NET)](azure-service-bus.md), [ADR 016](adr/016-azure-service-bus-events.md)), so a Python producer and a .NET consumer (or the
reverse, or two Python services) exchange real Service Bus messages. Request/response, registry notifications and native scheduling are **not** supported and fail
explicitly; the settlement, dead-letter and outbox interoperability verification is a separate story (PT-932).

The adapter is separately optional: `pip install "polytransit[azure]"` (adds `azure-servicebus`, `azure-identity` and `aiohttp`). `import polytransit` never loads the Azure SDK, so a
RabbitMQ-only application is unaffected; `import polytransit.azure_servicebus` without the extra raises an `ImportError` that names it.

```python
from azure.identity.aio import DefaultAzureCredential
from polytransit import Messaging
from polytransit.azure_servicebus import AzureServiceBusOptions, AzureServiceBusTransport

transport = AzureServiceBusTransport("billing", AzureServiceBusOptions(      # "billing" is also the subscription name: at most 50 characters
    fully_qualified_namespace="mynamespace.servicebus.windows.net",
    credential=DefaultAzureCredential(),            # managed identity / Microsoft Entra ID; or connection_string="Endpoint=sb://..."
))
m = Messaging("billing", transport=transport, registry_url="https://registry.example.com")
m.publishes("billing.invoice-issued:1.0")
m.consumes("orders.order-submitted:1.0", on_order_submitted)
async with m:
    await m.publish("billing.invoice-issued", {"orderId": "o-1"})
```

`Messaging` is unchanged: contract loading and validation, the canonical envelope, correlation and trace headers, retry policy, the inbox and handler dispatch are the same as on
RabbitMQ. Messaging options that configure the RabbitMQ adapter (`prefetch`, `queue_type`, `confirm_timeout`, ...) are refused with a custom transport; set Service Bus settings on
`AzureServiceBusOptions`.

## Mapping

| PolyTransit | Service Bus |
| --- | --- |
| event contract `orders.order-submitted` | topic `orders.order-submitted` (up to 260 characters; letters, digits, `. _ - /`) |
| consuming application `billing` | subscription `billing` on each topic it consumes (up to 50 characters; letters, digits, `. _ -`) |
| workers of one application | compete on that application's subscription |
| two applications | each gets its own copy (at-least-once: a copy may repeat, with the same message id) |
| `x-message-id` | the broker `MessageId` and the application property, so a publisher retry after an unknown outcome is de-duplicated by a topic that has duplicate detection |
| headers (`x-correlation-id`, `traceparent`, `x-contract-version`, ...) | application properties, delivered unchanged; the correlation id is also the broker `CorrelationId` |
| body | the canonical envelope JSON, content type `application/json` |
| command contract `orders.cancel-order` to endpoint `billing` | queue `billing/orders.cancel-order._command` (up to 260 characters; the .NET name) |
| workers of endpoint `billing` | compete on that queue; a command is never fanned out |

A name that can never be a topic or subscription raises `ValueError` naming it and the rule it breaks (at startup), and a publish of such a contract is *rejected* (`PublishRejectedError`) before anything is sent; it is not a missing resource and is never retried.

## Commands (PT-931)

`m.sends("orders.cancel-order:1.0")` then `await m.send("orders.cancel-order", "billing", payload)` writes to the queue `<endpoint>/<contract>._command`; the application named `billing` consumes it when it
registers `m.handles(...)`. As in .NET:

* **Who creates the queue.** The *receiving* application, when it starts its handler: `CREATE_IF_MISSING` creates it (Manage), `VERIFY_EXISTING` (default) fails startup naming it
  (`TransportResourceMissingError`, Listen is enough). A sender needs only **Send** and never creates a queue, so a typo in an endpoint name is an error, not a new queue.
* **Missing destination.** A send to a queue that does not exist raises `EndpointNotFoundError` (outcome *unroutable*): never dropped, never sent as an event, never created. Other outcomes are as for events.
* **Accepted is not handled.** `send` returns once Service Bus holds the command, whether or not a worker is running; it waits (up to the queue's time to live) for one. At-least-once: the same message id may
  arrive twice (a publisher retry after an unknown outcome, a redelivery), so use the [inbox](idempotency.md).
* **Competition.** Workers of one endpoint share the queue, so each command goes to exactly one of them. Command queues carry no target rule.
* **Settlement.** The same mapping as events: retry and defer copies go back onto the queue (no target property), `invalid`/`fault` dead-letter on the queue's own dead-letter queue.
* `ttl_seconds` becomes the message time to live; `persistent=False` has no Service Bus meaning and is ignored (messages are always durable).
* The inbox consumer key is `<application>.<contract>._command`, as in every SDK.

## Provisioning and permissions

| Mode | Behaviour | Needs |
| --- | --- | --- |
| `VERIFY_EXISTING` (default) | creates nothing; a consumer fails at start naming a missing subscription, and a publisher a missing topic (checked at start through the management API when `use_management_api` and the identity has Manage rights; a Send-only identity skips the check with a warning, and the first publish reports a missing topic) | **Send** on the topics, **Listen** on the application's subscriptions (Azure RBAC: *Azure Service Bus Data Sender* and *Receiver*); **Manage** only for the topic check through the management API |
| `CREATE_IF_MISSING` | creates missing topics and subscriptions (with the `polytransit-target` rule replacing the default match-everything rule; a subscription whose rule could not be created is deleted again), never alters existing ones | **Manage** on the namespace |

The two modes are the same as .NET's `VerifyExisting`/`CreateIfMissing`; `CREATE_IF_MISSING` requires `use_management_api=True`. **The development emulator has no management API:** set
`use_management_api=False` and `VERIFY_EXISTING` there (the adapter then does not claim `CREATES_RESOURCES`).

Create the entities in your infrastructure code. For each subscription add the **target rule** (and remove the default rule) so retry copies reach only the failing application:

```
rule name   polytransit-target
SQL filter  [x-target-application] IS NULL OR [x-target-application] = '<application name>'
```

The transport also drops a copy addressed to another application, so a missing rule only wastes deliveries. Recommended subscription settings: lock duration 30-60 s (the SDK
renews it), max delivery count 10, dead-lettering on.

## Behaviour

* **Publish outcomes** (the neutral vocabulary of [delivery semantics](delivery-semantics.md), `classify_publish_outcome`):

  | Situation | Raised | Outcome |
  | --- | --- | --- |
  | Service Bus accepted the message | returns | accepted (not that anyone processed it) |
  | the topic does not exist | `TransportResourceMissingError` (names the topic) | not sent |
  | the transport is not started, stopped, or in the health window below | `TransportUnavailableError` | not sent |
  | the namespace is busy or the quota is exceeded | `TransportUnavailableError` | not sent |
  | not authorized, message too large, entity disabled | `PublishRejectedError` | rejected |
  | a timeout or communication failure | `PublishOutcomeUnknownError` | unknown: the message may exist; retry with the same message id and consumers deduplicate |

  An unreachable namespace does not fail a publisher's start without the management API (the SDK connects on first use); its first publish says what happened.
* **Consume:** peek-lock; the SDK's lock renewer keeps the lock while the handler runs, up to `max_auto_lock_renewal_duration` (default 5 minutes). A handler that outlives it loses the lock
  and the message is delivered again with the same message id (use the [inbox](idempotency.md)). `prefetch_count` defaults to 0 because a prefetched message's lock is already ticking.
  `max_concurrent_calls` receivers compete per subscription.
* **Settlement:** `Ack`/`Discard` complete; `Retry` and `Defer` schedule a copy addressed to this application's subscription (`x-target-application`, a fresh broker id, `x-retry-count`) and complete the
  original; `Invalid` and `Fault` dead-letter with reason `invalid` / `fault`; a handler cancelled at shutdown, a lost lock or a failure to settle abandons the message after a one second pause
  (the broker redelivers; its own max delivery count applies). The mapping is the .NET one, tested here only for the basics (retry then success, dead-letter reasons, a stop mid-handler);
  the full failure and recovery matrix is PT-932.
* **Differences from .NET:** the Python SDK cannot attach custom properties when dead-lettering, so the diagnostics `x-error-timestamp`, `x-error-consumer`, `x-invalid-errors`,
  `x-invalid-timestamp` and `x-invalid-consumer` are appended to the dead-letter *description* as `key=value` pairs (at most 4096 characters) instead of being properties. There are no
  OpenTelemetry meters for the adapter yet (logs only); `traceparent` propagation is the core's and works as on RabbitMQ.
* **Shutdown:** `stop()` takes no new deliveries, lets in-flight handlers finish within `Messaging(shutdown_timeout=...)`, then cancels them and abandons their messages.
* **Health:** `Messaging.is_ready` is false before start, after stop, and for 10 seconds after the last problem a sender or receiver reported (a connection error, or a deleted subscription or lost role, which is also logged as an error every second). A receiver that fails is recreated after a one second pause; it never gives up while the transport runs. The SDK
  reconnects by itself; a publish inside the window fails "not sent" and is safe to retry.

## Configuration reference (`AzureServiceBusOptions`)

| Field | Default | Meaning |
| --- | --- | --- |
| `connection_string` / `fully_qualified_namespace` + `credential` | | exactly one; the credential is an async `azure.identity.aio` credential |
| `provisioning_mode` | `VERIFY_EXISTING` | see above |
| `use_management_api` | `True` | needed for `CREATE_IF_MISSING` and the startup topic check; `False` for the emulator |
| `max_concurrent_calls` | 1 | messages one subscription handles at once |
| `prefetch_count` | 0 | messages fetched ahead per receiver |
| `max_auto_lock_renewal_duration` | 300 s | how long the lock is renewed while a handler runs |
| `lock_duration` | 60 s | lock duration of subscriptions this transport creates (5 s to 5 min) |
| `max_delivery_count` | 10 | broker deliveries before dead-lettering, on subscriptions this transport creates |
| `operation_timeout` | 30 s | one send; past it the outcome is unknown |
| `max_retries` | 3 | SDK retries of a broker operation before the failure is reported |
| `receive_wait` | 5 s | how long an idle receiver waits before polling again (also bounds how long a stop waits for it) |

Invalid settings raise `ValueError` when the transport is constructed, before any connection.

## Tests

* `python/tests/test_azure_servicebus.py` without a broker: names and limits, options validation, capabilities and the explicit refusal of commands and requests, outcome classification, consumer naming.
* The same file against the **Service Bus emulator** (`docker compose -f docker-compose.servicebus.yml up -d --wait`, then wait for `Emulator Service is Successfully Up!` in its log;
  `POLYTRANSIT_ASB_CONNECTION_STRING=Endpoint=sb://localhost;SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;`): one copy per subscribed
  application with the envelope intact, work sharing across workers, the wire format read and written the way the .NET adapter does, schema validation (a payload that breaks the contract is refused
  before sending; one that arrives anyway is dead-lettered `invalid` and never reaches the handler), missing subscription and topic, retry and dead-letter basics, a stop mid-handler, and a broker pause
  (`POLYTRANSIT_ASB_PAUSE_CMD`/`UNPAUSE_CMD`: unknown outcome, health, recovery). Its entities come from [`conformance/servicebus/emulator-config.json`](../conformance/servicebus/emulator-config.json)
  (24 topics with subscriptions `azapp1`-`azapp4`, and 8 command queues `azapp1/conf.cmd0._command`...); the emulator keeps messages, so restart it (`docker compose -f docker-compose.servicebus.yml down -v`) between local runs. CI runs this in its own job.
* Commands (emulator): competing workers with every command handled once, a command waiting for a worker that starts later, the .NET queue name and properties read and written, a command to a missing endpoint (unroutable, never created, event subscribers of the same contract name see nothing), a handler whose queue is missing, inbox duplicate suppression, retry then dead-letter.
* `test_real_namespace_*`: `CREATE_IF_MISSING` against a disposable Standard-tier namespace (`POLYTRANSIT_ASB_REAL_CONNECTION_STRING`, Manage rights): creates the topic and subscription with the target rule,
  events flow, a second start alters nothing, the topic is deleted. Opt-in only ([live cloud](live-cloud.md)); **no real-cloud run is recorded yet**, so the feature matrix keeps Azure
  emulator-verified.
* Cross-language: the .NET adapter's behaviour is covered by its own emulator suite; here a message written exactly as the .NET transport writes one is consumed by Python and a Python message is
  read back with the properties .NET reads. A live Python-to-.NET run over the emulator is not part of CI.

## Limitations

* Events and commands only. Request/response, registry notifications (`refresh_on_notification`) and native scheduling are refused (`UnsupportedTransportCapabilityError`).
* A topic with no subscription accepts and drops a message (no unroutable detection).
* At-least-once: a crash between scheduling a retry copy and completing the original delivers the message twice, with the same message id.
* Subscription names are limited to 50 characters, so the application name must be too.
* The transport serves one application name and creates no entity at runtime in `VERIFY_EXISTING`; topology changes follow the [.NET migration guidance](azure-service-bus.md#operating-it).
* Settlement is implemented but its failure and recovery behaviour (lock loss, delivery counting, dead-letter diagnostics as properties, outbox interoperability) is verified by PT-932, not here.
