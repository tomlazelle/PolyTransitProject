# Azure Service Bus transport (Python)

Contract-governed **events** over Azure Service Bus topics and subscriptions, and point-to-point **commands** over queues, for the Python SDK (PT-930, PT-931). It uses the same entity names, message properties and settlement
behaviour as the .NET adapter ([Azure Service Bus (.NET)](azure-service-bus.md), ADR 016), so a Python producer and a .NET consumer (or the
reverse, or two Python services) exchange real Service Bus messages. Request/response is supported ([below](#requestresponse)); native scheduling is **not** and fails
explicitly.

The adapter is separately optional: `pip install --pre "polytransit[azure]"` (adds `azure-servicebus`, `azure-identity` and `aiohttp`). `import polytransit` never loads the Azure SDK, so a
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

  A real namespace reports a send to a missing queue or topic as an authentication error. With the management API enabled (and rights to read the entity), the transport asks whether it exists and raises `EndpointNotFoundError` (command) or `TransportResourceMissingError` (event) instead; with `use_management_api=False`, without those rights, or if the question is not answered within `operation_timeout`, the error stays `PublishRejectedError`.
  | a timeout or communication failure | `PublishOutcomeUnknownError` | unknown: the message may exist; retry with the same message id and consumers deduplicate |

  An unreachable namespace does not fail a publisher's start without the management API (the SDK connects on first use); its first publish says what happened.
* **Consume:** peek-lock; the SDK's lock renewer keeps the lock while the handler runs, up to `max_auto_lock_renewal_duration` (default 5 minutes). A handler that outlives it loses the lock
  and the message is delivered again with the same message id (use the [inbox](idempotency.md)). `prefetch_count` defaults to 0 because a prefetched message's lock is already ticking.
  `max_concurrent_calls` receivers compete per subscription.
* **Settlement:** `Ack`/`Discard` complete; `Retry` and `Defer` schedule a copy addressed to this application's subscription (`x-target-application`, a fresh broker id, `x-retry-count`) and complete the
  original; `Invalid` and `Fault` dead-letter with reason `invalid` / `fault`; a handler cancelled at shutdown, a lost lock or a failure to settle abandons the message after a one second pause
  (the broker redelivers; its own max delivery count applies). The mapping is the .NET one, tested here only for the basics (retry then success, dead-letter reasons, a stop mid-handler);
  the failure and recovery behaviour is below (PT-932).
* **Differences from .NET:** the Python SDK cannot attach custom properties when dead-lettering, so the diagnostics `x-error-timestamp`, `x-error-consumer`, `x-invalid-errors`,
  `x-invalid-timestamp` and `x-invalid-consumer` are appended to the dead-letter *description* as `key=value` pairs (at most 4096 characters) instead of being properties. There are no
  OpenTelemetry meters for the adapter yet (logs only); `traceparent` propagation is the core's and works as on RabbitMQ.
* **Shutdown:** `stop()` takes no new deliveries, lets in-flight handlers finish within `Messaging(shutdown_timeout=...)`, then cancels them and abandons their messages.
* **Health:** `Messaging.is_ready` is false before start, after stop, and for 10 seconds after the last problem a sender or receiver reported (a connection error, or a deleted subscription or lost role, which is also logged as an error every second). A receiver that fails is recreated after a one second pause; it never gives up while the transport runs. The SDK
  reconnects by itself; a publish inside the window fails "not sent" and is safe to retry.

## Reliability: how settlement maps to Service Bus

The mapping is the .NET one ([reliability](azure-service-bus.md#reliability-how-settlement-maps-to-service-bus)); this is what the Python adapter does and what its tests (`test_azure_servicebus_reliability.py`) prove.

| PolyTransit result | Service Bus action | Notes |
| --- | --- | --- |
| `Ack` | complete | |
| `Retry` (attempts left) | schedule a copy for the retry delay, then complete the original | `x-retry-count`, `x-retry-reason`, `x-retry-timestamp` (UTC) are set; the canonical `x-message-id` is unchanged, the copy has a fresh broker id |
| `Defer` | schedule a copy, then complete | `x-retry-count` is **not** advanced: no attempt is spent; `x-retry-reason` says why |
| `Fault` (attempts exhausted) | dead-letter, reason `fault` | the description holds the reason and `x-error-timestamp=...; x-error-consumer=...` |
| `Invalid` | dead-letter, reason `invalid` | the description holds the reason, `x-invalid-errors=[{path,message}]`, timestamp and consumer |
| `Discard` | complete | dropped on purpose, by the handler's decision; nothing is parked |
| the handler's exception escapes the pipeline, the connection or lock is lost, settling fails | abandon (after a 1 second pause) | the broker redelivers; at its max delivery count it dead-letters with reason `MaxDeliveryCountExceeded` |
| shutdown timeout elapsed | abandon | another worker gets it immediately |

* **Two counters, no conflict.** `x-retry-count` governs handler failures: each retry is a new copy, so the broker's delivery count restarts. The broker's max delivery count governs infrastructure
  failures, ending in the dead-letter queue, never in silent loss. Tested: ten abandoned deliveries of one message, then `MaxDeliveryCountExceeded` with the original `x-message-id`.
* **Lock expiry.** The SDK's renewer keeps the lock while the handler runs (up to `max_auto_lock_renewal_duration`): a 13 second handler on a 5 second lock is delivered once. A handler that outlives
  it loses the lock; the broker delivers the message again **with the same message id** while the first handler is still running, the first handler's completion is refused and counted in `stats.lock_lost`.
  Use the [inbox](idempotency.md): a handler must tolerate being run twice.
* **Settlement ambiguity.** A completion that fails after the handler succeeded leaves the message to be delivered again, and a scheduled retry copy followed by a failed completion delivers twice. Both are
  at-least-once with the same message id, never loss.
* **Duplicates.** A message published twice under one id (a publisher retry after an unknown outcome) is delivered twice with that id; the inbox runs the handler once (tested for events and commands).
* **Replay identity.** Replay a dead-lettered message with the recipe in the [.NET guide](azure-service-bus.md#operating-it): the same `x-message-id`, a fresh broker `MessageId`, without `x-retry-*`,
  `x-error-*` and `x-invalid-*`, with `x-target-application` set to the failing application and `x-replay-count` incremented. Tested: the replay reaches only that application, with the original canonical id and
  a full set of attempts (retry count 0). The recipe is now a library, `AzureFailedMessageAdmin` ([below](#failed-messages-inspect-count-replay)); the RabbitMQ `polytransit-admin` does not read Service Bus.
* **Transient connection failure and unknown outcomes.** A paused broker makes a publish *unknown* and `is_ready` false; the SDK reconnects by itself and the same publish then succeeds (tested). A row
  whose outcome was unknown stays pending in the outbox, and its retry reuses the message id.
* **Counters.** `transport.stats` (`TransportStats`): `published`, `publish_failed` by neutral outcome (`not_sent`, `rejected`, `unknown`, `unroutable`), `settled` by disposition, `abandoned`, `lock_lost`. The
  .NET adapter's OpenTelemetry meter has no Python counterpart; export the counters yourself.

### Outbox

The [Python outbox](outbox-python.md) dispatches events and commands through this transport like any other (it creates the event route on demand and calls `publish` with the stored bytes and id). Tested
against the emulator and PostgreSQL: a row is delivered with its stored message id; an unknown outcome leaves the row pending and the retry reuses the id; a dispatcher that dies after the broker accepted a
row (before recording "sent") publishes it again after its lease expires, with the same id, so the consumer sees it twice and the inbox once, and the row is never lost. A missing topic is *not sent* but is
charged against `max_attempts` (a configuration problem), unlike an unreachable broker. The .NET standalone outbox dispatcher writes the same messages (the same wire format) to the same entities; a live run
of the .NET dispatcher against a Python consumer is not part of CI.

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

* `python/tests/test_azure_servicebus.py` without a broker: names and limits, options validation, capabilities, reply names, outcome classification, consumer naming.
* The same file against the **Service Bus emulator** (`docker compose -f docker-compose.servicebus.yml up -d --wait`, then wait for `Emulator Service is Successfully Up!` in its log;
  `POLYTRANSIT_ASB_CONNECTION_STRING=Endpoint=sb://localhost;SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;`): one copy per subscribed
  application with the envelope intact, work sharing across workers, the wire format read and written the way the .NET adapter does, schema validation (a payload that breaks the contract is refused
  before sending; one that arrives anyway is dead-lettered `invalid` and never reaches the handler), missing subscription and topic, retry and dead-letter basics, a stop mid-handler, and a broker pause
  (`POLYTRANSIT_ASB_PAUSE_CMD`/`UNPAUSE_CMD`: unknown outcome, health, recovery). Its entities come from [`conformance/servicebus/emulator-config.json`](../conformance/servicebus/emulator-config.json)
  (40 topics with subscriptions `azapp1`-`azapp4`, and 8 command queues `azapp1/conf.cmd0._command`...); the emulator keeps messages, so restart it (`docker compose -f docker-compose.servicebus.yml down -v`) between local runs. CI runs this in its own job.
* Commands (emulator): competing workers with every command handled once, a command waiting for a worker that starts later, the .NET queue name and properties read and written, a command to a missing endpoint (unroutable, never created, event subscribers of the same contract name see nothing), a handler whose queue is missing, inbox duplicate suppression, retry then dead-letter.
* `python/tests/test_azure_servicebus_reliability.py` (PT-932, emulator; the outbox tests also need PostgreSQL): every disposition driven through the transport, lock renewal and loss, the broker's delivery limit, counters, duplicates with the inbox, replay identity and the outbox through the adapter.
* `test_real_namespace_*`: `CREATE_IF_MISSING` against a disposable Standard-tier namespace (`POLYTRANSIT_ASB_REAL_CONNECTION_STRING`, Manage rights): creates the topic and subscription with the target rule,
  events flow, a second start alters nothing, the topic is deleted, plus a command (unroutable before the receiver starts, handled after) and fault parking. Opt-in only ([live cloud](live-cloud.md)); a real-namespace run passed on 2026-12-16
  ([run](https://github.com/tomlazelle/PolyTransitProject/actions/runs/49862018507)), recorded in the feature matrix for events and commands.
* Cross-language: the .NET adapter's behaviour is covered by its own emulator suite; here a message written exactly as the .NET transport writes one is consumed by Python and a Python message is
  read back with the properties .NET reads. A live Python-to-.NET run over the emulator is not part of CI.

## Failed messages: inspect, count, replay

`polytransit.azure_servicebus_admin` (same `azure` extra) is the Python counterpart of the .NET `AzureFailedMessageAdmin` ([azure-service-bus.md](azure-service-bus.md#operating-it)), with the same record, limits, audit lines and refusals ([design](failed-messages-design.md)). Inspect and count read the dead-letter queue by **peek**: nothing is locked, redelivered or removed. Replay sends each selected message back (events: to the topic with `x-target-application` set to the failing application; commands: to their queue) and completes the dead-letter original only after the broker accepted the copy.

```python
from azure.identity.aio import DefaultAzureCredential
from polytransit.azure_servicebus import AzureServiceBusOptions
from polytransit.azure_servicebus_admin import AzureFailedMessageAdmin, ReplayOptions

options = AzureServiceBusOptions(fully_qualified_namespace="ns.servicebus.windows.net", credential=DefaultAzureCredential())
async with AzureFailedMessageAdmin(options, audit=print) as admin:
    records = await admin.inspect_events("orders.placed", "billing", limit=20)      # FailedMessageRecord, payload hidden unless show_payload=True
    count = await admin.count_events("orders.placed", "billing")                    # exact via the management API, else by peek (the emulator has none)
    report = await admin.replay_events("orders.placed", "billing", ReplayOptions(limit=5, dry_run=True))
    await admin.replay_commands("billing", "orders.charge", ReplayOptions(message_ids=["..."]))
```

* **Read both diagnostic forms.** The Python adapter writes `x-error-consumer`, `x-error-timestamp`, `x-invalid-errors` and the like into the dead-letter *description* (the SDK cannot set properties); the .NET adapter writes properties. The record reads either, so a mixed fleet shows one shape. A description cut at 4096 characters yields no diagnostics rather than a guess.
* **Replay rules.** The copy keeps `x-message-id`, correlation, causation and trace headers and gets a fresh broker id; `x-retry-*`, `x-error-*`, `x-invalid-*` and the dead-letter properties are dropped; `x-replay-count`, `x-replayed-at` and `x-replayed-from` are added. `ReplayOptions(message_ids=..., limit=10, dry_run=False)`: naming ids takes exactly those, the limit is 1 to 1000, a dry run peeks and changes nothing. Messages a run does not take are released, which raises their broker delivery count by one.
* **Stops, never loses.** A copy the broker refuses stops the run and leaves the original; a lock lost after the copy was accepted is reported as a possible duplicate (the inbox absorbs it). `ReplayReport.failure` says which. A refused permission raises `UnsupportedTransportCapabilityError` naming the capability (`FAILED_MESSAGE_INSPECT`, `FAILED_MESSAGE_COUNT`, `FAILED_MESSAGE_REPLAY`); a missing entity raises `TransportResourceMissingError`.
* **Rights.** Inspect and a peek-count need the *Azure Service Bus Data Receiver* role; an exact count from the management API needs Manage; replay needs Receiver and *Data Sender*.
* **Transport capabilities.** `AzureServiceBusTransport.capabilities` now includes `FAILED_MESSAGE_INSPECT | FAILED_MESSAGE_COUNT | FAILED_MESSAGE_REPLAY`; purge is reserved and not offered.
* **Tests.** `python/tests/test_azure_servicebus_admin.py`: fake-client tests of a refused permission, a copy rejected midway and a lost lock, and emulator tests of a real failing consumer inspected, counted, replayed (dry run, by id, two operators). The emulator cannot peek the transfer dead-letter queue, which is therefore only exercised against a real namespace (#295).

## Request/response

`m.requests(...)`, `m.responds(...)` and `await m.request(...)` work as on RabbitMQ ([request-response.md](request-response.md)), with the design and wire of [request-response-cloud-design.md](request-response-cloud-design.md) and the .NET adapter ([Request/response](azure-service-bus.md#requestresponse)): a request is a command to `<endpoint>/<contract>._command` with the request timeout as the message's time to live; the reply goes into **one session-enabled queue per application**, `<application>._reply`, and **one session per process** (`<application>._reply.<32 hex>`, the hex being the session id), so instances of one application never see each other's replies.

* **Who creates the queue.** The requesting application, when it starts: `CREATE_IF_MISSING` creates it (`requires_session`, time to live one hour, max delivery count 1, no dead-lettering on expiry; Manage), `VERIFY_EXISTING` opens a probe session and fails startup naming the queue if it is missing or does not require sessions (Listen). A responder needs only **Send** on the requester's reply queue and never creates it.
* **Replies.** A reply lives one minute, or the time left until `x-expires-at` when the response carries it (1 second to 1 hour). A reply to an application whose reply queue does not exist is dropped and logged; a reply to a caller that stopped expires unread. Replies are received and deleted (never retried: a lost reply is a timeout).
* **Concurrent sends.** The Azure SDK's sender breaks its link when sends overlap, so this transport sends one message at a time per queue or topic (events included).
* **Tests.** `python/tests/test_azure_servicebus.py` on the emulator: round trip, rejection, twin processes, a stopped caller, timeout with a late reply, a missing endpoint, and a requester and a responder written the way the .NET transport writes its messages (raw wire, not the .NET assembly). The emulator needs `<application>._reply` queues with sessions (`azapp1` and `azapp2` in `conformance/servicebus/emulator-config.json`). No real-namespace run yet (#295).

## Limitations

* Events, commands, requests and registry notifications. Native scheduling is refused (`UnsupportedTransportCapabilityError`).
* A topic with no subscription accepts and drops a message (no unroutable detection).
* At-least-once: a crash between scheduling a retry copy and completing the original delivers the message twice, with the same message id.
* Subscription names are limited to 50 characters, so the application name must be too.
* The transport serves one application name and creates no entity at runtime in `VERIFY_EXISTING`; topology changes follow the [.NET migration guidance](azure-service-bus.md#operating-it).
* Dead-letter diagnostics are in the description, not properties (the SDK cannot set them), and there are no OpenTelemetry meters (see `stats`).
* No command-line tool for failed messages and no purge: inspect, count and replay are a library ([below](#failed-messages-inspect-count-replay)).

## Registry notifications

`Messaging(..., refresh_on_notification=True)` or `m.on_contract_published(handler)` works on this transport: the process listens on the topic `polytransit.contracts` that a registry with `Notifications:Transport=azureservicebus` announces on (design `docs/contract-notifications-cloud-design.md`, wire `docs/azure-service-bus.md`; the topic is created by your infrastructure code, never by the transport). Each process gets its own subscription `ntf-<32 hex>` (auto-delete after an hour idle, deleted at stop, created again if the broker removed it), which needs `provisioning_mode=CREATE_IF_MISSING` with the management API and Manage on the topic. `AzureServiceBusOptions(notification_subscription="name")` listens on an existing subscription instead (Listen is enough, nothing is created; the only mode on the emulator). Notifications are hints; the runtime reconciles with the registry after the listener starts and after a receive problem (at most once a minute). Tested on a Service Bus emulator of its own (`conformance/servicebus/notifications-emulator-config.json`, port 5674, `python/tests/test_azure_servicebus_notifications.py`); the per-process subscription is not exercised there and nothing ran on a real namespace.
