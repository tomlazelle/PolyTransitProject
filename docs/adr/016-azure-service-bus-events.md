# ADR 016: Azure Service Bus event transport

Status: accepted (PT-803, #122). Builds on [ADR 015](015-transport-providers.md). Extended by PT-804 (commands) and PT-805 (reliability).

## Context

Azure Service Bus offers topics and subscriptions (fan-out with competing consumers per subscription), peek-lock settlement, scheduled messages and a dead-letter sub-queue, but no way to
re-deliver a message to **one** subscription of a topic, no per-message retry delay, and a management API that the local emulator does not implement. The adapter must give PolyTransit
the same logical behaviour as RabbitMQ without sharing code with it (providers are isolated).

## Decision

**Mapping.** One **topic per event contract**, named exactly like the contract; one **subscription per consuming application** on that topic, named exactly like the application.
Workers of one application compete on its subscription. Limits are the adapter's: topic names up to 260 characters, subscription names up to 50 (`AzureServiceBusNames`; a longer
application name fails at start with an actionable message, never truncated or hashed silently). An application consuming several contracts has one subscription on each topic.

**Publish.** `PublishAsync` is a `SendMessageAsync` to the topic; returning means Service Bus accepted the message (a durable, replicated write), not that any subscriber processed it.
`messageId` is the PolyTransit id (`x-message-id`); every PolyTransit header travels as an application property, the envelope as the JSON body. Failures are mapped to the neutral
outcomes: missing topic -> `TransportResourceMissingException` (not sent), authorization or size/quota refusal -> `PublishRejectedException`, busy -> `TransportUnavailableException`,
a timeout or communication problem -> `PublishOutcomeUnknownException` (the SDK retry budget is spent and the answer is unclear; a retry keeps the same message id).

**Consume.** One `ServiceBusProcessor` per consumed contract in peek-lock mode with auto-complete off and `MaxAutoLockRenewalDuration` (default 5 minutes): the SDK renews the lock
while the handler runs; past the limit the lock is lost and the message is delivered again (documented, counted in `polytransit.asb.lock_lost`). Settlement intents map to:

| Intent | Service Bus |
| --- | --- |
| `Ack`, `Discard` | complete |
| `Retry` | schedule a **copy** after the retry delay (`x-retry-count` + 1), then complete the original |
| `Defer` | schedule a copy after the delay, same count, then complete |
| `Invalid`, `Fault` | dead-letter with reason `invalid` / `fault` and the details as properties (the subscription's dead-letter queue is the invalid/error store) |
| handler or infrastructure failure, shutdown | abandon (delivered again; `MaxDeliveryCount` dead-letters a message that keeps failing) |

**Targeted redelivery copies.** A retry copy must reach only the failing application's subscription, which a topic send cannot express. The copy carries `x-target-application`; the
subscription's **target rule** (`[x-target-application] IS NULL OR [x-target-application] = '<app>'`, replacing the default match-all rule) keeps other subscriptions from receiving it, and
the transport also **drops a copy addressed to another application on receive**, so correctness never depends on the rule being present (a pre-provisioned subscription without it only
wastes deliveries). The rule is created by `CreateIfMissing` and documented for infrastructure code.

**Provisioning.** `VerifyExisting` is the default: nothing is created; the transport needs Send and Listen, checks each subscription on the data plane (a peek) and fails at start naming
the missing one; a topic is checked through the management API when `UseManagementApi` is on (needs Manage) and otherwise at the first publish. `CreateIfMissing` creates missing topics and
subscriptions (with the target rule, lock duration and max delivery count from the options), is idempotent, never alters an existing entity, and needs Manage. Both are declared capabilities.

**Commands (PT-804).** One queue per (endpoint, contract), `<endpoint>/<contract>._command`; the separator `/` cannot occur in an endpoint, so the name is unambiguous (the RabbitMQ name uses `.`, which can collide, and stays untouched). The receiving application provisions or verifies its queue at startup, exactly like a subscription; a sender only needs Send and never creates a queue, so a wrong endpoint is an error. A send to a missing queue (*entity not found*) becomes `EndpointNotFoundException` (unroutable), the Azure counterpart of a returned mandatory publish; `UnroutableDetection` stays undeclared. Settlement reuses the event paths, except that retry and defer copies are not addressed to an application (the queue already is one). Request/response stays out of scope.

**Reliability (PT-805).** The settlement mapping, the two counters (PolyTransit's retry count for handler failures, the broker's delivery count for infrastructure failures, each ending in a dead-letter queue) and the operations policy (DLQ recovery and replay, monitoring, RBAC, topology migration) are specified in the guide. No behaviour changed: the story added the scenarios that prove it (long handlers, lock loss, delivery-count dead-lettering with a bounded redelivery rate, dead-letter reasons and diagnostics, inbox duplicate suppression) and runs the outbox scenarios for events and commands. Native scheduled messages stay out: they are not the scheduling API.

**Not supported here:** request/response, native scheduled delivery, unroutable detection for events (a topic with no subscription accepts and drops). These are not declared, so using them fails
deterministically at startup or at the call. Sessions, partitioning, duplicate detection and forwarding are not used; they are namespace features the adapter neither requires nor changes.

**Tests.** The shared conformance suite (ADR 015) runs against the Service Bus emulator in a container with the entities pre-created (the emulator has no management API, so it exercises
`VerifyExisting`); `CreateIfMissing` is covered by a smoke test against a real namespace, gated on `POLYTRANSIT_ASB_CONNECTION_STRING`, which CI does not set.
