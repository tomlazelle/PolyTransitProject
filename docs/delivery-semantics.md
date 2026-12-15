# Delivery semantics

What PolyTransit promises when you publish, what it does not, and what to do about each failure. This applies to every SDK;
only the names of the exceptions differ. The behaviour is proven against a real broker with injected faults:
[.NET](../dotnet/tests/PolyTransit.IntegrationTests/PublishSemanticsTests.cs),
[Python](../python/tests/test_publish_semantics.py) and
[TypeScript](../typescript/test/publish-semantics.test.ts).

## The guarantee: at-least-once, never exactly-once

* **A successful publish means the broker confirmed it**, not that anyone processed it. The message is persistent
  (`delivery-mode 2`), published to a durable fanout exchange and delivered to the durable queues bound to it. It survives a
  broker restart once confirmed.
* **Delivery to a consumer is at-least-once.** A message is acknowledged only after its handler succeeds; a crash, a
  timeout or a restart before that means redelivery.
* **There is no exactly-once.** An ambiguous publish (below) may be retried by you, and that can create a duplicate. The
  framework does not deduplicate for you: every publish gets a fresh `messageId`. Make consumers idempotent.

## What `publish` can tell you

| Outcome | .NET | Python | TypeScript | Meaning | What to do |
| --- | --- | --- | --- | --- | --- |
| **Confirmed** | returns | returns | resolves | The broker accepted and holds the message. | Nothing. |
| **Invalid payload** | `ContractValidationException` | `ContractValidationError` | `ContractValidationError` | Failed the contract locally. **Never sent.** | Fix the payload. Retrying cannot help. |
| **Not sent: connection down** | `TransportUnavailableException` | `TransportUnavailableError` | `TransportUnavailableError` | The runtime is not ready or the connection is down. **Never sent.** | Safe to retry: no duplicate risk. |
| **Rejected (nack)** | `PublishRejectedException` | `PublishRejectedError` | `PublishRejectedError` | The broker refused the message (for example a full queue with `reject-publish`). Not confirmed. | Retry later, or back off. |
| **Unroutable** | `UnroutableMessageException` | `UnroutableMessageError` | `UnroutableMessageError` | Confirmed, but **no queue is bound** (nobody subscribed), so it was dropped. Only raised if you opt in (below). | A deployment problem, not a retry. |
| **Request timeout** | `RequestTimeoutException` | `RequestTimeoutError` | `RequestTimeoutError` | No response arrived within the timeout. The handler may or may not have run. | Retry only if the request is idempotent. |
| **Request failed** | `RequestFailedException` | `RequestFailedError` | `RequestFailedError` | The responder answered with an error (`code`, `message`; `handler-failed` / `invalid-request` are reserved) ([request-response.md](request-response.md)). | Depends on the code. |
| **Endpoint not found** | `EndpointNotFoundException` | `EndpointNotFoundError` | `EndpointNotFoundError` | A **command** (`send`) to an endpoint whose queue does not exist. A kind of *unroutable* that is **always** raised for commands, never opt-in ([commands.md](commands.md)). Nothing was delivered. | Start the receiving application (or fix the endpoint name); not a retry. |
| **Outcome unknown** | `PublishOutcomeUnknownException` | `PublishOutcomeUnknownError` | `PublishOutcomeUnknownError` | The message was sent but no confirm arrived: confirm timeout, or the connection/channel was lost first. **It may or may not be on the broker.** | Retrying may duplicate. Retry only if consumers are idempotent. |
| **Cancelled** | `OperationCanceledException` | `asyncio.CancelledError` | `AbortError` (`signal`) | **Before the send:** not sent. **While waiting for the confirm:** the outcome is unknown, exactly as above. | As above. |

The "outcome unknown" exception derives from the "connection down" one, so code that already treats a broker problem as
retryable keeps working; catch the subclass first if you need the distinction.

Do not assume that a timeout means the message was lost. In the tests the broker is frozen, the publish times out, the
broker is resumed, and the message arrives anyway.

## Unroutable messages: a delivery policy

With publish/subscribe, publishing when no one is subscribed yet is normal, so by default **it succeeds** and the broker
drops the message. If your system needs to know, turn on the mandatory check:

| SDK | Setting |
| --- | --- |
| .NET | `RabbitMq:FailOnUnroutable = true` (`RabbitMqOptions.FailOnUnroutable`) |
| Python | `Messaging(..., fail_on_unroutable=True)` |
| TypeScript | `new Messaging({ ..., failOnUnroutable: true })` |

The broker returns the message after the confirm path, so "unroutable" means *confirmed, then dropped*: the failure is
reported but nothing is on any queue.

## Timeouts

| SDK | Setting | Default |
| --- | --- | --- |
| .NET | `RabbitMq:ConfirmTimeout` | 30 s |
| Python | `Messaging(..., confirm_timeout=30.0)` | 30 s |
| TypeScript | `confirmTimeoutMs` | 30 000 ms |

## Connection loss

* While the connection is down, a publish **fails immediately** with the "not sent" error. It is not buffered silently.
* A publish that is **in flight** when the connection or channel dies fails at once with "outcome unknown", not after the
  full confirm timeout.
* Recovery is automatic (restore the connection, topology and consumers). Anything you published that was not confirmed is
  your decision to retry; the framework does not replay publishes.

Consumer-side duplicate suppression is opt-in: see [idempotency.md](idempotency.md).

## When the database change and the message must go together

`publish` only knows about the broker. If you change a database and then publish, a crash or an outage in between loses the message. The
[transactional outbox](outbox.md) (.NET, Python, TypeScript and Go on PostgreSQL; other stores in .NET) writes the message in the same local transaction as the change and publishes it afterwards:
at-least-once, never atomic across the database and the broker.

## Retry and deduplication guidance

1. Treat **confirmed** as done and **not sent** as safe to retry.
2. For **unknown**, either accept possible loss, or retry and accept possible duplicates.
3. Make handlers idempotent. Two publishes of the same business event have different `messageId`s, so deduplicate on a
   business key that is stable across retries (for example the order id plus the event type), not on `messageId` alone.
4. Consumer-side redelivery (handler threw, crash mid-handler) also repeats a message, with the same `messageId`; use that to
   spot it. See also the retry-count and error-queue rules in [protocol.md](protocol.md).

## At-least-once delivery matrix

What happens to a message in each failure, for all four SDKs (all behaviours are tested):

| Failure | Message after the failure | Duplicate possible? |
| --- | --- | --- |
| Payload fails the contract | Not sent | No |
| Publish while the connection is down | Not sent | No |
| Broker nacks | Not accepted | No |
| Confirm times out | **May be accepted** | Yes, if you retry |
| Connection lost with a confirm outstanding | **May be accepted** | Yes, if you retry |
| Cancelled before the send | Not sent | No |
| Cancelled while waiting for the confirm | **May be accepted** | Yes, if you retry |
| Broker restarts after the confirm | Kept (persistent message, durable queue) | No |
| Consumer handler fails | Parked in `<queue>._retry.<delay>` for an exponentially growing delay, then redelivered; after the last attempt in `_error` | Yes (at-least-once) |
| No queue bound (nobody subscribed) | Dropped by the broker (error only if `FailOnUnroutable`) | No |
| Handler throws | Re-published with `x-retry-count + 1`, up to the limit, then moved to the error queue | Yes (same `messageId`) |
| Consumer crashes mid-handler | Redelivered by the broker | Yes (same `messageId`) |
