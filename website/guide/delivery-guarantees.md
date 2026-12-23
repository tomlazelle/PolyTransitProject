# Delivery guarantees

After this page you know exactly what a returned `publish` means, which failures you can safely retry, and what your consumers must do because delivery is at-least-once. The behaviour is the same in every SDK; only the names of the errors differ.

## At a glance

- **Confirmed publish:** a returned publish means the broker accepted a persistent message, not that anyone processed it.
- **At-least-once delivery:** a message is acknowledged only after the handler succeeds, so redelivery is normal and there is no exactly-once.
- **Typed failures:** each outcome says whether the message may exist and whether a retry can duplicate it.
- **No hidden buffering:** with the connection down a publish fails at once as not sent, and in-flight publishes fail as unknown.
- **Same behaviour in every SDK:** only the names of the errors differ.

## The guarantee

- **A publish that returns means the broker confirmed it**, not that anyone processed it. The message is persistent, goes to a durable exchange and is delivered to the durable queues bound to it. Once confirmed, it survives a broker restart.
- **Delivery to a consumer is at-least-once.** A message is acknowledged only after your handler succeeds. A crash, a timeout or a restart before that means redelivery.
- **There is no exactly-once.** An ambiguous publish may be retried by you, and that can create a duplicate. The framework does not deduplicate for you: every publish gets a fresh `messageId`. Make consumers [idempotent](/guide/idempotency).

## What publish can tell you

Handle the result in terms of three questions: was it sent, may it have been sent, and can I retry.

::: code-group

```csharp [.NET]
try
{
    await publisher.PublishAsync(new OrderSubmitted(orderId, total, DateTimeOffset.UtcNow));
}
catch (PublishOutcomeUnknownException)       // check first: it derives from the next one
{
    // may or may not be on the broker; retry only if consumers are idempotent
}
catch (TransportUnavailableException)
{
    // never sent: safe to retry
}
catch (ContractValidationException)
{
    // never sent: fix the payload, retrying cannot help
}
```

```python [Python]
from polytransit import (ContractValidationError, PublishOutcomeUnknownError, TransportUnavailableError)

try:
    await messaging.publish("orders.order-submitted", payload)
except PublishOutcomeUnknownError:     # check first: it is a subclass of the next one
    ...                                # may or may not be on the broker; retry only if consumers are idempotent
except TransportUnavailableError:
    ...                                # never sent: safe to retry
except ContractValidationError:
    ...                                # never sent: fix the payload
```

```ts [TypeScript]
import { ContractValidationError, PublishOutcomeUnknownError, TransportUnavailableError } from "polytransit";

try {
  await messaging.publish("orders.order-submitted", payload);
} catch (e) {
  if (e instanceof PublishOutcomeUnknownError) {
    // may or may not be on the broker; retry only if consumers are idempotent
  } else if (e instanceof TransportUnavailableError) {
    // never sent: safe to retry
  } else if (e instanceof ContractValidationError) {
    // never sent: fix the payload
  } else throw e;
}
```

```go [Go]
_, err := m.Publish(ctx, "orders.order-submitted", payload)
var invalid *polytransit.ContractValidationError
switch {
case errors.Is(err, polytransit.ErrPublishOutcomeUnknown): // check first: it also matches ErrTransportUnavailable
	// may or may not be on the broker; retry only if consumers are idempotent
case errors.Is(err, polytransit.ErrTransportUnavailable):
	// never sent: safe to retry
case errors.As(err, &invalid):
	// never sent: fix the payload
}
```

:::

| Outcome | .NET | Python and TypeScript | Go | Meaning and what to do |
| --- | --- | --- | --- | --- |
| Confirmed | returns | returns | returns | Done. |
| Invalid payload | `ContractValidationException` | `ContractValidationError` | `*ContractValidationError` | Failed the contract locally and was never sent. Fix the payload. |
| Not sent, connection down | `TransportUnavailableException` | `TransportUnavailableError` | `ErrTransportUnavailable` | Never sent. Safe to retry; there is no duplicate risk. |
| Rejected | `PublishRejectedException` | `PublishRejectedError` | `ErrPublishRejected` | The broker refused it (for example a full queue). Retry later or back off. |
| Unroutable | `UnroutableMessageException` | `UnroutableMessageError` | `ErrUnroutable` | Confirmed, but no queue was bound, so it was dropped. Only raised if you opt in (below). A deployment problem. |
| Endpoint not found | `EndpointNotFoundException` | `EndpointNotFoundError` | `ErrEndpointNotFound` | A [command](/guide/commands) to an endpoint whose queue does not exist. Always raised for commands. Start the receiver or fix the name. |
| Outcome unknown | `PublishOutcomeUnknownException` | `PublishOutcomeUnknownError` | `ErrPublishOutcomeUnknown` | Sent, but no confirm arrived. It may or may not be on the broker. Retrying may duplicate. |
| Request timeout | `RequestTimeoutException` | `RequestTimeoutError` | `ErrRequestTimeout` | No response in time; the handler may or may not have run. See [Request and response](/guide/request-response). |
| Cancelled | `OperationCanceledException` | `asyncio.CancelledError` / `AbortError` | `context.Canceled` | Before the send: not sent. While waiting for the confirm: unknown, as above. |

"Outcome unknown" derives from "connection down", so code that already treats any broker problem as retryable keeps working. Catch the unknown case first when you need the distinction.

Do not assume a timeout means the message was lost. In the SDK tests the broker is frozen, the publish times out, the broker resumes, and the message arrives anyway.

## Unroutable messages

With publish/subscribe, publishing before anyone has subscribed is normal, so by default the publish **succeeds** and the broker drops the message. If your system needs to know, turn on the mandatory check. The failure is reported after the confirm: nothing is on any queue.

::: code-group

```csharp [.NET]
options.UseRabbitMq(rabbit => rabbit.FailOnUnroutable = true);
// code only: the `Messaging:RabbitMq` configuration section does not carry this setting
```

```python [Python]
messaging = Messaging("orders", registry_url=REGISTRY, amqp_url=AMQP, fail_on_unroutable=True)
```

```ts [TypeScript]
const messaging = new Messaging({ applicationName: "orders", registryUrl: REGISTRY, amqpUrl: AMQP, failOnUnroutable: true });
```

```go [Go]
m, _ := polytransit.New(polytransit.Config{ApplicationName: "orders", RegistryURL: registry, AMQPURL: amqp, FailOnUnroutable: true})
```

:::

## Timeouts and connection loss

The confirm timeout defaults to 30 seconds in every SDK: `RabbitMq:ConfirmTimeout` or `UseRabbitMq(r => r.ConfirmTimeout = ...)` in .NET, `confirm_timeout` in Python, `confirmTimeoutMs` in TypeScript, `ConfirmTimeout` in Go. Past it the outcome is unknown. See [Configuration](/guide/configuration).

- While the connection is down, a publish **fails immediately** with "not sent". It is not buffered silently.
- A publish **in flight** when the connection dies fails at once with "outcome unknown", not after the full confirm timeout.
- Recovery is automatic: the connection, topology and consumers are restored. Anything you published that was not confirmed is your decision to retry. The framework does not replay publishes.

## What happens in each failure

| Failure | Message afterwards | Duplicate possible |
| --- | --- | --- |
| Payload fails the contract | Not sent | No |
| Publish while the connection is down | Not sent | No |
| Broker rejects | Not accepted | No |
| Confirm times out | May be accepted | Yes, if you retry |
| Connection lost with a confirm outstanding | May be accepted | Yes, if you retry |
| Cancelled before the send | Not sent | No |
| Cancelled while waiting for the confirm | May be accepted | Yes, if you retry |
| Broker restarts after the confirm | Kept (persistent message, durable queue) | No |
| Nobody subscribed | Dropped by the broker (an error only with fail-on-unroutable) | No |
| Handler throws | Parked in a retry queue for an exponentially growing delay, then redelivered with the same `messageId`. After the last attempt it moves to `_error` | Yes |
| Consumer crashes mid-handler | Redelivered by the broker | Yes |

## What your consumers must do

1. **Treat redelivery as normal.** A handler can run more than once for one message, with the same `messageId`.
2. **Deduplicate on something stable.** Two publishes of the same business event have different `messageId`s. If you retry a publish after an unknown outcome, deduplicate on a business key that is stable across retries (for example the order id and the event type), not on `messageId` alone.
3. **Turn on the inbox** if you want the framework to suppress redelivered message ids. It is opt-in; see [Idempotent consumers](/guide/idempotency). Duplicate suppression does not make external side effects exactly-once.
4. **Let failures throw.** A handler that fails is retried with backoff and then parked in the error queue. See [Retries and error queues](/guide/error-handling).

## Ordering

Messages are not globally ordered. Competing workers, retries and backoff reorder them. Do not build logic that depends on arrival order. The one ordering feature is [outbox](/guide/outbox) ordering keys, which publish the messages of one key one at a time in order; only the .NET writer sets them. In .NET, `RabbitMq:ConsumerConcurrency` (default 1) controls how many messages one queue handles at the same time, but retries still reorder.

## When the database change and the message must go together

`publish` only knows about the broker. If you change a database and then publish, a crash or an outage in between loses the message. The [transactional outbox](/guide/outbox) writes the message in the same local transaction as the change and publishes it afterwards. It is still at-least-once, never atomic across the database and the broker.

## Next

- [Idempotent consumers](/guide/idempotency)
- [Retries and error queues](/guide/error-handling)
- [Transactional outbox](/guide/outbox)

## Going deeper

- [Delivery semantics](https://github.com/tomlazelle/PolyTransitProject/blob/main/docs/delivery-semantics.md)
- [Wire protocol](https://github.com/tomlazelle/PolyTransitProject/blob/main/docs/protocol.md)
