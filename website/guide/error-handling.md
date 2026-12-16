# Retries and error queues

After this page you know what happens when a handler fails, how to tune the retry delay and the number of attempts, how to send a hopeless message straight to the invalid queue, and where poison messages end up.

## At a glance

- **Automatic retries:** a failed handler is retried with exponential backoff, 5 attempts in total by default.
- **Waiting in the broker:** a retrying message holds no worker and survives a restart.
- **Poison messages kept:** after the last attempt a message moves to `<queue>._error` instead of blocking the ones behind it.
- **Skip the retries:** signal an invalid message and it goes straight to `<queue>._invalid`.
- **One settlement model on the cloud adapters:** six intents (`Ack`, `Retry`, `Defer`, `Fault`, `Invalid`, `Discard`) map onto Azure Service Bus and AWS SNS/SQS.

## What a handler should do

| You want | .NET | Python | TypeScript | Go |
| --- | --- | --- | --- | --- |
| Acknowledge | return | return | return / resolve | `return nil` |
| Fail this attempt, try again later | throw | raise | throw | `return err` (a panic also counts) |
| This message can never succeed: skip the retries | throw `InvalidMessageException` | raise `InvalidMessageError` | throw `InvalidMessageError` | return an error wrapping `ErrInvalidMessage` |

Any other exception is a failed attempt. Do not catch and swallow an error you want retried; the SDK only knows a handler failed if it throws.

::: code-group

```csharp [.NET]
using PolyTransit.Client.Consuming;
using PolyTransit.Consumers;

public sealed class OrderSubmittedConsumer : IMessageConsumer<OrderSubmitted>
{
    public async Task ConsumeAsync(MessageContext<OrderSubmitted> context, CancellationToken ct)
    {
        if (context.Message.Total > 1_000_000m)
            throw new InvalidMessageException("Total is out of the supported range.");   // goes to _invalid, no retries
        await SaveAsync(context.Message, ct);   // any exception here is retried
    }
}
```

```python [Python]
from polytransit import InvalidMessageError

async def on_order(ctx):
    if ctx.payload["total"] > 1_000_000:
        raise InvalidMessageError("Total is out of the supported range.")   # goes to _invalid, no retries
    await save(ctx.payload)   # any exception here is retried
```

```ts [TypeScript]
import { InvalidMessageError } from "polytransit";

m.consumes("orders.order-submitted:1.0", async (ctx) => {
  if (ctx.payload.total > 1_000_000)
    throw new InvalidMessageError("Total is out of the supported range."); // goes to _invalid, no retries
  await save(ctx.payload); // any throw here is retried
});
```

```go [Go]
func onOrder(ctx context.Context, msg *polytransit.Message) error {
	var order struct{ Total float64 `json:"total"` }
	if err := msg.Decode(&order); err != nil {
		return err
	}
	if order.Total > 1_000_000 {
		return fmt.Errorf("%w: total is out of the supported range", polytransit.ErrInvalidMessage) // _invalid, no retries
	}
	return save(ctx, order) // any error here is retried
}
```

:::

## The retry cycle

When a handler fails and attempts remain, the SDK parks the message in a wait queue for the retry delay, then delivers it again with `x-retry-count` incremented. The wait happens in the broker, not in your process, so a retrying message does not hold a worker, and it survives a restart.

```text
orders.order-submitted               your consumer queue
   │  handler throws
   ▼
<queue>._retry.<delay-ms>            waits, then returns to the consumer queue (x-retry-count + 1)
   │  attempts used up
   ▼
<queue>._error                       kept for you to inspect and replay
```

`MaxConsumerAttempts` (default 5) is the total number of tries including the first, so the defaults retry four times. The delay before retry *n* is `min(max, initial × factor^(n-1))`: with the defaults 1 s, 2 s, 4 s, 8 s. With jitter on (the default), each wait is either its full delay or half of it, chosen at random, so a burst of failures does not retry in lockstep. An initial delay of 0 redelivers immediately.

| Setting | Default | .NET (`MessagingOptions`) | Python (`Messaging(...)`) | TypeScript | Go (`Config`) |
| --- | --- | --- | --- | --- | --- |
| Total attempts | 5 | `MaxConsumerAttempts` | `max_consumer_attempts` | `maxConsumerAttempts` | `MaxConsumerAttempts` |
| First delay | 1 s | `RetryInitialDelay` | `retry_initial_delay` (seconds) | `retryInitialDelayMs` | `Retry.InitialDelay` |
| Longest delay | 1 min | `RetryMaxDelay` | `retry_max_delay` | `retryMaxDelayMs` | `Retry.MaxDelay` |
| Growth factor | 2.0 | `RetryBackoffFactor` | `retry_backoff_factor` | `retryBackoffFactor` | `Retry.BackoffFactor` |
| Jitter | on | `RetryJitter` | `retry_jitter` | `retryJitter` | `Retry.NoJitter` (inverted) |
| Drop instead of retry | off | `OnConsumerFailure = Discard` | `discard_on_failure` | `discardOnFailure` | `DiscardOnFailure` |

In .NET these are settable in code or in configuration under `Messaging:`. In Go, `Retry` is a `*polytransit.RetryConfig`; leave it `nil` for the defaults. `DefaultRetry()` returns them.

::: code-group

```csharp [.NET]
builder.Services.AddMessaging(builder.Configuration.GetSection("Messaging"), options =>
{
    options.UseRabbitMq();
    options.MaxConsumerAttempts = 8;
    options.RetryInitialDelay = TimeSpan.FromSeconds(2);
    options.RetryMaxDelay = TimeSpan.FromMinutes(5);
    options.AddConsumer<OrderSubmitted, OrderSubmittedConsumer>();
});
```

```python [Python]
m = Messaging("order-audit", registry_url=..., amqp_url=...,
              max_consumer_attempts=8, retry_initial_delay=2.0, retry_max_delay=300.0)
```

```ts [TypeScript]
const m = new Messaging({
  applicationName: "order-audit", registryUrl, amqpUrl,
  maxConsumerAttempts: 8, retryInitialDelayMs: 2_000, retryMaxDelayMs: 300_000,
});
```

```go [Go]
retry := polytransit.DefaultRetry()
retry.InitialDelay = 2 * time.Second
retry.MaxDelay = 5 * time.Minute
m, _ := polytransit.New(polytransit.Config{
	ApplicationName: "order-audit", RegistryURL: registry, AMQPURL: amqp,
	MaxConsumerAttempts: 8, Retry: &retry,
})
```

:::

A retried message is the same message: same `messageId`, same correlation and causation ids, same trace. Retry headers (`x-retry-count`, `x-retry-reason`, `x-retry-timestamp`, `x-original-queue`) are added to it. Because the delivery repeats, handlers must tolerate it: see [Idempotent consumers](/guide/idempotency).

## Poison messages

A message whose handler fails on every attempt is moved to `<queue>._error` with `x-error-reason`, `x-error-timestamp` and `x-error-consumer` added. It leaves the main queue, so one bad message cannot block the ones behind it. The message is kept, never dropped, unless you chose `Discard`.

A message that fails validation, names an unknown contract version, or whose handler signals it is invalid goes to `<queue>._invalid` instead, with the `x-invalid-*` headers described in [Validation](/guide/validation). It is not retried.

If the broker cannot take the copy for the retry or error queue, the SDK keeps the original and tries again rather than losing it.

To look at what is in `_error` and `_invalid` and to put messages back after you have fixed the cause, see [Inspecting and replaying failures](/operations/replay). A replay keeps the message id and starts a fresh set of attempts.

Failed requests behave differently for the caller: a request whose handler fails every attempt is answered with a failed response (`handler-failed`), and one that fails validation with `invalid-request`. See [Request and response](/guide/request-response).

## Settlement on the cloud adapters

A handler's result is turned into one of six intents, and each transport maps the intent onto its broker:

| Intent | Meaning | Azure Service Bus | AWS SNS/SQS |
| --- | --- | --- | --- |
| `Ack` | Handled | complete | delete |
| `Retry` | Failed, attempts left | schedule a copy for the delay (`x-retry-count` + 1), complete the original | send a copy with a delivery delay, delete the original |
| `Defer` | Look again later, no attempt spent | schedule a copy, `x-retry-count` unchanged | the same |
| `Fault` | Failed, attempts used up | dead-letter, reason `fault` | send to the parking queue (`__dlq`), reason `fault` |
| `Invalid` | Failed validation or marked invalid | dead-letter, reason `invalid` | parking queue, reason `invalid` |
| `Discard` | Dropped on purpose | complete | delete |

The copy is written before the original is removed, so a crash between the two duplicates a message instead of losing it. The canonical `x-message-id` never changes across retries, parking and replay; the broker's own id for a retry copy may. If a settlement itself fails (a lost lock or visibility, a lost connection), the delivery is abandoned and the broker redelivers it; the broker's own delivery limit then dead-letters it, so infrastructure failures also end in a dead-letter queue, never in silent loss.

Two counters run side by side: PolyTransit's `x-retry-count` counts handler failures, and the broker's delivery count counts infrastructure failures. Details, lock renewal and replay recipes are on the transport pages: [Azure Service Bus](/transports/azure-service-bus) and [AWS SNS/SQS](/transports/aws-sns-sqs).

## Next

- [Idempotent consumers](/guide/idempotency)
- [Inspecting and replaying failures](/operations/replay)
- [Delivery guarantees](/guide/delivery-guarantees)

## Going deeper

- [ADR 001: delayed retry topology](https://github.com/tomlazelle/PolyTransitProject/blob/main/docs/adr/001-delayed-retry-topology.md)
- [Protocol: consumer failure rules](https://github.com/tomlazelle/PolyTransitProject/blob/main/docs/protocol.md)
- [Azure Service Bus reliability](https://github.com/tomlazelle/PolyTransitProject/blob/main/docs/azure-service-bus.md) and [AWS SNS/SQS reliability](https://github.com/tomlazelle/PolyTransitProject/blob/main/docs/aws-sns-sqs.md)
