# Request and response

After this page you can ask another service a question and wait for a typed answer, reject a request on purpose, and handle the timeout and failure cases.

A request is a [command](/guide/commands) whose handler returns a value. The value is sent back to the caller as a message of a second contract. Both contracts are validated on both sides.

```text
caller ── request (orders.get-total) ──▶ <endpoint>.orders.get-total._command ──▶ responder
caller ◀─ response (orders.total) ── <caller>._reply.<id> ◀───────────────────── (or an error reply)
```

::: warning Support
Request/response is native in all four SDKs on RabbitMQ, on Azure Service Bus (a session-enabled reply queue per application, one session per process) and AWS SNS/SQS (a short-lived reply queue per process). Nothing degrades to a command where it is not available. See `docs/feature-matrix.json` and the [feature matrix](/reference/feature-matrix).
:::

## At a glance

- **Typed answers:** a request is a command whose handler returns a value, validated against a second contract on both sides.
- **Reject on purpose:** a handler can fail a request with your own code and message, without retries.
- **Defined outcomes:** timeout, endpoint not found, cancelled, handler-failed and invalid responses each have their own result.
- **Timeout:** 30 s by default in .NET, Python and TypeScript, and an explicit argument in Go; always above zero and at most one hour, and it also limits the request's life on the broker.
- **Support:** native on RabbitMQ, Azure Service Bus and AWS SNS/SQS in all four SDKs.

## The contracts

The example uses two contracts you register like any other (they are not part of the repository's `contracts/` folder). The request, `orders.get-total:1.0`:

```json
{
  "$schema": "https://json-schema.org/draft/2020-12/schema",
  "$id": "orders.get-total:1.0",
  "type": "object",
  "additionalProperties": false,
  "required": ["orderId"],
  "properties": { "orderId": { "type": "string", "format": "uuid" } }
}
```

and the response, `orders.total:1.0`:

```json
{
  "$schema": "https://json-schema.org/draft/2020-12/schema",
  "$id": "orders.total:1.0",
  "type": "object",
  "additionalProperties": false,
  "required": ["orderId", "total"],
  "properties": {
    "orderId": { "type": "string", "format": "uuid" },
    "total": { "type": "number", "minimum": 0 }
  }
}
```

The request and the response must be different contracts.

## Answer a request

The responder is the application whose name is the endpoint. Its handler returns the response payload, and the SDK validates it against the response contract before sending.

::: code-group

```csharp [.NET]
using PolyTransit.Consumers;
using PolyTransit.Contracts;
using PolyTransit.Publishing;

[MessageContract("orders.get-total", Version = "1.0")]
public sealed record GetTotal(Guid OrderId);

[MessageContract("orders.total", Version = "1.0")]
public sealed record OrderTotal(Guid OrderId, decimal Total);

public sealed class GetTotalHandler : IRequestHandler<GetTotal, OrderTotal>
{
    public Task<OrderTotal> HandleAsync(MessageContext<GetTotal> context, CancellationToken ct) =>
        Task.FromResult(new OrderTotal(context.Message.OrderId, 125.50m));
}

// Program.cs, application name "order-service"
options.UseRabbitMq();
options.AddRequestHandler<GetTotal, OrderTotal, GetTotalHandler>();
```

```python [Python]
from polytransit import Messaging

async def get_total(ctx):
    return {"orderId": ctx.payload["orderId"], "total": 125.5}

m = Messaging("order-service", registry_url=..., amqp_url=...)
m.responds("orders.get-total:1.0", "orders.total:1.0", get_total)
```

```ts [TypeScript]
import { Messaging } from "polytransit";

const m = new Messaging({ applicationName: "order-service", registryUrl, amqpUrl });
m.responds("orders.get-total:1.0", "orders.total:1.0", (ctx) => ({
  orderId: ctx.payload.orderId,
  total: 125.5,
}));
```

```go [Go]
_ = m.Responds("orders.get-total:1.0", "orders.total:1.0",
	func(ctx context.Context, msg *polytransit.Message) (any, error) {
		var in struct {
			OrderID string `json:"orderId"`
		}
		if err := msg.Decode(&in); err != nil {
			return nil, err
		}
		return map[string]any{"orderId": in.OrderID, "total": 125.5}, nil
	})
```

:::

Workers sharing an application name compete, as for commands.

## Ask

::: code-group

```csharp [.NET]
using PolyTransit.Publishing;
using PolyTransit.Transport;

// Program.cs
options.UseRabbitMq();
options.AddRequestSender<GetTotal, OrderTotal>();

// where you ask
try
{
    var reply = await requests.RequestAsync<GetTotal, OrderTotal>(
        "order-service", new GetTotal(orderId),
        new RequestOptions { Timeout = TimeSpan.FromSeconds(10) }, ct);
    Console.WriteLine(reply.Total);
}
catch (RequestTimeoutException)  { /* nothing arrived in time */ }
catch (RequestFailedException ex) { Console.WriteLine($"{ex.Code}: {ex.Reason}"); }
catch (EndpointNotFoundException) { /* no such endpoint */ }
```

```python [Python]
from polytransit import EndpointNotFoundError, RequestFailedError, RequestTimeoutError

m.requests("orders.get-total:1.0", "orders.total:1.0")
# after start:
try:
    reply = await m.request("orders.get-total", "order-service",
                            {"orderId": "f779d3b7-7792-4e25-b93f-90eac0658ef4"}, timeout=10)
    print(reply["total"])
except RequestTimeoutError:
    ...   # nothing arrived in time
except RequestFailedError as ex:
    print(ex.code, ex.reason)
except EndpointNotFoundError:
    ...   # no such endpoint
```

```ts [TypeScript]
import { EndpointNotFoundError, RequestFailedError, RequestTimeoutError } from "polytransit";

m.requests("orders.get-total:1.0", "orders.total:1.0");
// after start:
try {
  const reply = await m.request("orders.get-total", "order-service",
    { orderId: "f779d3b7-7792-4e25-b93f-90eac0658ef4" }, { timeoutMs: 10_000 });
  console.log(reply.total);
} catch (err) {
  if (err instanceof RequestTimeoutError) { /* nothing arrived in time */ }
  else if (err instanceof RequestFailedError) console.log(err.code, err.reason);
  else if (err instanceof EndpointNotFoundError) { /* no such endpoint */ }
  else throw err;
}
```

```go [Go]
_ = m.Requests("orders.get-total:1.0", "orders.total:1.0")
// after Start:
out, err := m.Request(ctx, "orders.get-total", "order-service",
	map[string]any{"orderId": "f779d3b7-7792-4e25-b93f-90eac0658ef4"}, 10*time.Second)
var failed *polytransit.RequestFailedError
switch {
case err == nil:
	fmt.Println(string(out)) // the validated response, as JSON
case errors.Is(err, polytransit.ErrRequestTimeout):
	// nothing arrived in time
case errors.As(err, &failed):
	fmt.Println(failed.Code, failed.Reason)
case errors.Is(err, polytransit.ErrEndpointNotFound):
	// no such endpoint
default:
	return err
}
```

:::

## Reject a request on purpose

When the request is valid but the answer is "no", reject it with your own code. The caller gets a failed request with your code and message at once, and the request is not retried.

::: code-group

```csharp [.NET]
throw new RequestFailureException("order-not-found", $"No order {context.Message.OrderId}");
```

```python [Python]
from polytransit import RequestFailure
raise RequestFailure("order-not-found", f"No order {ctx.payload['orderId']}")
```

```ts [TypeScript]
import { RequestFailure } from "polytransit";
throw new RequestFailure("order-not-found", `No order ${ctx.payload.orderId}`);
```

```go [Go]
failure, err := polytransit.NewRequestFailure("order-not-found", "No order "+in.OrderID)
if err != nil {
	return nil, err
}
return nil, failure
```

:::

A code is lower-case letters, digits and `-`, starting with a letter, up to 64 characters. The message is at most 1024 Unicode code points. `handler-failed` and `invalid-request` are reserved; use your own codes for business rejections.

## Outcomes

| What happened | The caller sees | Notes |
| --- | --- | --- |
| Answer arrived | The response payload | Validated against the response contract |
| Handler rejected on purpose | Request failed with your `code` and `message` | Replied at once, not retried |
| Handler failed every attempt | Request failed, `code = handler-failed` | Fixed text: the exception is never sent to the caller |
| Request failed its contract at the responder | Request failed, `code = invalid-request` | Fixed text, no validation detail |
| Response breaks the response contract | Invalid response (`InvalidResponseException`, `InvalidResponseError`, `ErrInvalidResponse`) | Also raised for a malformed reply |
| Nothing arrived in time | Timeout | Says nothing about whether the handler ran |
| Endpoint does not exist | Endpoint not found | As for commands |
| The caller cancels | Cancelled | The request may still be processed; there is no recall |

## Timeouts

The default timeout is 30 seconds in .NET (`RequestOptions.Timeout`), Python (`timeout=`) and TypeScript (`timeoutMs`). Go has no default: `Request` takes a mandatory `timeout` and returns an error for zero, a negative value or more than one hour. In every SDK it must be above zero and at most one hour. It also limits the request's life on the broker, so a request nobody is waiting for is not processed later. A timeout does not mean the handler did not run: only retry a request that is safe to repeat.

A response that matches no waiting caller (late, duplicate, or for another process) is dropped. Responses are not persistent: a reply sent while the caller is disconnected is lost and the caller times out. If the caller's broker connection drops, its pending requests either fail at once as transport unavailable or time out, depending on the SDK; handle both.

The expiry is on the caller's clock and a responder tolerates five seconds of skew, so keep hosts time-synchronised.

## Delivery

The request is at-least-once like any command, so a retry or a redelivery can run the handler twice. Use the [inbox](/guide/idempotency) for effects that must happen once. The response is at-most-once.

A responder replies only to a private reply queue of the form `<application>._reply.<32 hex>`, so a request cannot make it write into another service's queues.

## Next

- [Commands](/guide/commands)
- [Retries and error queues](/guide/error-handling)
- [Idempotent consumers](/guide/idempotency)

## Going deeper

- [Request/response](https://github.com/tomlazelle/PolyTransitProject/blob/main/docs/request-response.md)
