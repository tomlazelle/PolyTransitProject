# Request/response

A **request** asks one endpoint a question and waits for a typed answer. It is a [command](commands.md) whose handler returns a
value, sent back to the caller as a message of a second contract. The decision and the wire details are in
[ADR 003](adr/003-request-response.md).

```
caller ── request (orders.get-total) ──▶ <endpoint>.orders.get-total._command ──▶ responder worker
caller ◀─ response (orders.total) ── <caller>._reply.<id> ◀────────────────────── (or an error response)
```

## What you declare

| | .NET | Python | TypeScript |
| --- | --- | --- | --- |
| Caller declares | `options.AddRequestSender<TRequest, TResponse>()` | `m.requests("req:1.0", "resp:1.0")` | `m.requests("req:1.0", "resp:1.0")` |
| Ask | `IRequestSender.RequestAsync<TRequest, TResponse>(endpoint, request, options, ct)` | `await m.request("req", "endpoint", payload, timeout=30)` | `await m.request("req", "endpoint", payload, { timeoutMs })` |
| Responder declares | `options.AddRequestHandler<TRequest, TResponse, THandler>()` | `m.responds("req:1.0", "resp:1.0", handler)` | `m.responds("req:1.0", "resp:1.0", handler)` |
| Reject on purpose | `throw new RequestFailureException(code, message)` | `raise RequestFailure(code, message)` | `throw new RequestFailure(code, message)` |

The request and the response are ordinary registry contracts, validated independently by both sides: the caller will not send an
invalid request, the responder will not send an invalid response, and the caller will not accept one.

## Outcomes

| What happened | Caller sees | Notes |
| --- | --- | --- |
| Answer arrived | The response payload | Validated against the response contract |
| Handler rejected on purpose (`RequestFailure`) | Request failed, with the handler's `code` and `message` | Replied at once, **not retried** |
| Handler failed every attempt | Request failed, `code = handler-failed` | Fixed text: the exception is never sent |
| Request failed its contract at the responder | Request failed, `code = invalid-request` | Fixed text, no validation detail |
| Response does not satisfy the response contract | Invalid response | Also raised for a malformed reply |
| Nothing arrived in time | **Timeout** | Says nothing about whether the handler ran |
| Endpoint does not exist | Endpoint not found | As for commands |
| Caller's cancellation | Cancelled | The request may still be processed; there is no recall |

The failure `message` is at most 1024 Unicode code points. `handler-failed` and `invalid-request` are reserved; use your own codes (`order-not-found`) for business rejections.

## Waiting, timeouts and leaks

The default timeout is 30 seconds (allowed: more than 0, at most 1 hour). It also bounds the request's life on the broker (AMQP
`expiration` and an `x-expires-at` header), so a request that nobody waits for is not processed later. Every request registers a
pending entry before it is sent and **every** exit (answer, error, timeout, cancellation, send failure, shutdown) removes it. A
response that matches no pending entry (late, duplicate, or for another process) is dropped and logged at debug level.

## Clocks and connection loss

`x-expires-at` is on the caller's clock; a responder tolerates 5 seconds of skew and otherwise skips what looks expired (a warning is logged), so keep
hosts time-synchronised. If the caller's broker connection drops, its pending requests either fail at once with *transport unavailable* or time out,
depending on the SDK; handle both. A request that cannot be answered (sent with `send`, no reply address) goes straight to the invalid queue.

## Delivery

The request is at-least-once like any command: a retry or redelivery can run the handler twice (use the [idempotency inbox](idempotency.md)
for exactly-once effects). The response is at-most-once and non-persistent; a reply sent while the caller is disconnected is lost and the
caller times out. Replies to a caller that has gone away are returned by the broker and dropped.

## Security note

A responder replies only to an address of the form `<application>._reply.<32 hex>` (`conformance/requests/reply-address.json`). A
request naming any other queue is refused, so a request cannot make a responder write into another service's queues.
