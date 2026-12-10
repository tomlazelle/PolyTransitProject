# Correlation, causation and tracing

Two different things link messages together, and PolyTransit keeps them apart:

| | Trace context | Correlation / causation |
| --- | --- | --- |
| Answers | "Which spans belong to one distributed trace?" | "Which messages belong to one business workflow, and which message caused this one?" |
| Owner | The tracing system (W3C Trace Context / OpenTelemetry) | The application and the envelope |
| Where on the wire | Transport headers `traceparent`, `tracestate` | Envelope `correlationId`, `causationId` (mirrored in `x-correlation-id`, `x-causation-id`) |
| Lifetime | One trace; sampled, may be dropped, may restart at a service boundary | The workflow, however long it takes, sampled or not |
| Required | Never. Optional and best-effort | Never. Optional, but SDKs fill them in for you |

**A trace id is never copied into a correlation id, and a correlation id is never used as a trace id.** A workflow can span many
traces (a nightly batch continues yesterday's order) and one trace can span many workflows. Both are opaque to the transport.

Neither changes the message contract, the envelope's required fields, the topology or how a message is validated. A consumer
that knows nothing about either keeps working; a producer that sends neither keeps working.

## 1. Correlation and causation

* `correlationId`: an opaque non-empty string identifying the business workflow. Every message produced as part of that workflow
  carries the same value.
* `causationId`: the `messageId` (canonical lowercase UUID) of the message whose handling produced this one.
* An empty string means "not set" and is written as `null`.
* Both are copied into the headers `x-correlation-id` / `x-causation-id` when set. The envelope is authoritative.

### 1.1 How a producer chooses the values

In this order:

1. A value the caller passes explicitly is used as given.
2. Otherwise, when the publish happens **while a message is being handled** (inside a consumer, in the same logical flow of
   control), the SDK derives it from that inbound message:
   * `causationId` = the inbound `messageId`
   * `correlationId` = the inbound `correlationId` if it has one, else the inbound `messageId`
3. Otherwise both are `null`.

So the first handler in a chain that was started without a correlation id *starts* the workflow, using the id of the message it
received, and every later hop inherits it. The rule is the same in every language (`conformance/tracing/correlation.json`), and
request/response and commands ([roadmap](ROADMAP.md) PT-301/PT-302) reuse it unchanged.

The handler's logical flow of control is the context: the .NET `AsyncLocal`, the Python `contextvars` context and the Node
`AsyncLocalStorage` store. A publish from a detached task that does not inherit that context gets no automatic values; pass them
explicitly.

### 1.2 Retries and replays

A retried or replayed message is the same message: same `messageId`, same `correlationId`/`causationId`, same `traceparent` (the
original headers are always kept, [protocol §6](protocol.md)). A message published by a retried handler therefore has the same
`causationId` on every attempt.

## 2. Trace context on the wire

W3C Trace Context, carried in two AMQP **headers** (string values, lower-case names). Nothing is added to the envelope.

| Header | Value |
| --- | --- |
| `traceparent` | `00-<32 hex trace-id>-<16 hex parent-id>-<2 hex flags>` |
| `tracestate` | Optional, the W3C `tracestate` list, passed through untouched |

**Producer.** When a trace is active and tracing is enabled, the publish span is created as a child of the current span and its
context is written to `traceparent` (and `tracestate` when non-empty). If the application has a current trace but nothing records
the SDK's own spans (for example only its web framework is instrumented), the current span's context is written instead, so the
trace still continues. When there is no active trace, or tracing is switched off, **no trace header is added**: the header set is
exactly the one in [protocol §2.2](protocol.md).

**Consumer.** Read `traceparent`; if it is valid, the receive span is a child of that remote context. A header is valid when it
matches the grammar above, the version is not `ff`, and neither the trace id nor the parent id is all zeros (version `00` is exactly
55 characters; a higher version may have more fields after the flags, which are ignored). **An absent or invalid trace header never
makes a message invalid and never fails delivery**: the consumer starts a new trace. Vectors: `conformance/tracing/traceparent.json`.

Trace headers survive retry, `_error`, `_invalid` and replay because every original header is kept.

## 3. Spans

An SDK emits the spans below through the standard API of its platform and does nothing if no tracing SDK or listener is
configured. All attributes are stable across SDKs.

| Span | Kind | Name | Covers |
| --- | --- | --- | --- |
| publish | producer | `<contract> publish` (`<contract> send` for a command) | Serialize, validate, send and wait for the broker confirm |
| receive | consumer | `<contract> process` | One delivery, from the first header read to the acknowledgement decision |
| handler | internal | `<contract> handle` | Only the application's handler, a child of the receive span |

`<contract>` is the contract name (`orders.order-submitted`). Receiving a message whose envelope cannot be read still produces a
receive span (named `process` when the contract is unknown), with outcome `invalid`.

| Attribute | On | Value |
| --- | --- | --- |
| `messaging.system` | all | `rabbitmq` |
| `messaging.operation.type` | publish, receive | `send` / `process` |
| `messaging.destination.name` | publish, receive | Exchange `message.<contract>` (queue `<endpoint>.<contract>._command` for a command) / consumer queue |
| `messaging.message.id` | publish, receive | The `messageId` |
| `messaging.message.conversation_id` | publish, receive | The `correlationId`, when set |
| `polytransit.contract.name`, `polytransit.contract.version` | all | Contract identity |
| `polytransit.message.causation_id` | publish, receive | The `causationId`, when set |
| `polytransit.delivery.attempt` | receive | Attempt number (`x-retry-count` + 1) |
| `polytransit.outcome` | receive | `ack`, `retry`, `fault`, `discard`, `defer` or `invalid` |
| `error.type` | on failure | Exception class name, or the outcome for a non-ack result |

The span status is *error* for a publish that did not succeed, a handler that threw, and a receive that ended in `retry`, `fault`,
`discard` or `invalid`; otherwise it is left unset. A `defer` (another worker holds the message) is not an error.

### 3.1 What spans and logs never contain

Observability output must be safe to ship to a third party:

* **No payload**, not as an attribute, an event, a log argument or part of a description.
* **No exception messages or stack traces** on spans. Exception text can quote the data that caused it, so a failed span records
  the exception *type* only. (The SDK's own logs keep their existing behaviour: the exception goes to the logger, which is the
  application's to configure.)
* **No headers** other than the ones in the table, and never the registry token or broker credentials.
* **No schema validation messages** on spans. They name fields; the invalid queue and the logs already carry them for operators.

`tests` in each SDK assert this by publishing a payload and throwing from a handler with distinctive secret strings and searching
every attribute, event and status description for them.

## 4. Turning it off

* **Not configured (default).** Nothing is subscribed to the spans and the application has no current trace: no span is created,
  no header is written, no cost beyond a null check. Messaging behaves exactly as before this feature.
* **Explicitly off.** .NET `options.Tracing = false`, Python `Messaging(tracing=False)`, TypeScript `tracing: false`: no span is
  created, no trace header is written and an incoming one is ignored. Correlation and causation still work, because they are
  business data, not telemetry.
* A broken tracer must never break messaging: the SDK does not let an exception from the tracing layer reach the publish or
  consume path.

## 5. Per language

| | .NET | Python | TypeScript |
| --- | --- | --- | --- |
| API | `System.Diagnostics.ActivitySource` named `PolyTransit.Client` (`MessagingRuntime.ActivitySourceName`) | `opentelemetry-api` (optional extra `polytransit[otel]`) | `@opentelemetry/api` (optional peer dependency) |
| Enable | `AddOpenTelemetry().WithTracing(t => t.AddSource("PolyTransit.Client"))`, or any `ActivityListener` | Configure an OpenTelemetry `TracerProvider`; the SDK uses the global one | Register an OpenTelemetry tracer provider and context manager (`NodeTracerProvider`) |
| Explicit correlation | `PublishAsync(msg, new PublishOptions { CorrelationId = … })` | `publish(name, payload, correlation_id=…, causation_id=…)` | `publish(name, payload, { correlationId, causationId })` |
| Current message | `MessageScope.Current` | `current_message()` | `currentMessage()` |

The Python and TypeScript SDKs work without OpenTelemetry installed; the trace features are simply inactive.

## 6. Proof across languages

`python interop/run.py` includes a workflow that crosses all three SDKs: a request into the .NET sample producer (carrying a W3C
`traceparent`) publishes `OrderSubmitted`; a Python consumer handles it and publishes `OrderCancelled` from inside the handler; a
TypeScript consumer handles that. The run passes only if all three handlers observed the **same trace id**, each receive span's
parent was the previous publish span, and the `correlationId` and `causationId` chain is the one in section 1.1.

The Go SDK writes and reads the same `traceparent` through the OpenTelemetry API. It passes the `conformance/tracing` vectors and has a test that a trace crosses a publish and a consume, but it is not part of this span-exporter chain.
