# Observability

After this page you can follow one business workflow across services and languages with correlation ids, continue a distributed trace through the broker, and send PolyTransit's spans and metrics to OpenTelemetry.

## At a glance

- **Two kinds of linking:** W3C trace context for distributed traces, and correlation and causation ids for business workflows.
- **Automatic ids:** a publish inside a handler inherits `correlationId` and sets `causationId` to the id of the message being handled.
- **Spans for every step:** publish, receive and handler, using each platform's standard tracing API, and none if no tracer is configured.
- **Safe by design:** spans never contain payloads, exception messages or credentials.
- **Gap:** only .NET exposes metrics; Python, TypeScript and Go emit traces and correlation ids only.

## Two ways messages are linked

PolyTransit keeps them apart on purpose.

| | Trace context | Correlation and causation |
| --- | --- | --- |
| Answers | Which spans belong to one distributed trace? | Which messages belong to one business workflow, and which message caused this one? |
| Owner | Your tracing system (W3C Trace Context) | The application and the message envelope |
| On the wire | Headers `traceparent`, `tracestate` | Envelope fields `correlationId`, `causationId`, mirrored in headers `x-correlation-id`, `x-causation-id` |
| Lifetime | One trace, which may be sampled away | The whole workflow, sampled or not |

A trace id is never copied into a correlation id, and the reverse. Neither changes the contract or how a message is validated, and a consumer that knows nothing about them keeps working.

## Correlation and causation

You normally write no code. When you publish while handling a message, the SDK fills both ids from the message being handled:

- `causationId` is the inbound `messageId`.
- `correlationId` is the inbound `correlationId` if it has one, otherwise the inbound `messageId`.

So the first handler in a chain started without a correlation id starts the workflow, and every later hop inherits it. The rule is the same in every language. A retried or replayed message keeps its `messageId`, `correlationId`, `causationId` and `traceparent`.

To set them yourself, or to read the current message:

::: code-group

```csharp [.NET]
await publisher.PublishAsync(message, new PublishOptions { CorrelationId = "checkout-8841", CausationId = parentId });

var current = MessageScope.Current;   // the message being handled, or null outside a handler
```

```python [Python]
from polytransit import current_message

await messaging.publish("orders.order-submitted", payload,
                        correlation_id="checkout-8841", causation_id=parent_id)

msg = current_message()   # the message being handled, or None outside a handler
```

```ts [TypeScript]
import { currentMessage } from "polytransit";

await messaging.publish("orders.order-submitted", payload,
  { correlationId: "checkout-8841", causationId: parentId });

const msg = currentMessage();   // the message being handled, or undefined outside a handler
```

```go [Go]
// inside a handler, publish with the handler's ctx and both ids are filled in for you
_, err := m.Publish(ctx, "orders.order-submitted", payload,
	polytransit.WithCorrelationID("checkout-8841"), polytransit.WithCausationID(parentID))
```

:::

The handler's flow of control is the context: .NET `AsyncLocal`, Python `contextvars`, Node `AsyncLocalStorage`, Go the `context.Context` passed to your handler. A publish from a detached task that does not inherit that context gets no automatic values, so pass them explicitly.

## Spans

An SDK emits these through its platform's standard tracing API, and does nothing if no tracer is configured.

| Span | Kind | Name | Covers |
| --- | --- | --- | --- |
| publish | producer | `<contract> publish` (`<contract> send` for a command) | Serialize, validate, send, wait for the broker confirm |
| receive | consumer | `<contract> process` | One delivery, up to the acknowledgement decision |
| handler | internal | `<contract> handle` | Only your handler, a child of the receive span |

For example, `orders.order-submitted publish`. Useful attributes:

| Attribute | Value |
| --- | --- |
| `messaging.system` | The transport in use: `rabbitmq`, `servicebus` or `aws_sqs`. On AWS an event publish span reports `aws_sns`, because events go to an SNS topic. A custom or in-memory transport reports its provider name |
| `messaging.destination.name` | The broker entity published to: the RabbitMQ exchange (`message.<contract>`) or command queue (`<endpoint>.<contract>._command`), the Service Bus topic (`<contract>`) or command queue (`<endpoint>/<contract>._command`), or the SNS topic or command queue on AWS (with your name prefix). A custom or in-memory transport reports the RabbitMQ names |
| `messaging.message.id` | The `messageId` |
| `messaging.message.conversation_id` | The `correlationId`, when set |
| `polytransit.message.causation_id` | The `causationId`, when set |
| `polytransit.contract.name`, `polytransit.contract.version` | Contract identity |
| `polytransit.delivery.attempt` | Attempt number on receive |
| `polytransit.outcome` | On receive: `ack`, `retry`, `fault`, `discard`, `defer` or `invalid` |
| `error.type` | Exception class name, or the outcome, on failure |

The span status is error for a publish that did not succeed, a handler that threw, and a receive ending in `retry`, `fault`, `discard` or `invalid`.

**What spans never contain:** the payload, exception messages or stack traces (only the exception type), validation messages, headers other than those above, and broker credentials or the registry token. A broken tracer never breaks publishing or consuming.

On the wire, the producer writes `traceparent` (and `tracestate` when non-empty). The consumer's receive span becomes a child of it. An absent or invalid trace header never makes a message invalid: the consumer simply starts a new trace.

## Hook up OpenTelemetry

::: code-group

```csharp [.NET]
using OpenTelemetry.Metrics;
using OpenTelemetry.Trace;

builder.Services.AddOpenTelemetry()
    .WithTracing(t => t.AddSource("PolyTransit.Client").AddOtlpExporter())
    .WithMetrics(m => m.AddMeter("PolyTransit.Client", "PolyTransit.Outbox").AddOtlpExporter());
```

```python [Python]
# pip install --pre "polytransit[otel]"   (adds opentelemetry-api; the SDK and exporter are yours to choose)
from opentelemetry import trace
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import BatchSpanProcessor

provider = TracerProvider()
provider.add_span_processor(BatchSpanProcessor(my_exporter))
trace.set_tracer_provider(provider)   # PolyTransit uses the global provider
```

```ts [TypeScript]
// npm install @opentelemetry/api   (the SDK's optional peer dependency)
// npm install @opentelemetry/context-async-hooks @opentelemetry/sdk-trace-base   (your tracing setup), plus the exporter you choose
import { context, trace } from "@opentelemetry/api";
import { AsyncLocalStorageContextManager } from "@opentelemetry/context-async-hooks";
import { BasicTracerProvider, BatchSpanProcessor } from "@opentelemetry/sdk-trace-base";

context.setGlobalContextManager(new AsyncLocalStorageContextManager().enable());
trace.setGlobalTracerProvider(new BasicTracerProvider({ spanProcessors: [new BatchSpanProcessor(myExporter)] }));
```

```go [Go]
// the OpenTelemetry API is a dependency of the SDK; PolyTransit uses the global provider unless you pass one
tp := sdktrace.NewTracerProvider(sdktrace.WithBatcher(myExporter))
otel.SetTracerProvider(tp)
// or per application:
m, _ := polytransit.New(polytransit.Config{ApplicationName: "orders", RegistryURL: registry, AMQPURL: amqp, TracerProvider: tp})
```

:::

`myExporter` stands for whichever OpenTelemetry exporter you use (OTLP, console, and so on). In .NET the SDK uses `System.Diagnostics.ActivitySource` named `PolyTransit.Client`, so any listener works, not only OpenTelemetry. Without a configured tracer provider or listener, no spans are created and no trace header is written unless your application already has an active trace, in which case its context is propagated so the trace continues.

To turn tracing off entirely, set `Tracing = false` (.NET), `tracing=False` (Python), `tracing: false` (TypeScript) or `DisableTracing: true` (Go). No span is created, no trace header is written and an incoming one is ignored. Correlation and causation ids still work, because they are business data.

## Metrics

::: warning Support
Only .NET exposes metrics. Python, TypeScript and Go emit traces and correlation ids only. Source: the telemetry code of each SDK.
:::

| Meter (.NET) | Instruments |
| --- | --- |
| `PolyTransit.Client` | `polytransit.contract.refresh` (runtime contract refreshes, tagged by outcome and contract) |
| `PolyTransit.Outbox` | `polytransit.outbox.published`, `.retried`, `.poisoned`, `.claims_lost`, `.round_errors` (tag `scope`) |
| `PolyTransit.Scheduling` | `polytransit.scheduling.body_store.operations`, `.duration`, `.bytes`, `.swept` |
| `PolyTransit.AzureServiceBus` | `polytransit.asb.published`, `.publish_failed`, `.settled`, `.abandoned`, `.lock_lost` |
| `PolyTransit.AwsSnsSqs` | counters `polytransit.aws.published`, `.publish_failed`, `.settled`, `.abandoned`, `.visibility_extended` (a handler outlived its visibility timeout and it was extended) and `.unrecognized` (a message without PolyTransit headers was parked: the one to alert on); and the gauge `polytransit.aws.parking_depth` (tag `queue`: messages waiting in each consumed queue's parking queue, polled every `AwsSnsSqsOptions.ParkingDepthInterval`) |

Alert on a growing outbox backlog (a query, not a metric), a rising `polytransit.outbox.poisoned`, and `polytransit.outbox.round_errors`. Python, TypeScript and Go outbox dispatchers expose counters on `dispatcher.stats` / `d.Stats()` instead.

## Across languages

The repository's `interop/run.py` runs a workflow across the .NET, Python and TypeScript SDKs: a request carrying a W3C `traceparent` reaches a .NET producer, a Python consumer handles the event and publishes a second one, and a TypeScript consumer handles that. It passes only when all three handlers observed the same trace id and the correlation and causation chain is the one described above. The Go SDK writes and reads the same `traceparent` and passes the shared `conformance/tracing` vectors, but is not part of that chain.

## Next

- [Health checks](/guide/health)
- [Retries and error queues](/guide/error-handling)
- [Running in production](/operations/running)

## Going deeper

- [Observability wiki page](https://github.com/tomlazelle/PolyTransitProject/wiki/Observability)
- [Wire protocol](https://github.com/tomlazelle/PolyTransitProject/blob/main/docs/protocol.md)
