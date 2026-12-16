# Health checks

After this page you can expose readiness and liveness endpoints for a messaging service, and you know which conditions make it report not ready.

## At a glance

- **Readiness from the SDK:** `is_ready`, `isReady`, `IsReady()` or the .NET messaging health check tells you when to take traffic.
- **Clear not-ready conditions:** starting, a failed startup, a dropped broker connection and shutting down.
- **Self-healing:** after a connection drop the SDK restores connection, topology and consumers, and the service becomes ready again.
- **Liveness stays separate:** keep it independent of the broker so a broker outage does not restart a process that would recover.
- **Gap:** ready-made health check classes, including the outbox dispatcher check, exist only in .NET; elsewhere you build the endpoint yourself.

## Expose readiness

::: code-group

```csharp [.NET]
using PolyTransit.Client.Hosting;
using Microsoft.AspNetCore.Diagnostics.HealthChecks;

builder.Services.AddHealthChecks().AddMessaging();   // tagged "ready" by default

var app = builder.Build();
app.MapHealthChecks("/health/live", new HealthCheckOptions { Predicate = _ => false });
app.MapHealthChecks("/health/ready", new HealthCheckOptions { Predicate = c => c.Tags.Contains("ready") });
```

```python [Python]
# messaging is the started Messaging instance; wire this into your web framework's readiness route
def ready() -> tuple[int, str]:
    return (200, "ready") if messaging.is_ready else (503, "not ready")
```

```ts [TypeScript]
import http from "node:http";

// messaging is the started Messaging instance
http.createServer((req, res) => {
  if (req.url === "/health/live") { res.writeHead(200).end("live"); return; }
  if (req.url === "/health/ready") { res.writeHead(messaging.isReady ? 200 : 503).end(); return; }
  res.writeHead(404).end();
}).listen(8080);
```

```go [Go]
// m is the started *polytransit.Messaging
http.HandleFunc("/health/live", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })
http.HandleFunc("/health/ready", func(w http.ResponseWriter, _ *http.Request) {
	if !m.IsReady() {
		w.WriteHeader(http.StatusServiceUnavailable)
		return
	}
	w.WriteHeader(http.StatusOK)
})
```

:::

The .NET snippet is the pattern used by the `Outbox.Worker` sample. Python exposes `is_ready` as a property, TypeScript `isReady` as a getter, and Go `IsReady()` as a method; the Python, TypeScript and Go snippets above show the check, not a specific web framework, because the SDKs ship no HTTP server.

## What makes a service not ready

A service is ready only when all of these hold:

- The contracts it needs are loaded and the validators compiled.
- The transport is connected and the consumer topology (queues and bindings) is declared.
- The application has not begun stopping.

It reports not ready when:

| Condition | .NET state | Notes |
| --- | --- | --- |
| Still starting: loading contracts, connecting, declaring topology | `NotStarted`, `Starting` | Not an error; the orchestrator should wait. |
| Startup failed: a contract is missing from the registry, a schema is invalid, or the registry or broker was unreachable and the startup retry window ran out | `Faulted` | The health result carries the failure message. |
| The broker connection dropped after start | `Ready` but the transport reports disconnected | Reported as unhealthy "recovering". Automatic recovery restores the connection, topology and consumers, and the service becomes ready again. |
| Shutting down | `Stopping`, `Stopped` | Stop sending traffic. |

The .NET health result includes `state` and the number of loaded `contracts` as data. While the connection is down, publishes fail immediately with a "not sent" error; see [Delivery guarantees](/guide/delivery-guarantees).

Set `StartupRetryTimeout` (see [Configuration](/guide/configuration)) if the service starts alongside its broker and registry: it keeps retrying an unreachable dependency instead of becoming `Faulted` at once. A missing contract or an invalid schema always fails immediately.

## Readiness versus liveness

Use **readiness** to take an instance out of rotation, and keep **liveness** independent of the broker. If the broker is down and your liveness probe fails, the orchestrator restarts a process that would recover on its own. The .NET sample maps `/health/live` with `Predicate = _ => false`, which runs no checks and only proves the process answers.

## The outbox worker

A dispatcher process also needs to know its dispatch loop is alive. In .NET:

```csharp
builder.Services.AddHealthChecks()
    .AddMessaging(tags: ["ready"])
    .AddOutboxDispatcherCheck(tags: ["ready"]);
```

`AddOutboxDispatcherCheck()` is unhealthy when the last dispatch round could not reach the database, or when no round has finished for a long time while messaging is ready. It is healthy before the first round, so a starting worker is not restarted. In Python, TypeScript and Go, read the dispatcher's statistics (`dispatcher.stats`, `d.Stats()`) and alert on a rising round-error count. See [Transactional outbox](/guide/outbox).

::: warning Support
The ready-made health check classes exist only in .NET (`AddMessaging()` and `AddOutboxDispatcherCheck()`). In the other SDKs you build the endpoint from `is_ready` / `isReady` / `IsReady()`. The Azure Service Bus and AWS SNS/SQS adapters also report health; see [Transports](/transports/overview).
:::

## Next

- [Configuration](/guide/configuration)
- [Observability](/guide/observability)
- [Running in production](/operations/running)
