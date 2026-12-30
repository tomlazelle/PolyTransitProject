# Running in production

You can use this page as a checklist before a PolyTransit service goes live: how many workers to run, how it should stop, what to expose as health, where its secrets live and what it needs from the registry.

## At a glance

- **Scale by copies:** more processes with the same application name compete for one queue per contract.
- **Graceful shutdown:** running handlers get a shutdown timeout (30 seconds by default) before they are cancelled.
- **Readiness you can trust:** not ready until contracts are fetched, the broker is connected and consumers started.
- **Registry read-only at runtime:** a service needs only `contracts:read`, with an optional startup retry window.
- **Secrets out of source:** broker passwords, registry tokens and cloud credentials come from the environment or a secret store.
- **Know the gaps:** a recreated queue of a different type is reflected in readiness only in TypeScript.

## Workers and scaling

Run more copies of a service by starting more processes with the same `ApplicationName`. The copies compete for one queue per contract, so each message goes to exactly one of them. Two services with different application names each get their own copy of every event.

| You want | Do |
| --- | --- |
| More throughput from one service | Start more processes with the same application name |
| More throughput per process | Raise handler concurrency (.NET `ConsumerConcurrency`, up to `PrefetchCount`; cloud adapters `MaxConcurrentCalls`) |
| A second service to see the same events | Give it a different application name |

Concurrency above 1 gives up per-queue ordering. Never reuse an application name for a different service: it would steal messages from the first one.

Renaming an application renames its queues (or its subscription on Azure), so treat a rename as a migration.

## Graceful shutdown

On stop, a service stops taking new deliveries, lets running handlers finish for the shutdown timeout (30 seconds by default), then cancels them. A cancelled handler's message is not acknowledged, so the broker delivers it again to another worker. Make handlers safe to repeat: see [Idempotent consumers](/guide/idempotency).

::: code-group

```csharp [.NET]
// The host stops the messaging runtime for you. Give the host time to finish:
builder.Services.Configure<HostOptions>(o => o.ShutdownTimeout = TimeSpan.FromSeconds(45));
```

```python [Python]
# Leaving "async with m" stops it; or call stop() yourself.
async with m:
    await stop_event.wait()
```

```ts [TypeScript]
process.on("SIGTERM", async () => { await m.stop(); process.exit(0); });
```

```go [Go]
ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
defer stop()
<-ctx.Done()
_ = m.Stop(context.Background())   // waits for running handlers (ShutdownTimeout), then cancels them
```

:::

Set your orchestrator's termination grace period longer than the SDK's shutdown timeout. Otherwise the process is killed first and the broker redelivers everything that was in flight.

## Health

A service is ready only when it has fetched its contracts, connected and started its consumers. While the broker connection is down it is not ready, and publishes fail at once instead of being buffered.

::: code-group

```csharp [.NET]
builder.Services.AddHealthChecks().AddMessaging();
app.MapHealthChecks("/health/ready");
```

```python [Python]
ready = m.is_ready      # property
```

```ts [TypeScript]
const ready = m.isReady;   // getter
```

```go [Go]
ready := m.IsReady()
```

:::

Use readiness for your load balancer or orchestrator. Do not restart a service just because readiness drops during a broker restart: the SDKs reconnect on their own. See [Health checks](/guide/health).

::: warning Support
On RabbitMQ, a queue that someone recreated with a different type while the service runs does not make .NET or Python report not-ready. Only TypeScript's readiness changes. Alert on the logged error instead (see [changing the type of an existing queue](/transports/rabbitmq-topology#changing-the-type-of-an-existing-queue)).
:::

## Contracts and the registry

Services only read the registry, at startup. Nothing calls it per message, and no service ever registers a contract. The pipeline publishes contracts before a deployment. A service needs only `contracts:read` for the namespaces it uses.

If the registry is unreachable at startup the service fails fast by default. Set a startup retry window (.NET `StartupRetryTimeout`, Python `startup_retry_timeout`, TypeScript `startupRetryTimeoutMs`, Go `StartupRetryTimeout`) if your deploy order cannot guarantee it. A missing contract still fails at once.

Run the registry itself as described in [Contract registry](/operations/registry).

## Secrets

- Give each service its own broker credentials, scoped to its queues. Keep an operator identity separate for [replaying failures](/operations/replay).
- Pass the broker password, the registry token and cloud credentials through environment variables or your secret store, never through source or images.
- On Azure and AWS prefer managed identities and roles over connection strings and access keys, and give production identities only the permissions the [transport page](/transports/overview) lists for `VerifyExisting`.
- A registry token may be a function or callable that is asked before every request, so a rotated token is used without a restart.
- Payloads are never logged by the SDKs. Keep your own logging from recording message bodies or request headers.

## Failed messages and monitoring

Alert on messages in any `._error`, `._invalid`, dead-letter or parking queue. The queues never empty by themselves. Add [tracing and metrics](/guide/observability) to follow a message across services.

If you use the [outbox](/guide/outbox), also watch its dispatcher: in .NET add `AddOutboxDispatcherCheck` to your health checks, and alert on poison rows.

## Checklist

- [ ] Each service has a unique application name; copies of one service share it.
- [ ] Shutdown timeout is shorter than the orchestrator's grace period.
- [ ] Readiness is wired to the load balancer.
- [ ] Contracts are published (and verified) before the deploy.
- [ ] Service tokens are read-only; only the pipeline can publish.
- [ ] Broker credentials are per service and kept in a secret store.
- [ ] Production cloud identities use `VerifyExisting` and the least permissions.
- [ ] Alerts exist on failure queues.
- [ ] Handlers tolerate a message arriving twice.
- [ ] The broker's TLS is handled (see [RabbitMQ](/transports/rabbitmq) for the .NET gap).

## Next

- [Topology](/operations/topology)
- [RabbitMQ: queues and topology](/transports/rabbitmq-topology)
- [Inspecting and replaying failures](/operations/replay)
- [Contract registry](/operations/registry)

## Going deeper

- [Operations (wiki)](https://github.com/tomlazelle/PolyTransitProject/wiki/Operations)
- [Protocol, section 7: operational behaviour](https://github.com/tomlazelle/PolyTransitProject/blob/main/docs/protocol.md)
