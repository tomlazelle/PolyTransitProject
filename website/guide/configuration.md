# Configuration

After this page you can configure an application's name, contract registry, broker connection, retry policy and shutdown behaviour in each SDK, and know which settings belong to the transport rather than to messaging.

## At a glance

- **One table of settings:** application name, registry, broker, retry, shutdown and more, with the name for each SDK.
- **Sensible defaults:** 5 attempts, retries from 1 s up to 60 s with backoff factor 2 and jitter, 30 s shutdown wait.
- **Code wins in .NET:** the callback passed to `AddMessaging` runs after the `Messaging` section is read.
- **Secrets stay out of logs:** the SDKs never log broker credentials or the registry token, and the registry token can be a function.
- **Honest gaps:** RabbitMQ-only settings are an error with another transport, and TLS to RabbitMQ is not a documented, tested option in any SDK.

## A complete example

The same application in four languages: it is called `orders`, reads contracts from the registry, connects to RabbitMQ and retries failing messages up to five times.

::: code-group

```json [.NET (appsettings.json)]
{
  "Messaging": {
    "ApplicationName": "orders",
    "StartupRetryTimeout": "00:01:00",
    "MaxConsumerAttempts": 5,
    "RetryInitialDelay": "00:00:01",
    "RetryMaxDelay": "00:01:00",
    "RetryBackoffFactor": 2.0,
    "RetryJitter": true,
    "ContractRegistry": { "BaseUrl": "http://localhost:5050", "Token": "" },
    "RabbitMq": {
      "Host": "localhost", "Port": 5672, "VirtualHost": "/",
      "UserName": "guest", "Password": "guest",
      "PrefetchCount": 16, "ConsumerConcurrency": 1, "QueueType": "classic"
    }
  }
}
```

```python [Python]
from polytransit import Messaging

messaging = Messaging(
    "orders",
    registry_url="http://localhost:5050",
    amqp_url="amqp://guest:guest@localhost/",
    max_consumer_attempts=5,
    retry_initial_delay=1.0, retry_max_delay=60.0, retry_backoff_factor=2.0, retry_jitter=True,
    startup_retry_timeout=60.0,
)
```

```ts [TypeScript]
import { Messaging } from "polytransit";

const messaging = new Messaging({
  applicationName: "orders",
  registryUrl: "http://localhost:5050",
  amqpUrl: "amqp://guest:guest@localhost/",
  maxConsumerAttempts: 5,
  retryInitialDelayMs: 1000, retryMaxDelayMs: 60_000, retryBackoffFactor: 2, retryJitter: true,
  startupRetryTimeoutMs: 60_000,
});
```

```go [Go]
m, err := polytransit.New(polytransit.Config{
	ApplicationName:     "orders",
	RegistryURL:         "http://localhost:5050",
	AMQPURL:             "amqp://guest:guest@localhost/",
	MaxConsumerAttempts: 5,
	Retry:               &polytransit.RetryConfig{InitialDelay: time.Second, MaxDelay: time.Minute, BackoffFactor: 2},
	StartupRetryTimeout: time.Minute,
})
```

:::

In .NET, wire the section up with `AddMessaging(builder.Configuration.GetSection("Messaging"), options => { options.UseRabbitMq(); ... })`. The callback runs after the section is read, so code wins over configuration. `UseRabbitMq()` reads the `RabbitMq` subsection the same way, but only `Host`, `Port`, `VirtualHost`, `UserName`, `Password`, `PrefetchCount`, `ConsumerConcurrency`, `QueueType` and `ContractQueueTypes`; the confirm timeout, shutdown timeout and fail-on-unroutable are set in the `UseRabbitMq(r => ...)` callback. Environment variables use `__` for the separator, for example `Messaging__RabbitMq__Host`.

## Settings every SDK takes

| Setting | Default | .NET (`Messaging:`) | Python | TypeScript | Go (`Config`) |
| --- | --- | --- | --- | --- | --- |
| Application name | host name in .NET; required elsewhere | `ApplicationName` | first argument | `applicationName` | `ApplicationName` |
| Registry URL | none | `ContractRegistry:BaseUrl` | `registry_url` | `registryUrl` | `RegistryURL` |
| Registry token | none | `ContractRegistry:Token` | `registry_token` | `registryToken` | `RegistryToken` |
| Broker URL | none | `RabbitMq:*` fields | `amqp_url` | `amqpUrl` | `AMQPURL` |
| Another transport | none | `UseAzureServiceBus`, `UseAwsSnsSqs` | `transport=` | `transport` | `Transport` |
| Attempts before the error queue | 5 | `MaxConsumerAttempts` | `max_consumer_attempts` | `maxConsumerAttempts` | `MaxConsumerAttempts` |
| First retry delay | 1 s | `RetryInitialDelay` | `retry_initial_delay` (s) | `retryInitialDelayMs` | `Retry.InitialDelay` |
| Longest retry delay | 60 s | `RetryMaxDelay` | `retry_max_delay` (s) | `retryMaxDelayMs` | `Retry.MaxDelay` |
| Backoff factor | 2 | `RetryBackoffFactor` | `retry_backoff_factor` | `retryBackoffFactor` | `Retry.BackoffFactor` |
| Jitter | on | `RetryJitter` | `retry_jitter` | `retryJitter` | `Retry.NoJitter` (inverted) |
| Drop instead of retry | off | `OnConsumerFailure = Discard` | `discard_on_failure` | `discardOnFailure` | `DiscardOnFailure` |
| Retry unreachable broker or registry at start | fail fast | `StartupRetryTimeout` | `startup_retry_timeout` (s) | `startupRetryTimeoutMs` | `StartupRetryTimeout` |
| Wait for running handlers on stop | 30 s | `RabbitMq:ShutdownTimeout` or `UseRabbitMq(r => r.ShutdownTimeout = ...)` | `shutdown_timeout` (s) | `shutdownTimeoutMs` | `ShutdownTimeout` |
| Publish confirm timeout | 30 s | `RabbitMq:ConfirmTimeout` or `UseRabbitMq(r => r.ConfirmTimeout = ...)` | `confirm_timeout` (s) | `confirmTimeoutMs` | `ConfirmTimeout` |
| Fail on unroutable | off | `RabbitMq:FailOnUnroutable` or `UseRabbitMq(r => r.FailOnUnroutable = true)` | `fail_on_unroutable` | `failOnUnroutable` | `FailOnUnroutable` |
| Consumer prefetch | 16 | `RabbitMq:PrefetchCount` | `prefetch` | `prefetch` | `Prefetch` |
| Queue type | classic | `RabbitMq:QueueType` | `queue_type` | `queueType` | `QueueType` |
| Queue type per contract | none | `RabbitMq:ContractQueueTypes` | `contract_queue_types` | `contractQueueTypes` | `ContractQueueTypes` |
| Periodic contract refresh | off | `ContractRefreshInterval` | `contract_refresh_interval` (s) | `contractRefreshIntervalMs` | `ContractRefreshInterval` |
| Refresh on registry notification | off | `RefreshContractsOnNotification()` | `refresh_on_notification` | `refreshOnNotification` | `RefreshOnNotification` |
| Duplicate suppression | off | `UseInbox<TStore>()` | `inbox=` | `inbox` | `Inbox` |
| Tracing | on | `Tracing` | `tracing` | `tracing` | `DisableTracing` (inverted) |

In .NET the retry and tracing keys sit directly under `Messaging`, and the time values are `TimeSpan` strings such as `"00:00:01"`. In Python the time values are seconds, in TypeScript milliseconds, in Go `time.Duration`.

### Concurrency

Prefetch is how many unacknowledged messages a consumer may hold at once. In .NET, `RabbitMq:ConsumerConcurrency` (default 1) sets how many of them are handled at the same time per queue, and it cannot exceed `PrefetchCount`; 1 preserves per-queue ordering of first deliveries. The other SDKs expose prefetch only.

### Queue settings belong to the transport

Prefetch, queue type, confirm timeout and fail-on-unroutable configure the **RabbitMQ adapter**. In Python, TypeScript and Go, when you pass a different transport (`transport=`, `Transport:`), setting them on `Messaging` is an error rather than being silently ignored, as is a transport serving a different application name. Set them on the transport you pass. In .NET they live in `RabbitMqOptions`, which only `UseRabbitMq` reads. See [Transports](/transports/overview).

## Credentials and secrets

- **Broker.** In Python, TypeScript and Go the credentials are part of the URL: `amqp://user:password@host/vhost`. In .NET they are `RabbitMq:UserName` and `RabbitMq:Password`. Load them from your secret store; do not commit them. The SDKs never log broker credentials or the registry token.
- **Registry token.** A static string works, and you can pass a function that is asked before every request, so a rotated token is picked up. In .NET that is `options.UseContractRegistryTokenProvider(ct => ValueTask.FromResult<string?>(token))`; in Python and TypeScript `registry_token` / `registryToken` accepts a callable; in Go use `RegistryTokenFunc`. See [Contract registry](/operations/registry).
- **TLS.** The registry speaks plain HTTP and expects TLS to be terminated in front of it. For the broker, Python, TypeScript and Go pass the URL to their AMQP client library, so use an `amqps://` URL and the library's behaviour applies; PolyTransit adds no TLS settings of its own. The .NET `RabbitMqOptions` has no TLS setting at all (only host, port, virtual host, user and password), so there it is a gap you should plan around, for example by terminating TLS in a proxy. For the cloud transports the provider SDK's own credential chain is used; see [Azure Service Bus](/transports/azure-service-bus) and [AWS SNS/SQS](/transports/aws-sns-sqs).

::: warning Support
TLS to RabbitMQ is not a documented, tested option in any SDK. In .NET `RabbitMqOptions` offers no TLS field. In Python, TypeScript and Go it depends on the underlying client library accepting an `amqps://` URL, which the repository tests do not exercise.
:::

## Outbox, scheduling and inbox settings

These are separate registrations with their own options: see [Transactional outbox](/guide/outbox), [Scheduling](/guide/scheduling) and [Idempotent consumers](/guide/idempotency).

## Next

- [Health checks](/guide/health)
- [Running in production](/operations/running)
- [Retries and error queues](/guide/error-handling)

## Going deeper

- [Topology and queue types](https://github.com/tomlazelle/PolyTransitProject/blob/main/docs/topology.md)
- [Registry security](https://github.com/tomlazelle/PolyTransitProject/blob/main/docs/registry-security.md)
- [Transports](https://github.com/tomlazelle/PolyTransitProject/blob/main/docs/transports.md)
