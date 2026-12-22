# Scheduling

After this page you can deliver an event or command later, at a UTC instant, and cancel or move it before it is due. .NET schedules in process; Python, TypeScript and Go schedule through an HTTP gateway.

## At a glance

- **Deliver later:** schedule an event or command for a UTC instant, then check, cancel or reschedule it before dispatch.
- **Frozen at schedule time:** the payload is validated and the envelope fixed when you schedule.
- **Safe retries:** an idempotency key returns the original schedule instead of creating a second one.
- **Clear promises:** never early, possibly late, at-least-once, and never approximated by an engine that lacks a feature.
- **Gap:** .NET schedules in process with a native PostgreSQL, Hangfire or Quartz engine; Python, TypeScript and Go go through an HTTP gateway that dispatches to RabbitMQ, Azure Service Bus or AWS SNS/SQS.

## Schedule an event

The example schedules `orders.order-cancelled:1.0` to be published one hour from now. The idempotency key makes a retried call safe: the same key and the same content returns the original schedule instead of creating a second one.

::: code-group

```csharp [.NET]
using PolyTransit.Scheduling;
using Sample.Contracts;

// registered once: the type is declared like any publisher, then a provider is added
services.AddMessaging(o => { o.UseRabbitMq(); o.AddPublisher<OrderCancelled>(); });
services.AddPostgresScheduling(connectionString, configureScheduling: o => o.Owner = "orders", runWorker: false);

// in your code, with IMessageScheduler injected:
var due = DateTimeOffset.UtcNow.AddHours(1);
var result = await scheduler.ScheduleEventAsync(
    new OrderCancelled(orderId, "payment window expired", due), due,
    new ScheduleOptions { IdempotencyKey = $"payment-window:{orderId}" });
Console.WriteLine($"{result.Id} {result.Outcome}");
```

```python [Python]
from datetime import datetime, timedelta, timezone
from polytransit import Scheduler, create_provider

provider = create_provider("native", base_url="https://scheduling.internal", token=my_token)
scheduler = Scheduler(provider, registry_url="http://registry:5050")
scheduler.events("orders.order-cancelled:1.0")

async with scheduler:   # reads GET /v1/capabilities, refuses an API version other than 1
    due = datetime.now(timezone.utc) + timedelta(hours=1)
    result = await scheduler.schedule_event(
        "orders.order-cancelled",
        {"orderId": order_id, "reason": "payment window expired", "cancelledAt": due.isoformat()},
        due_at_utc=due, idempotency_key=f"cancel:{order_id}")
    print(result.id, result.outcome.value)
```

```ts [TypeScript]
import { Scheduler, createProvider } from "polytransit";

const provider = createProvider("native", { baseUrl: "https://scheduling.internal", token: myToken });
const scheduler = new Scheduler({ provider, registryUrl: "http://registry:5050" });
scheduler.events("orders.order-cancelled:1.0");
await scheduler.start();   // reads GET /v1/capabilities, refuses an API version other than 1

const due = new Date(Date.now() + 3_600_000);
const result = await scheduler.scheduleEvent(
  "orders.order-cancelled",
  { orderId, reason: "payment window expired", cancelledAt: due.toISOString() },
  due, { idempotencyKey: `cancel:${orderId}` });
console.log(result.id, result.outcome);
await scheduler.close();
```

```go [Go]
provider, _ := polytransit.CreateProvider("native", map[string]any{"baseUrl": "https://scheduling.internal", "token": myToken})
s, _ := polytransit.NewScheduler(polytransit.SchedulerConfig{Provider: provider, RegistryURL: "http://registry:5050"})
_ = s.Events("orders.order-cancelled:1.0")
_ = s.Start(ctx) // reads GET /v1/capabilities, refuses an API version other than 1
defer s.Close(ctx)

due := time.Now().Add(time.Hour)
r, err := s.ScheduleEvent(ctx, "orders.order-cancelled", orderCancelled, due,
	polytransit.WithIdempotencyKey("cancel:"+orderID))
```

:::

The payload is validated against its contract **when you schedule**, and the envelope, headers, message id and trace context are frozen then. A contract change later cannot alter a stored message. The due time must be a UTC instant: a naive Python `datetime` is a `ValueError`, a non-`Date` in TypeScript is a `TypeError`, and a non-UTC `DateTimeOffset` in .NET is an `ArgumentException`.

## Schedule a command

A command goes to one endpoint, the same way as [`send`](/guide/commands):

::: code-group

```csharp [.NET]
await scheduler.ScheduleCommandAsync("billing", new CancelOrderCommand(orderId, "cleanup"), dueAtUtc);
```

```python [Python]
scheduler.commands("orders.cancel-order:1.0")   # declared before the scheduler starts
await scheduler.schedule_command("orders.cancel-order", "billing", {"orderId": order_id, "reason": "cleanup"}, due_at_utc=due)
```

```ts [TypeScript]
scheduler.commands("orders.cancel-order:1.0");   // declared before scheduler.start()
await scheduler.scheduleCommand("orders.cancel-order", "billing", { orderId, reason: "cleanup" }, due);
```

```go [Go]
_ = s.Commands("orders.cancel-order:1.0") // declared before s.Start
_, err = s.ScheduleCommand(ctx, "orders.cancel-order", "billing", cancelOrder, due)
```

:::

## Check, cancel and reschedule

::: code-group

```csharp [.NET]
var info = await scheduler.GetStatusAsync(result.Id);              // null if unknown
var cancel = await scheduler.CancelAsync(result.Id);               // CancelOutcome
var moved = await scheduler.RescheduleAsync(result.Id, newDueUtc); // RescheduleResult
```

```python [Python]
info = await scheduler.get_status(result.id)           # ScheduleInfo or None; never the payload
outcome = await scheduler.cancel(result.id)            # cancelled / alreadyCancelled / tooLate / notFound
moved = await scheduler.reschedule(result.id, new_due) # rescheduled / tooLate / cancelled / notFound
```

```ts [TypeScript]
const info = await scheduler.getStatus(result.id);     // ScheduleInfo | undefined; never the payload
const outcome = await scheduler.cancel(result.id);     // "cancelled" | "alreadyCancelled" | "tooLate" | "notFound"
const moved = await scheduler.reschedule(result.id, newDue); // { outcome: "rescheduled" | "tooLate" | "cancelled" | "notFound" }
```

```go [Go]
info, err := s.GetStatus(ctx, string(r.ID))        // (nil, nil) when unknown; never the payload
outcome, err := s.Cancel(ctx, string(r.ID))        // CancelCancelled | CancelAlreadyCancelled | CancelTooLate | CancelNotFound
moved, err := s.Reschedule(ctx, string(r.ID), newDue) // moved.Outcome: RescheduleRescheduled | RescheduleTooLate | ...
```

:::

Cancel and reschedule work only **before dispatch begins**. After that you get `tooLate` and nothing changes: the message may be, or has already been, delivered. A `cancelled` answer guarantees nothing will be published. Cancel is idempotent, and a cancelled schedule is not revived.

Statuses are `Scheduled`, `Dispatching`, `Dispatched` (the broker confirmed the publish), `Cancelled` and `Failed`.

## What scheduling promises

- **Never early, possibly late.** A past time is dispatched as soon as possible. How late depends on the engine (below).
- **At-least-once.** After a crash the same message id can be published again, so consumers must be [idempotent](/guide/idempotency). It is not exactly-once and not millisecond-accurate.
- **A successful schedule call is not delivery.** It means the schedule is durable in the engine.
- **Scheduling controls only the first delivery.** It is separate from consumer [retries](/guide/error-handling), and scheduling never replaces them.
- **Nothing is approximated.** An engine that lacks cancel, reschedule, commands or idempotent create fails with a capability error (`SchedulerCapabilityException` in .NET, `SchedulerCapabilityError` elsewhere).

Errors you can expect, with the same meaning in every SDK: a payload that breaks the contract (`ContractValidationError`), the same idempotency key with different content (`ScheduleConflictError`; `ScheduleConflictException` in .NET), and a backend outage (`SchedulerUnavailableError`, nothing was changed unless `maybeApplied` says it may have been). After a timeout, repeat the create with the same idempotency key.

## Engines: who does the timing

The scheduling API is the same whatever runs underneath. In .NET you pick an engine in code; in other languages the gateway administrator picks it.

| Engine | .NET package | Timing | Pick it when |
| --- | --- | --- | --- |
| Native PostgreSQL scheduler | `PolyTransit.Scheduling.Postgres` | Sub-second (`PollInterval` 1 s) | You want no extra scheduler to run |
| Hangfire | `PolyTransit.Scheduling.Hangfire` | Bounded by Hangfire's polling interval (default 15 s) | You already run Hangfire |
| Quartz.NET | `PolyTransit.Scheduling.Quartz` | Bounded by the node's idle wait (Quartz default 30 s) | You already run Quartz |

**Two roles.** The service that schedules needs only the connection (or the gateway URL). Separate worker processes dispatch due schedules. With the native scheduler:

```csharp
// scheduling service: stores schedules, no worker
services.AddPostgresScheduling(connectionString, configureScheduling: o => o.Owner = "orders", runWorker: false);

// worker process: declares no message types
services.AddMessaging(o => o.UseRabbitMq());
services.AddPostgresScheduling(connectionString);   // runWorker: true by default
```

A .NET application can also schedule through the gateway like the other SDKs: install `PolyTransit.Scheduling.Gateway` and call `services.AddGatewayScheduling(o => { o.BaseUrl = ...; o.TokenProvider = ...; o.ExpectedTransport = "rabbitmq"; })`; `IMessageScheduler` then calls the gateway and start-up refuses a gateway for another transport.

Hangfire uses `AddHangfireScheduling()` next to your Hangfire storage and `AddHangfireServer`, and Quartz uses `AddQuartzScheduling()` next to your Quartz job store and scheduler nodes. Their registration is in the [Scheduling wiki page](https://github.com/tomlazelle/PolyTransitProject/wiki/Scheduling).

Observable differences: Hangfire rounds a due time up to the next second. Quartz never drops a missed or past-due schedule; it dispatches as soon as a node is back, and `GetStatus` shows `dispatched` with a dispatch time later than the due time. A failed dispatch retries with backoff and then ends `Failed`, keeping its error. A command to an endpoint nobody has started keeps retrying until the attempt limit.

## Python, TypeScript and Go: the scheduling gateway

These SDKs have no scheduler of their own. They call an authenticated HTTP/JSON gateway, a .NET service that fronts the native, Hangfire or Quartz engine. You pass the gateway's URL and a bearer token; `"native"`, `"hangfire"`, `"quartz"` and `"gateway"` are the same client, and `capabilities.provider` reports the engine the gateway actually runs.

The gateway is configured with, for example:

```ini
Gateway__Backend=quartz                      # postgres | hangfire | quartz (required)
Gateway__Transport=rabbitmq                  # rabbitmq | azureservicebus | awssnssqs (required): the one broker this gateway publishes to
Gateway__ConnectionString=Host=...           # the engine's PostgreSQL database
Gateway__Contracts__0=orders.order-cancelled:1.0
Auth__Mode=Jwt
Auth__Jwt__Audience=polytransit-scheduling
Messaging__ApplicationName=scheduling-gateway
Messaging__ContractRegistry__BaseUrl=https://registry.internal/
Messaging__RabbitMq__Host=...
```

- It serves only the contracts and versions you list.
- One gateway dispatches to one broker. The gateway and its workers record that broker in the engine database and refuse to start with another. A client can pass `expected_transport` / `expectedTransport` / `ExpectedTransport` (the transport of the adapter your application uses) and then refuses to start against a gateway for another broker, instead of scheduling messages nobody would receive.
- Callers present a JWT with scopes (`schedules:create`, `schedules:read`, `schedules:cancel`, `schedules:reschedule`, or `schedules:manage`), a `namespaces` claim, and an owner (the `tenant` claim, else `sub`). A caller sees and changes only its own schedules.
- The engine's workers run separately, or set `Gateway__Dispatch=true` to run the engine inside the gateway for a small deployment.
- If the gateway is down, only scheduling calls fail. Publishing and consuming carry on, and stored schedules are still dispatched.

To try it locally: `docker compose --profile gateway up -d --build --wait` (default backend Quartz; `POLYTRANSIT_GATEWAY_BACKEND=postgres|hangfire`). It listens on `localhost:5052` with authentication disabled, for development only. Runnable clients are in `python/examples/scheduling_gateway.py`, `typescript/examples/scheduling-gateway.mjs` and `go/examples/scheduling_gateway`.

::: warning Support
Per `docs/feature-matrix.json`: **.NET** schedules natively on RabbitMQ, Azure Service Bus and AWS SNS/SQS. **Python, TypeScript and Go** schedule only through the gateway, and the shipped gateway dispatches to RabbitMQ, Azure Service Bus or AWS SNS/SQS (one per deployment), so scheduling through it is **gateway** on all three. The cloud results are tested against the Service Bus emulator and LocalStack, and the gateway itself was run against a real Service Bus namespace and a real AWS account with the Python client ([live-cloud evidence](https://github.com/tomlazelle/PolyTransitProject/blob/main/docs/live-cloud.md)). The scheduling engines use a provider and worker, not broker-native delayed delivery. A scheduling gateway also does not join your business transaction; it is not a substitute for the [outbox](/guide/outbox).
:::

## Large messages

By default a scheduled message is stored whole in the engine. In .NET you can register a body store so that a message larger than `SchedulingOptions.InlineMaxBytes` (256 KiB by default) is written to a file system, Azure or AWS store first, and the engine keeps only a reference. See the [body storage guide](https://github.com/tomlazelle/PolyTransitProject/blob/main/docs/scheduling-body-storage.md).

## Next

- [Delivery guarantees](/guide/delivery-guarantees)
- [Idempotent consumers](/guide/idempotency)
- [Testing](/guide/testing), for the fake scheduling provider

## Going deeper

- [Scheduling gateway](https://github.com/tomlazelle/PolyTransitProject/blob/main/docs/scheduling-gateway.md)
- [Scheduled message body storage](https://github.com/tomlazelle/PolyTransitProject/blob/main/docs/scheduling-body-storage.md)
