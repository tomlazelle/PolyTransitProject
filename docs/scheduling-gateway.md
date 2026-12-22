# Scheduling gateway

An authenticated HTTP/JSON service that lets services in any language schedule canonical PolyTransit events and commands through the .NET scheduling providers
(native PostgreSQL scheduler, Hangfire or Quartz.NET). Design and decisions: ADR 012. The API is described by
[`openapi.v1.json`](../dotnet/src/PolyTransit.SchedulingGateway/openapi.v1.json) (also served at `GET /v1/openapi.json`).

## Deploy

One stateless container or process per replica; it needs the broker, the registry (read access) and the PostgreSQL database of the engine.

```
Gateway__Backend=quartz                      # postgres | hangfire | quartz  (required, no default)
Gateway__Transport=rabbitmq                  # rabbitmq | azureservicebus | awssnssqs  (required, no default)
Gateway__ConnectionString=Host=...           # the PostgreSQL database the engine uses
Gateway__Contracts__0=orders.order-submitted:1.0
Gateway__Contracts__1=orders.order-cancelled:1.0
Auth__Mode=Jwt
Auth__Jwt__Audience=polytransit-scheduling
Auth__Jwt__Authority=https://login.example.com/     # or Auth__Jwt__SymmetricKey + Auth__Jwt__Issuer
Messaging__ApplicationName=scheduling-gateway
Messaging__ContractRegistry__BaseUrl=https://registry.internal/
Messaging__ContractRegistry__Token=<a token with contracts:read>
Messaging__RabbitMq__Host=...
```

* **One transport per deployment.** `Gateway__Transport` selects the broker the gateway and its workers publish to; the transport's own settings come from the `Messaging`
  section as for any .NET service (see "Transports" below). A company on two brokers runs two gateways. The gateway never forwards a schedule to another broker and never
  replaces a delayed publish with anything else.
* **Workers.** The gateway only stores and manages schedules. Run the engine's dispatchers separately, exactly as for .NET services: `Scheduler.Worker`
  (ADR 009), a Hangfire server (ADR 010) or Quartz nodes
  (ADR 011), against the same database. `Gateway__Dispatch=true` runs the engine inside the gateway as well (small deployments).
* **Hangfire and Quartz tables.** Quartz's schema is created by the gateway (`ProvisionSchema`) or from [`scheduling-quartz-postgres.sql`](scheduling-quartz-postgres.sql); the
  native tables are created at startup; Hangfire prepares its own.
* **Try it:** `docker compose --profile gateway up -d --build --wait` (default backend Quartz; `POLYTRANSIT_GATEWAY_BACKEND=postgres|hangfire`), then
  `curl -XPOST localhost:5052/v1/schedules -H 'content-type: application/json' -d '{"kind":"event","contract":"orders.order-cancelled","contractVersion":"1.0","dueAtUtc":"2030-01-01T00:00:00Z","payload":{"orderId":"...","reason":"x","cancelledAt":"2030-01-01T00:00:00Z"}}'`.
  The compose file runs with `Auth__Mode=Disabled` (Development only).

## Transports

| `Gateway__Transport` | Settings (`Messaging__...`) | Needs |
| --- | --- | --- |
| `rabbitmq` | `RabbitMq__Host`, `Port`, `UserName`, `Password`, ... | publish rights on the contract exchanges |
| `awssnssqs` | `AwsSnsSqs__Region`, `ServiceUrl` (LocalStack), `NamePrefix`, `ProvisioningMode`; credentials from the default AWS chain (role, environment) | `sns:Publish` on the topic `pt-<escaped contract>` of each served event contract and `sqs:SendMessage` plus `sqs:GetQueueUrl` on the command queue `pt-<endpoint>__<contract>__cmd` of each command endpoint; with `VerifyExisting` (default) nothing is created |
| `azureservicebus` | `AzureServiceBus__ConnectionString` (or `FullyQualifiedNamespace` with a managed identity), `ProvisioningMode`, `UseManagementApi` | **Send** on the topic of each served event contract (topic = contract name) and on the command queue `<endpoint>/<contract>._command` of each command endpoint; with `VerifyExisting` (default) nothing is created and no Manage right is needed |

* **Events** are published to the contract's topic with the same wire as any .NET service (broker message id = the schedule's `messageId`, headers as application properties), so a
  subscription of any SDK receives them. **Commands** go to the endpoint's command queue; a missing queue fails that dispatch (it is retried by the engine's bounded retries and
  never created), exactly as a command sent directly.
* **The same transport everywhere.** The gateway and every dispatch worker (`Scheduler.Worker`, Hangfire server, Quartz node: set `Scheduling__Transport` to the same value) record
  the transport in the engine database (table `polytransit_scheduling_transport`, first writer wins). A process configured for another transport refuses to start and names both.
  Changing a deployment's transport is a migration: drain the schedules, then delete the row.
* **Clients check too.** `GET /v1/capabilities` reports `transport`. A client given `expected_transport` / `expectedTransport` / `ExpectedTransport` (the transport of the adapter
  the application uses) refuses to start against a gateway for another broker (`SchedulerTransportMismatchError` / `ErrSchedulerTransportMismatch`); an older gateway that reports
  none is accepted.
* **Tested** against the Service Bus emulator and LocalStack for the native, Hangfire and Quartz engines. Run against a real Service Bus namespace and a real AWS account with the Python client (live-cloud run 5, `docs/live-cloud.md`); the TypeScript and Go scheduling clients are emulator-only.

### Try it on Azure Service Bus (emulator)

```
POLYTRANSIT_ASB_CONFIG=./conformance/servicebus/gateway-emulator-config.json POLYTRANSIT_ASB_AMQP_PORT=5673 docker compose -f docker-compose.servicebus.yml up -d --wait
docker compose up -d postgres contract-registry --wait
Gateway__Backend=postgres Gateway__Transport=azureservicebus Gateway__ConnectionString="Host=localhost;Username=polytransit;Password=polytransit;Database=polytransit" \
  Gateway__Contracts__0=orders.order-cancelled:1.0 Gateway__Dispatch=true Auth__Mode=Disabled ASPNETCORE_ENVIRONMENT=Development ASPNETCORE_URLS=http://localhost:5052 \
  Messaging__ApplicationName=scheduling-gateway Messaging__ContractRegistry__BaseUrl=http://localhost:5050 \
  Messaging__AzureServiceBus__ConnectionString="Endpoint=sb://localhost:5673;SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;" \
  Messaging__AzureServiceBus__UseManagementApi=false dotnet run --project dotnet/src/PolyTransit.SchedulingGateway -c Release
```

The emulator entities (`orders.order-submitted` and `orders.order-cancelled` topics with a `gwapp1` subscription, and the command queue `gwapp1/orders.order-cancelled._command`) come from
`conformance/servicebus/gateway-emulator-config.json`. The client checks that run against it are `python/tests/test_scheduling_azure_live.py`,
`typescript/test/scheduling-azure-live.test.ts` and `go/azureservicebus/scheduling_live_test.go`.

### Try it on AWS SNS/SQS (LocalStack)

```
docker run -d --name localstack -p 4566:4566 -e SERVICES=sns,sqs,sts localstack/localstack:4.4
docker compose up -d postgres contract-registry --wait
AWS_ACCESS_KEY_ID=test AWS_SECRET_ACCESS_KEY=test Gateway__Backend=postgres Gateway__Transport=awssnssqs \
  Gateway__ConnectionString="Host=localhost;Username=polytransit;Password=polytransit;Database=polytransit" \
  Gateway__Contracts__0=orders.order-cancelled:1.0 Gateway__Dispatch=true Auth__Mode=Disabled ASPNETCORE_ENVIRONMENT=Development ASPNETCORE_URLS=http://localhost:5052 \
  Messaging__ApplicationName=scheduling-gateway Messaging__ContractRegistry__BaseUrl=http://localhost:5050 \
  Messaging__AwsSnsSqs__ServiceUrl=http://localhost:4566 Messaging__AwsSnsSqs__Region=us-east-1 Messaging__AwsSnsSqs__ProvisioningMode=VerifyExisting \
  dotnet run --project dotnet/src/PolyTransit.SchedulingGateway -c Release
```

With `VerifyExisting` the gateway creates nothing: the topic `pt-orders_porder-cancelled` and the queues that consume from it exist already (infrastructure code, or the client checks
`python/tests/test_scheduling_aws_live.py`, `typescript/test/scheduling-aws-live.test.ts` and `go/awssnssqs/scheduling_live_test.go`, which create them).

## Identities

| Who | Needs |
| --- | --- |
| The gateway | Registry **read** permission (`contracts:read`) for the contracts in `Gateway:Contracts`; the broker (see "Transports"); the engine's database |
| A calling service | A JWT for the gateway's audience: scopes `schedules:create`, `schedules:read`, `schedules:cancel`, `schedules:reschedule` (or `schedules:manage`), a `namespaces` claim naming the contract namespaces it may use (`orders` for `orders.*`; `*` for all), and an owner: the `tenant` claim, else `sub`. No registry access |

A caller sees and changes only schedules it owns. Idempotency keys are scoped to the owner. Missing or invalid token: `401`; missing scope, namespace or owner: `403`.

## Delivery limits (read this)

* **`202` is not delivery.** It means the schedule is durable in the engine. The create response carries `delivery: "not-confirmed"`. `dispatched` means the broker confirmed the
  publish, not that a consumer processed it.
* **At-least-once.** After a crash the same `messageId` can be published again; consumers use the inbox / idempotency ([idempotency.md](idempotency.md)).
* **Never early, possibly late.** Timing is the engine's: native sub-second; Hangfire bounded by its polling interval; Quartz by the node's idle wait.
* **Races.** Cancel or reschedule during dispatch is `409 too_late` and changes nothing; `200 cancelled` guarantees nothing will be published.
* **Gateway down.** Scheduling calls fail (connection error or `503`); publishing and consuming are unaffected, and stored schedules are still dispatched by the workers.
* **Contracts.** Only the configured contracts and versions are accepted; the payload is validated before anything is stored. The payload is never returned or logged.

## .NET client

`PolyTransit.Scheduling.Gateway` (`dotnet/src/PolyTransit.Scheduling.Gateway/`) implements `IMessageScheduler` over this API: `services.AddGatewayScheduling(o => { o.BaseUrl; o.Token or o.TokenProvider; o.ExpectedTransport; o.Timeout })`. Its hosted service reads `GET /v1/capabilities` at start (an unreachable gateway is retried on first use) and fails on an API version other than 1 or a `transport` other than `ExpectedTransport` (an older gateway reporting none is accepted). A write whose answer is lost raises `SchedulerUnavailableException` with `MaybeApplied = true`; repeat a create only with an idempotency key.
