# Versioning and compatibility

After this page you can change a contract without breaking running services: add a new version, let the registry check it, roll producers and consumers out in a safe order, and consume more than one version in a single handler.

## At a glance

- **Immutable versions:** registered content never changes; you add a new file for each change.
- **Registry compatibility checks:** four modes (`backward`, `forward`, `full`, `none`), with `none` as the default.
- **Three verdicts:** `compatible`, `incompatible` or `indeterminate`, with stable finding codes and JSON Pointer paths.
- **Several versions in one handler:** a consumer can list extra accepted versions while a new one rolls out.
- **Refresh without a restart:** all four SDKs have accepted versions, a manual refresh, a periodic reconcile timer and notification-driven refresh; none of it depends on the broker, so it works the same on RabbitMQ, Azure Service Bus and AWS SNS/SQS.

## Versions are immutable

Once `orders.order-submitted:1.0` is registered, its content never changes. Registering the same content again does nothing; registering different content under the same version is refused with a conflict. To change a message you add a new file next to the old one:

```text
contracts/orders/order-submitted/1.0.json
contracts/orders/order-submitted/1.1.json
```

`1.1.json` carries `"$id": "orders.order-submitted:1.1"`. A new version does not change what a running service accepts. A consumer of `1.0` keeps accepting `1.0` and nothing else, until you deploy a version that says otherwise.

Spelling matters: `1.0` and `1.0.0` are numerically equal and the registry rejects the second, so there is one chain of predecessors.

## Check the change before you merge it

The registry can judge whether a candidate version is safe for services using the previous one. In your pull request, run:

```bash
polytransit-contracts lint                                   # offline: path, identity, valid JSON Schema
polytransit-contracts compatibility --registry-url $URL      # against the published predecessor (read-only)
polytransit-contracts publish --dry-run --registry-url $URL  # every check publication makes; stores nothing
```

When the registry enforces a compatibility mode, an incompatible version is refused at registration with a `409` and a report naming each finding. See [Contract CI](/tooling/contract-ci) and [Contract lifecycle](/tooling/contract-lifecycle).

## What counts as compatible

The registry compares the old schema (*previous*) with the new one (*candidate*) in one of four modes. The mode decides which services must be deployed first.

| Mode | Rule | Deploy in this order |
| --- | --- | --- |
| `backward` | The candidate accepts everything the previous version accepted | Consumers first, then producers |
| `forward` | The previous version accepts everything the candidate produces | Producers first, then consumers |
| `full` | Both | Any order |
| `none` | Nothing is checked | Your problem |

The default is `none`, so nothing is enforced until you set a mode on the registry. See [Contract registry](/operations/registry).

In practice:

| Change | Backward | Forward |
| --- | --- | --- |
| Add an optional property to a closed object (`additionalProperties: false` on the old version) | compatible | not compatible: old consumers reject the new property |
| Add a property to `required` | not compatible: old messages lack it | compatible |
| Remove a property | reported as `property-removed` | reported as `property-removed` |
| Raise `minimum`, lower `maximum`, add `enum` or `pattern` | not compatible: the candidate accepts less | compatible |
| Loosen a constraint (lower `minimum`, widen `type`) | compatible | not compatible |

Open objects have a trap. If the previous schema allows additional properties, adding a typed optional property is **not** backward compatible (finding `type-narrowed`): an old message could already carry that property with another type. Close the object with `additionalProperties: false`, as `orders.order-submitted:1.0` does, or accept the finding.

### Three verdicts

The checker understands a documented subset of JSON Schema and is deliberately conservative. Each comparison ends in one of:

- `compatible`: proven within the supported subset.
- `incompatible`: a concrete message valid under one version is invalid under the other.
- `indeterminate`: the checker cannot decide (for example a changed `pattern` or `format`, or keywords such as `$ref`, `oneOf` and `allOf`). This is not a claim that the change is safe. When enforcement is on, `indeterminate` blocks publication like `incompatible` does, so a person reviews it.

A finding has a stable `code` such as `required-added`, `type-narrowed`, `property-removed`, `enum-narrowed` or `minimum-raised`, and a JSON Pointer `path` into the schema, so a pipeline can react to specific cases.

## Consuming more than one version

A consumer is declared for one version. While a newer, compatible version rolls out you can list extra versions it also accepts. This is you asserting that your handler can read those payloads. Each message is validated against the schema of the version it declares, and the context tells you which one arrived.

::: code-group

```csharp [.NET]
options.AddConsumer<OrderSubmitted, OrderSubmittedConsumer>()
       .AcceptContractVersions<OrderSubmitted>("1.1");

// in the consumer: context.Contract.Version is "1.0" or "1.1"
```

```python [Python]
m.consumes("orders.order-submitted:1.0", on_order, accept_versions=["1.1"])

async def on_order(ctx):
    print(ctx.contract.version)   # "1.0" or "1.1"
```

```ts [TypeScript]
m.consumes("orders.order-submitted:1.0", onOrder, { acceptVersions: ["1.1"] });

async function onOrder(ctx) {
  console.log(ctx.contract.version); // "1.0" or "1.1"
}
```

```go [Go]
// Also accept 1.1 while producers roll out the new version.
_ = m.Consumes("orders.order-submitted:1.0", onOrder, polytransit.AcceptVersions("1.1"))
```

:::

An accepted version that exists is loaded at startup. One that does not exist yet does not stop startup: it is picked up when it appears, through the refresh options below. A message for an accepted version that is configured but not loaded yet is retried rather than dropped as invalid, and ends in the error queue only if the contract never arrives. A version that is neither declared nor accepted is rejected as invalid.

You can also have a running service pick up new versions without a restart: a periodic reconcile timer (`ContractRefreshInterval`, `contract_refresh_interval`, `contractRefreshIntervalMs`, Go `ContractRefreshInterval`), a forced refresh ([below](#refresh-contracts-at-runtime)), or a registry notification (`RefreshContractsOnNotification()`, `refresh_on_notification`, `refreshOnNotification`, `RefreshOnNotification`). Notifications work on RabbitMQ, Azure Service Bus and AWS SNS/SQS in all four SDKs; on the clouds the registry must publish them there and each adapter listens through its own per-process subscription or queue (see the [Azure Service Bus](/transports/azure-service-bus) and [AWS SNS/SQS](/transports/aws-sns-sqs) pages). A notification is only a hint: the SDK fetches the contract from the registry. See [Contract registry](/operations/registry).

## Refresh contracts at runtime

A refresh fetches one contract from the registry, checks it and adds it to the loaded set. A loaded version is never changed, and a registry problem is an outcome, never an exception: on anything other than `loaded` the set is exactly as it was. Only a contract this application is configured for (published, consumed or accepted) can be refreshed.

::: code-group

```csharp [.NET]
// MessagingRuntime is registered by AddMessaging; resolve it from the service provider.
var runtime = services.GetRequiredService<MessagingRuntime>();
RefreshResult one = await runtime.RefreshContractAsync(new ContractIdentity("orders.order-submitted", "1.1"));
IReadOnlyList<RefreshResult> all = await runtime.ReconcileContractsAsync();   // every configured contract
if (!one.Ok) logger.LogWarning("Refresh {Outcome}: {Reason}", one.OutcomeName, one.Reason);
```

```python [Python]
result = await m.refresh_contract("orders.order-submitted:1.1")   # a RefreshResult
results = await m.reconcile_contracts()                           # every configured contract
print(result.outcome.value, result.reason, m.refresh_stats)       # refresh_stats counts outcomes
```

```ts [TypeScript]
const result = await m.refreshContract("orders.order-submitted:1.1");
const results = await m.reconcileContracts();                     // every configured contract
console.log(result.outcome, result.reason, m.refreshStats);       // refreshStats counts outcomes
```

```go [Go]
id, _ := polytransit.ParseContract("orders.order-submitted:1.1")
res, err := m.RefreshContract(ctx, id)
all, err := m.ReconcileContracts(ctx)                              // every configured contract
fmt.Println(res.Outcome, res.Reason, m.RefreshStats())            // RefreshStats counts outcomes
```

:::

The outcome is one of `loaded`, `unchanged`, `conflict` (the registry has different content for a version that is already loaded), `rejected` (wrong identity, schema type or hash), `invalidSchema`, `notFound` or `unavailable`. .NET has no stats counter.

To react to a notification yourself instead of (or as well as) refreshing automatically, register a handler before you start: `m.on_contract_published(handler, on_resync)` in Python, `m.onContractPublished(handler, onResync)` in TypeScript, `m.OnContractPublished(handler, onResync)` in Go, and in .NET `UseContractNotifications(handler, onResync)` on RabbitMQ (`UseAzureContractNotifications`, `UseAwsContractNotifications` on the clouds). `on_resync` runs after every broker reconnect so you can reconcile anything you missed.

::: tip Support
See the [feature matrix](/reference/feature-matrix) for the per-SDK, per-transport evidence.
:::

## A typical rollout

To add an optional `currency` property to `orders.order-submitted` with backward compatibility:

1. Add `1.1.json`, with `currency` optional. CI checks it is backward compatible with `1.0` and registers it.
2. Deploy consumers that accept `1.1` (`AcceptContractVersions`, `accept_versions`, `acceptVersions`). They still read `1.0`.
3. Deploy producers that publish `1.1`. In .NET that is a new message type with `[MessageContract("orders.order-submitted", Version = "1.1")]`; in the other SDKs it is `m.publishes("orders.order-submitted:1.1")`.
4. Retire `1.0` producers. Keep `1.0` registered: published versions stay.

In Python, TypeScript and Go an application publishes one version of a contract at a time: declaring a second version of the same contract with `publishes` (Go: `Publishes`; commands with `sends` / `Sends` likewise) is refused.

## SDK, registry and protocol versions

Contract versions are only one of the versions in play. The wire protocol (`1`), the SDK release, the registry image and the scheduling gateway are versioned separately: services on different SDK releases and languages exchange events (checked for one release pair; commands, requests and scheduling are not covered by that check), the registry is meant to be upgraded on its own and first (with no automated check of a new registry against older SDKs), and the changelog lists the breaking changes of each release, which a rollback has to undo. Only the latest prerelease is supported before 1.0. The full policy is in [Upgrade, support and rollback policy](https://github.com/tomlazelle/PolyTransitProject/blob/main/docs/compatibility.md#upgrade-support-and-rollback-policy-before-10).

## Next

- [Publishing events](/guide/publishing)
- [Consuming events](/guide/consuming)
- [Contract CI](/tooling/contract-ci)

## Going deeper

- [Compatibility rules and API](https://github.com/tomlazelle/PolyTransitProject/blob/main/docs/compatibility.md): the supported schema subset, every finding code, enforcement configuration.
- [Contract refresh](https://github.com/tomlazelle/PolyTransitProject/wiki/Contract-Refresh)
