# Runtime contract refresh

A service loads the contracts it needs from the registry at startup and validates every message **locally**. Contract refresh lets a
running service pick up more contracts later (usually a newer version of one it already uses) **without a restart and without
interrupting messaging**. It never makes validation a per-message HTTP call, and the registry stays the only authority.

It builds on [contract-change notifications](contract-notifications.md): a notification says *which* contract to look at; a refresh
fetches it, checks it and adds it.

## The rules

1. **Load, never modify.** A contract version is immutable. A refresh **adds** a version that is not loaded yet. If the registry
   answers with different content for a version that *is* loaded, that is a `conflict`: it is logged as an error, counted, and what
   is loaded stays exactly as it was. Nothing silently replaces a validator.
2. **Check before use.** The registry's answer must be for the requested `name` and `version`, use `json-schema` / `2020-12`, carry a
   valid `hash`, and (when the refresh came from a notification) carry the hash the notification announced. Then the schema must
   compile. Any failure leaves the loaded set untouched.
3. **All or nothing.** The replacement validator is built completely before it becomes visible, and then added in one step. Message
   handling sees either the old set or the new one, never a half-built validator.
4. **One fetch at a time per contract.** Concurrent refreshes of the same contract (a notification, the timer and a message that
   needed it, all at once) share one registry call and one result.
5. **Only what is configured.** A service refreshes contracts it publishes, consumes, or was explicitly told to accept. Anything else
   is rejected; a notification about a contract the service does not use is ignored without a registry call.
6. **Unknown stays unknown.** A message whose contract version is not loaded **and not configured** is rejected as invalid
   (`Unknown contract …`), exactly as before.

## Accepting more than one version

A consumer is declared for one contract version. To keep consuming while a newer compatible version rolls out, list the extra
versions it accepts. This is an explicit statement that your handler reads those versions' payloads (see
[compatibility.md](compatibility.md) for how the registry checks that versions stay compatible).

| SDK | Declare |
| --- | --- |
| .NET | `options.AddConsumer<OrderSubmitted, Handler>().AcceptContractVersions<OrderSubmitted>("1.1")` |
| Python | `m.consumes("orders.order-submitted:1.0", handler, accept_versions=["1.1"])` |
| TypeScript | `m.consumes("orders.order-submitted:1.0", handler, { acceptVersions: ["1.1"] })` |

An accepted version that exists is loaded at startup. One that does not exist yet does **not** stop startup: it is picked up when it
appears. If it is malformed, rejected or does not compile, startup fails (that is a configuration problem, not a timing one).

A message for an accepted version that is **configured but not loaded yet** is not the sender's fault, so it is not dropped as
invalid. It is retried through the normal retry queues (a refresh is requested at once) and, if the contract never arrives, ends in
the error queue after the usual number of attempts. It is never lost.

Each message is validated against the schema of the version it declares. The consumed type or handler receives the validated payload
and `contract` reports the version that arrived.

## What triggers a refresh

| Trigger | How to turn it on |
| --- | --- |
| A notification for a configured contract | .NET `options.RefreshContractsOnNotification()` (RabbitMQ package); Python `refresh_on_notification=True`; TypeScript `refreshOnNotification: true`. Starts the notification subscription for you |
| A timer that reconciles every configured contract | .NET `ContractRefreshInterval` (also `Messaging:ContractRefreshInterval`); Python `contract_refresh_interval=` seconds; TypeScript `contractRefreshIntervalMs`. `0` (the default) is off |
| A broker reconnect (notifications may have been missed) | Automatic when notifications are on |
| A message that needs a configured version that is not loaded | Automatic; deduplicated |
| You, now (forced refresh) | .NET `MessagingRuntime.RefreshContractAsync` / `ReconcileContractsAsync`; Python `refresh_contract` / `reconcile_contracts`; TypeScript `refreshContract` / `reconcileContracts` |

Notifications are best effort, so use the timer too: it is what makes a missed notification a delay instead of a gap. Pick an
interval that matches how quickly a new version must be usable (minutes, usually); the cost is one registry `GET` per configured
contract per tick.

## Outcomes

A refresh returns an outcome instead of throwing for registry problems.

| Outcome | Meaning | Loaded set |
| --- | --- | --- |
| `loaded` | A new version was added | grows by one |
| `unchanged` | The registry agrees with what is loaded | same |
| `conflict` | A loaded version has different content in the registry (immutability violated) | same |
| `rejected` | Wrong identity, schema type, hash, or a notification hash the registry does not confirm | same |
| `invalidSchema` | The schema does not compile | same |
| `notFound` | The registry has no such contract (yet) | same |
| `unavailable` | The registry could not be reached, or refused (401/403, 5xx) | same |

`conflict` and `rejected` mean something is wrong (a tampered or misconfigured registry, a forged notification): alert on them.
`notFound` and `unavailable` are normal while something rolls out or restarts; the next trigger tries again.

## Observability

Every refresh is logged (information for `loaded`/`unchanged`, warning for `notFound`/`unavailable`, error for the rest) and counted:

* .NET: meter `PolyTransit.Client`, counter `polytransit.contract.refresh`, tags `outcome` and `contract`.
* Python: `Messaging.refresh_stats`; TypeScript: `Messaging.refreshStats` (counts per outcome since the object was created), plus the
  logger.

## Restarts and downtime

Nothing about refresh is persisted: a restarted service loads its configured contracts afresh at startup, which already includes every
version published so far. While the registry is down, validation continues from the loaded set; refreshes report `unavailable` and
the next trigger retries. Startup behaviour is unchanged, including `startup_retry_timeout`.

## Conformance

`conformance/refresh/decisions.json` is the decision a refresh makes for one fetched contract (what is loaded, what the registry
answered, what a notification announced) and the outcome, so every SDK agrees on what is accepted, what is a conflict and what is
rejected. See [`conformance/refresh/`](../conformance/refresh).
