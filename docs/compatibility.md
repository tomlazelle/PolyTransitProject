# Contract compatibility

Contract versions are immutable, so changing a contract means publishing a new version. The registry can judge whether a
new version is safe for the services already using the old one, and refuse it if it is not. This is a registry feature:
runtime validation stays local, and no SDK calls the registry per message.

## Modes

Let *previous* be the published version and *candidate* the proposed one. "A ⊆ B" means every message valid under A is also
valid under B.

| Mode | Rule | Safe deployment order |
| --- | --- | --- |
| `none` | Nothing is checked | n/a |
| `backward` | previous ⊆ candidate: the candidate accepts everything the previous version accepted | consumers first, then producers |
| `forward` | candidate ⊆ previous: the previous version accepts everything the candidate produces | producers first, then consumers |
| `full` | both | any order |

## Verdicts: never a false "compatible"

The checker reasons about a documented subset of JSON Schema 2020-12 and is deliberately conservative. Every comparison ends in
one of three verdicts:

* `compatible`: proven within the supported subset.
* `incompatible`: a concrete message valid under one version is invalid under the other.
* `indeterminate`: the difference involves something the checker cannot decide (see below). It is **not** a claim that the
  change is safe. When compatibility is enforced, `indeterminate` blocks publication just like `incompatible`, so a
  maintainer must review it, or publish with the mode relaxed for that contract.

A finding that would be `incompatible` but sits beside constraints the checker cannot evaluate on the previous side (an `enum` or
`const`, a `pattern` or `format`, or an unsupported keyword, in the same schema or an enclosing one) is downgraded to
`indeterminate`: those constraints might exclude the counterexample.

## Supported subset

Compared precisely: `type` (including unions and `integer` ⊆ `number`), `enum`, `const`, `minimum`, `maximum`,
`exclusiveMinimum`, `exclusiveMaximum`, `multipleOf` (added is incompatible; changed is indeterminate), `minLength`,
`maxLength`, `minItems`, `maxItems`, `uniqueItems`, `minProperties`, `maxProperties`, `required`, `properties`,
`additionalProperties` (boolean or schema), and `items` (single schema). `pattern` and `format`: identical is fine, added is
incompatible, changed is `indeterminate` (regular-expression and format inclusion are not decided).

Keywords only apply to the instance types the previous schema can accept (a `minimum` on a string schema is ignored, as in JSON Schema).

Ignored (annotations): `$schema`, `$id`, `$comment`, `title`, `description`, `examples`, `default`, `deprecated`,
`readOnly`, `writeOnly`.

Everything else (`$ref`, `$defs`, `allOf`, `anyOf`, `oneOf`, `not`, `if/then/else`, `patternProperties`, `prefixItems`,
`contains`, `dependent*`, `unevaluated*`, ...) is outside the subset. Such a keyword's meaning depends on its sibling keywords and
on definitions elsewhere in the schema, so identical text is not enough: whenever a schema that carries one of these keywords
(on either side) differs in any way, the verdict is `indeterminate`. Numbers are compared exactly as decimals; a number outside
the decimal range (about 7.9e28) is `indeterminate`.

Because contract objects are usually open, note what this means in practice: adding a typed optional property to an object
that allows additional properties is **not** backward compatible (`type-narrowed`), since an old message could already carry that
property with another type. Close the object (`additionalProperties: false`) or accept the finding.

## API

`POST /contracts/{name}/compatibility` never changes the registry.

```json
{ "schema": { }, "against": "1.0", "mode": "backward" }
```

`against` defaults to the latest published version; `mode` defaults, when omitted, to the contract's configured mode (or `backward` if that is `none`); an explicit `"mode": "none"` checks nothing. Responses: `200` with the report below, `404` when there is nothing to compare with, `400` for an invalid schema or mode.

```json
{ "mode": "backward", "against": "1.0", "verdict": "incompatible",
  "findings": [
    { "direction": "backward", "path": "", "code": "required-added", "verdict": "incompatible",
      "message": "the candidate requires 'note', but the previous version does not, so messages valid before can lack it." } ] }
```

`path` is a JSON Pointer into the schema. `code` is stable and machine-readable: `required-added`, `type-narrowed`,
`property-removed`, `additionalProperties-narrowed`, `enum-added`, `enum-narrowed`, `minimum-raised`, `maximum-lowered`,
`minLength-raised`, `maxLength-lowered`, `minItems-raised`, `maxItems-lowered`, `minProperties-raised`, `maxProperties-lowered`,
`uniqueItems-added`, `multipleOf-added`, `multipleOf-changed`, `pattern-changed`, `format-changed`, `schema-forbidden`,
`unsupported-keyword`.

## Enforcement

Set in the registry's configuration (default `none`, so nothing changes until you opt in):

```json
{ "Compatibility": { "Mode": "backward", "Contracts": { "orders.order-submitted": "full", "scratch.experiment": "none" } } }
```

(Environment: `Compatibility__Mode=backward`.) A value that is not `none`, `backward`, `forward` or `full` fails registry
startup rather than silently disabling enforcement. When a **new** version is registered, it is compared with the highest earlier
version of the same contract; a contract's first version is not checked. A failing registration returns `409` with a structured
body and nothing is stored:

```json
{ "status": 409, "title": "...", "detail": "orders.order-submitted:2.0 is not backward-compatible with orders.order-submitted:1.0 (incompatible).",
  "code": "incompatible-contract",
  "compatibility": { "mode": "backward", "against": "1.0", "verdict": "incompatible", "findings": [ ] } }
```

Versions that are numerically equal but spelled differently (`1.0` and `1.0.0`) are rejected, so there is one predecessor chain.
Registrations are serialized in the registry process (its SQLite store is single-node), so concurrent versions are each checked
against the true latest one. Registering identical content again stays idempotent. Seeding (`Seeding:Directory`) uses the same path, in numeric version order (`1.9` before `1.10`), so an incompatible
file fails registry startup with the findings, which fails a CI run that seeds a registry. The command-line check for pipelines is
[`polytransit-contracts`](https://github.com/tomlazelle/PolyTransitProject/wiki/Contract-CI).

## Test vectors

[`conformance/compatibility/`](../conformance/compatibility) holds language-neutral cases (previous schema, candidate, mode,
expected verdict and finding codes). The registry's test suite runs them; another implementation of the checker, such as a
future CLI in another language, must give the same answers.

## SDK versions on the wire (cross-version interop)

Contract compatibility (above) is about schemas. Whether a *released SDK* and the *current SDK* still understand each other's messages is checked by hand, against one pinned release, with `python3 -m interop.versions.run <version>` from the repository root (it needs Docker, .NET 10, Node, Python 3 and Go or a `golang` container, installs the published packages and takes a few minutes; `latest` is refused). It starts the first-use fixture (RabbitMQ and the published registry image of that version), builds a consume/produce CLI per language from the published release and from this checkout, and runs the four producers of one side against the four consumers of the other, in both directions: **16 pairs each way** (released producer to current consumer, current producer to released consumer), plus two controls (current to current, released to released) so a harness defect cannot pose as an incompatibility. A pair passes when the consumer received both `orders.order-submitted:1.0` and `orders.order-cancelled:1.0` for the producer's order id with the producer's `source`, validated against the registry on both ends. The report (`interop-version-reports/<version>/report.md`, same shape as the public-feed smoke report) lists every pair and the build logs.

Result for `0.1.0-alpha.3` against the checkout of 2026-12-23 (the release candidate of `0.1.0-alpha.4`): **64 of 64 pairs passed**. Earlier result, for `0.1.0-alpha.2` against the checkout of 2026-12-21 (the release candidate of `0.1.0-alpha.3`): **64 of 64 pairs passed**. Earlier result, for `0.1.0-alpha.1` against the checkout of 2026-12-19 (main at 1464974 plus this change): **64 of 64 pairs passed** (16 + 16 + two controls of 16). Not covered: message-id stability and contract versions other than 1.0 (the CLIs print the order id, contract and source), commands, requests and scheduling, and a *current registry* (the fixture runs the published registry image of the same version). Run it again before each release; a failing pair is a wire break to file with its cause.

## Upgrade, support and rollback policy (before 1.0)

This is the policy for the `0.x` prereleases. It says what may be upgraded independently, how long a prerelease is supported and how to roll back. It may be revised before `1.0`. The interop result above is the evidence for the wire claims, and the limits of that evidence are stated with each claim.

### What is versioned separately

| What | Version | Changes when |
| --- | --- | --- |
| Messaging protocol | `1` (`x-messaging-protocol-version`, [protocol.md](protocol.md)) | the wire format changes incompatibly; a consumer routes any other value to the invalid queue |
| Contract | `orders.order-submitted:1.0` | you change a message; versions are immutable (compatibility modes above) |
| SDKs | one release number for the 20 NuGet packages, the PyPI package, the npm package and the three Go module tags | every release |
| Registry image | the release tag (`<Docker Hub user>/polytransit-registry:<version>`) | every release |
| Scheduling gateway | HTTP API `v1` (`GET /v1/capabilities` reports `apiVersion` and `transport`) | its API changes incompatibly; clients refuse an API version they do not know |

### What may be upgraded independently

* **SDKs, service by service, in any order and across languages.** Every release speaks protocol `1`. A service on the previous release and a service on the current one exchange **events**; this is checked for `0.1.0-alpha.1` against the current checkout with `interop.versions.run` (64 of 64 pairs, both directions; one pinned release against the checkout). Commands, requests and replies, scheduling and contract versions other than 1.0 are **not covered by that check**: they use the same protocol and the same envelope, but treat upgrading a command handler or a request responder out of step as untested and do it with the changelog open. Run it again before each release. A release that changes the protocol number is a new protocol version and is announced as such; none has happened.
* **Contracts follow their own order.** Roll out a new contract version in the order of its compatibility mode (consumers first for `backward`, producers first for `forward`, any order for `full`; [Versioning](https://github.com/tomlazelle/PolyTransitProject/blob/main/website/guide/versioning.md)). A consumer that does not list a version rejects it, so an SDK upgrade never changes which contract versions a service accepts.
* **The registry may be upgraded independently of the SDKs, and first.** An SDK reads contracts from the registry (`GET /contracts/{name}/{version}` and the list) at startup and on refresh; it does not call it per message, so a registry that is down after startup does not stop messaging. Upgrade the registry before the SDKs, because a newer SDK may use a registry endpoint that an older registry does not have. **Not covered by the harness:** the interop run uses the registry image of the same release as the SDKs, so a *current* registry with an *older* SDK is the expected case but has no automated check; read the changelog entry for the registry before upgrading.
* **The scheduling gateway** is upgraded like the registry: clients check the API version and the transport at start (`expected_transport`), an older gateway that reports no `transport` is accepted, and a gateway or worker configured for another transport than the one recorded in its database refuses to start.
* **The outbox schema** changes only by adding versioned functions (`_v1`, then `_v2` for an incompatible change), which is meant to let SDKs of different releases and languages share one table while they are upgraded one by one. This is untested across releases that differ in function version; each SDK's function version is its `FUNCTIONS` constant (Python `outbox.py`, TypeScript `outbox-sql.ts`, Go `outbox_sql.go`, the .NET store's `Functions`), which equals `docs/outbox-postgres-functions.sql`. Compare them before mixing releases.

### Support window for prereleases

* Only the **latest published prerelease** (`0.x.y-alpha.N` or later) receives fixes. A fix is a new prerelease; nothing is backported to an earlier one.
* Between prereleases a change may break the API of an SDK or a service setting. Every such change is listed in `CHANGELOG.md` under the release, with the action to take (for example the required `Gateway__Transport` setting). The wire protocol and the outbox functions are not changed incompatibly in a prerelease without a new version number.
* When `1.0` is released, this section is replaced by the support policy for stable releases; until then, pin exact versions (the npm package is published under the `next` tag; the Go modules are tagged; PyPI uses PEP 440 prerelease numbers, `0.1.0a1` for `0.1.0-alpha.1`).

### Rollback

A rollback target is a release that is no longer supported (see above), so roll back only to get running again, then move forward to the latest prerelease. A fix, including a security fix, exists only in the newer releases.

* **SDK.** Redeploy the previous release of that service. Messages already on the broker stay valid because the wire did not change; a message the newer release produced is understood by the older one (that is the interop claim above), but behaviour added by the newer release (a new setting, a new retry rule) is gone. Check the changelog for a setting that the older release does not know, and remove it first.
* **Registry.** Redeploy the previous image. Registered contract versions are immutable and are not changed by an upgrade, but the changelog says when storage or authentication changed; read it before rolling back and keep a backup of the registry volume taken before the upgrade.
* **Gateway.** Back up the engine database before upgrading, then redeploy the previous image against it. It must be configured for the transport already recorded. A newer release may have migrated the engine tables, which the changelog says; restore the backup if it did.
* **A contract version.** Versions are never removed. To undo a change, roll producers back to the previous version (consumers that accepted both keep working) and register a new version if the content was wrong.
* **A published package.** NuGet, PyPI, npm and Go module versions cannot be replaced (see [releasing.md](releasing.md)). A faulty release is replaced by a higher release, and the faulty one is unlisted (NuGet), yanked (PyPI) or deprecated (npm); do not move a Go tag.
