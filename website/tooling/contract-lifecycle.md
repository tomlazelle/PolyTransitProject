# Contract lifecycle

You can take a contract from a schema file to the first message in production: write it, check it in a pull request, review it, publish it from CI, verify it and deploy the services that use it.

```
 author a file --> PR: lint + compatibility + dry run --> review by the contract owner --> merge
                                                                                            |
 first message <-- deploy services <-- verify (same content, hash) <-- publish (CI, scoped token)
```

## At a glance

- **Schema file is the source of truth:** not a class in any language.
- **Immutable versions:** same content again is a no-op; changing a contract means a new version.
- **Review is the pull request:** merging is the approval, with `CODEOWNERS` naming the owner.
- **Publish before deploy:** the pipeline registers contracts and `verify` checks them, so no service starts without its contracts.
- **Services only read:** they fetch their declared versions at startup and validate locally.

## The rules

- The file `contracts/<domain>/<message-name>/<version>.json` is the source of truth, not a class in any language.
- Identity is `<namespace>.<message-name>:<version>`, for example `orders.order-submitted:1.0`. The namespace is the part before the first dot. Versions are explicit; none are assigned for you.
- Published versions are immutable. Registering the same content again is a no-op. Different content for the same version is a conflict. To change a contract, add a new version.
- Registering is a pipeline step that runs before deployment. Services never register contracts and the SDKs never create a missing one.
- Services are read-only clients. At startup they download the exact versions they declare, build validators and validate locally. No message causes a registry request.
- A new version does not change what a running service accepts. A consumer accepts its declared version, plus versions you list explicitly. See [Versioning](/guide/versioning).

## 1. Author the contract

Create `contracts/orders/order-submitted/1.0.json`:

```json
{
  "$schema": "https://json-schema.org/draft/2020-12/schema",
  "$id": "orders.order-submitted:1.0",
  "type": "object",
  "additionalProperties": false,
  "required": ["orderId", "total", "submittedAt"],
  "properties": {
    "orderId": { "type": "string", "format": "uuid" },
    "total": { "type": "number", "minimum": 0 },
    "submittedAt": { "type": "string", "format": "date-time" }
  }
}
```

`$id` must equal the identity the path defines, and `$schema` must be JSON Schema 2020-12. A change to an existing contract is a new file (`1.1.json`), never an edit. See [Defining contracts](/guide/contracts).

## 2. Check it locally and in the pull request

Install the tool once (it is a .NET tool, so the .NET SDK is needed on the machine that runs it, whatever language your services use):

```bash
dotnet tool install --global PolyTransit.ContractCli     # command: polytransit-contracts
```

```bash
polytransit-contracts lint                                   # offline: path, identity, JSON Schema validity
polytransit-contracts compatibility --registry-url $URL      # against the published predecessor (read-only)
polytransit-contracts publish --dry-run --registry-url $URL  # every check publication makes; stores nothing
```

Run these on every pull request that touches `contracts/`. The repository's own workflow (`.github/workflows/contracts.yml`) does so against a throwaway registry seeded from the base branch. See [Contract CI](/tooling/contract-ci).

## 3. Review

The pull request is the approval. Require the contract owner in `CODEOWNERS` for `/contracts/<domain>/` and make the contracts check required. There is no approval UI: merging is the approval.

## 4. Publish from CI after the merge

On merge to `main`, run lint, dry run, publish and verify in a protected environment that holds the only publish credential. The repository's `contracts-publish.yml` does this and does nothing until you set the `POLYTRANSIT_REGISTRY_URL` variable and the `POLYTRANSIT_REGISTRY_TOKEN` secret.

## 5. Verify before deploying

```bash
polytransit-contracts verify
# ok   orders.order-submitted:1.0  [verified]  (orders/order-submitted/1.0.json)
#        hash sha256:...
```

`verify` fails with `missing` or `mismatch` unless every file is registered with identical content. The hash is computed over a canonical form of the schema, so formatting does not change it. Record it or compare it between runs.

## 6. Deploy, then publish messages

Make the deploy job depend on the publish job, so no service starts before its contracts exist. At startup a service fetches the exact contract versions it declares. It fails, and is not ready, if any is missing, invalid or unreachable:

```
Required contract was not found.   Contract: orders.never-registered:1.0
Detail: It is not registered. Applications never create contracts: publish it first (polytransit-contracts publish), ...
```

## Credentials

| Identity | Holds | Used for |
| --- | --- | --- |
| Registration pipeline | `contracts:publish` and `contracts:read` for its namespaces, as a CI secret | `publish`, `verify` |
| A service | `contracts:read` for the namespaces it uses | loading contracts at startup |
| Operators | `contracts:manage` | everything; keep it out of pipelines |

A token for `orders` cannot register or dry-run `payments.*`. See [Contract registry](/operations/registry).

## Local development: seeding

For a laptop, the registry can load a folder at startup (`Seeding__Directory`). It is a local bootstrap that skips token checks and is not a publication workflow. For anything shared, use the pipeline and leave seeding off.

## Publishing without a contract

An application can publish and consume without a registered contract, but only by asking for it per contract. Nothing is fetched and no message is validated; startup logs a warning for each. The wire format is unchanged, so a validated application still validates what it receives.

::: code-group

```csharp [.NET]
options.AddPublisher<Note>().AddConsumer<Note, NoteConsumer>().AllowUnvalidated<Note>();
```

```python [Python]
m.publishes("scratch.note:1.0", validate=False)
m.consumes("scratch.note:1.0", handler, validate=False)
```

```ts [TypeScript]
m.publishes("scratch.note:1.0", { validate: false });
m.consumes("scratch.note:1.0", handler, { validate: false });
```

```go [Go]
m.Publishes("scratch.note:1.0", polytransit.Unvalidated())
```

:::

Unvalidated contracts cannot use accepted versions or contract refresh, because there is no registry version.

## What this does not do

There is no registry UI for editing or approval, no contract deletion or mutation, no contract generation from types at startup, no automatic registration by clients and no per-message registry calls.

## Next

- [Contract CI](/tooling/contract-ci)
- [Code generation](/tooling/codegen)
- [Contract registry](/operations/registry)

## Going deeper

- [ADR 007: schema-first contract lifecycle](https://github.com/tomlazelle/PolyTransitProject/blob/main/docs/adr/007-schema-first-contract-lifecycle.md)
- [Compatibility rules](https://github.com/tomlazelle/PolyTransitProject/blob/main/docs/compatibility.md)
