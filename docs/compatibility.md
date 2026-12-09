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

A finding that would be `incompatible` but sits beside constraints the checker cannot evaluate (an `enum` on the previous
side, or an unsupported keyword) is downgraded to `indeterminate`.

## Supported subset

Compared precisely: `type` (including unions and `integer` ⊆ `number`), `enum`, `const`, `minimum`, `maximum`,
`exclusiveMinimum`, `exclusiveMaximum`, `multipleOf` (added is incompatible; changed is indeterminate), `minLength`,
`maxLength`, `minItems`, `maxItems`, `uniqueItems`, `minProperties`, `maxProperties`, `required`, `properties`,
`additionalProperties` (boolean or schema), and `items` (single schema). `pattern` and `format`: identical is fine, added is
incompatible, changed is `indeterminate` (regular-expression and format inclusion are not decided).

Ignored (annotations): `$schema`, `$id`, `$comment`, `$defs`, `title`, `description`, `examples`, `default`, `deprecated`,
`readOnly`, `writeOnly`.

Everything else (`$ref`, `allOf`, `anyOf`, `oneOf`, `not`, `if/then/else`, `patternProperties`, `prefixItems`, `contains`,
`dependent*`, `unevaluated*`, ...) is outside the subset: if it is identical on both sides it is fine, otherwise the verdict is
`indeterminate`. Numbers are compared as IEEE doubles.

Because contract objects are usually open, note what this means in practice: adding a typed optional property to an object
that allows additional properties is **not** backward compatible (`type-narrowed`), since an old message could already carry that
property with another type. Close the object (`additionalProperties: false`) or accept the finding.

## API

`POST /contracts/{name}/compatibility` never changes the registry.

```json
{ "schema": { }, "against": "1.0", "mode": "backward" }
```

`against` defaults to the latest published version; `mode` defaults to the registry's configured mode (or `backward` if that is
`none`). Responses: `200` with the report below, `404` when there is nothing to compare with, `400` for an invalid schema or mode.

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

(Environment: `Compatibility__Mode=backward`.) When a **new** version is registered, it is compared with the highest earlier
version of the same contract; a contract's first version is not checked. A failing registration returns `409` with a structured
body and nothing is stored:

```json
{ "status": 409, "title": "...", "detail": "orders.order-submitted:2.0 is not backward-compatible with orders.order-submitted:1.0 (incompatible).",
  "code": "incompatible-contract",
  "compatibility": { "mode": "backward", "against": "1.0", "verdict": "incompatible", "findings": [ ] } }
```

Registering identical content again stays idempotent. Seeding (`Seeding:Directory`) uses the same path, so an incompatible
file fails registry startup with the findings, which fails a CI run that seeds a registry. A command-line check for pipelines is
[PT-205](ROADMAP.md).

## Test vectors

[`conformance/compatibility/`](../conformance/compatibility) holds language-neutral cases (previous schema, candidate, mode,
expected verdict and finding codes). The registry's test suite runs them; another implementation of the checker, such as a
future CLI in another language, must give the same answers.
