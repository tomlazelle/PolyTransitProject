# Code generation (PT-404)

`polytransit-contracts generate` writes model types for C#, Python and TypeScript from the contract files, so a message type
cannot drift from the contract it is published under.

```bash
polytransit-contracts generate --language csharp     --contracts contracts --out src/Contracts --namespace MyCompany.Contracts
polytransit-contracts generate --language python     --contracts contracts --out my_service/contracts
polytransit-contracts generate --language typescript --contracts contracts --out src/contracts
polytransit-contracts generate --language python     --contracts contracts --out my_service/contracts --check   # CI: fail when stale
```

## Rules

* **The JSON Schema stays canonical.** Generated code is never read back, never published and never compared with the
  registry. To change a type, change the schema and regenerate. Every generated file says so in its header.
* **Offline and deterministic.** The same schemas produce the same bytes: no timestamps, schema order, `\n` line endings,
  UTF-8 without a BOM. A file whose content would not change is not rewritten. `--check` writes nothing and exits `1` when a
  file is missing or differs, so a pipeline can fail a change that edited a schema but did not regenerate.
* **All or nothing.** If any contract is unsupported or invalid, no file is written, and every problem is listed with the
  JSON Pointer it refers to. A folder that looks complete but is not would be worse than none.
* **Validation still happens at runtime.** A generated type describes shape. `minLength`, `pattern`, `minimum` and the other
  validation keywords are accepted and ignored by the generator: the SDKs enforce them against the contract before a message is
  published and again on receipt, which is the protocol's rule (see [protocol.md](protocol.md)).

## Supported schema constructs

| Schema | C# | Python | TypeScript |
| --- | --- | --- | --- |
| `string` | `string` | `str` | `string` |
| `string` + `format: uuid` | `Guid` | `str` | `string` |
| `string` + `format: date-time` | `DateTimeOffset` | `str` | `string` |
| `integer` with `minimum` and `maximum` inside the 32-bit range | `int` | `int` | `number` |
| any other `integer` | `long` | `int` | `number` |
| `number` | `decimal` | `float` | `number` |
| `boolean` | `bool` | `bool` | `boolean` |
| `string` + `enum` of strings | `enum` (member names `[JsonStringEnumMemberName]`) | `class X(str, Enum)` | union of string literals |
| `object` with `properties` | `sealed record` | frozen `@dataclass(kw_only=True)` with `from_dict` / `to_dict` | `interface` with `readonly` properties |
| `array` with one `items` schema | `IReadOnlyList<T>` | `list[T]` | `ReadonlyArray<T>` |
| `"type": ["string", "null"]` (one type plus `null`) | `T?` | `T \| None` | `T \| null` |

Everything else in the right-hand column is a notation for the same wire shape:

* **Identity.** The contract's name and version are carried by `[MessageContract("name", Version = "1.0")]` (C#), the class
  variables `CONTRACT_NAME` / `CONTRACT_VERSION` (Python) and an exported `<Type>Contract` constant (TypeScript). They come from the
  file's location, which `lint` already checks against `$id`.
* **Naming.** The wire name is never changed. C# uses PascalCase and Python snake_case (`order-ref` becomes `OrderRef` /
  `order_ref`, `class` becomes `class_` in Python); each property carries the wire name explicitly (`[JsonPropertyName]`, or the
  mapping in `from_dict` / `to_dict`). TypeScript uses the wire name as written. Two properties that map to the same identifier
  are an error (`name-collision`), not silently merged.
* **Optionality.** A property not in `required` is optional: omitted from the wire when it has no value (C# `T? = null` with
  `WhenWritingNull`, Python `= None` and left out of `to_dict`, TypeScript `name?:`). A required property that is nullable is
  always written, as `null` when it has no value. For an optional and nullable property no value and `null` are the same thing
  to the generated type; it is omitted.
* **Unknown and missing properties.** C# marks required properties `[JsonRequired]` (a missing one fails to deserialize, `null` is a
  value) and, with `"additionalProperties": false`, rejects an unknown property; otherwise unknown properties are
  accepted and ignored on receipt. Python's `from_dict` raises `KeyError` for a missing required property and ignores unknown ones. A generated type does not carry unknown properties, so a message that is read and written
  again loses them.
* **uuid and date-time** are real types in C# (the SDK's serializer already writes them canonically). Python and TypeScript keep
  the string exactly as it is on the wire, so a round trip never reformats a timestamp.
* **TypeScript numbers** are IEEE doubles. An `integer` above 2^53 loses precision in JavaScript however it is typed.
* **Versions.** When the folder holds one version of a contract the type is `OrderPlaced`. When it holds several they are
  `OrderPlacedV1_0`, `OrderPlacedV2_0`: generate from a folder with one version per contract if you need names that stay
  the same when a version is added.
* **Nested types** are named after their path: the `items` array of `coffee.order-placed` gives `OrderPlacedItemsItem`, and a
  nested `drink` enum `OrderPlacedItemsItemDrink`.
* **Descriptions** become documentation comments.

## What is refused

Generation fails, with a code, the JSON Pointer and a message, for anything outside the table. `$schema`, `$id` and the
annotation and validation keywords listed above are the only other keywords allowed.

| Code | Meaning |
| --- | --- |
| `unsupported-keyword` | Any other keyword: `$ref`, `$defs`, `oneOf`, `anyOf`, `allOf`, `not`, `if`/`then`/`else`, `const`, `patternProperties`, `prefixItems`, … |
| `unsupported-type` | A `type` that is not one of the six, or a union other than one type plus `null`; a nullable array element |
| `missing-type` | A schema without `type` |
| `unsupported-enum` | An enum that is not a non-empty list of distinct strings on a non-nullable string |
| `unsupported-object` | An object without `properties` (a free-form object) |
| `unsupported-additional-properties` | `additionalProperties` with a schema (a typed map) |
| `unsupported-array` | An array without `items` |
| `unsupported-required` | `required` names a property that is not under `properties`, or is not an array of strings |
| `unsupported-schema` | A boolean schema in place of an object |
| `unsupported-root` | A root that is not an object schema |
| `name-collision` | Two names that become the same identifier, or a property that would clash with its own type or a method |
| `invalid-name` | A name with no letters or digits to build an identifier from |

Refusing is deliberate: a generated type that quietly treated a `oneOf` as `object` would accept what the contract rejects
or reject what it accepts. Unsupported constructs are still fully usable at runtime; use a plain dictionary or a hand-written type.

## Conformance

[`conformance/codegen`](../conformance/codegen) holds the shared fixtures:

* `contracts/` is a small contract folder covering every supported construct.
* `golden/<language>/` is the generator's exact output for it. A .NET test regenerates it and fails on any difference; run with
  `POLYTRANSIT_UPDATE_GOLDEN=1` to accept an intended change.
* `roundtrip/` holds payloads that are valid against those contracts. Each language's suite loads the golden models and proves
  they reproduce the payloads: the C# models are compiled into the .NET test project and run through the SDK serializer, the
  Python models run `from_dict` then `to_dict`, and the TypeScript models are type-checked by the compiler (with
  `@ts-expect-error` for what must not compile) and compared with the same payloads.
* `unsupported.json` lists schemas that must be refused, with the expected code and pointer.

## Generated code in your repository

Check the generated files in, and run `generate --check` in CI next to `lint`. Do not edit them: the next run overwrites the
edit, and `--check` reports it.
