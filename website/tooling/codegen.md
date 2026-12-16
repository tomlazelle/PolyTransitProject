# Code generation

You can generate message types for C#, Python, TypeScript and Go from your contract files, so a type cannot drift from the contract it is published under. The JSON Schema stays canonical: generated code is never read back or compared with the registry.

## At a glance

- **Four languages:** generate C#, Python, TypeScript and Go types from contract files.
- **Deterministic output:** the same schemas give the same bytes, with no timestamps.
- **Stale files fail CI:** `--check` writes nothing and exits 1 when a generated file is missing or differs.
- **All or nothing:** if any contract is unsupported, no file is written and every problem is listed.
- **Small by design:** only a deliberately small part of JSON Schema is supported; runtime validation still enforces the rest.

## Generate

```bash
polytransit-contracts generate --language csharp     --contracts contracts --out src/Contracts --namespace MyCompany.Contracts
polytransit-contracts generate --language python     --contracts contracts --out my_service/contracts
polytransit-contracts generate --language typescript --contracts contracts --out src/contracts
polytransit-contracts generate --language go         --contracts contracts --out internal/contracts --package contracts
```

For `orders.order-submitted:1.0` the output is a record or class with `orderId`, `total` and `submittedAt`, and a constant for the contract identity. The tool is installed with `dotnet tool install --global PolyTransit.ContractCli`; it needs the .NET SDK whichever language you generate for. See [Contract CI](/tooling/contract-ci).

Check the generated files into your repository and fail CI when they are stale:

```bash
polytransit-contracts generate --language python --contracts contracts --out my_service/contracts --check
```

`--check` writes nothing and exits 1 when a file is missing or differs. Do not edit generated files: the next run overwrites the edit, and `--check` reports it.

::: warning Support
Generation is shared tooling, independent of transport and SDK, in all four languages (`docs/feature-matrix.json`, row `generation`). It supports a deliberately small part of JSON Schema and refuses the rest.
:::

## Rules

- **Offline and deterministic.** The same schemas give the same bytes: no timestamps, `\n` line endings, UTF-8 without a BOM. A file whose content would not change is not rewritten.
- **All or nothing.** If any contract is unsupported or invalid, no file is written, and every problem is listed with its JSON Pointer.
- **Validation still happens at runtime.** A generated type describes shape. Keywords such as `minLength`, `pattern` and `minimum` are accepted and ignored by the generator: the SDKs enforce them before publishing and on receipt.

## What maps to what

| Schema | C# | Python | TypeScript | Go |
| --- | --- | --- | --- | --- |
| `string` | `string` | `str` | `string` | `string` |
| `string`, `format: uuid` | `Guid` | `str` | `string` | `string` |
| `string`, `format: date-time` | `DateTimeOffset` | `str` | `string` | `string` |
| `integer` with 32-bit `minimum` and `maximum` | `int` | `int` | `number` | `int32` |
| any other `integer` | `long` | `int` | `number` | `int64` |
| `number` | `decimal` | `float` | `number` | `float64` |
| `boolean` | `bool` | `bool` | `boolean` | `bool` |
| string `enum` | `enum` | `class X(str, Enum)` | union of string literals | `type X string` with constants |
| `object` with `properties` | `sealed record` | frozen `@dataclass` with `from_dict` and `to_dict` | `interface` | `struct` with `json` tags |
| `array` with one `items` schema | `IReadOnlyList<T>` | `list[T]` | `ReadonlyArray<T>` | `[]T` |
| one type plus `null` | `T?` | `T \| None` | `T \| null` | `*T` |

Notes on the output:

- The wire names never change. C# uses PascalCase and Python snake_case, with the wire name kept explicit in each property.
- A property not in `required` is optional and is omitted from the wire when it has no value. In Go, optional or nullable means a pointer.
- Python and TypeScript keep `uuid` and `date-time` as strings exactly as sent, so a round trip never reformats a timestamp.
- TypeScript numbers are doubles. An integer above 2^53 loses precision in JavaScript.
- A generated type does not carry unknown properties, so a message that is read and written again loses them.
- If a folder holds several versions of a contract, the types are named `OrderPlacedV1_0`, `OrderPlacedV2_0`.
- Go output is `gofmt`-clean, has the standard `Code generated ... DO NOT EDIT.` header and a constant `<Type>Contract = "name:version"` you can pass to `Publishes` and `Consumes`. Go's JSON decoder cannot require a property, so a missing required property decodes to the zero value; the SDK's validation is what rejects it.

## What is refused

Generation fails with a code, the JSON Pointer and a message for anything outside the table. Refusing is deliberate: a type that quietly treated a `oneOf` as `object` would accept what the contract rejects. Unsupported constructs still work at runtime; use a plain dictionary or a hand-written type.

| Code | Meaning |
| --- | --- |
| `unsupported-keyword` | Any other keyword: `$ref`, `$defs`, `oneOf`, `anyOf`, `allOf`, `not`, `if`, `const`, `patternProperties`, `prefixItems` and so on |
| `unsupported-type` | A type outside the supported set, or a union other than one type plus `null` |
| `missing-type` | A schema without `type` |
| `unsupported-enum` | An enum that is not a non-empty list of distinct strings |
| `unsupported-object` | An object without `properties` |
| `unsupported-additional-properties` | `additionalProperties` with a schema (a typed map) |
| `unsupported-array` | An array without `items` |
| `unsupported-required` | `required` names a property that is not under `properties` |
| `name-collision`, `invalid-name` | Two names that become one identifier, or a name with nothing to build an identifier from |

## Next

- [Contract CI](/tooling/contract-ci)
- [Defining contracts](/guide/contracts)
- [Contract catalog](/tooling/catalog)

## Going deeper

- [Code generation](https://github.com/tomlazelle/PolyTransitProject/blob/main/docs/codegen.md)
- [Conformance fixtures](https://github.com/tomlazelle/PolyTransitProject/tree/main/conformance/codegen)
