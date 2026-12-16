# Contract catalog

You can browse the contracts in your registry in a web page: search them, read each schema, copy a sample payload and see what changed between versions, without searching source code or calling the HTTP API by hand. The catalog is optional and off by default.

## At a glance

- **Browse and search:** find contracts by name, version or schema text such as a field name.
- **Read each schema:** fields, constraints and the raw JSON Schema with a copy button.
- **Sample payloads:** copy an example, with a note on whether it was verified against the schema.
- **See what changed:** each version with added and removed fields and compatibility in both directions.
- **Optional and safe:** off by default, and each user sees only what their own token may read.

## Turn it on

```bash
Catalog__Enabled=true          # or appsettings: "Catalog": { "Enabled": true }
```

Then open `http://<registry>/catalog/`. The registry Compose file turns it on for local development at `http://localhost:5050/catalog/`. Any value other than `true` or `false` fails startup, so a typo cannot change what is exposed. With it off, `/catalog` returns `404`. The JSON API works either way. See [Contract registry](/operations/registry).

## What you can do

- **Browse and search** contract names, versions and, by default, the text of their schemas. Searching `orderId` finds every contract with that field. Several words must all match.
- **Fields** tab: every field with its type, whether it is required, and its constraints and descriptions.
- **Schema** tab: the JSON Schema itself, with a copy button.
- **Example** tab: a sample payload to copy. It comes from the schema's own `examples`, `const`, `default` or `enum` when present, otherwise it is generated. The page says whether the sample was verified against the schema. A schema it cannot satisfy (for example one with a `pattern`) is shown as "could not be verified".
- **Changes** tab: every version, newest first, with what changed from the version before (fields added or removed, required fields added or removed) and the compatibility result in both directions.
- Links such as `/catalog/#/orders.order-submitted/1.1` can be shared. They contain no credentials.

## Security

The page is a client of the registry's JSON API and holds no data of its own. Its three static files are served without authentication. Every request the page makes carries the user's own bearer token, so a person sees exactly what their token may read: scope `contracts:read` (or `contracts:manage`) and the contract's namespace.

- A `401` makes the page ask for a token. A `403` is shown as the registry's message.
- The token is typed into a password field and kept in the page's memory only. It is never stored, put in the address bar or logged, and a reload forgets it.
- Contract text is untrusted and is only shown as text, and the page is served with a strict content security policy.
- Over plain HTTP a token crosses the network in the clear. Serve the registry behind TLS before putting a real token into the page.

## The endpoints behind it

You can call these yourself. They follow the registry's read rules.

| Request | Answer |
| --- | --- |
| `GET /contracts/{name}/{version}/example` | `{name, version, example, source: "schema" or "generated", verified}` |
| `GET /contracts/{name}/changes` | Each version, oldest first, with `previous`, a `summary` of added and removed properties, and the `compatibility` report (both directions). These are `null` for the first version |

## Not covered

You cannot edit or publish from the page (use `POST /contracts` or `polytransit-contracts publish`), see registration times or authors (the registry does not store them), compare arbitrary pairs of versions, or diff descriptions beyond what the compatibility findings report.

## Next

- [Contract registry](/operations/registry)
- [Contract lifecycle](/tooling/contract-lifecycle)
- [Versioning and compatibility](/guide/versioning)

## Going deeper

- [Contract catalog (wiki)](https://github.com/tomlazelle/PolyTransitProject/wiki/Contract-Catalog)
- [Registry security](https://github.com/tomlazelle/PolyTransitProject/blob/main/docs/registry-security.md)
