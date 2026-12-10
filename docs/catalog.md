# Contract catalog

The registry can serve a small read-only web page for finding contracts, reading their schemas and seeing what changed between versions, so nobody has to
search source code or call the HTTP API by hand ([PT-403](ROADMAP.md)). It is **optional and off by default**: a headless registry serves no UI.

## Turning it on

```bash
Catalog__Enabled=true          # appsettings: "Catalog": { "Enabled": true }
```

Then open `http://<registry>/catalog/`. The Compose file turns it on for local development: <http://localhost:5050/catalog/>.
Any value other than `true` or `false` fails startup (a typo must not silently change what is exposed). With it off, `/catalog` returns `404`; the JSON API is unaffected either way.

## What you can do

* **Browse and search** contract names, versions, and (by default) the text of their schemas, so searching `orderId` finds every contract with that field. Several words must all match.
* **Fields** tab: a table of every field with its type, whether it is required, and the schema's constraints and descriptions. **Schema** tab: the JSON Schema itself, with a copy button.
* **Example** tab: a sample payload to copy. It comes from the schema's own `examples`, `const`, `default` or `enum` when it has them, and is otherwise generated (a UUID for `format: uuid`, the smallest allowed number, and so on).
  The page says whether the sample was **verified** against the schema; a schema the generator cannot satisfy (a `pattern`, for example) is shown as "could not be verified" rather than presented as correct.
* **Changes** tab: every version, newest first, with what changed from the version before it (fields added or removed, required fields added or removed) and the registry's
  [compatibility](compatibility.md) output in both directions, with the finding for each difference.
* Links such as `/catalog/#/orders.order-submitted/1.1` are shareable. They contain no credentials.

## Security

The page is a client of the registry's JSON API and holds no data of its own. The three static files (`index.html`, `catalog.js`, `catalog.css`) are served without authentication
(there is nothing in them to protect); **every request the page makes carries the user's own bearer token**, so what a person sees is exactly what their token may read
([registry-security.md](registry-security.md)): scope `contracts:read` (or `contracts:manage`) and the contract's namespace. A `401` makes the page ask for a token; a `403` is shown as the registry's message.

* The token is typed into a password field, kept **in the page's memory only** and cleared from the field at once. It is never written to storage, cookies, the address bar or the page, and a reload forgets it.
  Registry responses never contain it, and the page does not log.
* Contract and schema text is untrusted. It is only ever displayed with `textContent` (never parsed as HTML), and the page is served with
  `Content-Security-Policy: default-src 'none'; script-src 'self'; style-src 'self'; connect-src 'self'; frame-ancestors 'none'...`, so injected markup could neither run nor load anything.
  No file loads a script, font or image from another site. Tests fail if the page gains inline script, inline handlers or `innerHTML`.
* The page requests its data with URLs relative to itself, so it also works when a reverse proxy mounts the registry under a path prefix. Examples are built from the schema alone, never from stored messages: there are no payloads in the registry to leak, and the SDKs do not send any.
* A generated example is bounded (at most 2,000 values), and a schema that contains a `pattern` is never evaluated (a regular expression in a published schema could be written to run for a very long time), so a pathological schema cannot tie up the registry; such samples are marked unverified.
* Over plain HTTP a bearer token crosses the network in the clear: serve the registry behind TLS before putting a real token into the page.

## The two endpoints behind it

Both follow the registry's read rules (`401`, `403` for another namespace, `404`; `/example` also `400` for a malformed name) and work with or without the UI.

| Request | Answer |
| --- | --- |
| `GET /contracts/{name}/{version}/example` | `{name, version, example, source: "schema"\|"generated", verified}` |
| `GET /contracts/{name}/changes` | `{name, versions: [{version, hash, previous, summary: {propertiesAdded, propertiesRemoved, requiredAdded, requiredRemoved}, compatibility}]}`, oldest first; `previous`, `summary` and `compatibility` are `null` for the first version. `compatibility` is the same report as `POST /contracts/{name}/compatibility` in `full` mode, so each finding says whether it breaks consumers (backward) or producers (forward). |

`GET /contracts` already returns every contract the caller may read; the page searches that list locally.

## Tests

* `dotnet test` (ContractRegistry tests): the example generator against every canonical contract, both endpoints with and without authentication, and the UI's headers and contents (strict CSP, no inline code, no unsafe DOM calls, no data in the static files, `404` when off).
* `node --test "dotnet/tests/PolyTransit.ContractRegistry.Tests/ui/*.test.mjs"`: the page's script against a fake DOM (search, tokens, error display).
* `e2e/catalog` (Playwright, Chromium): the page in a real browser against a running registry: `docker compose up -d --wait contract-registry`, then `cd e2e/catalog && npm ci && npx playwright install chromium && npx playwright test`. Fails on any console error, which includes a CSP violation.

## Not covered

No editing or publishing from the page (use `POST /contracts` or `contract-cli`), no registration timestamps or authors (the registry does not store them), no comparison of arbitrary pairs of versions, and no diff of descriptions or other annotations beyond what the compatibility findings report.
