# Authoring guide for the developer documentation

This site (`website/`, VitePress) is for people who **use** PolyTransit. The implementation documents in `../docs/`
(protocol, ADRs, per-transport mapping, conformance, releasing) are a separate set for people who build or change it.
Do not copy them here; link to them from the pages' "Going deeper" lists using the absolute GitHub URL
`https://github.com/tomlazelle/PolyTransitProject/blob/main/docs/<file>.md`.

## Voice and shape

- Task-first, second person, present tense. Open every page with one or two sentences saying what the reader will be able to do.
- Show the code before explaining it. Short paragraphs, no marketing words, no "simply" or "just".
- One page, one subject. Cross-link with root-relative links without extension, e.g. `[Commands](/guide/commands)`.
- Pages end with a `## Next` list of two or three links, and an optional `## Going deeper` list for implementation docs.
- Say the truth about gaps. If a language lacks a feature, say so in a `::: warning Support` block, citing
  `docs/feature-matrix.json` (read it; do not guess).

## Code samples (the rule that matters most)

- **Every API name, option, header and snippet must come from the repository.** Read the SDK source, the tests, the samples
  (`dotnet/samples`, `python/examples`, `go/examples`, `samples/coffee-shop`) and the existing docs before writing. Never invent a
  method, option or default. If you cannot find it in the code, leave it out or say it is not supported.
- When the same thing works in several languages, use a VitePress code group, in this order and with exactly these labels:

````md
::: code-group

```csharp [.NET]
...
```

```python [Python]
...
```

```ts [TypeScript]
...
```

```go [Go]
...
```

:::
````

- Use one running example throughout the site: the `orders.order-submitted:1.0` contract
  (`contracts/orders/order-submitted/1.0.json`: `orderId` uuid, `total` number >= 0, `submittedAt` date-time) and, for commands and
  request/response, contracts that exist in `contracts/` (look at `contracts/` and `samples/coffee-shop` first).
- Snippets should be complete enough to paste: include imports and the `using` lines. Keep each under about 40 lines.
- Timestamps in examples are UTC.

## Diagrams

Draw diagrams in draw.io, not as ASCII art. Keep the editable source `website/public/diagrams/<name>.drawio` in the repository and
generate the SVG next to it with `python3 website/scripts/drawio-to-svg.py website/public/diagrams/<name>.drawio` (a small
exporter that needs no draw.io app; it handles rounded boxes, cylinders, text and orthogonal edges between shapes; give an edge explicit waypoints and
exit/entry points when its path is not a straight line, and it stops with a message if an edge cannot be drawn; it needs Python 3.8+). Never edit the SVG by hand. The SVG carries its own white card background so it reads in the light and the dark theme.
Embed it as `![meaningful alt text describing the flow](/diagrams/<name>.svg)`; the alt text is the text alternative, so say what
the diagram shows. Without the site's `base`, the path starts at `/diagrams/`; VitePress adds the base for you.

## Verify what you can

Compile or run what you can cheaply, and at minimum check with `grep` that each identifier exists in the SDK source. Python and
TypeScript run locally; Go needs Go 1.26 (a Docker `golang:1.26` container works); .NET needs the .NET 10 SDK. Do not document a
snippet as working unless you ran or compiled it or matched it to a test or sample.

## Front matter and links

No front matter is needed (the title is the first `# H1`). The build fails on dead links, so run
`cd website && node node_modules/vitepress/bin/vitepress.js build` before you finish. The pages that every page may link to are
exactly those listed in `.vitepress/config.mts`.

Build: `cd website && npm ci && npm run build` (the build fails on dead links). On a drive that cannot create symlinks, use
`npm install --no-bin-links` and run `node node_modules/vitepress/bin/vitepress.js build`.
