# Changelog

After this page you know how PolyTransit is versioned and where to read what changed in each release.

## Versioning

All SDKs ship from one tag and share one version: `0.1.0-alpha.3` (Python writes it as `0.1.0a3`). The version is set in
`dotnet/Directory.Build.props`, `python/pyproject.toml` and `typescript/package.json`; the Go module is released by a `go/vX.Y.Z` tag.

::: warning Alpha
While the version is `0.x` and `alpha`, any release may change an API, an option or a default. Read the changelog before you upgrade.
The wire protocol (version 1) and contract versions are separate dimensions and are governed by their own compatibility rules
([Versioning and compatibility](/guide/versioning)). The optional Go cloud-adapter modules are tagged together with the core at each release (`go/azureservicebus/v...`, `go/awssnssqs/v...`).
:::

## Where to read changes

- [CHANGELOG.md](https://github.com/tomlazelle/PolyTransitProject/blob/main/CHANGELOG.md): every change, newest first, under "Unreleased" until a release is cut. Entries name the story id (for example PT-948) and link the relevant guide.
- [GitHub releases](https://github.com/tomlazelle/PolyTransitProject/releases): the published releases. A GitHub Release triggers the publishing workflow for NuGet, PyPI, npm and the Go tag.

## Next

- [Implementation documentation](/reference/implementation)
- [Feature matrix](/reference/feature-matrix)

## Going deeper

- [Releasing and verifying packages](https://github.com/tomlazelle/PolyTransitProject/blob/main/docs/releasing.md)
