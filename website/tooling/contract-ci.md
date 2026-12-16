# Contract CI

You can make a pull request fail when a contract is malformed or incompatible, and publish contracts from CI after the merge, with the `polytransit-contracts` command-line tool. The registry stays authoritative: it decides validity, immutability and compatibility, and the tool only reads your files and reports.

## At a glance

- **One tool:** `polytransit-contracts` lints, validates, diffs, checks compatibility, publishes and verifies.
- **Pull requests fail early:** a malformed or incompatible contract fails the check before merge.
- **Publish after merge:** register versions from CI, then `verify` that each file is published with identical content.
- **Token stays out of logs:** there is no `--token` option; use `--token-file` or an environment variable.
- **Scriptable:** `--json` output and distinct exit codes (0 to 3) for failed checks, usage errors and an unavailable registry.
- **Needs .NET:** it is a .NET tool, so CI needs the .NET SDK even for Python, TypeScript or Go services.

## Install and run

```bash
dotnet tool install --global PolyTransit.ContractCli        # command: polytransit-contracts
polytransit-contracts <command> [--contracts DIR] [--registry-url URL] [--mode MODE] [--dry-run] [--json]
```

The tool is a .NET tool, so CI needs the .NET SDK even if your services are Python, TypeScript or Go. It reads files from `<domain>/<message-name>/<version>.json` (default folder `contracts`). The registry URL comes from `--registry-url` or `POLYTRANSIT_REGISTRY_URL`.

| Command | Needs registry | What it does |
| --- | --- | --- |
| `lint` | no | Checks layout, valid JSON, `$id` equals `name:version`, `$schema` is 2020-12 and the document is a valid JSON Schema |
| `validate` | yes | Runs `lint`, then a registry dry run per file: would it be accepted? |
| `diff` | yes | Shows each unpublished version against its published predecessor. Informational, exit 0 |
| `compatibility` | yes | The same, but exit 1 unless every new version is compatible. A published version whose file changed is a `conflict` |
| `verify` | yes | Each file must be published with identical content. Otherwise `missing` or `mismatch`, exit 1 |
| `publish` | yes | Registers the versions in numeric order. `--dry-run` runs every check and stores nothing. Stops at the first rejection |
| `generate` | no | Writes C#, Python, TypeScript or Go models. See [Code generation](/tooling/codegen) |

Options:

| Option | Meaning |
| --- | --- |
| `--contracts DIR` | Contracts folder (default `contracts`) |
| `--registry-url URL` | Registry base URL (default `$POLYTRANSIT_REGISTRY_URL`) |
| `--mode MODE` | `none`, `backward`, `forward` or `full`. Default: the registry's mode for the contract, or `backward` when that is `none` |
| `--token-file PATH` | File holding a bearer token. Default `$POLYTRANSIT_REGISTRY_TOKEN`. There is no `--token` option, so a token cannot end up in logs |
| `--dry-run` | `publish`: store nothing |
| `--json` | Print one machine-readable document |

Per-file statuses include `ok`, `invalid`, `published`, `new`, `compatible`, `incompatible`, `indeterminate`, `conflict`, `created`, `wouldCreate` and `alreadyPublished`.

A version is compared with the highest earlier version of the same contract: the published one, or an earlier file in the same change. A pull request that adds a new contract's `1.0` and an incompatible `2.0` therefore fails.

## Exit codes

| Code | Meaning |
| --- | --- |
| 0 | OK |
| 1 | A check failed (including a `403` for one contract) |
| 2 | Usage error, including a malformed `--registry-url` |
| 3 | Registry unavailable (including a `5xx`) or credentials rejected (`401`) |

## Credentials

A secured registry needs a token. `compatibility` and `validate` need `contracts:read`, and `publish` needs `contracts:publish`, for the namespaces of your contracts. See [Contract registry](/operations/registry).

```bash
export POLYTRANSIT_REGISTRY_TOKEN="$(cat /run/secrets/registry-token)"
polytransit-contracts publish --registry-url https://registry.example.com
```

## Pull request workflow

This runs on every pull request that touches `contracts/`. It needs a registry that holds the base branch's contracts; the repository's own workflow starts a throwaway one (see `.github/workflows/contracts.yml`), and the example below assumes it listens on port 5050.

```yaml
on:
  pull_request:
    paths: ["contracts/**"]
jobs:
  contracts:
    runs-on: ubuntu-latest
    steps:
      - uses: actions/checkout@v7
        with: { fetch-depth: 0 }
      - uses: actions/setup-dotnet@v6
        with: { dotnet-version: 10.0.x }
      - run: dotnet tool install --global PolyTransit.ContractCli
      - run: polytransit-contracts lint
      - name: Compare with what main already has
        run: polytransit-contracts compatibility --registry-url http://127.0.0.1:5050 --mode backward
```

To check against a long-lived shared registry instead, set `POLYTRANSIT_REGISTRY_URL` and run `compatibility` (read-only) on pull requests, then `publish` on merge to your main branch, followed by `verify`.

## Publish workflow

On merge to `main` run `lint`, `publish --dry-run`, `publish`, then `verify`, in a protected environment holding the only publish credential. Make the deploy job depend on it so no service starts before its contracts exist. See [Contract lifecycle](/tooling/contract-lifecycle).

## Troubleshooting

- **A run fails in 0 seconds with no jobs listed.** GitHub could not parse the workflow file. Run `actionlint` locally, and quote any step `name` or `echo` text that contains `: `.
- **No registry configured.** In the repository's publish workflow, no `POLYTRANSIT_REGISTRY_URL` variable means nothing is published, with a notice.
- **URL set, token missing.** The publish job fails first with "Registry token missing".
- **A published number changed from `1` to `1.0`.** Numbers are compared by their text, as the registry hashes them, so this is a `conflict`.

## Next

- [Contract lifecycle](/tooling/contract-lifecycle)
- [Code generation](/tooling/codegen)
- [Versioning and compatibility](/guide/versioning)

## Going deeper

- [Contract CI](https://github.com/tomlazelle/PolyTransitProject/blob/main/docs/contract-ci.md)
- [Compatibility rules](https://github.com/tomlazelle/PolyTransitProject/blob/main/docs/compatibility.md)
