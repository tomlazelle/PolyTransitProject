# Contract governance in CI: `polytransit-contracts`

A command-line tool that checks and publishes the contract files in your repository against a Contract Registry, so an
incompatible or malformed contract fails a pull request instead of a deployment. There is no UI: the registry stays
authoritative (it decides validity, immutability and compatibility), and the CLI only reads your files and reports.

```bash
dotnet tool install --global PolyTransit.ContractCli        # command: polytransit-contracts
polytransit-contracts <command> [--contracts DIR] [--registry-url URL] [--mode MODE] [--dry-run] [--json]
```

Files are read from `<domain>/<message-name>/<version>.json` (default folder `contracts`), the same layout the registry seeds
from. The registry URL comes from `--registry-url` or `POLYTRANSIT_REGISTRY_URL`.

| Command | Needs registry | What it does |
| --- | --- | --- |
| `lint` | no | Layout, valid JSON, `$id` equals `name:version`, `$schema` is 2020-12, the document is a valid JSON Schema |
| `validate` | yes | `lint`, then a registry dry run per file: would it be accepted (valid, immutable, compatible if enforced)? |
| `diff` | yes | For each version not yet published, the findings against its published predecessor ([compatibility](compatibility.md)). Informational: exit 0 |
| `compatibility` | yes | The same, but exit 1 unless every new version is `compatible`. A published version whose file content changed is a `conflict` |
| `publish` | yes | Registers the versions in numeric order; `--dry-run` runs every check and stores nothing. Nothing is published if any file fails lint, and it stops at the first rejection |
| `generate` | no | Writes C#, Python or TypeScript models from the files (`--language`, `--out`; `--check` writes nothing and fails when they are stale). See [codegen.md](codegen.md) |

Options: `--mode none|backward|forward|full` for `diff` and `compatibility` (default: the registry's configured mode for that
contract, or `backward` when that is `none`), and `--json` for one machine-readable document:

```json
{ "command": "compatibility", "ok": false,
  "results": [ { "contract": "orders.order-submitted:2.0", "file": "orders/order-submitted/2.0.json",
                 "status": "incompatible", "ok": false, "errors": [],
                 "compatibility": { "mode": "backward", "against": "1.0", "verdict": "incompatible",
                                    "findings": [ { "direction": "backward", "path": "", "code": "required-added", "verdict": "incompatible", "message": "..." } ] } } ] }
```

Per-file `status` values: `ok`, `invalid` (lint or registry validation failed; `errors` says why), `published` (already there,
identical), `new` (first version of a contract), `compatible` / `incompatible` / `indeterminate`, `conflict` (published with
different content), `created` / `wouldCreate` / `alreadyPublished` (publish).

**Credentials:** a secured registry needs a token: `POLYTRANSIT_REGISTRY_TOKEN` or `--token-file PATH` (there is no `--token` option, so
it cannot end up in logs). `compatibility` and `validate` need `contracts:read`, `publish` needs `contracts:publish`, for the namespaces of
your contracts ([registry-security.md](registry-security.md)). A `403` for one contract is reported on that file (`forbidden`, exit 1);
a `401` means the credentials are unusable (exit 3).

**Exit codes:** `0` ok, `1` a check failed, `2` usage error, `3` registry unavailable or credentials rejected. Errors print what is wrong and where, for example
`$id is "shop.something-else:1.0" but the file defines 'shop.order:1.0'`.

A version is compared with the highest earlier version of the same contract: the published one, or an earlier file in the same
change when it is not published yet. So a pull request that adds a new contract's `1.0` and an incompatible `2.0` fails, in
`compatibility`, `validate` and `publish --dry-run` alike. A dry run also applies at least `backward` to such unpublished
chains (the registry only enforces its configured mode when it really stores a version).

Numbers are compared by their text, as the registry hashes them: changing `1` to `1.0` in a published file is a `conflict`.
A `5xx` answer from the registry exits `3`, like an unreachable registry; a malformed `--registry-url` exits `2`.

## GitHub Actions example

This repository runs exactly this in [`contracts.yml`](../.github/workflows/contracts.yml). For your own repository, replace the
build steps with `dotnet tool install` and point at your registry. The example starts a throwaway registry holding the base
branch's contracts, which needs no shared registry and no secrets:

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
        run: |
          # a registry seeded from the base branch (run it from your registry image or build, listening on :5050)
          polytransit-contracts compatibility --registry-url http://127.0.0.1:5050 --mode backward
```

To check against a long-lived shared registry instead, set `POLYTRANSIT_REGISTRY_URL` and run `compatibility` (read-only) on
pull requests, then `publish` on merge to your main branch.
