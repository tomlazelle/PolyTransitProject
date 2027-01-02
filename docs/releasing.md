# Releasing and verifying packages

A release publishes four kinds of artifact from one tag (`v0.1.0-alpha.1`): NuGet packages, a PyPI distribution, an npm package and a Go module tag. This page says what is checked before that
happens and how to run the checks yourself.

## What ships

| Ecosystem | Artifact | Version source |
| --- | --- | --- |
| NuGet | 20 library packages, one per `IsPackable` project under `dotnet/src` (core, three transports, four outbox providers, inbox, scheduling providers and body stores, `PolyTransit.Admin`, `PolyTransit.ContractCli`) | `<Version>` in `dotnet/Directory.Build.props` |
| PyPI | `polytransit` (wheel and sdist) | `version` in `python/pyproject.toml` (PEP 440: `0.1.0a1` for `0.1.0-alpha.1`) |
| npm | `polytransit` (published with provenance, tag `next`) | `typescript/package.json` |
| Go | the core module `github.com/tomlazelle/PolyTransitProject/go` (tag `go/vX.Y.Z`) and the adapter modules `.../go/azureservicebus` and `.../go/awssnssqs` (tags `go/azureservicebus/vX.Y.Z` and `go/awssnssqs/vX.Y.Z`) | the git tags, one version for all three |

The registry API and the scheduling gateway are services, not packages. A package that ships a broker or database SDK is its own package: `PolyTransit.RabbitMQ`, `PolyTransit.AzureServiceBus` and
`PolyTransit.AwsSnsSqs` never depend on one another, and `PolyTransit.Client` depends on none of them, so an application pulls in only what it uses.

## The gate

`release.yml` runs when a GitHub Release is published, behind the protected `release` environment. Before anything is published:

1. `verify`: the tag equals the .NET, npm and Python versions.
2. `ci-gate`: the CI workflow has a **successful run on the released commit**. Release a commit on `main` whose CI is green; a red or missing run stops the release with the commit named.
3. `nuget` also re-runs the full test suite; each ecosystem job then publishes with OIDC trusted publishing (no long-lived keys).

Each NuGet package carries its own `README.md` (in its project folder, packed through `PackageReadmeFile` from `dotnet/Directory.Build.props`); it is the package page on nuget.org, so a new packable project needs one (`tools/check_nuget_readmes.py` checks it in CI). NuGet versions are immutable: a README fix appears only with the next version.

The ecosystems publish independently, so a failure in one leaves the others published. All four publish jobs are safe to run again for the same version (NuGet `--skip-duplicate`, PyPI `skip-existing`, npm checks the registry first, Go skips tags that exist), so after a workflow defect fix the workflow and repeat the release for the ecosystems that did not publish. A skipped version is never overwritten: if the content of a published version was wrong, fix forward with the next version. The first release (`v0.1.0-alpha.1`) hit two defects only a real release shows: `dotnet pack --no-build` failed on the Admin tool, and npm trusted publishing needs npm 11.5.1 or newer (Node 22 ships npm 10).

## Versions, support and rollback

All ecosystems of a release share one version. Only the latest prerelease is supported, and a faulty release is replaced by a higher one (the old one is unlisted on NuGet, yanked on PyPI, deprecated on npm; Go tags are never moved). What may be upgraded independently (SDKs, registry, gateway, outbox functions), the support window and the rollback guidance per component are in [compatibility.md](compatibility.md#upgrade-support-and-rollback-policy-before-10). Run the cross-version interop harness below against the previous release before publishing.

## Release checklist (every prerelease)

Replace `X` with the new version (`0.1.0-alpha.4`); PyPI spells it `0.1.0a4`. Do the steps in order; a step that fails stops the release. The package ecosystems never overwrite a published version; the registry and dashboard images are the exception, see step 8.

**1. Prepare (before any tag)**

1. Decide the version. Move `## Unreleased` in `CHANGELOG.md` to `## X` with a one-line summary, list breaking changes under `### Changed`, and start a new empty `## Unreleased`.
2. Bump the version in every file that names it. Find them with `git grep -l -e '<old version>' -e '<old PEP 440 version>'` and expect: `dotnet/Directory.Build.props`, `python/pyproject.toml`, `python/src/polytransit/__init__.py`, `typescript/package.json` and `typescript/package-lock.json` (`npm version X --no-git-tag-version` in `typescript/`), `packaging/consumer/PackageConsumer.csproj`, the pins in `examples/first-use/` (`README.md`, `compose.yaml`, the four `run.sh`, `FirstUse.csproj`, `go.mod`, `requirements.txt`, `ts/package.json`), `tools/public_smoke/core.py` and `run.py` (examples in messages), the two tool tests that spell the version, and the pages that state the current version: `website/getting-started/installation.md`, `website/getting-started/quickstart.md`, `website/introduction/comparison.md`, `website/introduction/what-is-polytransit.md` and `website/reference/changelog.md`. **Leave alone** the places where an older version is a fact about the past: the `bench/baselines/` reports, `docs/benchmarks.md` (the version the baseline was measured on), the audit date in `docs/failed-messages.md`, the examples in this page and the history in `CHANGELOG.md`. `python3 -m unittest discover -s tools/tests` fails when the first-use pins and the repository disagree.
3. Run what CI does not: `python3 -m interop.versions.run <previous release>` (the previous release against this checkout; a failing cross-version pair is a wire break to list in the changelog, while a failing control cell, current to current or released to released, means the harness or its fixture is broken: fix it and run again), and the `packaging/verify-*.sh` scripts if the change touched packaging.
4. Open the pull request, wait for the required checks, merge it to `main`. Note the merge commit.
5. Live-cloud evidence: after the merge, run the `live-cloud` workflow by hand from `main` (Actions > live-cloud > Run workflow; its jobs skip on any other branch) with the cloud secrets set, and keep the run URL with the commit it tested. If it was not run, say so in the release notes; the emulator suites are not evidence for IAM, queue policies or real latency ([live-cloud.md](live-cloud.md)).

**2. Gate (the release workflow checks it again)**

6. Confirm the CI workflow is green **on that exact commit** (`gh run list --workflow ci.yml --commit <sha> --branch main --event push --status success` must print a row; a pull-request run does not count). `release.yml` refuses a commit without that run, and the tag must equal the .NET, npm and Python versions. **The image workflow has no such gate**: its only protection is this step and the approver, so do not approve the image job for a commit without that row.

**3. Publish**

7. Create the GitHub Release: tag `vX` on the merge commit, marked **pre-release**, with the changelog section as notes. Publishing it starts `release.yml` (NuGet, PyPI, npm, Go), `publish-registry-image.yml` and `publish-dashboard-image.yml`.
8. Approve the protected `release` environment for each job that waits (Actions shows "Waiting for review"): `nuget`, `pypi`, `npm`, `go` and the two image jobs (registry and dashboard). Each ecosystem publishes independently; if one fails, fix the cause and re-run the failed job: the NuGet, PyPI, npm and Go jobs are safe to repeat for the same version. **The image jobs are not**: it rebuilds and pushes `<version>` and `latest` again, so a re-run gives the version tag a new digest. Re-run it only before anything was pulled or signed by digest, otherwise treat the failure as a faulty release (see Rollback) and publish a higher version.

**4. Verify the public feeds**

9. Run `bash tools/public-smoke/run.sh X` (local, many minutes; it checks the registry image only, the dashboard image is checked in step 11). **nuget.org can take an hour or more to serve a package after a successful push** (0.1.0-alpha.4: most packages in about 15 minutes, `PolyTransit.Admin` after about an hour), so a 404 in the `published` or `readme` check right after publishing is not a failure by itself. Poll `https://api.nuget.org/v3-flatcontainer/<lower-case id>/X/<lower-case id>.nuspec` until it is 200 for all 20 packages, then run the smoke test again; re-run the `nuget` job (safe, `--skip-duplicate`) only if a package is still missing after that or nuget.org reports a validation failure. It writes `public-smoke-reports/X/report.md` and `report.json`; every check must pass.
10. **Attach the report to the GitHub Release**: `gh release upload vX public-smoke-reports/X/report.md public-smoke-reports/X/report.json`. The release page is where a reader finds the evidence; the directory is git-ignored.
11. Docker (the registry image and the dashboard image, each with its own publish job and digest): read the image digest in the publish job's summary (or on Docker Hub) and check it with the commands in [Supply chain](#supply-chain-what-is-attached-how-to-verify-how-it-stays-current): `cosign verify` on the digest, the SLSA provenance and the SBOM attestation. Confirm `latest` and the version tag point at that digest. Put both digests in the release notes.
12. npm: `npm dist-tag ls polytransit` shows `next` at X (the workflow publishes with `--tag next`). Move `latest` only on purpose.
13. PyPI and NuGet: the smoke report's `published` check covers all 20 packages and the PyPI file; open the PyPI page and confirm the publisher attestation. Go: the three module tags `go/vX`, `go/azureservicebus/vX` and `go/awssnssqs/vX` exist and `go get` works (the `go` job and the smoke check do both).

**5. Close**

14. Edit the release notes: the smoke report (attached), the image digest, the live-cloud run URL (or "not run"), the interop result against the previous release, and the known limits ([Not verified here](#not-verified-here)).
15. Record anything the release taught you here or in the workflow comments. Only the latest prerelease is supported ([compatibility.md](compatibility.md#upgrade-support-and-rollback-policy-before-10)).

**Rollback.** A published version is never overwritten, moved or deleted. If a release is faulty: publish a higher version through this checklist, then **unlist** the faulty NuGet packages, **yank** the PyPI release, **deprecate** the npm version (`npm deprecate polytransit@X "use Y"`) and say so in the old release's notes; do not move a Go tag, but add a `retract` directive for the faulty version to `go.mod` of the core and both adapter modules in the replacement release so `go list -m -u` warns Go users. For the registry and dashboard images, publishing the fixed release moves `latest`; the faulty version tag stays pullable, so tell users to move to the new digest. Deployments that pin the digest are not affected until they change it. If the workflow itself failed halfway, repair the workflow and repeat only the ecosystems that did not publish.

## Who can merge and release (repository settings)

Settings, not files, so check them if the repository is ever recreated:

* **`main`** is protected by the `main_branch` ruleset: a pull request, the 11 required status checks, resolved review threads and a code-owner review (`.github/CODEOWNERS` names the maintainer for every path), no direct pushes, deletion or force pushes.
* **`v*` tags** are protected by the `release_tags` ruleset: only repository admins can create, move or delete one. Publishing a GitHub Release (which creates the tag and starts `release.yml`) is therefore a maintainer action.
* **The `release` environment** (NuGet, PyPI, npm, Go, registry image, dashboard image) requires the maintainer's approval for each job and allows only `main` and `v*` refs.
* **The image's Docker Hub namespace** is the variable `DOCKERHUB_USERNAME` (set on the repository and on the `release` environment), which also logs in. It is `thomaslazelle`, so the images are `thomaslazelle/polytransit-registry` and `thomaslazelle/polytransit-dashboard`, and the docs, `tools/public_smoke/core.py` and the first-use compose file name that repository. Change the variable, `DOCKERHUB_TOKEN` (repository) and `DOCKERHUB_PUSH_TOKEN` (`release` environment) together, or the image goes to another repository and every CI Docker login is refused.
* **Outside contributors' workflow runs** need the maintainer's approval (`approval_policy: all_external_contributors`).
* **Contributor access:** give contributors Read or Triage and let them work from forks. Write access lets someone publish a GitHub Release, which starts the release workflow (each job would still wait for approval).

## Public-feed smoke (local only)

`packaging/verify-*.sh` test locally built artifacts. The public-feed smoke checks what the registries actually serve for one pinned release, from clean directories outside the repository. It is **local only and never part of CI**: it installs published artifacts and can take many minutes.

```sh
bash tools/public-smoke/run.sh 0.1.0-alpha.2            # every check
bash tools/public-smoke/run.sh 0.1.0-alpha.2 published  # only the named checks
```

Prerequisites for the full set : Docker, .NET 10, Node, Python and Go. The version must be exact (`latest` and ranges are refused); the runner spells it for each ecosystem (`0.1.0-alpha.2` is PyPI `0.1.0a2` and Go `v0.1.0-alpha.2`). A report is written to `public-smoke-reports/<version>/report.md` and `report.json` (shape in `tools/public_smoke/report.schema.json`): ecosystem, check, package, exact version, package URL, digest when the registry gives one, commands, outcome and a log path under `logs/`. A missing or unserved artifact is a failure that names the registry URL, and a check that crashes counts as a failure.

The `published` check confirms that all 20 NuGet packages (derived from the `IsPackable` projects, so it cannot drift), the npm and PyPI packages, the three Go module tags and the Docker image tag are served for the version. The `nuget` check then confirms each package page carries its own README, and builds a clean console project per transport (RabbitMQ, Azure Service Bus, AWS SNS/SQS) that restores PolyTransit.* only from nuget.org with a private package cache, resolves the transport without connecting and verifies no other transport's SDK shipped (the source is `packaging/consumer`). The `npm` check installs `polytransit@<version>` from npm into empty projects: a core-only install has no `@azure/*` or `@aws-sdk/*` package, every documented export loads, the cloud subpaths fail naming their missing optional peer and load once the peers are installed, the declarations type-check under `--strict` (also without `skipLibCheck`), the registry holds a SLSA provenance attestation, and a validated publish/consume round trip (an invalid payload is refused) runs against the shared first-use fixture started from the pinned registry image. The `pypi` check installs `polytransit==<version>` into fresh virtual environments: a core install installs and imports no cloud SDK, the Azure and AWS adapters raise the documented `pip install polytransit[...]` error without their extra, each extra (`[postgres]`, `[azure]`, `[aws]`) imports on its own, `polytransit-admin` runs, and a validated round trip runs against the first-use fixture. The `go` check reads the published `go.mod` of the core and both adapters from the module proxy (no `replace`, no cloud SDK in the core), then in an empty module outside the repository runs `go get` for all three at the pinned tag, `go mod tidy`, `go vet`, `go build`, and a validated round trip against the first-use fixture. It uses the host `go`, or a `golang` container when there is none. The `registry-image` check (also spelled `registry_image`) needs Docker and free loopback ports. It pulls the pinned and `latest` tags, checks the amd64 and arm64 manifests, starts the container on 127.0.0.1 with the documented development settings, registers and reads a contract, restarts it on the same volume, confirms a non-root user and that `Auth__Mode=Disabled` is refused outside Development, then runs a second container with `Auth__Mode=Jwt` and a locally minted HS256 key to confirm 401, 403 and immutable versions. Containers and volumes are uniquely named and removed afterwards. Add a check by dropping a module with `NAME` and `run(ctx)` into `tools/public_smoke/checks/` and listing it in `CHECKS` in `tools/public_smoke/run.py`. Its unit tests run in CI without network (`tools/tests/test_public_smoke.py`).

## Cross-version interop (local only)

`python3 -m interop.versions.run <version>` runs a published release against this checkout for every producer/consumer language pair, in both directions (see [compatibility.md](compatibility.md#sdk-versions-on-the-wire-cross-version-interop)). Run it with the previous release before cutting a new one.

## Package verification (`packaging/`)

CI's `packages` job (every pull request and push to `main`) runs these; run them locally the same way. Each one installs the *packed* artifact into an empty consumer, so a missing file, a missing
dependency or a wrong export fails here instead of in a user's project.

| Script | What it proves |
| --- | --- |
| `packaging/verify-dotnet.sh` | every `IsPackable` library produced a package at the repository version; each has license, description, repository and project URL; tags do not name a broker the package does not use; the core and each transport carry no other provider's SDK; then a clean consumer (restoring only from the packed output) per scenario: RabbitMQ, Azure Service Bus, AWS SNS/SQS, and RabbitMQ with the PostgreSQL, SQL Server, MongoDB and RavenDB outbox, and with the PostgreSQL inbox. Each builds the DI container, resolves the transport or store without connecting to anything, and checks that no other transport's SDK was shipped beside the app |
| `packaging/verify-python.sh` | builds the wheel and sdist, installs only the wheel into an empty virtualenv (no optional extras), checks the version, license metadata, every name in `__all__` and the `polytransit-admin` entry point |
| `packaging/verify-typescript.sh` | builds from a clean copy, packs, checks the tarball contains only `dist`, README, LICENSE and package.json, installs it into an empty project and checks the runtime exports, both subpath exports (`/admin`, `/inbox`) and the type declarations under `--strict` |
| `packaging/verify-go.sh` | builds an external module that imports the SDK and calls its public API, then checks `go mod tidy` leaves `go.mod`/`go.sum` unchanged |

`SKIP_PACK=1 packaging/verify-dotnet.sh` reuses an existing `artifacts/` folder; `SCENARIOS="azure aws"` selects scenarios; `VERIFY_WORK=/tmp/x` moves the Python, TypeScript and Go work folders (use it on a file
system without symlinks).

## Go modules

The cloud adapters are nested modules (`go/azureservicebus`, `go/awssnssqs`), each with its own `go.mod`, so the cloud SDKs stay out of the core. They are versioned **in lockstep** with the core: a release `v0.1.0-alpha.1` tags `go/v0.1.0-alpha.1`, `go/azureservicebus/v0.1.0-alpha.1` and `go/awssnssqs/v0.1.0-alpha.1`, and an adapter is installed at the version of the core it was released with. (Independent adapter versions would need an ADR and a compatibility table; nothing needs them yet.)

In the repository an adapter's `go.mod` has `replace github.com/tomlazelle/PolyTransitProject/go => ../`, so it always builds against the checkout. A published tag cannot use that: the `go` job in `release.yml` therefore, in this order:

1. runs vet and the tests of the core and both adapters against the checkout;
2. tags and pushes the core (`go/vX.Y.Z`) and waits (up to 15 minutes, nudging the proxy with a `.mod` request) until the module proxy serves it; if that fails, re-run the job once (it skips the tag that exists); if the proxy still answers 404 it has cached it, see the last paragraph;
3. for each adapter, runs `packaging/go-adapter-rewrite.sh`: drops the `replace`, requires the published core version, tidies, and builds and vets against the **published** core. The result is committed on a detached commit (it is on no branch, and `main` keeps the `replace`) and tagged `go/<adapter>/vX.Y.Z`;
4. pushes the adapter tags, then runs `packaging/verify-go-published.sh`: a module outside the repository `go get`s the core and both adapters at that version through the public proxy and builds a program importing them (it nudges the proxy with `.mod` requests and retries for about 15 minutes).

`packaging/verify-go-adapter-release.sh` (run by `verify-go.sh`, so by CI's `packages` job on every pull request) rehearses step 3 offline against a fake module proxy serving the current core, so a change that would break an adapter release fails before a release is cut. The Go proxy cannot forget a tag: if a release fails after the tags are pushed, fix forward with the next version.

## Adding a package or provider

Add `<IsPackable>true</IsPackable>` and a description to its project, then a scenario to `packaging/consumer/` (a `PackageReference` condition in `PackageConsumer.csproj`, a branch in `Program.cs`) and its name
to the list in `verify-dotnet.sh`. The script fails when a packable project produces no package, so a new library cannot be forgotten.

## Supply chain: what is attached, how to verify, how it stays current

What each release carries (the first release that includes the image and Cosign steps is the next one; none of it is verifiable on `0.1.0-alpha.2` or earlier):

| Artifact | Attached | How a consumer verifies it |
| --- | --- | --- |
| Registry image | SLSA provenance (`mode=max`), an SBOM (BuildKit attestation), a keyless Cosign signature on the image digest | `cosign verify docker.io/<user>/polytransit-registry@sha256:<digest> --certificate-oidc-issuer https://token.actions.githubusercontent.com --certificate-identity-regexp '^https://github\.com/tomlazelle/PolyTransitProject/\.github/workflows/publish-registry-image\.yml@refs/(heads/main\|tags/v.+)$'`; the attestations: `docker buildx imagetools inspect <image>:<version> --format '{{ json .Provenance }}'` and `--format '{{ json .SBOM }}'` |
| Dashboard image | SLSA provenance (`mode=max`), an SBOM (BuildKit attestation), a keyless Cosign signature on the image digest | `cosign verify docker.io/<user>/polytransit-dashboard@sha256:<digest> --certificate-oidc-issuer https://token.actions.githubusercontent.com --certificate-identity-regexp '^https://github\.com/tomlazelle/PolyTransitProject/\.github/workflows/publish-dashboard-image\.yml@refs/(heads/main\|tags/v.+)$'`; the attestations: `docker buildx imagetools inspect <image>:<version> --format '{{ json .Provenance }}'` and `--format '{{ json .SBOM }}'` |
| npm | provenance attestation from `npm publish --provenance` | `npm audit signatures` in a project that depends on it, or `npm view polytransit@<version> dist.attestations` |
| PyPI | trusted publishing (OIDC); the publish action uploads PEP 740 attestations | the file's page on pypi.org shows the publisher, or `pypi-attestations verify pypi --repository https://github.com/tomlazelle/PolyTransitProject <file URL>` |
| NuGet | trusted publishing (OIDC); nuget.org signs every package it hosts | `dotnet nuget verify <package>.nupkg` checks the repository signature |

Pin the image by digest in anything you deploy (`image: ...@sha256:<digest>`; the tag `latest` moves). Docker Hub shows the digest for each tag, and the publish job's summary prints it.

The CI job `registry-image-scan` builds the image on the current base image on every run, writes a CycloneDX SBOM (kept as the artifact `registry-image-sbom`) and fails on a CRITICAL vulnerability that has a fix (on a pull request it only reports, because a new advisory must not block unrelated changes; on `main` it fails, and a re-run on the refreshed base image clears it). The scanner is Trivy, run as a container pinned by digest (not an action); update the digest and the version comment together. Unfixed vulnerabilities and HIGH ones are not gating (a HIGH finding in the base image is cleared by rebuilding on the current base image: the Dockerfile uses floating tags, so release a new image; Dependabot's docker entry for `dotnet/src/PolyTransit.ContractRegistry.Api` proposes tag changes such as a new major); read the full report with the same command locally. A first local scan on a stale cached base image showed fixable CRITICAL findings in the .NET runtime; the same image rebuilt on a fresh `aspnet:10.0` was clean, so rebuild with `--pull` before blaming the code.

Workflow permissions are least-privilege: every workflow defaults to `contents: read`; `id-token: write` is granted to the jobs that publish through OIDC (`nuget`, `pypi`, `npm`, and the image job for Cosign), each behind the protected `release` environment, and to the Pages deploy in `website.yml` (environment `github-pages`); `ci-gate` adds only `actions: read` and the Go tagging job `contents: write`. Actions from GitHub (`actions/*`) and Docker are referenced by major tag; third-party actions that publish or sign (`pypa/gh-action-pypi-publish`, `sigstore/cosign-installer`) are pinned by commit SHA with the version in a comment, and Dependabot updates the pins. The image's `latest` tag moves only after the Cosign signature exists.

Dependency updates: Dependabot proposes weekly updates for NuGet (grouped; Microsoft and System major bumps are held back because they are a .NET upgrade), npm, pip, Go modules, GitHub Actions and Docker base images (`.github/dependabot.yml`). The ranges consumers see are a promise, so a bump never raises a floor: pip uses `versioning-strategy: widen` (the new version joins the range) and npm uses `lockfile-only` (`package.json`, including the optional peer ranges, is untouched; only `package-lock.json` moves). NuGet `PackageReference` versions are the minimum a consumer gets, so those bumps are reviewed one by one. A base-image update is how the registry image gets runtime security fixes: merge it and release a new image.

## Not verified here

The Cosign signature, the image SBOM and PyPI attestations (they appear only on a real release). Publishing itself (it needs the real registries and your trusted-publisher setup) and installation from the public feeds are not exercised until a release is made; the checks above install from the packed files.

## Feature parity gate

Before publishing a release or merging an adapter/feature change:

- Review affected SDK/transport cells in [feature-matrix.json](feature-matrix.json), including unsupported operations and limitations. Protocol compatibility is not native SDK parity.
- Link the implementation and focused/conformance test files. A test file or a skipped cloud workflow is not execution evidence.
- Record real-cloud success only with its Actions run URL, ISO date, full tested commit and the features that actually ran. Keep emulator coverage separate; follow [live-cloud evidence rules](live-cloud.md#evidence).
- Regenerate the [readable matrix](feature-matrix.md) with `python3 tools/check_feature_matrix.py --write-doc`; review changes against README and transport documentation.
- Run `python3 tools/check_feature_matrix.py` and `python3 -m unittest discover -s tools/tests -p 'test_feature_matrix.py' -v`. Both CI and release verification enforce these checks. A clean structural check does not substitute for review of capability claims or the existing messaging conformance gates.
