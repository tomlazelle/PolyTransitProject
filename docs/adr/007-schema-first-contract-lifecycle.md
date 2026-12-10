# ADR 007: Schema-first contract registration and publication

Status: accepted (PT-511)

## Context

Contracts are canonical JSON Schema files. The registry, the CLI and the CI workflow already existed; what was missing was one
decided, documented, tested lifecycle so that teams do not register contracts from application code, by hand, or by accident.

## Decision

1. **The schema file is the source of truth** (`contracts/<domain>/<message-name>/<version>.json`), not a class in any SDK.
2. **Registration is an explicit, authorized, pre-deployment step**, done by CI after review. Applications never create contracts: a
   required contract that is missing fails startup with a message that says how to publish it.
3. **Runtime SDKs are read-only registry clients.** They fetch the explicitly versioned contracts they declare at startup, cache
   validators, and validate locally. There is no per-message registry call. Services hold `contracts:read`; only the pipeline holds
   `contracts:publish`, scoped to namespaces.
4. **Identity stays `<namespace>.<message-name>:<explicit-version>`.** No automatically assigned subject versions.
5. **Published versions are immutable.** Identical content is idempotent (`200`); different content for a version is `409`.
6. **A new version does not widen what a running client accepts.** Accepted versions stay explicit in the consumer's configuration.
7. **Validation requires registration; pub/sub without a contract is an explicit opt-in** (PT-512). A declaration without the opt-in
   must resolve in the registry. With it (`AllowUnvalidated<T>()`, `validate=False`, `{ validate: false }`, `Unvalidated()`) nothing is
   fetched and nothing is validated, the registry URL becomes optional, and a startup warning is logged. The wire format is unchanged.
8. **Seeding stays**, as the development bootstrap for a local registry. It is not the production publication path.

## Consequences

* Nothing new was built for the API: `POST /contracts`, `?dryRun=true`, compatibility, hashing and namespace JWTs were verified and
  tested as a lifecycle. Two small gaps were closed: a dry run now returns the content `hash` (so a pipeline can compare it), and
  `polytransit-contracts verify` checks that a published version has the same content as the file in the repository.
* `.github/workflows/contracts.yml` (pull requests) and `.github/workflows/contracts-publish.yml` (merge to `main`) are the
  reference pipeline; the guide is the wiki page "Contract Lifecycle".
* Not in scope: a graphical registry, approval UI, generating contracts from types at startup, contract deletion or mutation.
