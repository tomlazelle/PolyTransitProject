---
id: US-001
title: PT-950 SDK transport feature parity matrix
purpose: Make SDK capabilities and their verification evidence explicit across transports.
status: Draft
created: 2026-12-13
updated: 2026-12-13
delivery_status: Verified
covers: []
---

# US-001 — PT-950 SDK transport feature parity matrix

## References

### Derived From
- [GitHub issue #149](https://github.com/tomlazelle/PolyTransitProject/issues/149) — PT-950.

### Related To
- [Transport capabilities](../docs/transports.md).
- [Release gates](../docs/releasing.md).

### Supporting Artifacts
- [Test plan](../Artifacts/tests/TEST-001-pt-950-parity-matrix-validation.md).

## Story

As a maintainer, I want a machine-readable SDK/transport/feature matrix so consumers can distinguish implemented capabilities from interoperability and unverified cloud support.

## Scope

### In Scope
- A JSON capability matrix for .NET, Python, TypeScript and Go across RabbitMQ, Azure Service Bus and AWS SNS/SQS Standard.
- Evidence links, human-readable documentation, automated consistency checks and release review gates.

### Out of Scope
- Implementing missing adapters or outboxes; changing canonical wire protocol or messaging runtime behavior.
- Claiming live-cloud verification without recorded execution evidence.

## Acceptance Criteria

1. **Given** the matrix, **when** it is validated, **then** every SDK/transport combination explicitly covers pubsub, commands, replies, validation, inbox, outbox, scheduling, refresh, notifications, admin and generation, with no duplicate or missing combinations.
2. **Given** a capability entry, **when** it is read, **then** native, gateway-mediated and unsupported behavior are distinguished, limitations and repository evidence are linked, and implementation status is separate from real-cloud verification status.
3. **Given** malformed status values, missing cells or invalid evidence links, **when** the validator runs, **then** it exits nonzero with a diagnostic identifying the affected entry; focused tests exercise these negative cases and a valid matrix passes.
4. **Given** a feature or adapter change, **when** CI and release review run, **then** matrix validation is a documented gate and the checklist requires capability and evidence updates; README capability claims agree with the matrix.
5. **Given** this change, **when** its diff and verification evidence are reviewed, **then** it changes only matrix tooling, tests, CI and documentation, preserving messaging implementation and canonical protocol files.

## Edge Cases and Negative Paths

- An emulator test or an unexecuted opt-in cloud test is not evidence of a passing real-cloud run.
- An SDK's ability to call the scheduling gateway is not a native implementation of a cloud transport.
- A shared code generator is identified as shared tooling, without implying a native cloud adapter exists.

## Open Questions

- None. User authorized this slice with “Sure proceed” on 2026-12-13; readiness checklist met (standalone Story, five decided criteria, no blocking decisions, validation has no errors).

## Implementation Record

### IR-1 — 2026-12-13
- **Summary:** Added a machine-readable 132-cell SDK/transport matrix, generated readable documentation, strict evidence/status validation and negative tests; wired checks into CI and release verification and replaced the stale README parity table.
- **Files changed:** `docs/feature-matrix.json`, `docs/feature-matrix.md`, `tools/check_feature_matrix.py`, `tools/tests/test_feature_matrix.py`, `.github/workflows/ci.yml`, `.github/workflows/release.yml`, `README.md`, `docs/transports.md`, `docs/releasing.md`, `.gitignore`; SDLC Story, Test Plan, maps and initialization files.
- **Ref:** working tree (uncommitted)
- **Tests run:** `python3 tools/check_feature_matrix.py` → exit 0, 12 rows/132 cells and documentation current; `python3 -m unittest discover -s tools/tests -p 'test_feature_matrix.py' -v` → exit 0, 22 passed; `git diff --check` → exit 0.
- **Discoveries:** README transport-abstraction claims were stale. The shipped HTTP scheduling gateway explicitly selects RabbitMQ. Real-cloud success is not recorded by existing project documentation. Case-insensitive filesystem caused `/artifacts/` to ignore SDLC Test Plans; scoped ignore exceptions retain evidence while keeping packed outputs ignored. No messaging or protocol implementation changed.
