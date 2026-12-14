---
id: TEST-001
title: PT-950 parity matrix validation
purpose: Verify capability coverage, evidence integrity and matrix maintenance gates.
status: Draft
created: 2026-12-13
updated: 2026-12-13
---

# TEST-001 — PT-950 parity matrix validation

## References

### Derived From
- [US-001](../../Stories/US-001-pt-950-sdk-transport-feature-parity-matrix.md).

### Related To
- [Transport capabilities](../../docs/transports.md).

### Supporting Artifacts
- [CI workflow](../../.github/workflows/ci.yml).

## Scope

- US-001 AC-1 through AC-5. No live-cloud execution or new provider implementation.

## Repository Context

### Inspected
- README SDK feature table; Python, TypeScript and Go READMEs.
- Transport guide, Azure and AWS architecture decisions, release guide and CI workflow.
- Existing test paths for transport conformance, inbox, refresh, notifications, scheduling and admin.

### Not Inspected or Unavailable
- Matrix source and test references inspected through declarations, relevant implementation bodies, conformance scenarios and provider documentation; source links are coverage evidence, not execution claims.
- No real cloud account execution evidence established in this task.

## Test Scenarios

### TS-1 — Completeness and evidence integrity
- **Criterion:** AC-1, AC-2.
- **Method:** automated plus manual evidence review.
- **Setup:** `docs/feature-matrix.json` populated from inspected code and tests.
- **Steps:** command `python3 tools/check_feature_matrix.py`; review each supported claim against its linked source/test.
- **Expected result:** Complete unique coverage, valid evidence references and honest implementation/verification labels.
- **Evidence to capture:** Command output and manual review record.

### TS-2 — Negative cases
- **Criterion:** AC-3.
- **Method:** automated.
- **Setup:** standard-library unittest suite with mutated matrix fixtures.
- **Steps:** command `python3 -m unittest discover -s tools/tests -p 'test_feature_matrix.py' -v`.
- **Expected result:** Missing/duplicate cells, invalid statuses and broken evidence fail with actionable diagnostics; valid matrix succeeds.
- **Evidence to capture:** Command, exit code and test output.

### TS-3 — Maintenance and regression boundary
- **Criterion:** AC-4, AC-5.
- **Method:** manual and automated workflow lint.
- **Setup:** Final matrix, README, release checklist and workflow changes.
- **Steps:** Review CI invocation and release checklist; compare README claims with matrix; inspect `git diff --check` and scoped diff; run actionlint if installed.
- **Expected result:** Validation wired into CI, documented release gate, no changed messaging or protocol implementation.
- **Evidence to capture:** Commands, exit codes and review observations.

## Verification Runs



### VR-1 — 2026-12-14T02:26:05Z
- **Story:** US-001
- **Kind:** automated
- **Result:** passed
- **Criteria:** AC-1, AC-2
- **Command:** `python3 tools/check_feature_matrix.py`
- **Exit code:** 0
- **Environment:** Linux, Python 3.14.4; local working tree
- **Performed by:** agent (Codex)
- **Observed:** 12 SDK/transport rows and 132 capability cells valid; all referenced source/test files exist and generated documentation matches JSON.
- **Evidence:** [log](evidence/US-001-matrix.log)

### VR-2 — 2026-12-14T02:26:05Z
- **Story:** US-001
- **Kind:** automated
- **Result:** passed
- **Criteria:** AC-3
- **Command:** `python3 -m unittest discover -s tools/tests -p 'test_feature_matrix.py' -v`
- **Exit code:** 0
- **Environment:** Linux, Python 3.14.4; local working tree
- **Performed by:** agent (Codex)
- **Observed:** 22 tests passed, including negative structure/status/evidence cases, duplicate JSON keys, CLI diagnostics, scoped cloud evidence and stale documentation.
- **Evidence:** [log](evidence/US-001-unit.log)

### VR-3 — 2026-12-14T02:26:06Z
- **Story:** US-001
- **Kind:** automated
- **Result:** passed
- **Criteria:** none
- **Command:** `git diff --check`
- **Exit code:** 0
- **Environment:** Linux, Python 3.14.4; local working tree
- **Performed by:** agent (Codex)
- **Observed:** No whitespace errors in tracked diff.
- **Evidence:** [log](evidence/US-001-diff.log)

### VR-4 — 2026-12-14T02:26:44Z
- **Story:** US-001
- **Kind:** manual
- **Result:** passed
- **Criteria:** AC-2, AC-4, AC-5
- **Environment:** Local working tree; inspected source, documentation and git diff/status
- **Performed by:** agent (Codex)
- **Observed:** Capability/evidence review, CI and release wiring, README consistency and change-scope review passed. No claims of cloud execution; no runtime or wire-protocol modifications.
- **Evidence:** [review](evidence/US-001-review.log)

### VR-5 — 2026-12-14T02:26:44Z
- **Story:** US-001
- **Kind:** automated
- **Result:** not-run
- **Criteria:** none
- **Command:** `actionlint`
- **Environment:** Local Linux environment
- **Performed by:** agent (Codex)
- **Observed:** Optional workflow linter is not installed (`command -v actionlint` exited 1). Existing CI workflow retains its actionlint step; workflow edits were manually inspected. Full messaging and live-cloud suites were not run because this slice changes no messaging implementation.
