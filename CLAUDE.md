# Augmentia project instructions

## Augmentia routing (delivery-first)

Requirements are Markdown under `BR/`, `PR/`, `Stories/` and `Artifacts/`, managed with `sdlc`. The default is a verified vertical slice with only the documents it needs. Route by what the user is asking for, not by keywords:

| The user wants | Use |
|---|---|
| Working software built, added, changed or fixed | `build-feature` (lean: one slice, one authorization, real tests) |
| A specific document written or revised | `create-brd`, `create-prd`, `create-stories` (new), `refine-stories` (existing), `create-design`, `plan-implementation`, `create-test-plan` |
| A business case, funding, sponsorship or approval documents | `create-brd` (then `create-prd` if needed) in the **business-case** profile, only when asked; documents only |
| To implement, review or verify one existing Story | `implement-story`, `review-implementation`, `verify-story` |
| To see what exists, its status or its validity | `sdlc-explore`, `sdlc-status`, `sdlc-validate`; publishing: `publish-stories` |

A question, an explanation or a request for a document is not a build request: do not use `build-feature` for every message that mentions a feature.

- Profile: **lean** unless the user explicitly asks for **thorough** or **business-case**; never escalate by inference. BRD, PRD, Design and Plan are optional when unnecessary.
- Before changing code, show one slice brief and get the user's explicit slice authorization. A business case, an Approved document or "looks good" does not authorize code; nothing authorizes publishing, commits or high-risk actions.
- Only the user sets `Approved` (a material edit to an Approved document goes to `In Review` under the Skill's revision rules). Only `implement-story` sets `Implemented` and only `verify-story` sets `Verified`, from tests that were actually run and recorded.
- If you cannot invoke a Skill, read its `SKILL.md`. Skills cite `../../shared/<file>.md`: read it at `.claude/shared/` (Claude Code) or `.agents/shared/` (Codex), the link beside `skills/`. If it is missing, re-run `sdlc-install-claude-code` or `sdlc-install-codex`.
- IDs only from `sdlc allocate-id`; after changes run `sdlc update-map` then `sdlc validate`; never edit a `map.md` generated region or `.sdlc/`. Publish Stories only through `publish-stories`, after explicit confirmation of its preview.
