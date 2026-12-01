# 0061. Planning large issues as a stack of phases

Date: 2026-12-01

## Status

Accepted. Extends [0052](0052-run-events-and-software-factory.md) and
[0055](0055-factory-coordination.md).

## Context

The software factory gives each issue one implementing run and one pull
request. When an issue is too large for that, the agent does part of it,
opens a pull request, and the chain reviews and hands off that part. The
human then has to apply `ai-triage` again, once per remaining step, and keep
track of what's left.

Splitting the work is a judgment call, so the model makes it. Everything
around that call must be deterministic, as in 0052 and 0055:
- what each phase is told;
- which pull request closes the issue;
- what stays a draft;
- when the next phase starts;
- how long a chain may run.

## Decision

### 1. A planner run before coordination

`ai-triage` on an issue goes `factory-intake` → **`factory-plan`** → (the
0055 coordinator, if anything else is in flight) → `factory-triage`.

`factory-plan` is a read-only run with a new outcome mode, `target.outcome:
plan`. The runner tells the model to run `aktis-plan <K>` with `1 ≤ K ≤ 5`,
and reports `outcome.plan = {phases: K}`. A missing or invalid value is
reported as `{}`, and routing treats it as one phase, which is today's
behavior. The run's reply is the plan: what each phase changes, what it
leaves to later phases, and how it's verified. The reply is posted on the
issue, where every implementing run reads it.

The planner is a separate run from the coordinator for three reasons:
- **It runs outside the per-repository queue.** The coordinator handles one
  issue at a time per repository. The planner runs as soon as the label lands.
- **The coordinator gets better input.** It judges the overlap of the whole
  planned stack, not just the issue text.
- **The empty-board shortcut stays.** `factory-plan`'s completion carries
  intake's old `serialize` and `inFlight`, so an empty board still skips the
  coordinator.

### 2. Phases are stacked pull requests

Phase 1 is `factory-triage` (or `factory-triage-stacked`). Each later phase
is **`factory-phase`**, which starts when `factory-review` judges phase *k*
ready and *k* is less than the planned count. It branches from phase *k*'s
pull request and opens its pull request against that branch.

Every phase is reviewed and fixed before the next one builds on it. Routing
facts travel as run params:

| Param | Meaning |
| --- | --- |
| `issue` | the issue being implemented |
| `phase`, `phases` | this phase (1-based) and the planned total |
| `stack` | the earlier phases' PR numbers, bottom first |
| `stackOn` | the PR this phase branches from |
| `fixBase`, `reviewBase` | the chain's fix and review counts when this phase started (§4) |
| `closesIssue` | the issue number on the **last** phase only; empty otherwise |
| `draft` | `"true"` on every phase but the last |

`factory-review` and `factory-fix` carry these through the review loop.
`factory-review` also tells the reviewer which phase it is looking at, so
work the plan puts in a later phase isn't a reason to request changes.

The runner enforces two of these, so neither depends on the prompt:
- **Closing the issue.** It adds `Closes #<issue>` only when `closesIssue` is
  set, which is only on the last phase.
- **Drafts.** It converts the PR to a draft when `draft == "true"`, and never
  takes a PR out of draft for this param.

### 3. Finishing the stack

After a `ready` verdict on the last phase, the review runner does two things,
best-effort, next to 0052's review settling:
- marks every PR in `stack`, and the current one, ready for review;
- posts the merge order on the issue, once (a hidden marker makes it
  idempotent).

Then `factory-handoff` assigns the last PR to the human, with a reason that
says the stack is done.

Merge bottom first. GitHub only closes an issue when the closing PR merges
into the default branch, and the last phase gets there last. Each phase's
base is the previous phase's branch, and GitHub retargets it to the default
branch only when that branch is deleted on merge. So the posted merge order
also tells the human to check, before each merge, that the PR's base is now
the default branch, and to change it if not; otherwise the work lands on a
merged phase branch and never reaches the default branch. Phase 1 itself
may be stacked on another issue's open PR (`factory-triage-stacked`). That PR
isn't part of the stack and the runner doesn't know about it, so the comment
always adds: if the first PR is based on another issue's PR, merge that one
first, and retarget the first PR only after it has merged, or the retarget
brings the other PR's unmerged commits along. Carrying that PR through the
chain as a param, so the comment could name it, is a possible follow-up.

`factory-handoff` stays the exact complement of the other review routes. A
review completion goes to `factory-fix` (changes requested, under the cap),
`factory-phase` (ready, not the last phase, under the phase cap) or
`factory-handoff` (everything else). Handoff also takes a `factory-phase` run
that failed, opened no PR, or ended on `#stackOn` itself (it committed onto
the previous phase's branch instead of opening its own PR), on the issue,
with the reason that the earlier phases' PRs are still drafts;
`factory-review` doesn't review that last case. A phase's session key
includes `stackOn`, so re-labelling the issue doesn't resume the previous
stack's phase sessions.

### 4. Loop bounds per phase

A stacked chain is legitimately longer than 0052's bounds allow, so:
- **Per-trigger caps apply per phase.** `factory-phase` records the chain's
  `counts["factory-fix"]` and `counts["factory-review"]` when the phase
  starts, as the params `fixBase` and `reviewBase`, and `factory-review` /
  `factory-fix` carry them. `factory-fix`/`factory-handoff` allow
  `counts["factory-fix"] - fixBase < 2` and `factory-review` allows
  `counts["factory-review"] - reviewBase < 3` (phase 1 has no base, so 0).
  So each phase gets exactly the budget one issue used to get, never an
  earlier phase's unused rounds. A phase segment is then at most 7 hops deep
  (phase run, 3 reviews, 2 fixes, handoff), well inside
  `RUN_EVENT_MAX_DEPTH`, so the caps, not the depth cap, end every loop and
  the stack always gets a handoff.
- **At most 4 `factory-phase` runs per chain** (5 phases), in CEL, on top of
  the planner's own 1–5 limit.
- **A new gateway primitive, `onComplete.newSegment`.** It restarts the chain's
  `depth` at 1 when that trigger's completion is published, and increments
  `body.chain.segments`. `factory-phase` sets it, so each phase gets the full
  `RUN_EVENT_MAX_DEPTH`. Unlike the depth restart after a real wait (0055),
  nothing human sits between phases. So segments have their own global cap,
  `RUN_EVENT_MAX_SEGMENTS` (default 8), which no trigger config can raise.

## Consequences

- Every issue costs one more short, read-only run: the planner.
- A large issue becomes a reviewed stack of drafts that turns into
  ready-for-review PRs at once. The human merges them in the posted order
  and never has to re-label.
- A phase that fails, or runs out of review rounds, stops the stack and hands
  it to the human. Later phases don't start, and earlier ones stay drafts.
  Re-labelling the issue starts a fresh plan, which can look at what is
  already open.
- The conflict sweep skips drafts. Only the last phase's PR is resynced
  automatically. A resync loses the phase params, so a resync followed by a
  ready review hands off without finishing the stack. The human then takes
  the drafts out of draft themselves. This is accepted as a rare edge.
- With `--no-coordination` there is no intake, so there's no planning either:
  one PR per issue, as before.
- The runner adds `Closes #<issue>` only on the last phase, but it doesn't
  remove a closing keyword the model writes into an earlier phase's
  description. Only the prompts forbid that, so it's prompt-dependent. A
  stray `Fixes #<issue>` on phase 1 would close the issue when phase 1 merges.
  The open issue would no longer show what's left to do, but the stack is
  unaffected. Stripping it in the runner is a follow-up.
- The runner converts a phase PR to a draft after the turn, so it is briefly
  non-draft while the turn finishes.
