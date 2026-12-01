# 0062. A ready review waits for the pull request's checks

Date: 2026-12-01

## Status

Accepted. Extends [0052](0052-run-events-and-software-factory.md) and
[0061](0061-phased-factory-work.md).

## Context

The review loop (0052) hands a pull request to a human as soon as a review
records `ready`. A review runs a few minutes after a push, so CI is usually
still running then. Most reviews say "CI is still running as of this review",
and then the PR is handed off. Nothing ever looks at how CI finished.

#390 was handed off as ready while a check was failing. The failure was a
flaky tool install on the runner. The reviewer saw it and correctly called it
"not this diff", so it didn't count as blocking. A red pull request still can't
merge, though, and the fix runs are already told to make every failing check
pass, whatever the cause.

A review can't wait for CI: it gets one turn. Whether CI has finished is a
fact on GitHub, not a judgment. So, following 0052, the gate is deterministic
routing, not a prompt instruction.

## Decision

1. **A new gateway hold, `onComplete.waitForChecks: {repositoryParam,
   numberParam, timeoutMinutes}`**, beside `waitUntilClosed`.
   - The completion is held until every check run and commit status on the
     PR's current head commit has finished, the PR closes, or the timeout
     passes (default 60 minutes, at most 360). If a re-run succeeds, it
     replaces the earlier failed attempt.
   - When there are no checks at all, it waits a short grace period, so a
     push whose CI hasn't registered yet isn't mistaken for "no CI".
   - The published event carries `body.checks = {state, headSha, failing,
     pending}`, where `state` is one of `passing`, `failing`, `pending`
     (timed out), `none`, `closed`, or `unknown` (timed out without one
     successful read, e.g. the App lacks a permission: a failed read is
     retried and never decides the result, and a hold that never read
     anything must not report its checks as still running).
2. **A new runless trigger, `factory-checks`**, takes every successful `ready`
   review: from `factory-review`, and from `github-pr-review`. It
   - acks on the PR ("waiting for checks");
   - carries the phase and cap params;
   - records where the review came from (`origin`, `headRepository`, for the
     fork rule);
   - holds its completion with `waitForChecks`.
3. **Routing on the result**, with the three routes partitioning it:
   - **`passing` or `none`:** `factory-phase` for a phase that isn't the last
     (0061), otherwise `factory-handoff`. A completion without `body.checks`
     (bad params, or an older gateway during a rollout) or with `unknown`
     never starts the next phase.
   - **`failing`:** `factory-fix`, within the same fix cap as a
     changes-requested review, and only on a same-repository branch. Its
     prompt now covers both reasons it runs. A fix run that pushes nothing
     (say, it only re-ran a flaky job) is handed off like any commitless fix;
     nothing waits on that re-run.
   - **`pending`, `closed`, `unknown` or no `body.checks`, failing with no
     fixes left, or failing on a fork:** `factory-handoff`, with a reason that
     says which.

   A `ready` review no longer goes to `factory-handoff` or `factory-phase`
   directly. Changes-requested reviews don't wait, so the fix loop isn't
   slowed down.

## Consequences

- A PR is handed over only after its checks finished green, or with a reason
  that says they didn't: still running after the timeout, unreadable,
  failing with the fix rounds used up, or failing on a fork.
- A phase (0061) builds on the previous phase only once that phase's checks
  pass.
- Each ready verdict adds one runless hop and the wait for CI. That's usually
  a few minutes, and at most the timeout. One more hop per phase still fits
  well inside `RUN_EVENT_MAX_DEPTH`.
- The GitHub App needs **Commit statuses: read** as well as Checks: read.
- The review runner's ready-verdict steps (settling the review, finishing a
  stack) still run in the review itself, before the checks are known. If the
  checks then fail, the fix and re-review run those steps again. The
  merge-order comment is idempotent.
