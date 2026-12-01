/**
 * `onComplete.waitForChecks` (docs/event-triggers.md §10): what a pull
 * request's checks add up to, and when a held completion stops waiting for
 * them. Pure functions over plain JSON: the workflow sandbox imports this
 * module (workflows.ts), so it must not touch Node, the network or the clock.
 */

/**
 * `body.checks.state` on a published completion. "unknown": the hold timed
 * out without a single successful read of the PR's checks (e.g. the App
 * lacks Checks: read or Commit statuses: read), so nothing is known about them.
 */
export type ChecksState = "passing" | "failing" | "pending" | "none" | "closed" | "unknown";

/** What a completion held by `waitForChecks` is published with, as `body.checks`. */
export interface ChecksBody {
  state: ChecksState;
  /** The head commit evaluated ("" when the PR could not be read -- state "unknown" -- or is gone). */
  headSha: string;
  /** Names of the failing check runs / statuses, at most {@link CHECKS_LIST_MAX}. */
  failing: string[];
  /** Names of the check runs / statuses still running, at most {@link CHECKS_LIST_MAX}. */
  pending: string[];
}

/** One check run on a commit, as GitHub's check-runs API reports it. */
export interface CheckRunInfo {
  id: number;
  name: string;
  /** The GitHub App that owns the run: two apps may use one name. */
  appId?: number;
  /** queued | in_progress | completed | waiting | requested | pending. */
  status: string;
  /** Set once `completed`. */
  conclusion: string | null;
}

/** One legacy commit status (the combined-status API's latest per context). */
export interface CommitStatusInfo {
  context: string;
  /** success | pending | failure | error. */
  state: string;
}

/** One read of a PR's checks: its head commit's checks classified, or "closed" when the PR is closed, merged or gone. */
export type ChecksReading = ChecksBody & { state: Exclude<ChecksState, "unknown"> };

/** Each list in `body.checks` is capped at this many names. */
export const CHECKS_LIST_MAX = 20;
/** `waitForChecks.timeoutMinutes` when unset, and its bounds (the CRD and the engine enforce them too). */
export const CHECKS_TIMEOUT_DEFAULT_MINUTES = 60;
export const CHECKS_TIMEOUT_MIN_MINUTES = 1;
export const CHECKS_TIMEOUT_MAX_MINUTES = 360;

const PASSING_CONCLUSIONS = new Set(["success", "neutral", "skipped"]);
const FAILING_STATUSES = new Set(["failure", "error"]);

/**
 * Classifies a commit's check runs and statuses:
 *
 *  - "none": there are neither;
 *  - "pending": any check run is not `completed`, or any status is `pending`;
 *  - "failing": all are done and any failed -- a check run concluded anything
 *    but success / neutral / skipped (failure, timed_out, cancelled,
 *    action_required, startup_failure, and also `stale` or a conclusion
 *    GitHub adds later: an unknown result is not a pass), or a status is
 *    failure / error;
 *  - "passing": all done, none failed.
 *
 * A re-run supersedes the attempt it re-ran: of the check runs one app
 * reports under one name, only the newest (highest id) counts. GitHub's
 * `filter=latest` already does this; it is repeated here so a failed attempt
 * can never outvote the re-run that passed. Statuses are kept per context,
 * first one wins (the combined-status API lists the latest per context).
 */
export function classifyChecks(
  checkRuns: CheckRunInfo[],
  statuses: CommitStatusInfo[],
): { state: "passing" | "failing" | "pending" | "none"; failing: string[]; pending: string[] } {
  const latest = new Map<string, CheckRunInfo>();
  for (const run of checkRuns) {
    const key = `${run.appId ?? ""}:${run.name}`;
    const seen = latest.get(key);
    if (!seen || run.id > seen.id) latest.set(key, run);
  }
  const contexts = new Map<string, CommitStatusInfo>();
  for (const s of statuses) if (!contexts.has(s.context)) contexts.set(s.context, s);

  const failing: string[] = [];
  const pending: string[] = [];
  const add = (list: string[], name: string) => {
    if (!list.includes(name)) list.push(name);
  };
  for (const run of latest.values()) {
    if (run.status !== "completed") add(pending, run.name);
    else if (!PASSING_CONCLUSIONS.has(run.conclusion ?? "")) add(failing, run.name);
  }
  for (const s of contexts.values()) {
    if (s.state === "pending") add(pending, s.context);
    else if (FAILING_STATUSES.has(s.state)) add(failing, s.context);
  }
  const state = latest.size + contexts.size === 0 ? "none" : pending.length > 0 ? "pending" : failing.length > 0 ? "failing" : "passing";
  return { state, failing, pending };
}

/** `body.checks` for a reading, its lists capped. */
export function checksBody(reading: ChecksReading): ChecksBody {
  return {
    state: reading.state,
    headSha: reading.headSha,
    failing: reading.failing.slice(0, CHECKS_LIST_MAX),
    pending: reading.pending.slice(0, CHECKS_LIST_MAX),
  };
}

/** The `timeoutMinutes` a hold uses: the default when unset, clamped into its bounds otherwise. */
export function checksTimeoutMinutes(raw: number | undefined): number {
  if (raw === undefined || !Number.isFinite(raw)) return CHECKS_TIMEOUT_DEFAULT_MINUTES;
  return Math.min(CHECKS_TIMEOUT_MAX_MINUTES, Math.max(CHECKS_TIMEOUT_MIN_MINUTES, Math.floor(raw)));
}

export interface ChecksTiming {
  /** Since the hold started. */
  elapsedMs: number;
  /** Since the head commit now evaluated was first seen (a push mid-hold restarts it); never more than `elapsedMs`. */
  sinceHeadMs: number;
  timeoutMs: number;
  /** How long zero checks is read as "CI has not registered yet" rather than "this PR has no checks". */
  graceMs: number;
}

/**
 * Whether a checks hold is over, and with what. `reading` is this poll's
 * (undefined when GitHub could not be read this time: a read that failed
 * never concludes anything but the timeout); `last` is the most recent
 * successful one.
 *
 *  - closed / passing / failing: done, as read;
 *  - none: done once the grace has passed since the hold started -- and since
 *    the current head was first seen, so a push mid-hold gets its own grace;
 *  - otherwise, at the timeout: "pending" with the checks still running (or
 *    "none" when the last read still found no checks at all). With no
 *    successful read at all, "unknown": a hold whose every read failed knows
 *    nothing about the checks, and must not claim they are still running.
 */
export function checksVerdict(reading: ChecksReading | undefined, last: ChecksReading | undefined, t: ChecksTiming): ChecksBody | undefined {
  if (reading) {
    if (reading.state === "closed" || reading.state === "passing" || reading.state === "failing") return checksBody(reading);
    if (reading.state === "none" && t.sinceHeadMs >= t.graceMs) return checksBody(reading);
  }
  if (t.elapsedMs >= t.timeoutMs) {
    const seen = reading ?? last;
    if (!seen) return { state: "unknown", headSha: "", failing: [], pending: [] };
    return checksBody({ ...seen, state: seen.state === "none" ? "none" : "pending" });
  }
  return undefined;
}
