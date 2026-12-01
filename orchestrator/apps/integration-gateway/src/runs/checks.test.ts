import { describe, expect, it } from "vitest";
import {
  CHECKS_LIST_MAX,
  checksTimeoutMinutes,
  checksVerdict,
  classifyChecks,
  type CheckRunInfo,
  type ChecksReading,
  type ChecksTiming,
  type CommitStatusInfo,
} from "./checks.js";

const run = (id: number, name: string, status: string, conclusion: string | null = null, appId = 15368): CheckRunInfo => ({ id, name, appId, status, conclusion });
const done = (id: number, name: string, conclusion: string, appId?: number) => run(id, name, "completed", conclusion, appId);
const status = (context: string, state: string): CommitStatusInfo => ({ context, state });

describe("classifyChecks (onComplete.waitForChecks)", () => {
  it("none: no check runs and no statuses", () => {
    expect(classifyChecks([], [])).toEqual({ state: "none", failing: [], pending: [] });
  });

  it("passing: every check run succeeded, was neutral or skipped, and every status succeeded", () => {
    expect(classifyChecks([done(1, "build", "success"), done(2, "lint", "neutral"), done(3, "deploy", "skipped")], [status("ci/legacy", "success")])).toEqual({
      state: "passing",
      failing: [],
      pending: [],
    });
  });

  it.each(["failure", "timed_out", "cancelled", "action_required", "startup_failure", "stale"])("failing: a check run concluded %s", (conclusion) => {
    expect(classifyChecks([done(1, "build", "success"), done(2, "test", conclusion)], [])).toEqual({ state: "failing", failing: ["test"], pending: [] });
  });

  it.each(["failure", "error"])("failing: a commit status is %s", (state) => {
    expect(classifyChecks([done(1, "build", "success")], [status("ci/jenkins", state)])).toEqual({ state: "failing", failing: ["ci/jenkins"], pending: [] });
  });

  it.each(["queued", "in_progress", "waiting", "requested", "pending"])("pending: a check run is %s -- even when another already failed", (s) => {
    expect(classifyChecks([done(1, "lint", "failure"), run(2, "test", s)], [])).toEqual({ state: "pending", failing: ["lint"], pending: ["test"] });
  });

  it("pending: a commit status is pending, though every check run is done", () => {
    expect(classifyChecks([done(1, "build", "success")], [status("ci/legacy", "pending")])).toEqual({ state: "pending", failing: [], pending: ["ci/legacy"] });
  });

  it("a re-run that succeeded supersedes the failed attempt of the same check (newest id wins, in any order)", () => {
    expect(classifyChecks([done(20, "test", "success"), done(10, "test", "failure")], [])).toEqual({ state: "passing", failing: [], pending: [] });
    expect(classifyChecks([done(10, "test", "failure"), done(20, "test", "success")], [])).toEqual({ state: "passing", failing: [], pending: [] });
    // A re-run still going: pending, not the old failure.
    expect(classifyChecks([done(10, "test", "failure"), run(20, "test", "in_progress")], [])).toEqual({ state: "pending", failing: [], pending: ["test"] });
  });

  it("two apps' checks with one name are kept apart", () => {
    expect(classifyChecks([done(20, "ci", "success", 1), done(10, "ci", "failure", 2)], [])).toEqual({ state: "failing", failing: ["ci"], pending: [] });
  });

  it("mixes check runs and statuses: both count, the first status per context wins", () => {
    const got = classifyChecks(
      [done(1, "build", "success"), done(2, "test", "failure")],
      [status("ci/jenkins", "success"), status("ci/jenkins", "failure"), status("coverage", "error")],
    );
    expect(got).toEqual({ state: "failing", failing: ["test", "coverage"], pending: [] });
  });
});

describe("checksVerdict (onComplete.waitForChecks)", () => {
  const SHA = "a".repeat(40);
  const reading = (state: ChecksReading["state"], o: Partial<ChecksReading> = {}): ChecksReading => ({ state, headSha: SHA, failing: [], pending: [], ...o });
  const MIN = 60_000;
  const at = (elapsedMs: number, o: Partial<ChecksTiming> = {}): ChecksTiming => ({ elapsedMs, sinceHeadMs: elapsedMs, timeoutMs: 60 * MIN, graceMs: 3 * MIN, ...o });

  it.each(["passing", "failing", "closed"] as const)("%s ends the hold at once", (state) => {
    const r = reading(state, state === "failing" ? { failing: ["test"] } : {});
    expect(checksVerdict(r, r, at(0))).toEqual(r);
  });

  it("pending keeps waiting until the timeout, then publishes pending with the checks still running", () => {
    const r = reading("pending", { pending: ["test"], failing: ["lint"] });
    expect(checksVerdict(r, r, at(59 * MIN))).toBeUndefined();
    expect(checksVerdict(r, r, at(60 * MIN))).toEqual({ state: "pending", headSha: SHA, failing: ["lint"], pending: ["test"] });
  });

  it("none waits out the grace (CI may not have registered yet), then concludes none", () => {
    const r = reading("none");
    expect(checksVerdict(r, r, at(2 * MIN))).toBeUndefined();
    expect(checksVerdict(r, r, at(3 * MIN))).toEqual(r);
  });

  it("a head that changed mid-hold gets its own grace", () => {
    const r = reading("none", { headSha: "b".repeat(40) });
    expect(checksVerdict(r, r, at(20 * MIN, { sinceHeadMs: MIN }))).toBeUndefined();
    expect(checksVerdict(r, r, at(23 * MIN, { sinceHeadMs: 3 * MIN }))).toEqual(r);
  });

  it("evaluates the head it read: the new head's result is reported, with its sha", () => {
    const newHead = reading("passing", { headSha: "c".repeat(40) });
    expect(checksVerdict(newHead, reading("failing", { failing: ["test"] }), at(5 * MIN))).toEqual(newHead);
  });

  it("a failed read never concludes anything before the timeout, however stale the last one", () => {
    expect(checksVerdict(undefined, reading("none"), at(30 * MIN))).toBeUndefined();
    expect(checksVerdict(undefined, undefined, at(30 * MIN))).toBeUndefined();
  });

  it("at the timeout without a fresh read: the last read (none stays none)", () => {
    expect(checksVerdict(undefined, reading("pending", { pending: ["test"] }), at(60 * MIN))).toEqual(reading("pending", { pending: ["test"] }));
    expect(checksVerdict(undefined, reading("none"), at(60 * MIN))).toEqual(reading("none"));
  });

  it("at the timeout with no successful read at all: unknown, never pending", () => {
    expect(checksVerdict(undefined, undefined, at(60 * MIN))).toEqual({ state: "unknown", headSha: "", failing: [], pending: [] });
    expect(checksVerdict(undefined, undefined, at(90 * MIN))?.state).toBe("unknown");
    expect(checksVerdict(undefined, undefined, at(60 * MIN - 1))).toBeUndefined();
  });

  it("caps each list at 20 names", () => {
    const names = Array.from({ length: 30 }, (_, i) => `check-${i}`);
    const got = checksVerdict(reading("failing", { failing: names }), undefined, at(0));
    expect(got?.failing).toHaveLength(CHECKS_LIST_MAX);
    expect(got?.failing[0]).toBe("check-0");
  });
});

describe("checksTimeoutMinutes", () => {
  it("defaults to 60 and clamps into 1-360", () => {
    expect(checksTimeoutMinutes(undefined)).toBe(60);
    expect(checksTimeoutMinutes(15)).toBe(15);
    expect(checksTimeoutMinutes(0)).toBe(1);
    expect(checksTimeoutMinutes(1000)).toBe(360);
  });
});
