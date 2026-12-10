import { describe, expect, it } from "vitest";
import {
  DISMISS_MESSAGE,
  SETTLE_CLOCK_SKEW_MS,
  parseSnapshot,
  planSettle,
  settleAfterVerdict,
  settleReadyReview,
  type Gh,
  type ReviewSnapshot,
} from "./reviewSettle.js";

const START = Date.parse("2026-12-01T05:15:00Z");
const before = (ms: number) => new Date(START - ms).toISOString();
const after = (ms: number) => new Date(START + ms).toISOString();

/** Shaped like PR #388: a change request, a fix-run reply, then this turn's "ready" comment review. */
function snapshot(): ReviewSnapshot {
  return {
    reviews: [
      { id: "R1", state: "CHANGES_REQUESTED", submittedAt: before(3 * 60_000), author: "k5s-bot" },
      { id: "R2", state: "COMMENTED", submittedAt: before(2.5 * 60_000), author: "k5s-bot" },
      { id: "R3", state: "COMMENTED", submittedAt: after(60_000), author: "k5s-bot" },
    ],
    threads: [
      { id: "T1", isResolved: true, author: "k5s-bot" },
      { id: "T2", isResolved: false, author: "k5s-bot" },
      { id: "T3", isResolved: false, author: "a-human" },
    ],
  };
}

describe("planSettle", () => {
  it("dismisses the reviewer's change requests and resolves only its open threads", () => {
    expect(planSettle(snapshot(), START)).toEqual({ reviewer: "k5s-bot", dismiss: ["R1"], resolve: ["T2"] });
  });

  it("does nothing when no review was posted during the turn", () => {
    const snap = snapshot();
    snap.reviews = snap.reviews.filter((r) => r.id !== "R3");
    expect(planSettle(snap, START)).toBeNull();
  });

  it("does nothing when reviews from more than one author landed during the turn", () => {
    const snap = snapshot();
    snap.reviews.push({ id: "H1", state: "CHANGES_REQUESTED", submittedAt: after(30_000), author: "a-human" });
    expect(planSettle(snap, START)).toBeNull();
  });

  it("never dismisses another reviewer's change request", () => {
    const snap = snapshot();
    snap.reviews.unshift({ id: "H0", state: "CHANGES_REQUESTED", submittedAt: before(3_600_000), author: "a-human" });
    expect(planSettle(snap, START)?.dismiss).toEqual(["R1"]);
  });

  it("counts a review a little before the turn's start as this turn's (clock skew)", () => {
    const snap = snapshot();
    snap.reviews[2]!.submittedAt = before(SETTLE_CLOCK_SKEW_MS - 1_000);
    expect(planSettle(snap, START)?.reviewer).toBe("k5s-bot");
  });
});

describe("parseSnapshot", () => {
  it("reads reviews and each thread's first author", () => {
    const stdout = JSON.stringify({
      data: {
        repository: {
          pullRequest: {
            reviews: { nodes: [{ id: "R1", state: "CHANGES_REQUESTED", submittedAt: "2026-12-01T05:13:28Z", author: { login: "k5s-bot" } }] },
            reviewThreads: {
              nodes: [
                { id: "T1", isResolved: false, comments: { nodes: [{ author: { login: "k5s-bot" } }] } },
                { id: "T2", isResolved: false, comments: { nodes: [{ author: null }] } },
              ],
            },
          },
        },
      },
    });
    expect(parseSnapshot(stdout)).toEqual({
      reviews: [{ id: "R1", state: "CHANGES_REQUESTED", submittedAt: "2026-12-01T05:13:28Z", author: "k5s-bot" }],
      threads: [
        { id: "T1", isResolved: false, author: "k5s-bot" },
        { id: "T2", isResolved: false, author: null },
      ],
    });
  });

  it("throws when the pull request is missing", () => {
    expect(() => parseSnapshot(JSON.stringify({ data: { repository: { pullRequest: null } } }))).toThrow();
  });
});

/** A fake `gh` that answers the snapshot query and records every call. */
function fakeGh(snap: ReviewSnapshot, failOn?: string): { gh: Gh; calls: string[][] } {
  const calls: string[][] = [];
  const gh: Gh = async (args) => {
    calls.push(args);
    const query = args.find((a) => a.startsWith("query="))!;
    if (query.includes("reviewThreads")) {
      const stdout = JSON.stringify({
        data: {
          repository: {
            pullRequest: {
              reviews: { nodes: snap.reviews.map((r) => ({ ...r, author: r.author ? { login: r.author } : null })) },
              reviewThreads: {
                nodes: snap.threads.map((t) => ({ id: t.id, isResolved: t.isResolved, comments: { nodes: [{ author: { login: t.author } }] } })),
              },
            },
          },
        },
      });
      return { code: 0, stdout, stderr: "" };
    }
    if (failOn && args.includes(`id=${failOn}`)) return { code: 1, stdout: "", stderr: "forbidden" };
    return { code: 0, stdout: "{}", stderr: "" };
  };
  return { gh, calls };
}

describe("settleReadyReview", () => {
  it("dismisses and resolves through GraphQL with owner, name and a typed number", async () => {
    const { gh, calls } = fakeGh(snapshot());
    const result = await settleReadyReview({ repo: "imaustink/aktis", pr: 388, turnStartedAt: START, gh });
    expect(result).toEqual({ reviewer: "k5s-bot", dismiss: ["R1"], resolve: ["T2"], failures: [] });
    expect(calls[0]).toEqual(expect.arrayContaining(["-f", "owner=imaustink", "-f", "name=aktis", "-F", "number=388"]));
    expect(calls[1]).toEqual(expect.arrayContaining(["id=R1", `message=${DISMISS_MESSAGE}`]));
    expect(calls[1]!.find((a) => a.startsWith("query="))).toContain("dismissPullRequestReview");
    expect(calls[2]).toContain("id=T2");
    expect(calls[2]!.find((a) => a.startsWith("query="))).toContain("resolveReviewThread");
    expect(calls).toHaveLength(3);
  });

  it("keeps going after a failed mutation and reports it", async () => {
    const { gh, calls } = fakeGh(snapshot(), "R1");
    const result = await settleReadyReview({ repo: "imaustink/aktis", pr: 388, turnStartedAt: START, gh });
    expect(result?.failures).toEqual(["dismiss R1: forbidden"]);
    expect(calls).toHaveLength(3);
  });

  it("throws when the reviews can't be read", async () => {
    const gh: Gh = async () => ({ code: 1, stdout: "", stderr: "boom" });
    await expect(settleReadyReview({ repo: "imaustink/aktis", pr: 388, turnStartedAt: START, gh })).rejects.toThrow(/boom/);
  });
});

describe("settleAfterVerdict", () => {
  const pullRequest = { number: 388, url: "https://github.com/imaustink/aktis/pull/388" };

  it("does nothing unless the verdict is ready and the PR is known", async () => {
    const lines: string[] = [];
    const log = (l: string) => lines.push(l);
    const base = { repo: "imaustink/aktis", turnStartedAt: START, env: {}, log };
    await settleAfterVerdict({ ...base, outcome: { madeNewCommits: false, verdict: "changes-requested", pullRequest } });
    await settleAfterVerdict({ ...base, outcome: { madeNewCommits: false, verdict: "none", pullRequest } });
    await settleAfterVerdict({ ...base, outcome: { madeNewCommits: false, verdict: "ready" } });
    await settleAfterVerdict({ ...base, repo: null, outcome: { madeNewCommits: false, verdict: "ready", pullRequest } });
    expect(lines).toEqual([]);
  });

  it("never throws, even when gh can't run", async () => {
    const lines: string[] = [];
    await settleAfterVerdict({
      outcome: { madeNewCommits: false, verdict: "ready", pullRequest },
      repo: "imaustink/aktis",
      turnStartedAt: START,
      env: { PATH: "/nonexistent" },
      log: (l) => lines.push(l),
    });
    expect(lines.join("\n")).toMatch(/skipped/);
  });
});
