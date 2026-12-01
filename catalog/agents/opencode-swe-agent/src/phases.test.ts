import { describe, expect, it, vi } from "vitest";

const calls = vi.hoisted(() => ({
  list: [] as { cmd: string; args: string[]; env: NodeJS.ProcessEnv | undefined }[],
  respond: undefined as undefined | ((args: string[]) => { code: number; stdout: string; stderr: string }),
}));

vi.mock("./git.js", async (orig) => ({
  ...(await orig<typeof import("./git.js")>()),
  runCommand: async (cmd: string, args: string[], opts?: { env?: NodeJS.ProcessEnv }) => {
    calls.list.push({ cmd, args, env: opts?.env });
    return calls.respond ? calls.respond(args) : { code: 0, stdout: "", stderr: "" };
  },
}));

import {
  draftAfterWrite,
  ensureDraft,
  finishStack,
  finishStackAfterVerdict,
  markReady,
  parseStack,
  parseStackFinish,
  STACK_FINISH_MARKER,
  stackFinishComment,
  wantsDraft,
  type Gh,
} from "./phases.js";
import type { SweOutcome } from "./outcome.js";

type Pr = { isDraft: boolean; state?: string };

/** A fake `gh` over a set of PRs and issue comments; records every call. */
function fakeGh(prs: Record<number, Pr>, opts: { comments?: string[]; fail?: (args: string[]) => boolean } = {}) {
  const log: string[][] = [];
  const posted: { repo: string; issue: string; body: string }[] = [];
  const gh: Gh = async (args) => {
    log.push(args);
    if (opts.fail?.(args)) return { code: 1, stdout: "", stderr: "boom" };
    if (args[0] === "pr" && args[1] === "view") {
      const n = Number(args[2]);
      const pr = prs[n];
      if (!pr) return { code: 1, stdout: "", stderr: "no such PR" };
      return { code: 0, stdout: JSON.stringify({ id: `PR_${n}`, isDraft: pr.isDraft, state: pr.state ?? "OPEN" }), stderr: "" };
    }
    if (args[0] === "api" && args[1] === "graphql") {
      const id = args.find((a) => a.startsWith("id="))!.slice(3);
      const n = Number(id.slice(3));
      const query = args.find((a) => a.startsWith("query="))!;
      if (query.includes("markPullRequestReadyForReview")) prs[n]!.isDraft = false;
      if (query.includes("convertPullRequestToDraft")) prs[n]!.isDraft = true;
      return { code: 0, stdout: "{}", stderr: "" };
    }
    if (args[0] === "api" && args[1] === "--paginate") {
      return { code: 0, stdout: (opts.comments ?? []).join("\n"), stderr: "" };
    }
    if (args[0] === "api" && /^repos\/.+\/issues\/\d+\/comments$/.test(args[1]!)) {
      const m = /^repos\/(.+)\/issues\/(\d+)\/comments$/.exec(args[1]!)!;
      const body = args.find((a) => a.startsWith("body="))!.slice(5);
      posted.push({ repo: m[1]!, issue: m[2]!, body });
      opts.comments?.push(body);
      return { code: 0, stdout: "{}", stderr: "" };
    }
    return { code: 1, stdout: "", stderr: `unexpected: ${args.join(" ")}` };
  };
  return { gh, log, posted };
}

const mutations = (log: string[][], name: string) =>
  log.filter((a) => a[1] === "graphql" && a.some((x) => x.includes(name))).map((a) => a.find((x) => x.startsWith("id="))!);

describe("wantsDraft", () => {
  it("is true only for exactly \"true\"", () => {
    expect(wantsDraft({ draft: "true" })).toBe(true);
    for (const v of ["TRUE", "True", " true", "1", "yes", "false", ""]) expect(wantsDraft({ draft: v }), v).toBe(false);
    expect(wantsDraft({})).toBe(false);
  });
});

describe("parseStack", () => {
  it("parses comma-separated positive integers, bottom first", () => {
    expect(parseStack("12,13")).toEqual([12, 13]);
    expect(parseStack(" 12 , 13 ")).toEqual([12, 13]);
    expect(parseStack("4")).toEqual([4]);
  });

  it("ignores the whole param when anything is off", () => {
    for (const raw of [undefined, "", " ", "12,", ",12", "12,,13", "12,x", "0", "012", "-3", "1.5", "#12", "12;13", "1,2,3,4,5,6"]) {
      expect(parseStack(raw), String(raw)).toBeNull();
    }
  });
});

describe("parseStackFinish", () => {
  const base = { stack: "5,6", phase: "3", phases: "3", issue: "4", repository: "acme/widgets" };

  it("names the stack, the phase, and the issue to comment on", () => {
    expect(parseStackFinish(base)).toEqual({ stack: [5, 6], phase: 3, phases: 3, issue: 4, issueRepo: "acme/widgets" });
  });

  it("is null unless this is the last phase", () => {
    expect(parseStackFinish({ ...base, phase: "2" })).toBeNull();
    expect(parseStackFinish({ ...base, phase: "4" })).toBeNull();
  });

  it("is null for a missing, empty or invalid stack, phase or phases", () => {
    const { stack: _s, ...noStack } = base;
    expect(parseStackFinish(noStack)).toBeNull();
    expect(parseStackFinish({ ...base, stack: "" })).toBeNull();
    expect(parseStackFinish({ ...base, stack: "5,x" })).toBeNull();
    for (const bad of ["", "0", "03", "-3", "3.0", "three"]) {
      expect(parseStackFinish({ ...base, phase: bad, phases: bad }), bad).toBeNull();
    }
    const { phases: _p, ...noPhases } = base;
    expect(parseStackFinish(noPhases)).toBeNull();
  });

  it("drops an invalid issue or repository rather than the whole finish", () => {
    expect(parseStackFinish({ ...base, issue: "#4" })?.issue).toBeNull();
    expect(parseStackFinish({ ...base, issue: "0" })?.issue).toBeNull();
    const { issue: _i, ...noIssue } = base;
    expect(parseStackFinish(noIssue)?.issue).toBeNull();
    expect(parseStackFinish({ ...base, repository: "not a repo" })?.issueRepo).toBeNull();
  });
});

describe("ensureDraft", () => {
  it("converts an open, ready PR to a draft", async () => {
    const { gh, log } = fakeGh({ 7: { isDraft: false } });
    expect(await ensureDraft({ repo: "acme/widgets", pr: 7, gh })).toBe("converted");
    expect(mutations(log, "convertPullRequestToDraft")).toEqual(["id=PR_7"]);
    expect(log[0]).toEqual(["pr", "view", "7", "--repo", "acme/widgets", "--json", "id,isDraft,state"]);
  });

  it("leaves a draft, or a PR that isn't open, alone", async () => {
    const { gh, log } = fakeGh({ 7: { isDraft: true }, 8: { isDraft: false, state: "MERGED" } });
    expect(await ensureDraft({ repo: "acme/widgets", pr: 7, gh })).toBe("already-draft");
    expect(await ensureDraft({ repo: "acme/widgets", pr: 8, gh })).toBe("not-open");
    expect(mutations(log, "convertPullRequestToDraft")).toEqual([]);
  });

  it("throws when the PR can't be read or converted", async () => {
    await expect(ensureDraft({ repo: "acme/widgets", pr: 9, gh: fakeGh({}).gh })).rejects.toThrow(/gh pr view failed/);
    const { gh } = fakeGh({ 7: { isDraft: false } }, { fail: (a) => a[1] === "graphql" });
    await expect(ensureDraft({ repo: "acme/widgets", pr: 7, gh })).rejects.toThrow(/boom/);
  });
});

describe("markReady", () => {
  it("marks only an open draft ready", async () => {
    const { gh, log } = fakeGh({ 5: { isDraft: true }, 6: { isDraft: false }, 7: { isDraft: true, state: "CLOSED" } });
    expect(await markReady({ repo: "acme/widgets", pr: 5, gh })).toBe("marked");
    expect(await markReady({ repo: "acme/widgets", pr: 6, gh })).toBe("not-draft");
    expect(await markReady({ repo: "acme/widgets", pr: 7, gh })).toBe("not-open");
    expect(mutations(log, "markPullRequestReadyForReview")).toEqual(["id=PR_5"]);
  });
});

describe("stackFinishComment", () => {
  it("states the merge order bottom first, and that the last closes the issue", () => {
    const body = stackFinishComment({ prRepo: "acme/widgets", issueRepo: "acme/widgets", order: [5, 6, 7] });
    expect(body.startsWith(STACK_FINISH_MARKER)).toBe(true);
    expect(body).toContain("1. #5\n2. #6\n3. #7");
    expect(body).toContain("merge each one only after the one before it has merged");
    expect(body).toContain("check that its base is now the default branch");
    expect(body).toContain("If the first one, #5, is based on another issue's pull request");
    expect(body).toContain("merge that pull request first, and only then retarget #5");
    expect(body).toContain("The last one, #7, closes this issue once it merges into the default branch.");
  });

  it("qualifies PRs that live in another repository", () => {
    const body = stackFinishComment({ prRepo: "acme/widgets", issueRepo: "acme/tracker", order: [5, 7] });
    expect(body).toContain("1. acme/widgets#5\n2. acme/widgets#7");
  });
});

describe("finishStack", () => {
  const finish = { stack: [5, 6], phase: 3, phases: 3, issue: 4, issueRepo: "acme/widgets" };

  it("marks the stack and the current PR ready, then posts the merge order once", async () => {
    const prs = { 5: { isDraft: true }, 6: { isDraft: true }, 7: { isDraft: true } };
    const comments: string[] = ["an unrelated comment"];
    const { gh, log, posted } = fakeGh(prs, { comments });
    const result = await finishStack({ prRepo: "acme/widgets", pr: 7, finish, gh });
    expect(result).toEqual({ order: [5, 6, 7], marked: [5, 6, 7], skipped: [], comment: "posted", failures: [] });
    expect(mutations(log, "markPullRequestReadyForReview")).toEqual(["id=PR_5", "id=PR_6", "id=PR_7"]);
    expect(posted).toHaveLength(1);
    expect(posted[0]!.repo).toBe("acme/widgets");
    expect(posted[0]!.issue).toBe("4");
    expect(posted[0]!.body).toContain("1. #5\n2. #6\n3. #7");

    // A re-run finds the marker and doesn't post again; nothing is a draft any more.
    const again = await finishStack({ prRepo: "acme/widgets", pr: 7, finish, gh });
    expect(again).toEqual({ order: [5, 6, 7], marked: [], skipped: [5, 6, 7], comment: "exists", failures: [] });
    expect(posted).toHaveLength(1);
  });

  it("skips PRs already ready or closed, and doesn't repeat the current PR", async () => {
    const prs = { 5: { isDraft: false }, 6: { isDraft: true, state: "CLOSED" }, 7: { isDraft: false } };
    const { gh, log } = fakeGh(prs, { comments: [] });
    const result = await finishStack({ prRepo: "acme/widgets", pr: 7, finish: { ...finish, stack: [5, 6, 7] }, gh });
    expect(result.order).toEqual([5, 6, 7]);
    expect(result.skipped).toEqual([5, 6, 7]);
    expect(mutations(log, "markPullRequestReadyForReview")).toEqual([]);
  });

  it("posts no comment without an issue", async () => {
    const { gh, posted, log } = fakeGh({ 5: { isDraft: true }, 7: { isDraft: false } });
    const result = await finishStack({ prRepo: "acme/widgets", pr: 7, finish: { ...finish, stack: [5], issue: null }, gh });
    expect(result.comment).toBe("no-issue");
    expect(posted).toEqual([]);
    expect(log.some((a) => a[1] === "--paginate")).toBe(false);
  });

  it("comments on the PR's repository when no valid repository param was given", async () => {
    const { gh, posted } = fakeGh({ 5: { isDraft: true }, 7: { isDraft: false } }, { comments: [] });
    await finishStack({ prRepo: "acme/widgets", pr: 7, finish: { ...finish, stack: [5], issueRepo: null }, gh });
    expect(posted[0]!.repo).toBe("acme/widgets");
  });

  it("collects failures and carries on", async () => {
    const prs = { 5: { isDraft: true }, 6: { isDraft: true }, 7: { isDraft: false } };
    const { gh, posted } = fakeGh(prs, {
      comments: [],
      fail: (a) => (a[1] === "view" && a[2] === "5") || a[1] === "--paginate",
    });
    const result = await finishStack({ prRepo: "acme/widgets", pr: 7, finish, gh });
    expect(result.marked).toEqual([6]);
    expect(result.failures).toHaveLength(2);
    // Couldn't tell whether the comment exists: posted anyway.
    expect(result.comment).toBe("posted");
    expect(posted).toHaveLength(1);
  });
});

describe("draftAfterWrite (runner hook)", () => {
  const env = { GH_TOKEN: "write" };
  const pr7 = (args: string[]) =>
    args[1] === "view" ? { code: 0, stdout: JSON.stringify({ id: "PR_7", isDraft: false, state: "OPEN" }), stderr: "" } : { code: 0, stdout: "{}", stderr: "" };

  it("drafts the write run's PR with the given env", async () => {
    calls.list = [];
    calls.respond = pr7;
    const lines: string[] = [];
    await draftAfterWrite({ readOnly: false, params: { draft: "true" }, repo: "acme/widgets", pr: "7", env, log: (l) => lines.push(l) });
    expect(calls.list.map((c) => [c.cmd, c.args[1]])).toEqual([["gh", "view"], ["gh", "graphql"]]);
    expect(calls.list.every((c) => c.env === env)).toBe(true);
    expect(lines).toEqual(["[phase-draft] acme/widgets#7: converted"]);
  });

  it("does nothing on a read-only run, without draft=true, or without a PR", async () => {
    calls.list = [];
    calls.respond = pr7;
    await draftAfterWrite({ readOnly: true, params: { draft: "true" }, repo: "acme/widgets", pr: "7", env });
    await draftAfterWrite({ readOnly: false, params: { draft: "false" }, repo: "acme/widgets", pr: "7", env });
    await draftAfterWrite({ readOnly: false, params: {}, repo: "acme/widgets", pr: "7", env });
    await draftAfterWrite({ readOnly: false, params: { draft: "true" }, repo: "acme/widgets", pr: null, env });
    await draftAfterWrite({ readOnly: false, params: { draft: "true" }, repo: null, pr: "7", env });
    expect(calls.list).toEqual([]);
  });

  it("never throws: a gh failure is logged", async () => {
    calls.list = [];
    calls.respond = () => ({ code: 1, stdout: "", stderr: "forbidden" });
    const lines: string[] = [];
    await expect(
      draftAfterWrite({ readOnly: false, params: { draft: "true" }, repo: "acme/widgets", pr: "7", env, log: (l) => lines.push(l) }),
    ).resolves.toBeUndefined();
    expect(lines[0]).toMatch(/could not make it a draft: gh pr view failed: forbidden/);
  });
});

describe("finishStackAfterVerdict (runner hook)", () => {
  const env = { GH_TOKEN: "write" };
  const pr = { number: 7, url: "https://github.com/acme/widgets/pull/7" };
  const params = { stack: "5", phase: "2", phases: "2", issue: "4", repository: "acme/widgets" };
  const respond = (args: string[]) =>
    args[1] === "view"
      ? { code: 0, stdout: JSON.stringify({ id: `PR_${args[2]}`, isDraft: true, state: "OPEN" }), stderr: "" }
      : { code: 0, stdout: "", stderr: "" };
  const ready = (verdict: SweOutcome["verdict"], withPr = true): SweOutcome => ({
    madeNewCommits: false,
    verdict,
    ...(withPr ? { pullRequest: pr } : {}),
  });

  it("finishes the stack after a ready review of the last phase", async () => {
    calls.list = [];
    calls.respond = respond;
    const lines: string[] = [];
    await finishStackAfterVerdict({ outcome: ready("ready"), repo: "acme/widgets", params, env, log: (l) => lines.push(l) });
    const marks = calls.list.filter((c) => c.args.some((a) => a.includes("markPullRequestReadyForReview")));
    expect(marks.map((c) => c.args.find((a) => a.startsWith("id=")))).toEqual(["id=PR_5", "id=PR_7"]);
    expect(calls.list.filter((c) => c.args[1] === "repos/acme/widgets/issues/4/comments")).toHaveLength(1);
    expect(calls.list.every((c) => c.env === env)).toBe(true);
    expect(lines[0]).toBe("[stack-finish] acme/widgets#7: phase 2/2 order=5,7 marked=5,7 skipped=- comment=posted failures=0");
  });

  it("does nothing unless the verdict is ready, the outcome names the PR, and this is the last phase", async () => {
    calls.list = [];
    calls.respond = respond;
    await finishStackAfterVerdict({ outcome: ready("changes-requested"), repo: "acme/widgets", params, env });
    await finishStackAfterVerdict({ outcome: ready("none"), repo: "acme/widgets", params, env });
    await finishStackAfterVerdict({ outcome: ready("ready", false), repo: "acme/widgets", params, env });
    await finishStackAfterVerdict({ outcome: ready("ready"), repo: null, params, env });
    await finishStackAfterVerdict({ outcome: ready("ready"), repo: "acme/widgets", params: { ...params, phase: "1" }, env });
    await finishStackAfterVerdict({ outcome: ready("ready"), repo: "acme/widgets", params: { ...params, stack: "5,bad" }, env });
    await finishStackAfterVerdict({ outcome: ready("ready"), repo: "acme/widgets", params: {}, env });
    expect(calls.list).toEqual([]);
  });

  it("never throws: failures are logged", async () => {
    calls.list = [];
    calls.respond = () => ({ code: 1, stdout: "", stderr: "forbidden" });
    const lines: string[] = [];
    await expect(
      finishStackAfterVerdict({ outcome: ready("ready"), repo: "acme/widgets", params, env, log: (l) => lines.push(l) }),
    ).resolves.toBeUndefined();
    expect(lines[0]).toMatch(/failures=4$/);
  });
});
