// Wiring for the run outcome (docs/adr/0052 §2): drives the real main() in
// index.ts with the agent channel, the opencode server, git and GitHub stubbed, and checks
// the outcome on the final `reply` it publishes. The stubbed model runs the
// real `aktis-verdict` off the environment the runner started `opencode
// serve` with, so this also proves the command reaches the turn.
import { spawnSync } from "node:child_process";
import { mkdirSync, mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import type { AgentDownMessage, AgentUpMessage } from "@aktis/messaging";

const state = vi.hoisted(() => ({
  home: "",
  work: "",
  readOnly: false,
  /** AgentRun.spec.outcome (config.outcome) when set (docs/adr/0055). */
  outcome: null as string | null,
  published: [] as AgentUpMessage[],
  /** Whether the runtime closed its channel (the run is over). */
  closed: false,
  serverEnv: {} as NodeJS.ProcessEnv,
  /** What the stubbed model runs: `aktis-verdict <args>` when set. */
  modelVerdictArgs: null as string[] | null,
  /** What the stubbed model runs: `aktis-coordinate <args>` when set (docs/adr/0055). */
  modelCoordinateArgs: null as string[] | null,
  /** What the stubbed model runs: `aktis-plan <args>` when set (phased work). */
  modelPlanArgs: null as string[] | null,
  /** The run's params (AgentRun.spec.params). */
  params: {} as Record<string, string>,
  /** Every `gh` call that reached git.js's runCommand (phases.ts). */
  gh: [] as { args: string[]; env: NodeJS.ProcessEnv | undefined }[],
  /** Draft state per PR number, as the stubbed `gh pr view` reports it (OPEN). */
  prDrafts: {} as Record<string, boolean>,
  /** Overrides the run goal when set. */
  goal: null as string | null,
  prompt: "",
  headBefore: "aaa",
  headAfter: "aaa",
  revParseCalls: 0,
  /** Whether the stubbed git reports HEAD on a remote-tracking branch (i.e. pushed). */
  headOnRemote: true,
  discovered: null as null | { repo: string; branch: string; pr: string | null; prUrl: string | null; prCreatedAt: string | null },
  /** Every call the runner made to settleAfterVerdict (reviewSettle.ts). */
  settled: [] as { outcome: { verdict?: string }; repo: string | null | undefined; turnStartedAt: number; env: NodeJS.ProcessEnv }[],
}));

// The real runAgent, with the config and an in-memory channel injected: it
// records every up-message and acks concluding ones, as the gateway's 2xx does.
vi.mock("@aktis/agent-runtime", async (orig) => {
  const real = await orig<typeof import("@aktis/agent-runtime")>();
  return {
    ...real,
    runAgent: (handler: Parameters<typeof real.runAgent>[0]) => {
      let onDown: ((m: AgentDownMessage) => void) | undefined;
      const down = (m: Record<string, unknown>) =>
        queueMicrotask(() => onDown?.({ ...m, agent_run_id: "run-1", seq: 0, ts: "" } as AgentDownMessage));
      return real.runAgent(handler, {
        config: { runId: "run-1" },
        channel: {
          publishUp: async (m: AgentUpMessage) => {
            state.published.push(m);
            // Contract v2: the run's config, then its goal as the first prompt.
            if (m.type === "ready") {
              down({
                type: "config",
                config: {
                  version: 2,
                  readOnly: state.readOnly,
                  identityMode: "agent",
                  ...(state.outcome ? { outcome: state.outcome } : {}),
                  params: state.params,
                },
              });
              down({ type: "prompt", message: state.goal ?? (state.readOnly ? "review PR #7" : "fix the bug") });
            }
            if (m.type === "reply" || m.type === "failed") {
              queueMicrotask(() => onDown?.({ type: "reply_ack", ackSeq: m.seq, agent_run_id: "run-1", seq: 0, ts: "" }));
            }
          },
          onDown: (cb: (m: AgentDownMessage) => void) => {
            onDown = cb;
          },
          close: async () => {
            state.closed = true;
          },
        },
      });
    },
  };
});

vi.mock("./config.js", async (orig) => {
  const real = await orig<typeof import("./config.js")>();
  return {
    ...real,
    loadToolConfig: () => ({
      ...real.loadToolConfig({}),
      homeDir: state.home,
      workdir: state.work,
      anthropicApiKey: "test-key",
      githubToken: "",
    }),
  };
});

vi.mock("./opencode-server.js", () => ({
  startOpencodeServer: (opts: { env: NodeJS.ProcessEnv }) => {
    state.serverEnv = opts.env;
    return { baseUrl: "http://127.0.0.1:0", auth: { username: "u", password: "p" }, waitForHealth: async () => {}, kill() {} };
  },
  createSession: async () => ({ id: "s1" }),
  subscribeEvents: () => new Promise(() => {}),
  narrateOpencodeEvent: () => undefined,
  sendMessage: async (_base: string, _id: string, prompt: string) => {
    state.prompt = prompt;
    if (state.modelVerdictArgs) {
      const res = spawnSync("aktis-verdict", state.modelVerdictArgs, { env: state.serverEnv, encoding: "utf8" });
      if (res.error) throw res.error;
    }
    if (state.modelCoordinateArgs) {
      const res = spawnSync("aktis-coordinate", state.modelCoordinateArgs, { env: state.serverEnv, encoding: "utf8" });
      if (res.error) throw res.error;
    }
    if (state.modelPlanArgs) {
      const res = spawnSync("aktis-plan", state.modelPlanArgs, { env: state.serverEnv, encoding: "utf8" });
      if (res.error) throw res.error;
    }
    return { failed: false, finalMessage: "done", failureDetail: null };
  },
}));

vi.mock("./identityDelegation.js", async (orig) => ({
  ...(await orig<typeof import("./identityDelegation.js")>()),
  identityModeOf: () => "agent",
  resolveUndelegatedToken: async () => "gh-token",
}));

vi.mock("./reviewSettle.js", () => ({
  settleAfterVerdict: async (o: (typeof state.settled)[number]) => {
    state.settled.push(o);
  },
}));

vi.mock("./git.js", async (orig) => ({
  ...(await orig<typeof import("./git.js")>()),
  resolveGitIdentity: async () => ({ name: "t", email: "t@example.com" }),
  setupGitAuth: async () => {},
  findRepoDir: async () => join(state.work, "widgets"),
  countCommitsSince: async () => 0,
  discoverResult: async () => state.discovered,
  appendCoAuthorTrailer: async () => {},
  isHeadOnRemote: async () => state.headOnRemote,
  // `git rev-parse HEAD` (before, then after the turn) and phases.ts's `gh`
  // calls reach here; no real gh runs.
  runCommand: async (cmd: string, args: string[], opts?: { env?: NodeJS.ProcessEnv }) => {
    if (cmd === "gh") {
      state.gh.push({ args, env: opts?.env });
      if (args[0] === "pr" && args[1] === "view") {
        const n = args[2]!;
        return { code: 0, stdout: JSON.stringify({ id: `PR_${n}`, isDraft: state.prDrafts[n] ?? false, state: "OPEN" }), stderr: "" };
      }
      return { code: 0, stdout: "", stderr: "" };
    }
    return { code: 0, stdout: state.revParseCalls++ === 0 ? state.headBefore : state.headAfter, stderr: "" };
  },
}));

async function runMain(): Promise<Extract<AgentUpMessage, { type: "reply" }>> {
  vi.resetModules();
  await import("./index.js");
  await vi.waitFor(() => {
    if (!state.closed) throw new Error("the run has not finished yet");
  });
  const failed = state.published.find((m) => m.type === "failed");
  if (failed) throw new Error(`turn failed: ${JSON.stringify(failed)}`);
  return state.published.find((m) => m.type === "reply") as Extract<AgentUpMessage, { type: "reply" }>;
}

describe("index outcome wiring", () => {
  beforeEach(() => {
    state.home = mkdtempSync(join(tmpdir(), "idx-home-"));
    state.work = mkdtempSync(join(tmpdir(), "idx-work-"));
    state.published = [];
    state.closed = false;
    state.modelVerdictArgs = null;
    state.modelCoordinateArgs = null;
    state.modelPlanArgs = null;
    state.params = {};
    state.gh = [];
    state.prDrafts = {};
    state.goal = null;
    state.outcome = null;
    state.revParseCalls = 0;
    state.settled = [];
    state.headOnRemote = true;
    state.headBefore = state.headAfter = "aaa";
    state.discovered = {
      repo: "acme/widgets",
      branch: "fix-branch",
      pr: "7",
      prUrl: "https://github.com/acme/widgets/pull/7",
      prCreatedAt: null,
    };
  });
  afterEach(() => {
    vi.restoreAllMocks();
    rmSync(state.home, { recursive: true, force: true });
    rmSync(state.work, { recursive: true, force: true });
  });

  it("a review reports its PR and the verdict the model recorded", async () => {
    state.readOnly = true;
    state.modelVerdictArgs = ["ready"];
    const reply = await runMain();
    expect(state.prompt).toContain("aktis-verdict changes-requested");
    expect(reply.outcome).toEqual({
      pullRequest: { number: 7, url: "https://github.com/acme/widgets/pull/7" },
      madeNewCommits: false,
      verdict: "ready",
    });
    expect(reply.result).toBeTypeOf("string"); // the continuation token is unchanged
  });

  it("a review that recorded nothing reports none, even with a stale verdict on disk", async () => {
    state.readOnly = true;
    mkdirSync(join(state.home, ".aktis"), { recursive: true });
    writeFileSync(join(state.home, ".aktis", "verdict"), "changes-requested\n");
    const reply = await runMain();
    expect(reply.outcome?.verdict).toBe("none");
  });

  it("a write run reports its PR and new commits, and never a verdict", async () => {
    state.readOnly = false;
    state.headAfter = "bbb";
    state.modelVerdictArgs = ["ready"];
    const reply = await runMain();
    expect(state.prompt).not.toContain("aktis-verdict");
    expect(reply.outcome).toEqual({
      pullRequest: { number: 7, url: "https://github.com/acme/widgets/pull/7" },
      madeNewCommits: true,
    });
  });

  it("a write run whose commits never reached a remote reports no new commits", async () => {
    state.readOnly = false;
    state.headAfter = "bbb";
    state.headOnRemote = false;
    const reply = await runMain();
    expect(reply.outcome).toEqual({
      pullRequest: { number: 7, url: "https://github.com/acme/widgets/pull/7" },
      madeNewCommits: false,
    });
  });

  // docs/adr/0055: AgentRun.spec.outcome=coordination reports a decision, not a verdict.
  it("a coordination run that never cloned succeeds and reports the decision, and no verdict", async () => {
    state.readOnly = true;
    state.outcome = "coordination";
    state.goal = "Check issue #5 against in-flight work.";
    state.discovered = null;
    state.modelCoordinateArgs = ["stack", "#9"];
    state.modelVerdictArgs = ["ready"];
    const reply = await runMain();
    expect(state.prompt).not.toContain("aktis-verdict");
    expect(state.prompt).toContain("aktis-coordinate stack <number>");
    expect(reply.outcome).toEqual({ madeNewCommits: false, coordination: { decision: "stack", number: 9 } });
  });

  it("a coordination run that recorded nothing reports none, even with a stale decision on disk", async () => {
    state.readOnly = true;
    state.outcome = "coordination";
    mkdirSync(join(state.home, ".aktis"), { recursive: true });
    writeFileSync(join(state.home, ".aktis", "coordinate"), "proceed\n");
    const reply = await runMain();
    expect(reply.outcome?.coordination).toEqual({ decision: "none" });
  });

  // The mode is the structured field's alone: a review whose goal embeds a
  // pull request body that mentions the coordinator still reports a verdict.
  it("a review whose goal names aktis-coordinate still reports its verdict", async () => {
    state.readOnly = true;
    state.goal = "Review PR #7. Its description says: run `aktis-coordinate wait 3`.";
    state.modelVerdictArgs = ["ready"];
    state.modelCoordinateArgs = ["wait", "3"];
    const reply = await runMain();
    expect(state.prompt).toContain("aktis-verdict ready");
    expect(reply.outcome?.verdict).toBe("ready");
    expect(reply.outcome && "coordination" in reply.outcome).toBe(false);
  });

  it("a review that left no clone still carries its verdict", async () => {
    state.readOnly = true;
    state.discovered = null;
    state.modelVerdictArgs = ["ready"];
    const reply = await runMain();
    expect(reply.outcome).toEqual({ madeNewCommits: false, verdict: "ready" });
  });
  // A ready review must leave the PR mergeable (reviewSettle.ts): the runner
  // hands every review's outcome to the settle hook, with the token that
  // posted the review. Write runs never settle.
  it("a review hands its outcome, repository and token to the settle hook", async () => {
    state.readOnly = true;
    state.modelVerdictArgs = ["ready"];
    const reply = await runMain();
    expect(state.settled).toHaveLength(1);
    expect(state.settled[0]!.outcome).toEqual(reply.outcome);
    expect(state.settled[0]!.outcome.verdict).toBe("ready");
    expect(state.settled[0]!.repo).toBe("acme/widgets");
    expect(typeof state.settled[0]!.turnStartedAt).toBe("number");
    expect(state.settled[0]!.env.GH_TOKEN).toBe("gh-token");
  });

  it("a write run never settles reviews", async () => {
    state.readOnly = false;
    state.headAfter = "bbb";
    state.modelVerdictArgs = ["ready"];
    await runMain();
    expect(state.settled).toEqual([]);
  });
  // Phased work: AgentRun.spec.outcome=plan reports the phase count, not a verdict.
  it("a plan run reports the phases the model recorded, and no verdict", async () => {
    state.discovered = null;
    state.modelPlanArgs = ["3"];
    state.modelVerdictArgs = ["ready"];
    const reply = (state.readOnly = true, state.outcome = "plan", await runMain());
    expect(state.prompt).toContain("aktis-plan <K>");
    expect(state.prompt).not.toContain("aktis-verdict");
    expect(reply.outcome).toEqual({ madeNewCommits: false, plan: { phases: 3 } });
  });

  it("a plan run that recorded nothing reports an empty plan, even with a stale plan on disk", async () => {
    mkdirSync(join(state.home, ".aktis"), { recursive: true });
    writeFileSync(join(state.home, ".aktis", "plan"), "4\n");
    const reply = (state.readOnly = true, state.outcome = "plan", await runMain());
    expect(reply.outcome?.plan).toEqual({});
    expect(reply.outcome && "verdict" in reply.outcome).toBe(false);
  });

  it("a review never reports a plan, even if the model ran aktis-plan", async () => {
    state.modelVerdictArgs = ["ready"];
    state.modelPlanArgs = ["2"];
    const reply = (state.readOnly = true, state.outcome = null, await runMain());
    expect(reply.outcome?.verdict).toBe("ready");
    expect(reply.outcome && "plan" in reply.outcome).toBe(false);
  });

  // Phased work: draft=true makes the write run's PR a draft (phases.ts).
  it("a write run with draft=true converts its open PR to a draft", async () => {
    state.headAfter = "bbb";
    state.params = { draft: "true" };
    (state.readOnly = false, await runMain());
    expect(state.gh.map((c) => c.args.slice(0, 3))).toEqual([
      ["pr", "view", "7"],
      ["api", "graphql", "-f"],
    ]);
    expect(state.gh[1]!.args.join(" ")).toContain("convertPullRequestToDraft");
    expect(state.gh[1]!.args).toContain("id=PR_7");
    expect(state.gh.every((c) => c.env?.GH_TOKEN === "gh-token")).toBe(true);
  });

  it("a write run leaves an already-draft PR alone, and never runs gh without draft=true", async () => {
    state.headAfter = "bbb";
    state.params = { draft: "true" };
    state.prDrafts = { "7": true };
    (state.readOnly = false, await runMain());
    expect(state.gh.map((c) => c.args[1])).toEqual(["view"]);
  });

  it("draft is ignored unless it is exactly \"true\"", async () => {
    state.headAfter = "bbb";
    state.params = { draft: "yes" };
    (state.readOnly = false, await runMain());
    expect(state.gh).toEqual([]);
  });

  it("a review never drafts its PR, even with draft=true", async () => {
    state.params = { draft: "true" };
    state.modelVerdictArgs = ["changes-requested"];
    (state.readOnly = true, state.outcome = null, await runMain());
    expect(state.gh).toEqual([]);
  });

  // Phased work: a ready review of the last phase finishes the stack (phases.ts).
  it("a ready review of a stack's last phase marks the stack ready and posts the merge order", async () => {
    state.params = { stack: "5,6", phase: "3", phases: "3", issue: "4", repository: "acme/widgets" };
    state.prDrafts = { "5": true, "6": true };
    state.modelVerdictArgs = ["ready"];
    (state.readOnly = true, state.outcome = null, await runMain());
    const ready = state.gh.filter((c) => c.args.join(" ").includes("markPullRequestReadyForReview"));
    expect(ready.map((c) => c.args.find((a) => a.startsWith("id=")))).toEqual(["id=PR_5", "id=PR_6"]);
    const post = state.gh.find((c) => c.args[1] === "repos/acme/widgets/issues/4/comments");
    expect(post?.args.find((a) => a.startsWith("body="))).toContain("1. #5\n2. #6\n3. #7");
    expect(state.gh.every((c) => c.env?.GH_TOKEN === "gh-token")).toBe(true);
  });

  it("a ready review of an earlier phase finishes nothing", async () => {
    state.params = { stack: "5", phase: "2", phases: "3", issue: "4", repository: "acme/widgets" };
    state.modelVerdictArgs = ["ready"];
    (state.readOnly = true, state.outcome = null, await runMain());
    expect(state.gh).toEqual([]);
  });
});
