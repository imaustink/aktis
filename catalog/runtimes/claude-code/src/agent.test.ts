import { existsSync, mkdirSync, mkdtempSync, readdirSync, readFileSync, rmSync, statSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { afterEach, beforeEach, describe, expect, it } from "vitest";
import { createClaudeCodeAgent, type ClaudeSession } from "./agent.js";
import type { ClaudeRunOptions, ClaudeRunResult, RemoteControlRunOptions } from "./claude-runner.js";
import { loadClaudeConfig } from "./config.js";

let home = "";
let calls: Array<{ prompt: string; opts: ClaudeRunOptions | RemoteControlRunOptions; mode: "oneShot" | "rc" }> = [];
let next: ClaudeRunResult = { finalMessage: "ok", failed: false, failureDetail: null, authError: false, sessionId: null };

const runners = {
  oneShot: async (prompt: string, opts: ClaudeRunOptions) => (calls.push({ prompt, opts, mode: "oneShot" }), next),
  remoteControlled: async (prompt: string, opts: RemoteControlRunOptions) => (calls.push({ prompt, opts, mode: "rc" }), next),
};

const session = (over: Partial<ClaudeSession> = {}): ClaudeSession => ({
  runId: "run-1",
  skills: [],
  systemPrompt: "You are careful.",
  model: { provider: "anthropic", model: "claude-sonnet-5", endpoint: "https://llm.example" },
  maxIterations: 9,
  ...over,
});

const turn = (over: Record<string, unknown> = {}) => ({
  cwd: home,
  env: { HOME: home, ANTHROPIC_API_KEY: "stale" } as NodeJS.ProcessEnv,
  readOnly: false,
  signal: new AbortController().signal,
  onProgress: () => {},
  ...over,
});

const placeholderLogin = (over: Record<string, unknown> = {}) =>
  JSON.stringify({
    claudeAiOauth: {
      accessToken: "aktis-placeholder-claudeoauth-idp-claude-remote",
      refreshToken: "aktis-placeholder-claudeoauth-refresh-idp-claude-remote",
      expiresAt: 4102444800000,
      scopes: ["user:inference", "user:sessions:claude_code"],
      subscriptionType: "max",
      ...over,
    },
  });

const rcEnv = (over: Record<string, string> = {}): NodeJS.ProcessEnv => ({
  CLAUDE_REMOTE_CONTROL: "true",
  AKTIS_EGRESS: "proxy",
  CLAUDE_LOGIN_CREDENTIALS_JSON: placeholderLogin(),
  ...over,
});

beforeEach(() => {
  home = mkdtempSync(join(tmpdir(), "cc-agent-"));
  calls = [];
  next = { finalMessage: "ok", failed: false, failureDetail: null, authError: false, sessionId: null };
});
afterEach(() => rmSync(home, { recursive: true, force: true }));

describe("createClaudeCodeAgent", () => {
  it("refuses to start without a model credential", async () => {
    const agent = createClaudeCodeAgent(session(), loadClaudeConfig({}), { runners });
    await expect(agent.prepare!({ homeDir: home, workdir: home, readOnly: false })).rejects.toThrow(/ANTHROPIC_API_KEY/);
  });

  it("configures the CLI from the run's config", async () => {
    const agent = createClaudeCodeAgent(session(), loadClaudeConfig({ CLAUDE_CODE_OAUTH_TOKEN: "oat" }), {
      runners,
      mcpUrl: "http://127.0.0.1:9/mcp",
    });
    await agent.prepare!({ homeDir: home, workdir: home, readOnly: false });
    const res = await agent.runTurn("do it", turn({ readOnly: true }));
    expect(res).toEqual({ finalMessage: "ok", failed: false, failureDetail: null });
    const { opts, mode } = calls[0]!;
    expect(mode).toBe("oneShot");
    expect(opts.model).toBe("claude-sonnet-5");
    expect(opts.extraArgs).toContain("--append-system-prompt");
    expect(opts.extraArgs).toContain("--mcp-config");
    expect(opts.extraArgs![opts.extraArgs!.indexOf("--max-turns") + 1]).toBe("9");
    expect(opts.env.CLAUDE_CODE_OAUTH_TOKEN).toBe("oat");
    expect(opts.env.ANTHROPIC_API_KEY).toBeUndefined();
    expect(opts.env.ANTHROPIC_BASE_URL).toBe("https://llm.example");
    expect((opts.settings as { permissions: { deny: string[] } }).permissions.deny).toContain("Bash(git push:*)");
  });

  it("uses the CLI default model when the run names none", async () => {
    const agent = createClaudeCodeAgent(session({ model: undefined }), loadClaudeConfig({ ANTHROPIC_API_KEY: "k" }), { runners });
    await agent.runTurn("x", turn());
    expect(calls[0]!.opts.model).toBeUndefined();
    expect(calls[0]!.opts.env.ANTHROPIC_API_KEY).toBe("k");
  });

  it("installs the run's skills and moves a leading /<skill> to the front", async () => {
    const src = join(home, "mounted", "review");
    mkdirSync(src, { recursive: true });
    writeFileSync(join(src, "SKILL.md"), "---\nname: review\n---\n");
    const agent = createClaudeCodeAgent(session({ skills: [{ name: "review", path: src }] }), loadClaudeConfig({ ANTHROPIC_API_KEY: "k" }), {
      runners,
    });
    await agent.prepare!({ homeDir: home, workdir: home, readOnly: false });
    expect(readdirSync(join(home, ".claude", "skills"))).toEqual(["review"]);
    expect(agent.splitSkillInvocation!("/review the PR")).toEqual({ prefix: "/review ", instruction: "the PR" });
    expect(agent.splitSkillInvocation!("/other the PR")).toEqual({ prefix: "", instruction: "/other the PR" });
  });

  it("reports an expired credential with the code for the credential to drop", async () => {
    next = { finalMessage: null, failed: true, failureDetail: "Login expired", authError: true, sessionId: null };
    const oneShot = createClaudeCodeAgent(session(), loadClaudeConfig({ ANTHROPIC_API_KEY: "k" }), { runners });
    expect(await oneShot.runTurn("x", turn())).toMatchObject({ failed: true, failureCode: "claude_auth_expired" });
    const rc = createClaudeCodeAgent(session(), loadClaudeConfig(rcEnv()), { runners });
    await rc.prepare!({ homeDir: home, workdir: home, readOnly: false });
    expect(await rc.runTurn("x", turn())).toMatchObject({ failed: true, failureCode: "claude_remote_auth_expired" });
    const rcCall = calls.at(-1)!;
    expect(rcCall.mode).toBe("rc");
    expect(rcCall.opts.env.ANTHROPIC_API_KEY).toBeUndefined();
    expect(rcCall.opts.extraArgs).not.toContain("--max-turns");
  });

  it("writes Remote Control's placeholder login, owner-only, and nothing else", async () => {
    const rc = createClaudeCodeAgent(session(), loadClaudeConfig(rcEnv()), { runners });
    await rc.prepare!({ homeDir: home, workdir: home, readOnly: false });
    const path = join(home, ".claude", ".credentials.json");
    expect(JSON.parse(readFileSync(path, "utf8"))).toEqual(JSON.parse(placeholderLogin()));
    expect(statSync(path).mode & 0o777).toBe(0o600);
  });

  it("refuses Remote Control without the egress proxy", async () => {
    const rc = createClaudeCodeAgent(session(), loadClaudeConfig(rcEnv({ AKTIS_EGRESS: "" })), { runners });
    await expect(rc.prepare!({ homeDir: home, workdir: home, readOnly: false })).rejects.toThrow(/egress proxy/);
    expect(existsSync(join(home, ".claude", ".credentials.json"))).toBe(false);
  });

  it("refuses to write a real login into the pod", async () => {
    for (const json of [
      placeholderLogin({ accessToken: "sk-ant-oat01-real" }),
      placeholderLogin({ refreshToken: "sk-ant-ort01-real" }),
      "",
      "{",
      `{"other":{}}`,
    ]) {
      const rc = createClaudeCodeAgent(session(), loadClaudeConfig(rcEnv({ CLAUDE_LOGIN_CREDENTIALS_JSON: json })), { runners });
      await expect(rc.prepare!({ homeDir: home, workdir: home, readOnly: false })).rejects.toThrow(/CLAUDE_LOGIN_CREDENTIALS_JSON/);
      expect(existsSync(join(home, ".claude", ".credentials.json"))).toBe(false);
    }
  });

  it("passes structured output through", async () => {
    next = { finalMessage: "done", failed: false, failureDetail: null, authError: false, sessionId: null, structuredOutput: { n: 1 } };
    const agent = createClaudeCodeAgent(session(), loadClaudeConfig({ ANTHROPIC_API_KEY: "k" }), { runners });
    const res = await agent.runTurn("x", turn({ outputSchema: { type: "object" } }));
    expect(res.structuredOutput).toEqual({ n: 1 });
    expect(calls[0]!.opts.extraArgs).toContain("--json-schema");
  });
});
