import { mkdirSync, mkdtempSync, readFileSync, readdirSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { afterEach, beforeEach, describe, expect, it } from "vitest";
import { createOpencodeAgent, type OpencodeAgentOptions, type OpencodeSession } from "./agent.js";

let home = "";
let started: Array<{ cwd: string; env: NodeJS.ProcessEnv }> = [];
let sent: string[] = [];
let killed = 0;
let reply = { finalMessage: "done" as string | null, failed: false, failureDetail: null as string | null };

const server: NonNullable<OpencodeAgentOptions["server"]> = {
  start: (o) => {
    started.push({ cwd: o.cwd, env: o.env });
    return { baseUrl: "http://127.0.0.1:1", auth: { username: "u", password: "p" }, waitForHealth: async () => {}, kill: () => void killed++ };
  },
  createSession: async () => ({ id: "ses_1" }),
  sendMessage: async (_url, _id, text) => (sent.push(text), reply),
  subscribeEvents: async () => {},
};

const session = (over: Partial<OpencodeSession> = {}): OpencodeSession => ({
  skills: [],
  systemPrompt: "You are careful.",
  model: { provider: "anthropic", model: "claude-sonnet-5" },
  maxIterations: 7,
  ...over,
});

const turn = () => ({
  cwd: home,
  env: { HOME: home, GH_TOKEN: "t" } as NodeJS.ProcessEnv,
  readOnly: true,
  signal: new AbortController().signal,
  onProgress: () => {},
});

beforeEach(() => {
  home = mkdtempSync(join(tmpdir(), "oc-agent-"));
  started = [];
  sent = [];
  killed = 0;
  reply = { finalMessage: "done", failed: false, failureDetail: null };
  process.env.ANTHROPIC_API_KEY = "k";
});
afterEach(() => rmSync(home, { recursive: true, force: true }));

describe("createOpencodeAgent", () => {
  it("requires the model provider's key", async () => {
    delete process.env.ANTHROPIC_API_KEY;
    const agent = createOpencodeAgent(session(), { server });
    await expect(agent.prepare!({ homeDir: home, workdir: home, readOnly: false })).rejects.toThrow(/ANTHROPIC_API_KEY/);
  });

  it("writes the run's config, starts the server with the workflow's env, and runs one message", async () => {
    const agent = createOpencodeAgent(session(), { server, mcpUrl: "http://127.0.0.1:9/mcp" });
    await agent.prepare!({ homeDir: home, workdir: home, readOnly: true });
    const res = await agent.runTurn("do it", turn());
    expect(res).toEqual({ finalMessage: "done", failed: false, failureDetail: null });
    expect(sent).toEqual(["do it"]);
    const config = JSON.parse(readFileSync(join(home, ".config", "opencode", "opencode.json"), "utf8"));
    expect(config.model).toBe("anthropic/claude-sonnet-5");
    expect(config.mcp.aktis.url).toBe("http://127.0.0.1:9/mcp");
    expect(config.agent.build.steps).toBe(7);
    expect(config.permission.bash["git push*"]).toBe("deny");
    expect(readFileSync(config.instructions[0], "utf8")).toBe("You are careful.");
    expect(started[0]!.env.GH_TOKEN).toBe("t");
    expect(started[0]!.env.XDG_CONFIG_HOME).toBe(join(home, ".config"));
    await agent.close!();
    expect(killed).toBe(1);
  });

  it("installs the run's skills where opencode discovers them", async () => {
    const src = join(home, "mounted", "review");
    mkdirSync(src, { recursive: true });
    writeFileSync(join(src, "SKILL.md"), "---\nname: review\ndescription: d\n---\n");
    const agent = createOpencodeAgent(session({ skills: [{ name: "review", path: src }] }), { server });
    await agent.prepare!({ homeDir: home, workdir: home, readOnly: false });
    expect(readdirSync(join(home, ".config", "opencode", "skills"))).toEqual(["review"]);
  });

  it("reports opencode's error, and a server that never came up, as failed turns", async () => {
    reply = { finalMessage: null, failed: true, failureDetail: "rate limited" };
    const agent = createOpencodeAgent(session(), { server });
    await agent.prepare!({ homeDir: home, workdir: home, readOnly: false });
    expect(await agent.runTurn("x", turn())).toMatchObject({ failed: true, failureDetail: "rate limited" });
    const down = createOpencodeAgent(session(), {
      server: { ...server, start: (o) => ({ ...server.start(o), waitForHealth: async () => Promise.reject(new Error("not healthy")) }) },
    });
    expect(await down.runTurn("x", turn())).toMatchObject({ failed: true, failureDetail: "not healthy" });
  });
});
