import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { afterEach, beforeEach, describe, expect, it } from "vitest";
import { AgentFailure, type AgentSession } from "@aktis/agent-runtime";
import type { CodingAgent, TurnOptions, TurnResult } from "./codingAgent.js";
import { buildTaskPrompt, extractJsonResult, runTaskWorkflow, validateResult } from "./task.js";

let dir = "";
let prompt = "";
let turnOpts: TurnOptions | null = null;
let result: TurnResult = { finalMessage: "all done", failed: false, failureDetail: null };
const progress: string[] = [];

const agent: CodingAgent = {
  id: "fake",
  name: "Fake CLI",
  runTurn: async (p, o) => {
    prompt = p;
    turnOpts = o;
    o.onProgress("thinking", "agent-text");
    return result;
  },
};

function session(over: Partial<AgentSession> = {}): AgentSession {
  return {
    runId: "r",
    goal: "Summarise the README",
    readOnly: false,
    params: {},
    tools: [],
    skills: [],
    runtimeOptions: {},
    signal: new AbortController().signal,
    progress: async (m: string) => void progress.push(m),
    warn: async () => {},
    ...over,
  } as unknown as AgentSession;
}

const run = (s: AgentSession) => runTaskWorkflow(s, agent, { homeDir: join(dir, "home"), workdir: join(dir, "work") });

beforeEach(() => {
  dir = mkdtempSync(join(tmpdir(), "task-"));
  result = { finalMessage: "all done", failed: false, failureDetail: null };
  progress.length = 0;
});
afterEach(() => rmSync(dir, { recursive: true, force: true }));

describe("runTaskWorkflow", () => {
  it("sends the goal as is and replies with the final text", async () => {
    const reply = await run(session());
    expect(prompt).toBe("Summarise the README");
    expect(reply).toEqual({ message: "all done" });
    expect(turnOpts?.cwd).toBe(join(dir, "work"));
    expect(turnOpts?.env.HOME).toBe(join(dir, "home"));
    expect(turnOpts?.outputSchema).toBeUndefined();
    expect(progress).toContain("thinking");
  });

  it("validates the result against the output schema", async () => {
    const outputSchema = { type: "object", properties: { n: { type: "number" } }, required: ["n"] };
    result = { finalMessage: 'Counted.\n```json\n{"n": 3}\n```', failed: false, failureDetail: null };
    const reply = await run(session({ outputSchema }));
    expect(prompt).toContain("## Result");
    expect(turnOpts?.outputSchema).toEqual(outputSchema);
    expect(reply.result).toEqual({ n: 3 });
  });

  it("prefers the CLI's native structured output", async () => {
    result = { finalMessage: "Counted.", structuredOutput: { n: 4 }, failed: false, failureDetail: null };
    const reply = await run(session({ outputSchema: { type: "object", required: ["n"] } }));
    expect(reply.result).toEqual({ n: 4 });
  });

  it("fails the run on a missing or invalid result", async () => {
    const outputSchema = { type: "object", required: ["n"] };
    result = { finalMessage: "no json here", failed: false, failureDetail: null };
    await expect(run(session({ outputSchema }))).rejects.toMatchObject({ code: "invalid_result" });
    result = { finalMessage: '```json\n{"m": 1}\n```', failed: false, failureDetail: null };
    await expect(run(session({ outputSchema }))).rejects.toMatchObject({ code: "invalid_result" });
  });

  it("carries a coded agent failure through", async () => {
    result = { finalMessage: null, failed: true, failureDetail: "expired", failureCode: "claude_auth_expired" };
    const err = await run(session()).catch((e: unknown) => e);
    expect(err).toBeInstanceOf(AgentFailure);
    expect((err as AgentFailure).code).toBe("claude_auth_expired");
  });
});

describe("result helpers", () => {
  it("takes the last fenced JSON block, or the whole text", () => {
    expect(extractJsonResult('a\n```json\n{"x":1}\n```\nb\n```json\n{"x":2}\n```')).toEqual({ x: 2 });
    expect(extractJsonResult('  {"x":3} ')).toEqual({ x: 3 });
    expect(extractJsonResult("nope")).toBeUndefined();
  });

  it("validates with JSON Schema", () => {
    expect(validateResult({ type: "string" }, "s")).toBeNull();
    expect(validateResult({ type: "string" }, 1)).toMatch(/string/);
    expect(validateResult({ type: "nonsense" }, 1)).toMatch(/schema/);
  });

  it("validates 2020-12 and 2019-09 schemas with their own draft", () => {
    const s2020 = {
      $schema: "https://json-schema.org/draft/2020-12/schema",
      $defs: { name: { type: "string" } },
      type: "array",
      prefixItems: [{ $ref: "#/$defs/name" }, { type: "integer" }],
      items: false,
    };
    expect(validateResult(s2020, ["a", 1])).toBeNull();
    expect(validateResult(s2020, [1, 1])).toMatch(/string/);
    expect(validateResult(s2020, ["a", 1, "extra"])).toMatch(/must NOT have more than 2 items/);
    const s2019 = {
      $schema: "https://json-schema.org/draft/2019-09/schema",
      $defs: { n: { type: "number" } },
      type: "object",
      properties: { x: { $ref: "#/$defs/n" } },
      unevaluatedProperties: false,
    };
    expect(validateResult(s2019, { x: 1 })).toBeNull();
    expect(validateResult(s2019, { x: 1, y: 2 })).toMatch(/unevaluated/);
  });

  it("leaves the goal alone without a schema", () => {
    expect(buildTaskPrompt("do it")).toBe("do it");
  });
});
