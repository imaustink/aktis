import { describe, expect, it } from "vitest";
import {
  AgentUpMessageSchema,
  AgentDownMessageSchema,
} from "./agent-protocol.js";

describe("AgentUpMessageSchema", () => {
  const base = { agent_run_id: "run-1", seq: 0, ts: "2026-07-13T00:00:00.000Z" };

  it("accepts each up message type", () => {
    for (const msg of [
      { ...base, type: "ready" },
      { ...base, type: "ready", contractVersion: 2 },
      { ...base, type: "progress", message: "cloning repo", pct: 10 },
      { ...base, type: "warning", message: "rate limited, retrying" },
      { ...base, type: "reply", message: "Which branch?", final: false },
      { ...base, type: "reply", message: "Opened PR #1", final: true, result: { pr: 1 } },
      { ...base, type: "failed", code: "clone_failed", message: "no such repo" },
      { ...base, type: "tool_call", callId: "call-1", tool: "kubectl-readonly", input: "get pods -n default" },
    ]) {
      expect(AgentUpMessageSchema.safeParse(msg).success).toBe(true);
    }
  });

  it("rejects an unknown type and a reply missing final", () => {
    expect(AgentUpMessageSchema.safeParse({ ...base, type: "bogus" }).success).toBe(false);
    expect(AgentUpMessageSchema.safeParse({ ...base, type: "reply", message: "no final" }).success).toBe(false);
  });
});

describe("AgentDownMessageSchema", () => {
  const base = { agent_run_id: "run-1", seq: 0, ts: "2026-07-13T00:00:00.000Z" };

  it("accepts each down message type", () => {
    for (const msg of [
      { ...base, type: "config", config: { version: 2 } },
      {
        ...base,
        type: "config",
        config: {
          version: 2,
          model: { model: "claude-sonnet-4-5" },
          tools: [{ name: "web-search", inputSchema: { type: "object" } }],
          skills: [{ name: "git", path: "/skills/git" }],
          params: { repo: "o/r" },
          readOnly: true,
        },
      },
      { ...base, type: "prompt", message: "add a health check endpoint" },
      { ...base, type: "cancel", reason: "user left" },
      { ...base, type: "signal", name: "pause" },
      { ...base, type: "tool_result", callId: "call-1", ok: true, result: { pods: [] } },
      { ...base, type: "tool_result", callId: "call-2", ok: false, error: "tool failed" },
    ]) {
      expect(AgentDownMessageSchema.safeParse(msg).success).toBe(true);
    }
  });

  it("rejects an unknown down type", () => {
    expect(AgentDownMessageSchema.safeParse({ ...base, type: "answer", answer: "x" }).success).toBe(false);
  });
});
