import { describe, expect, it } from "vitest";
import { DENY_COMMAND_PREFIXES } from "@aktis/swe";
import { bashDenyGlob, buildOpencodeConfig, opencodeModelId } from "./opencode.js";

type Config = {
  model?: string;
  provider?: Record<string, { options: { baseURL: string } }>;
  instructions?: string[];
  mcp?: Record<string, { type: string; url: string; enabled: boolean; oauth: boolean }>;
  agent?: { build: { steps: number } };
  permission: Record<string, unknown> & { bash: Record<string, string> };
  experimental?: { openTelemetry: boolean };
};

describe("buildOpencodeConfig", () => {
  it("allows everything but the shared guardrails, and never opencode's own question tool", () => {
    const c = buildOpencodeConfig({}) as Config;
    expect(c.permission.bash["*"]).toBe("allow");
    for (const p of DENY_COMMAND_PREFIXES) expect(c.permission.bash[bashDenyGlob(p)]).toBe("deny");
    expect(c.permission.bash["git push*"]).toBeUndefined();
    expect(c.permission.question).toBe("deny");
    expect(c.model).toBeUndefined();
    expect(c.mcp).toBeUndefined();
    expect(c.agent).toBeUndefined();
  });

  it("denies push and PR writes on a read-only run", () => {
    const bash = (buildOpencodeConfig({ readOnly: true }) as Config).permission.bash;
    expect(bash["git push*"]).toBe("deny");
    expect(bash["gh pr create*"]).toBe("deny");
  });

  it("configures model, endpoint, instructions, the MCP shim and the step cap", () => {
    const c = buildOpencodeConfig({
      model: "anthropic/claude-sonnet-5",
      providerEndpoint: { provider: "anthropic", baseURL: "https://llm.example" },
      mcpUrl: "http://127.0.0.1:5/mcp",
      instructions: ["/tmp/home/.config/opencode/aktis-system-prompt.md"],
      steps: 30,
      aiSdkSpans: true,
    }) as Config;
    expect(c.model).toBe("anthropic/claude-sonnet-5");
    expect(c.provider).toEqual({ anthropic: { options: { baseURL: "https://llm.example" } } });
    expect(c.instructions).toEqual(["/tmp/home/.config/opencode/aktis-system-prompt.md"]);
    expect(c.mcp).toEqual({ aktis: { type: "remote", url: "http://127.0.0.1:5/mcp", enabled: true, oauth: false } });
    expect(c.agent).toEqual({ build: { steps: 30 } });
    expect(c.experimental).toEqual({ openTelemetry: true });
  });
});

describe("opencodeModelId", () => {
  it("joins provider and model, and leaves the default to opencode", () => {
    expect(opencodeModelId({ provider: "anthropic", model: "claude-sonnet-5" })).toBe("anthropic/claude-sonnet-5");
    expect(opencodeModelId({ model: "anthropic/claude-sonnet-5" })).toBe("anthropic/claude-sonnet-5");
    expect(opencodeModelId({ provider: "openai", model: "openai/gpt-5" })).toBe("openai/gpt-5");
    expect(opencodeModelId(undefined)).toBeUndefined();
  });
});
