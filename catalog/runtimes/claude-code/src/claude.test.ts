import { describe, expect, it } from "vitest";
import { DENY_COMMAND_PREFIXES, READ_ONLY_DENY_COMMAND_PREFIXES } from "@aktis/swe";
import { bashDenyRule, buildClaudeSettings, buildMcpConfig, claudeConfigArgs } from "./claude.js";

type Settings = { permissions: { defaultMode: string; deny: string[]; allow?: string[] } };

describe("buildClaudeSettings", () => {
  it("bypasses permissions and bakes in the shared deny rules", () => {
    const s = buildClaudeSettings() as Settings;
    expect(s.permissions.defaultMode).toBe("bypassPermissions");
    expect(s.permissions.deny).toEqual(DENY_COMMAND_PREFIXES.map(bashDenyRule));
    expect(s.permissions.deny).toContain("Bash(git push --force:*)");
    expect(s.permissions.allow).toBeUndefined();
  });

  // A read-only run is CODE-ENFORCED: the deny list, not the prompt, stops a push/PR.
  it("denies push and PR writes only on a read-only run", () => {
    const ro = (buildClaudeSettings(true) as Settings).permissions.deny;
    expect(ro).toContain("Bash(git push:*)");
    expect(ro).toContain("Bash(gh pr create:*)");
    for (const p of READ_ONLY_DENY_COMMAND_PREFIXES) expect(ro).toContain(bashDenyRule(p));
    const rw = (buildClaudeSettings(false) as Settings).permissions.deny;
    expect(rw).not.toContain("Bash(git push:*)");
  });

  it("allows the run's MCP tools when it has them", () => {
    expect((buildClaudeSettings(false, { mcp: true }) as Settings).permissions.allow).toEqual(["mcp__aktis"]);
  });
});

describe("claudeConfigArgs", () => {
  it("wires the MCP shim, the system prompt, the turn cap and the schema", () => {
    const args = claudeConfigArgs(
      { mcpUrl: "http://127.0.0.1:1234/mcp", systemPrompt: "You review code.", maxTurns: 12, outputSchema: { type: "object" } },
      { oneShot: true },
    );
    const mcp = args[args.indexOf("--mcp-config") + 1]!;
    expect(JSON.parse(mcp)).toEqual(buildMcpConfig("http://127.0.0.1:1234/mcp"));
    expect(JSON.parse(mcp)).toEqual({ mcpServers: { aktis: { type: "http", url: "http://127.0.0.1:1234/mcp" } } });
    expect(args).toContain("--strict-mcp-config");
    expect(args[args.indexOf("--append-system-prompt") + 1]).toBe("You review code.");
    expect(args[args.indexOf("--max-turns") + 1]).toBe("12");
    expect(args[args.indexOf("--json-schema") + 1]).toBe('{"type":"object"}');
  });

  it("drops what the interactive Remote Control session doesn't take", () => {
    const args = claudeConfigArgs({ systemPrompt: "p", maxTurns: 3, outputSchema: {} }, { oneShot: false });
    expect(args).toEqual(["--append-system-prompt", "p"]);
  });

  it("adds nothing for an empty config", () => {
    expect(claudeConfigArgs({}, { oneShot: true })).toEqual([]);
  });
});
