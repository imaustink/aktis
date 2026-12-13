import { deniedCommandPrefixes } from "@aktis/swe";

/** The MCP server name the run's tools are served under; Claude Code calls them `mcp__aktis__<tool>`. */
export const MCP_SERVER_NAME = "aktis";

/** The Claude Code permission rule for a shell-command prefix. */
export function bashDenyRule(prefix: string): string {
  return `Bash(${prefix}:*)`;
}

/**
 * Builds the `--settings` JSON handed to `claude`. The run is headless with
 * nobody to answer a permission prompt, so `bypassPermissions` (also passed
 * as `--permission-mode`), with the shared guardrails (@aktis/swe) as
 * `permissions.deny` rules: an explicit deny is enforced regardless of the
 * permission mode, which is what makes them hold. A read-only run adds the
 * read-only set (no push, no PR create/merge/edit). The run's MCP tools are
 * allowed outright (`mcp__aktis`); the orchestrator checks every call.
 *
 * Remote Control (`--remote-control`) additionally needs
 * `skipDangerousModePermissionPrompt: true` in the ON-DISK
 * `~/.claude/settings.json`; `--settings` does not satisfy that check (see
 * claude-runner.ts's seedRemoteControlConfig).
 */
export function buildClaudeSettings(readOnly = false, opts: { mcp?: boolean } = {}): object {
  return {
    permissions: {
      defaultMode: "bypassPermissions",
      deny: deniedCommandPrefixes(readOnly).map(bashDenyRule),
      ...(opts.mcp ? { allow: [`mcp__${MCP_SERVER_NAME}`] } : {}),
    },
  };
}

/** The `--mcp-config` JSON pointing Claude Code at the run's local MCP shim (streamable HTTP). */
export function buildMcpConfig(url: string): object {
  return { mcpServers: { [MCP_SERVER_NAME]: { type: "http", url } } };
}

export interface ClaudeArgsInput {
  /** The local MCP shim's URL, when the run has tools to serve. */
  mcpUrl?: string;
  /** `session.systemPrompt`, appended to Claude Code's own. */
  systemPrompt?: string;
  /** `session.maxIterations`, as `--max-turns` (one-shot `-p` only). */
  maxTurns?: number;
  /** `session.outputSchema`, as `--json-schema` (one-shot `-p` only). */
  outputSchema?: Readonly<Record<string, unknown>>;
}

/**
 * The CLI arguments that configure a turn from the run's config (ADR 0065
 * §3): the MCP shim (`--mcp-config`, `--strict-mcp-config` so nothing else
 * in the image or repo adds servers), the template's system prompt
 * (`--append-system-prompt`), the turn cap and the output schema. The model
 * is passed separately (`--model`).
 */
export function claudeConfigArgs(input: ClaudeArgsInput, opts: { oneShot: boolean }): string[] {
  const args: string[] = [];
  if (input.mcpUrl) args.push("--mcp-config", JSON.stringify(buildMcpConfig(input.mcpUrl)), "--strict-mcp-config");
  if (input.systemPrompt) args.push("--append-system-prompt", input.systemPrompt);
  if (opts.oneShot && input.maxTurns && input.maxTurns > 0) args.push("--max-turns", String(input.maxTurns));
  if (opts.oneShot && input.outputSchema) args.push("--json-schema", JSON.stringify(input.outputSchema));
  return args;
}
