import { deniedCommandPrefixes } from "@aktis/swe";

/** The MCP server name the run's tools are served under (opencode names them `aktis_<tool>`). */
export const MCP_SERVER_NAME = "aktis";

/** The opencode bash permission glob for a shell-command prefix. */
export function bashDenyGlob(prefix: string): string {
  return `${prefix}*`;
}

/**
 * Every other opencode permission category, set to "allow": `opencode serve`
 * has no `--auto` flag, so non-interactivity has to come entirely from
 * config. `bash` keeps its own glob-keyed deny rules (buildOpencodeConfig).
 * `question` is denied: nothing answers opencode's own question tool in a
 * headless pod, so a task run's questions go through the MCP shim's
 * `ask_user` tool instead, and an SWE run asks none.
 */
const OTHER_CATEGORIES: Record<string, string> = {
  read: "allow",
  edit: "allow",
  glob: "allow",
  grep: "allow",
  list: "allow",
  task: "allow",
  external_directory: "allow",
  lsp: "allow",
  skill: "allow",
  todowrite: "allow",
  question: "deny",
  webfetch: "allow",
  websearch: "allow",
};

export interface OpencodeConfigOptions {
  /** `provider/model`, from `session.model`; absent means opencode's default. */
  model?: string;
  /** Base URL for the model's provider (`session.model.endpoint`). */
  providerEndpoint?: { provider: string; baseURL: string };
  /** Layer on the read-only deny set: no push, no PR create/merge/edit. */
  readOnly?: boolean;
  /** The run's local MCP shim (streamable HTTP), when it serves any tools. */
  mcpUrl?: string;
  /** Absolute paths of instruction files added to opencode's system prompt (the template's system prompt). */
  instructions?: string[];
  /** `session.maxIterations`: a step cap on the `build` agent the run uses. */
  steps?: number;
  /**
   * Turn on opencode's AI SDK spans (`experimental.openTelemetry`, docs/adr/
   * 0050 §3c). Only for a run cleared for content: the AI SDK's defaults put
   * every prompt and response on the span.
   */
  aiSdkSpans?: boolean;
}

/**
 * Builds the opencode.json (https://opencode.ai/config.json) written to
 * `$XDG_CONFIG_HOME/opencode/opencode.json` before `opencode serve` starts,
 * from the run's config (ADR 0065 §3):
 *
 * - `model` from `session.model`, and the provider's `baseURL` for an endpoint;
 * - `mcp.aktis`: the MCP shim as a remote (streamable HTTP) server, no OAuth;
 * - `instructions`: the template's system prompt, as a file, added to
 *   opencode's own rather than replacing it;
 * - `agent.build.steps`: the turn cap;
 * - `permission`: everything allowed except the shared guardrails
 *   (@aktis/swe) as bash deny globs, which opencode enforces even with no one
 *   to ask (last match wins, so the denies follow the `*` allow).
 */
export function buildOpencodeConfig(opts: OpencodeConfigOptions): object {
  const bash: Record<string, string> = { "*": "allow" };
  for (const prefix of deniedCommandPrefixes(opts.readOnly === true)) bash[bashDenyGlob(prefix)] = "deny";
  return {
    $schema: "https://opencode.ai/config.json",
    ...(opts.model ? { model: opts.model } : {}),
    ...(opts.providerEndpoint
      ? { provider: { [opts.providerEndpoint.provider]: { options: { baseURL: opts.providerEndpoint.baseURL } } } }
      : {}),
    ...(opts.instructions?.length ? { instructions: opts.instructions } : {}),
    ...(opts.mcpUrl ? { mcp: { [MCP_SERVER_NAME]: { type: "remote", url: opts.mcpUrl, enabled: true, oauth: false } } } : {}),
    ...(opts.steps && opts.steps > 0 ? { agent: { build: { steps: opts.steps } } } : {}),
    permission: { ...OTHER_CATEGORIES, bash },
    ...(opts.aiSdkSpans ? { experimental: { openTelemetry: true } } : {}),
  };
}

/** opencode's `provider/model` id for a run's model, or undefined for opencode's default. */
export function opencodeModelId(model: { provider?: string; model: string } | undefined): string | undefined {
  if (!model?.model) return undefined;
  return model.provider && !model.model.includes("/") ? `${model.provider}/${model.model}` : model.model;
}
