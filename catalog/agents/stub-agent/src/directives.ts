/**
 * Directives an e2e spec writes into a turn (its goal, or a param the goal was
 * built from) to make the stub exercise one more part of runtime contract v2.
 * Absent any, the stub behaves exactly as before.
 *
 *   [stub-tool-call <tool> <json-args>]
 *       Calls <tool> through the MCP shim (`startToolServer`), i.e. an MCP
 *       client in this pod -> the shim -> a `tool_call` up-message -> the
 *       workflow's checks, approval and dispatch -> `tool_result`. The result
 *       is reported on a `tool <tool>: ok|error <text>` line.
 *
 *   [stub-fetch <https-url> [direct] [auth]]
 *       GETs <url> through the pod's egress proxy (HTTPS_PROXY, CONNECT), or
 *       straight to the host with `direct` (the NetworkPolicy should stop
 *       that). `auth` sends `Authorization: Bearer <placeholder>`, the way a
 *       runtime holding only a placeholder would. Reported on a
 *       `fetch <url>: <status> <body>` line, or `fetch <url>: error <message>`.
 *
 *   [stub-claude <https-url>]
 *       What the Claude CLI does with a Remote Control login: GETs <url>
 *       through the egress proxy with `Authorization: Bearer <accessToken>`,
 *       the access token read from the (placeholder) login file the controller
 *       put in CLAUDE_LOGIN_CREDENTIALS_JSON. A 401 fails the run with the
 *       code the claude-code runtime uses for a dead login,
 *       `claude_remote_auth_expired`; anything else is reported on a
 *       `claude <url>: <status> <body>` line.
 *
 * Kept free of network code so the parsing is unit-testable.
 */

export interface ToolCallDirective {
  tool: string;
  args: Record<string, unknown>;
}

export interface FetchDirective {
  url: string;
  direct: boolean;
  auth: boolean;
}

export interface ClaudeDirective {
  url: string;
}

const TOOL_CALL = /\[stub-tool-call\s+(\S+)\s+(\{.*?\})\s*\]/g;
const FETCH = /\[stub-fetch\s+(https:\/\/\S+?)((?:\s+(?:direct|auth))*)\s*\]/g;

/** Every `[stub-tool-call ...]` in `text`, in order; malformed JSON is skipped. */
export function parseToolCalls(text: string): ToolCallDirective[] {
  const out: ToolCallDirective[] = [];
  for (const m of text.matchAll(TOOL_CALL)) {
    try {
      const args = JSON.parse(m[2] as string) as unknown;
      if (args && typeof args === "object" && !Array.isArray(args)) {
        out.push({ tool: m[1] as string, args: args as Record<string, unknown> });
      }
    } catch {
      // Not JSON: not a directive.
    }
  }
  return out;
}

/** Every `[stub-fetch ...]` in `text`, in order. */
export function parseFetches(text: string): FetchDirective[] {
  return [...text.matchAll(FETCH)].map((m) => {
    const flags = (m[2] ?? "").trim().split(/\s+/);
    return { url: m[1] as string, direct: flags.includes("direct"), auth: flags.includes("auth") };
  });
}

const CLAUDE = /\[stub-claude\s+(https:\/\/\S+?)\s*\]/g;

/** Every `[stub-claude ...]` in `text`, in order. */
export function parseClaudeCalls(text: string): ClaudeDirective[] {
  return [...text.matchAll(CLAUDE)].map((m) => ({ url: m[1] as string }));
}

/**
 * The access token in a Claude CLI login file (`{"claudeAiOauth":{"accessToken":...}}`),
 * or "" when there is none.
 */
export function loginAccessToken(file: string | undefined): string {
  if (!file) return "";
  try {
    const parsed = JSON.parse(file) as { claudeAiOauth?: { accessToken?: unknown } };
    const token = parsed?.claudeAiOauth?.accessToken;
    return typeof token === "string" ? token : "";
  } catch {
    return "";
  }
}

/** One line, at most `max` characters: what a reply line may carry of a result. */
export function oneLine(text: string, max = 300): string {
  const flat = text.replace(/\s+/g, " ").trim();
  return flat.length > max ? `${flat.slice(0, max)}...` : flat;
}
