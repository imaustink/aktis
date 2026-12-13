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

/** One line, at most `max` characters: what a reply line may carry of a result. */
export function oneLine(text: string, max = 300): string {
  const flat = text.replace(/\s+/g, " ").trim();
  return flat.length > max ? `${flat.slice(0, max)}...` : flat;
}
