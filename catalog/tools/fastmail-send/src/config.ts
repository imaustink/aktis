import { randomUUID } from "node:crypto";

export const DEFAULT_SESSION_URL = "https://api.fastmail.com/jmap/session";

/**
 * Central configuration. The JMAP session URL is deliberately fixed via env
 * (set by the chart), never derived from tool args/caller/LLM input -- the
 * same "trusted config, untrusted input" discipline glyph applies to
 * GLYPH_BASE_URL.
 *
 * The `RECIPE_*` names below are NOT a copy/paste mistake -- they are the
 * fixed messaging-contract env var names the core-controller injects into
 * every ToolRun-launched Job's container regardless of the tool's own name
 * (see catalog/tools/glyph/src/config.ts).
 */
export interface AppConfig {
  /** JMAP session resource. Default {@link DEFAULT_SESSION_URL}. */
  sessionUrl: string;
  /**
   * The CALLING user's own OAuth-delegated Fastmail access token, injected
   * per-invocation via `ToolRunSpec.secretEnv` when this Tool declares
   * `identityProviders: [fastmail]`. There is no shared-credential fallback.
   */
  token: string;
  /**
   * Extra hosts (lower-case `host` or `host:port`) the session's `apiUrl` may
   * point at. Empty by default: the apiUrl must share the session URL's origin.
   */
  allowedApiHosts: string[];
  /** Timeout for a single JMAP HTTP request. */
  fetchTimeoutMs: number;
  /** Message-passing transport for events (see docs/messaging.md). */
  transport: "stdout" | "events" | "file" | "callback";
  /** Correlation id for this tool call; generated if not provided. */
  jobId: string;
  /** File path for the `file` transport (NDJSON, append-only). */
  eventsPath: string;
  /** HTTP callback endpoint for the `callback` transport (trusted parent only). */
  callbackUrl: string | undefined;
  /** Optional shared secret; enables HMAC-SHA256 signing of callback bodies. */
  callbackSecret: string | undefined;
  /** Allowlist of hosts the callback may target. */
  callbackAllowedHosts: string[];
  /** Delivery retry attempts for the callback transport. */
  callbackMaxRetries: number;
}

function num(raw: string | undefined, fallback: number): number {
  if (raw === undefined) return fallback;
  const n = Number(raw);
  return Number.isFinite(n) && n > 0 ? n : fallback;
}

function list(raw: string | undefined): string[] {
  if (!raw) return [];
  return raw
    .split(",")
    .map((s) => s.trim().toLowerCase())
    .filter(Boolean);
}

function transport(raw: string | undefined): AppConfig["transport"] {
  switch (raw) {
    case "events":
    case "file":
    case "callback":
      return raw;
    default:
      return "stdout";
  }
}

export const config: AppConfig = {
  sessionUrl: process.env.FASTMAIL_SESSION_URL || DEFAULT_SESSION_URL,
  token: process.env.FASTMAIL_TOKEN ?? "",
  allowedApiHosts: list(process.env.FASTMAIL_ALLOWED_API_HOSTS),
  fetchTimeoutMs: num(process.env.FASTMAIL_FETCH_TIMEOUT_MS, 30_000),
  transport: transport(process.env.RECIPE_TRANSPORT),
  jobId: process.env.RECIPE_JOB_ID ?? randomUUID(),
  eventsPath: process.env.RECIPE_EVENTS_PATH ?? "/tmp/fastmail-send-tool-events.ndjson",
  callbackUrl: process.env.RECIPE_CALLBACK_URL,
  callbackSecret: process.env.RECIPE_CALLBACK_SECRET,
  callbackAllowedHosts: list(process.env.RECIPE_CALLBACK_ALLOWED_HOSTS),
  callbackMaxRetries: num(process.env.RECIPE_CALLBACK_MAX_RETRIES, 3),
};
