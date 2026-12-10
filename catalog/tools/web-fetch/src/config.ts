import { randomUUID } from "node:crypto";

/**
 * Central configuration. All limits are deliberately conservative because this
 * container fetches attacker-controlled page content (same discipline as
 * catalog/tools/recipe-scraper/src/config.ts).
 */
export interface AppConfig {
  /** Max bytes accepted when downloading a page. */
  maxBytes: number;
  /** Max characters of extracted text included in the rendered output. */
  maxChars: number;
  /** Timeout for guarded HTTP fetches. */
  fetchTimeoutMs: number;
  /** Max redirects followed by guarded fetches. */
  maxRedirects: number;
  userAgent: string;
  /** Message-passing transport for events (see ../../docs/messaging.md and src/messaging/index.ts). */
  transport: "stdout" | "events" | "file" | "callback";
  /** Correlation id for this tool call; generated if not provided. */
  jobId: string;
  /** File path for the `file` transport (NDJSON, append-only). */
  eventsPath: string;
  /**
   * HTTP callback endpoint for the `callback` transport. MUST be supplied by
   * the trusted parent orchestrator, never derived from fetched content.
   */
  callbackUrl: string | undefined;
  /** Optional shared secret; enables HMAC-SHA256 signing of callback bodies. */
  callbackSecret: string | undefined;
  /**
   * Allowlist of hosts the callback may target. Deliberately distinct from the
   * SSRF url-guard: a callback legitimately targets private/cluster addresses.
   */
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

// The `AKTIS_*` messaging env vars below are the contract core-controller's
// Job builder injects into every ToolRun Job (`buildRunJob`,
// orchestrator/controllers/core-controller/internal/controller/run_job.go;
// docs/messaging.md). Read them under exactly these names, or result
// delivery silently falls back to stdout.
export const config: AppConfig = {
  maxBytes: num(process.env.WEB_FETCH_MAX_BYTES, 10 * 1024 * 1024),
  maxChars: num(process.env.WEB_FETCH_MAX_CHARS, 20_000),
  fetchTimeoutMs: num(process.env.WEB_FETCH_TIMEOUT_MS, 15_000),
  maxRedirects: num(process.env.WEB_FETCH_MAX_REDIRECTS, 5),
  userAgent:
    process.env.WEB_FETCH_USER_AGENT ??
    "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36",
  transport: transport(process.env.AKTIS_TRANSPORT),
  jobId: process.env.AKTIS_JOB_ID ?? randomUUID(),
  eventsPath: process.env.AKTIS_EVENTS_PATH ?? "/tmp/web-fetch-events.ndjson",
  callbackUrl: process.env.AKTIS_CALLBACK_URL,
  callbackSecret: process.env.AKTIS_CALLBACK_SECRET,
  callbackAllowedHosts: list(process.env.AKTIS_CALLBACK_ALLOWED_HOSTS),
  callbackMaxRetries: num(process.env.AKTIS_CALLBACK_MAX_RETRIES, 3),
};
