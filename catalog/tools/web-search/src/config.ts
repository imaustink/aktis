import { randomUUID } from "node:crypto";

/**
 * Central configuration. The SearXNG target (base URL) is deliberately fixed
 * via env vars, never derived from tool args/caller/LLM input -- same
 * "trusted config, untrusted input" discipline as recipe-publisher's Mealie
 * base URL handling.
 */
export interface AppConfig {
  /** Base URL of the in-cluster SearXNG instance, e.g. http://agent-controller-searxng:8080 (no trailing slash). */
  searxngBaseUrl: string;
  /** Timeout for SearXNG API requests. */
  fetchTimeoutMs: number;
  /** Max number of results to include in the rendered output. */
  maxResults: number;
  /** Message-passing transport for events (see ../../docs/messaging.md and src/messaging/index.ts). */
  transport: "stdout" | "events" | "file" | "callback";
  /** Correlation id for this tool call; generated if not provided. */
  jobId: string;
  /** File path for the `file` transport (NDJSON, append-only). */
  eventsPath: string;
  /**
   * HTTP callback endpoint for the `callback` transport. MUST be supplied by
   * the trusted parent orchestrator, never derived from tool input.
   */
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

/** Strips a single trailing slash so URL-joining is consistent regardless of how the operator entered it. */
function trimTrailingSlash(url: string): string {
  return url.endsWith("/") ? url.slice(0, -1) : url;
}

// The `AKTIS_*` messaging env vars below are the contract core-controller's
// Job builder injects into every ToolRun Job (`buildRunJob`,
// orchestrator/controllers/core-controller/internal/controller/run_job.go;
// docs/messaging.md). Read them under exactly these names, or result
// delivery silently falls back to stdout.
export const config: AppConfig = {
  searxngBaseUrl: trimTrailingSlash(process.env.SEARXNG_BASE_URL ?? ""),
  fetchTimeoutMs: num(process.env.WEB_SEARCH_FETCH_TIMEOUT_MS, 15_000),
  maxResults: num(process.env.WEB_SEARCH_MAX_RESULTS, 10),
  transport: transport(process.env.AKTIS_TRANSPORT),
  jobId: process.env.AKTIS_JOB_ID ?? randomUUID(),
  eventsPath: process.env.AKTIS_EVENTS_PATH ?? "/tmp/web-search-events.ndjson",
  callbackUrl: process.env.AKTIS_CALLBACK_URL,
  callbackSecret: process.env.AKTIS_CALLBACK_SECRET,
  callbackAllowedHosts: list(process.env.AKTIS_CALLBACK_ALLOWED_HOSTS),
  callbackMaxRetries: num(process.env.AKTIS_CALLBACK_MAX_RETRIES, 3),
};
