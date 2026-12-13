import { randomUUID } from "node:crypto";
import { normalizePem } from "@aktis/github-app-auth";

/**
 * Central configuration. Kept deliberately narrow: this container's only
 * job is to run one allowlisted `gh` CLI invocation, authenticated as
 * whatever `GITHUB_TOKEN` its ToolRun's secretEnv supplied, and report the
 * result -- no model/formatting knobs here (contrast recipe-scraper).
 *
 * The `AKTIS_*` messaging env vars below are the contract core-controller's
 * Job builder injects into every ToolRun Job (`buildRunJob`,
 * orchestrator/controllers/core-controller/internal/controller/run_job.go;
 * docs/messaging.md). Read them under exactly these names, or result
 * delivery silently falls back to stdout.
 */
export interface AppConfig {
  /**
   * `TOOL_READ_ONLY=true` (set from `ToolRun.spec.readOnly`, ADR 0048): only
   * read-only `gh` subcommands may run. Only the exact string "true" enables it.
   */
  readOnly: boolean;
  /** Message-passing transport for events (see docs/messaging.md). */
  transport: "stdout" | "events" | "file" | "callback";
  /** Correlation id for this tool call; generated if not provided. */
  jobId: string;
  /** File path for the `file` transport (NDJSON, append-only). */
  eventsPath: string;
  /**
   * HTTP callback endpoint for the `callback` transport. MUST be supplied by
   * the trusted parent orchestrator/controller, never derived from tool input.
   */
  callbackUrl: string | undefined;
  /** Optional shared secret; enables HMAC-SHA256 signing of callback bodies. */
  callbackSecret: string | undefined;
  /** Allowlist of hosts the callback may target. */
  callbackAllowedHosts: string[];
  /** Delivery retry attempts for the callback transport. */
  callbackMaxRetries: number;
  /**
   * The GitHub token `gh` authenticates with -- normally the CALLING user's
   * own delegated OAuth token, injected per-invocation via
   * `ToolRunSpec.secretEnv` by agent-orchestrator's identity-link gateway
   * client (ADR 0022/0027), never a shared bot credential baked into this
   * Tool's image/template. Falls back to `GH_TOKEN` for parity with `gh`'s
   * own env var precedence (both are set by this tool's own subprocess
   * wrapper regardless of which one the caller supplied -- see github.ts).
   */
  githubToken: string;
  /**
   * Optional GitHub App installation-token auth (ADR 0018), the alternative
   * to a static `GITHUB_TOKEN` PAT for the shared-credential case: when all
   * three are set, this container mints a short-lived installation token per
   * invocation and `GITHUB_TOKEN` is neither needed nor read. A partial set
   * is rejected rather than silently falling back to the PAT -- see
   * `resolveGithubToken` in @aktis/github-app-auth.
   *
   * Orthogonal to identity linking: when the orchestrator injects the calling
   * user's own delegated token via `ToolRunSpec.secretEnv`, that arrives as
   * `GITHUB_TOKEN` and takes precedence over these (see resolveToolToken in
   * ./github.ts) -- a per-user token is strictly more specific than the
   * shared App installation.
   */
  githubAppId: string;
  githubAppPrivateKey: string;
  githubAppInstallationId: string;
  /** GitHub REST API base, only used to mint App installation tokens. */
  githubApiUrl: string;
  /** Fixed GitHub API host `gh` is configured to talk to -- see github.ts. Not caller-controlled. */
  githubHost: string;
  /** Bound on how long a single `gh` invocation may run. */
  ghTimeoutMs: number;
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
  readOnly: process.env.TOOL_READ_ONLY === "true",
  transport: transport(process.env.AKTIS_TRANSPORT),
  jobId: process.env.AKTIS_JOB_ID ?? randomUUID(),
  eventsPath: process.env.AKTIS_EVENTS_PATH ?? "/tmp/github-tool-events.ndjson",
  callbackUrl: process.env.AKTIS_CALLBACK_URL,
  callbackSecret: process.env.AKTIS_CALLBACK_SECRET,
  callbackAllowedHosts: list(process.env.AKTIS_CALLBACK_ALLOWED_HOSTS),
  callbackMaxRetries: num(process.env.AKTIS_CALLBACK_MAX_RETRIES, 3),
  githubToken: process.env.GITHUB_TOKEN ?? process.env.GH_TOKEN ?? "",
  githubAppId: process.env.GITHUB_APP_ID ?? "",
  githubAppPrivateKey: normalizePem(process.env.GITHUB_APP_PRIVATE_KEY),
  githubAppInstallationId: process.env.GITHUB_APP_INSTALLATION_ID ?? "",
  githubApiUrl: process.env.GITHUB_API_URL ?? "https://api.github.com",
  githubHost: process.env.GH_HOST ?? "github.com",
  ghTimeoutMs: num(process.env.GITHUB_TOOL_TIMEOUT_MS, 30_000),
};
