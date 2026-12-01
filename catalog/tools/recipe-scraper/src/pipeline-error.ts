import { PageUnavailableError, SiteBlockedError } from "./extractors/page-status.js";
import type { ErrorCode } from "./schema.js";
import { clip } from "./security/redact.js";
import { UrlGuardError } from "./security/url-guard.js";

/** Process exit codes, so the parent agent can branch on failure class. */
export const EXIT = {
  usage: 2,
  blockedUrl: 3,
  extraction: 4,
  formatting: 5,
  siteBlocked: 6,
  general: 1,
} as const;

/**
 * A failure classified for both the process exit code and the structured
 * `failed` event. Thrown by {@link fail} and handled centrally in index.ts's
 * `main` so the event stream is always closed cleanly before the process exits.
 */
export class PipelineError extends Error {
  constructor(
    readonly code: ErrorCode,
    readonly exitCode: number,
    message: string,
  ) {
    super(message);
  }
}

export function fail(code: ErrorCode, exitCode: number, message: string): never {
  throw new PipelineError(code, exitCode, clip(message, 2000));
}

export function toPipelineError(err: unknown): {
  code: ErrorCode;
  exitCode: number;
  message: string;
} {
  if (err instanceof PipelineError) {
    return { code: err.code, exitCode: err.exitCode, message: err.message };
  }
  if (err instanceof SiteBlockedError) {
    // Worded for the person in the chat: the skill relays it, and pasting
    // the recipe is what works when a site refuses automated access.
    return {
      code: "site_blocked",
      exitCode: EXIT.siteBlocked,
      message: clip(
        `${err.host} blocked automated access to this page (${err.detail}), so the recipe could not be read. ` +
          `Open the page in a browser and paste the recipe text instead.`,
        2000,
      ),
    };
  }
  if (err instanceof PageUnavailableError) {
    return {
      code: "extraction",
      exitCode: EXIT.extraction,
      message: clip(`The page could not be loaded: ${err.host} answered with HTTP ${err.status}.`, 2000),
    };
  }
  if (err instanceof UrlGuardError) {
    return {
      code: "blocked_url",
      exitCode: EXIT.blockedUrl,
      message: clip(`Blocked URL: ${err.message}`, 2000),
    };
  }
  return {
    code: "general",
    exitCode: EXIT.general,
    message: clip(`Unexpected error: ${(err as Error).message}`, 2000),
  };
}
