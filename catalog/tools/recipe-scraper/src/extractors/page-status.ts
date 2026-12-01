/**
 * Recognizes a page that isn't the page the user linked: a bot check (the
 * site refused automated access) or an HTTP error page.
 *
 * Without this, a site's "Verifying your browser…" page went to the recipe
 * formatter like any other text, the formatter correctly said it wasn't a
 * recipe, and the user was told "no recognizable recipe" with no hint that
 * pasting the recipe would work. Detection only: nothing here tries to get
 * past a bot check.
 */

/** The site answered with a bot check instead of the page. */
export class SiteBlockedError extends Error {
  constructor(
    readonly host: string,
    readonly detail: string,
  ) {
    super(`${host} refused automated access (${detail})`);
  }
}

/** The site answered with an HTTP error instead of the page. */
export class PageUnavailableError extends Error {
  constructor(
    readonly host: string,
    readonly status: number,
  ) {
    super(`${host} answered with HTTP ${status}`);
  }
}

export interface LoadedPage {
  /** The main document's HTTP status; null when the browser reported none. */
  status: number | null;
  /** Response headers, lower-cased names (Playwright's `response.headers()`). */
  headers: Record<string, string>;
  title: string;
  html: string;
}

/** Titles of well-known interstitials, matched case-insensitively at the start. */
const CHALLENGE_TITLES = [
  /^just a moment/i,
  /^verifying your browser/i,
  /^attention required/i,
  /^please verify you are a human/i,
  /^are you a robot/i,
  /^access denied/i,
  /^pardon our interruption/i,
];

/** Markers a vendor's challenge page embeds, with the vendor's name. */
const CHALLENGE_MARKERS: [RegExp, string][] = [
  [/\/cdn-cgi\/challenge-platform\/|cf_chl_|cf-chl-/, "Cloudflare bot check"],
  [/captcha-delivery\.com|datadome/i, "DataDome bot check"],
  [/_Incapsula_Resource|incapsula/i, "Imperva bot check"],
  [/px-captcha|perimeterx/i, "PerimeterX bot check"],
  [/akamai-bot-manager|_abck/i, "Akamai bot check"],
];

/** Statuses a bot check answers with. */
const CHALLENGE_STATUSES = new Set([401, 403, 429, 503]);

/**
 * Why `page` is a bot check, or null when it isn't one. Needs positive
 * evidence: Cloudflare's own `cf-mitigated: challenge` header, or a
 * challenge-status response that also looks like a challenge page. An
 * ordinary page that merely mentions a vendor is never flagged.
 */
export function detectBotCheck(page: LoadedPage): string | null {
  if ((page.headers["cf-mitigated"] ?? "").toLowerCase() === "challenge") {
    return page.status ? `Cloudflare bot check, HTTP ${page.status}` : "Cloudflare bot check";
  }
  if (page.status === null || !CHALLENGE_STATUSES.has(page.status)) return null;
  for (const [marker, vendor] of CHALLENGE_MARKERS) {
    if (marker.test(page.html)) return `${vendor}, HTTP ${page.status}`;
  }
  if (CHALLENGE_TITLES.some((t) => t.test(page.title.trim()))) {
    return `bot check, HTTP ${page.status}`;
  }
  return null;
}

/**
 * Throws when the loaded page isn't the linked page: a bot check
 * ({@link SiteBlockedError}) or any other HTTP error ({@link PageUnavailableError}).
 */
export function assertPageUsable(host: string, page: LoadedPage): void {
  const botCheck = detectBotCheck(page);
  if (botCheck) throw new SiteBlockedError(host, botCheck);
  if (page.status !== null && page.status >= 400) throw new PageUnavailableError(host, page.status);
}
