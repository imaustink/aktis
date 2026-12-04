import { config } from "../config.js";
import { downloadBytes, guardedFetch } from "../util/download.js";
import type { Extraction } from "../types.js";
import { readableText } from "./readable.js";

/**
 * Fallback for a page whose site refused us with a bot check: read the
 * Internet Archive's (Wayback Machine's) most recent good copy instead.
 *
 * This doesn't try to get past the bot check. It reads a public archive's
 * copy, and says so in the result's warnings and provenance, because the
 * live page may have changed since the snapshot.
 *
 * The archive is a best-effort dependency that is often slow or briefly
 * unavailable, so the snapshot is looked up two ways (the CDX index, then the
 * availability API on a different host), transient errors get one retry, and
 * every failure says why. A fallback that silently returned "nothing" left the
 * user with only the bot-check message and nobody able to tell why the
 * archive didn't help.
 */

const CDX_ENDPOINT = "https://web.archive.org/cdx/search/cdx";
const AVAILABILITY_ENDPOINT = "https://archive.org/wayback/available";
/** Cap on an archived page's HTML; recipe pages are well under 1 MB. */
const MAX_ARCHIVED_HTML_BYTES = 5 * 1024 * 1024;
/** Pause before retrying a transient archive error. */
const RETRY_DELAY_MS = 1_000;

export interface Snapshot {
  /** Wayback timestamp, YYYYMMDDhhmmss (UTC). */
  timestamp: string;
  /** The URL as the archive captured it. */
  original: string;
}

/** The archived copy, or why there is none. */
export type ArchiveResult = { extraction: Extraction } | { reason: string };

/** The CDX query for the most recent successful HTML capture of `url`. */
export function cdxQueryUrl(url: URL): string {
  const q = new URLSearchParams({
    url: url.toString(),
    output: "json",
    fl: "timestamp,original",
    limit: "-1", // the last row, i.e. the most recent capture
  });
  q.append("filter", "statuscode:200");
  q.append("filter", "mimetype:text/html");
  return `${CDX_ENDPOINT}?${q.toString()}`;
}

/** The availability API query for the closest good capture of `url`. */
export function availabilityQueryUrl(url: URL): string {
  return `${AVAILABILITY_ENDPOINT}?${new URLSearchParams({ url: url.toString() }).toString()}`;
}

/**
 * A capture the archive reported, checked as the external input it is: a
 * well-formed timestamp and an http(s) URL on the host we asked about.
 */
function checkedSnapshot(timestamp: unknown, original: unknown, requested: URL): Snapshot | null {
  if (typeof timestamp !== "string" || !/^\d{14}$/.test(timestamp)) return null;
  if (typeof original !== "string") return null;
  let captured: URL;
  try {
    captured = new URL(original);
  } catch {
    return null;
  }
  if (captured.protocol !== "http:" && captured.protocol !== "https:") return null;
  if (captured.hostname.replace(/^www\./, "") !== requested.hostname.replace(/^www\./, "")) {
    return null;
  }
  return { timestamp, original: captured.toString() };
}

/**
 * The snapshot in a CDX JSON answer (`[["timestamp","original"], [ts, url]]`),
 * or null when there is none or the answer is malformed.
 */
export function parseCdx(body: unknown, requested: URL): Snapshot | null {
  if (!Array.isArray(body) || body.length < 2) return null;
  const row = body[body.length - 1];
  if (!Array.isArray(row) || row.length < 2) return null;
  return checkedSnapshot(row[0], row[1], requested);
}

/**
 * The snapshot in an availability API answer
 * (`{archived_snapshots: {closest: {status, available, url, timestamp}}}`),
 * or null when there is no good capture or the answer is malformed. The
 * captured URL is the part of the snapshot URL after `/web/<timestamp>/`.
 */
export function parseAvailability(body: unknown, requested: URL): Snapshot | null {
  const closest = (body as { archived_snapshots?: { closest?: Record<string, unknown> } } | null)
    ?.archived_snapshots?.closest;
  if (!closest || closest.available !== true || closest.status !== "200") return null;
  const { timestamp, url } = closest;
  if (typeof timestamp !== "string" || typeof url !== "string") return null;
  const marker = `/web/${timestamp}/`;
  const at = url.indexOf(marker);
  if (at < 0) return null;
  return checkedSnapshot(timestamp, url.slice(at + marker.length), requested);
}

/**
 * The snapshot's raw archived HTML. `id_` asks for the page exactly as
 * captured, without the archive's toolbar or rewritten links.
 */
export function snapshotUrl(snapshot: Snapshot): string {
  return `https://web.archive.org/web/${snapshot.timestamp}id_/${snapshot.original}`;
}

/** A Wayback timestamp as an ISO date, e.g. 20251204180318 → 2025-12-04. */
export function snapshotDate(timestamp: string): string {
  return `${timestamp.slice(0, 4)}-${timestamp.slice(4, 6)}-${timestamp.slice(6, 8)}`;
}

/** A failed archive request, worded for the reason string. */
class ArchiveRequestError extends Error {
  constructor(
    message: string,
    /** Worth one more try: a network error, 429 or 5xx. */
    readonly transient: boolean,
  ) {
    super(message);
  }
}

/** Runs `attempt`, once more after a pause if it failed transiently. */
async function withRetry<T>(signal: AbortSignal, attempt: () => Promise<T>): Promise<T> {
  try {
    return await attempt();
  } catch (err) {
    if (signal.aborted || (err instanceof ArchiveRequestError && !err.transient)) throw err;
    await new Promise((resolve) => setTimeout(resolve, RETRY_DELAY_MS));
    signal.throwIfAborted();
    return attempt();
  }
}

/** GETs a JSON answer from an archive endpoint. */
async function fetchJson(url: string, signal: AbortSignal): Promise<unknown> {
  let res: Response;
  try {
    res = await guardedFetch(url, { signal, headers: { accept: "application/json" } });
  } catch (err) {
    if (signal.aborted) throw err;
    throw new ArchiveRequestError(`unreachable (${(err as Error).message})`, true);
  }
  if (!res.ok) {
    throw new ArchiveRequestError(`HTTP ${res.status}`, res.status === 429 || res.status >= 500);
  }
  try {
    return await res.json();
  } catch (err) {
    if (signal.aborted) throw err;
    throw new ArchiveRequestError("answered with something other than JSON", false);
  }
}

/**
 * The most recent good snapshot of `url`, trying the CDX index first and the
 * availability API when the index fails or finds nothing. `reasons` collects
 * what went wrong along the way.
 */
async function findSnapshot(url: URL, signal: AbortSignal, reasons: string[]): Promise<Snapshot | null> {
  const lookups: [string, () => Promise<Snapshot | null>][] = [
    ["archive index", async () => parseCdx(await fetchJson(cdxQueryUrl(url), signal), url)],
    [
      "availability API",
      async () => parseAvailability(await fetchJson(availabilityQueryUrl(url), signal), url),
    ],
  ];
  for (const [name, lookup] of lookups) {
    try {
      const snapshot = await withRetry(signal, lookup);
      if (snapshot) return snapshot;
      reasons.push(`${name}: no successful capture of this page`);
    } catch (err) {
      // On the deadline the caller reports the timeout itself.
      if (signal.aborted) return null;
      reasons.push(`${name}: ${(err as Error).message}`);
    }
  }
  return null;
}

/**
 * Text of the most recent good archived copy of `url`, or the reason there is
 * none. Never throws: the caller falls back to reporting the original bot
 * check, with the reason attached.
 *
 * The whole fallback (lookups, retries and snapshot download, bodies
 * included) shares one deadline, `timeoutMs`. Per-request timeouts stop once
 * headers arrive, and web.archive.org can be slow to send a body; without
 * this a stalled body would end the job with the engine's timeout instead of
 * the site_blocked "paste the recipe" message.
 */
export async function extractArchived(
  url: URL,
  blockedDetail: string,
  { timeoutMs = config.archiveTimeoutMs }: { timeoutMs?: number } = {},
): Promise<ArchiveResult> {
  const deadline = new AbortController();
  const timer = setTimeout(() => deadline.abort(), timeoutMs);
  const { signal } = deadline;
  const reasons: string[] = [];
  const timedOut = () => `timed out after ${Math.round(timeoutMs / 1000)}s`;
  try {
    const snapshot = await findSnapshot(url, signal, reasons);
    if (signal.aborted) return { reason: [...reasons, timedOut()].join("; ") };
    if (!snapshot) return { reason: reasons.join("; ") };

    const archiveUrl = snapshotUrl(snapshot);
    let download;
    try {
      download = await withRetry(signal, () =>
        downloadBytes(archiveUrl, MAX_ARCHIVED_HTML_BYTES, { signal }),
      );
    } catch (err) {
      const why = signal.aborted ? timedOut() : (err as Error).message;
      return { reason: `archived copy from ${snapshotDate(snapshot.timestamp)}: ${why}` };
    }
    const { bytes, contentType } = download;
    if (contentType && contentType !== "text/html") {
      return { reason: `archived copy is ${contentType}, not a web page` };
    }

    const { text, title, readabilityUsed } = readableText(bytes.toString("utf8"), snapshot.original);
    if (!text) return { reason: "archived copy has no readable text" };

    const date = snapshotDate(snapshot.timestamp);
    const warnings = [
      `${url.host} blocked automated access, so this was read from the Internet Archive's copy ` +
        `of the page from ${date}. The live page may have changed since.`,
    ];
    if (!readabilityUsed) warnings.push("Readability found no main content; used raw body text");

    return {
      extraction: {
        text,
        title,
        sourceType: "web",
        provenance: {
          extractor: "wayback+readability",
          readabilityUsed,
          archiveUrl,
          archivedAt: date,
          liveSiteBlocked: blockedDetail,
        },
        warnings,
      },
    };
  } catch (err) {
    return { reason: signal.aborted ? timedOut() : `unexpected error: ${(err as Error).message}` };
  } finally {
    clearTimeout(timer);
    // Release anything still reading (e.g. a body we stopped consuming).
    deadline.abort();
  }
}
