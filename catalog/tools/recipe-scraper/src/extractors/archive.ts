import { config } from "../config.js";
import { downloadBytes, guardedFetch } from "../util/download.js";
import type { Extraction } from "../types.js";
import { readableText } from "./readable.js";

/**
 * Fallback for a page whose site refused us with a bot check: read the
 * Internet Archive's (Wayback Machine's) most recent copy instead.
 *
 * This doesn't try to get past the bot check. It reads a public archive's
 * copy, and says so in the result's warnings and provenance, because the
 * live page may have changed since the snapshot.
 */

const CDX_ENDPOINT = "https://web.archive.org/cdx/search/cdx";
/** Cap on an archived page's HTML; recipe pages are well under 1 MB. */
const MAX_ARCHIVED_HTML_BYTES = 5 * 1024 * 1024;

export interface Snapshot {
  /** Wayback timestamp, YYYYMMDDhhmmss (UTC). */
  timestamp: string;
  /** The URL as the archive captured it. */
  original: string;
}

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

/**
 * The snapshot in a CDX JSON answer (`[["timestamp","original"], [ts, url]]`),
 * or null when there is none or the answer is malformed. The answer is
 * external input: a capture must be a well-formed timestamp and an http(s)
 * URL on the host we asked about.
 */
export function parseCdx(body: unknown, requested: URL): Snapshot | null {
  if (!Array.isArray(body) || body.length < 2) return null;
  const row = body[body.length - 1];
  if (!Array.isArray(row) || row.length < 2) return null;
  const [timestamp, original] = row;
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

/**
 * Text of the most recent archived copy of `url`, or null when the archive
 * has none or can't be reached. Never throws: the caller falls back to
 * reporting the original bot check.
 *
 * The whole fallback (index lookup and snapshot download, bodies included)
 * shares one deadline, `timeoutMs`. Per-request timeouts stop once headers
 * arrive, and web.archive.org can be slow to send a body; without this a
 * stalled body would end the job with the engine's timeout instead of the
 * site_blocked "paste the recipe" message.
 */
export async function extractArchived(
  url: URL,
  blockedDetail: string,
  { timeoutMs = config.fetchTimeoutMs }: { timeoutMs?: number } = {},
): Promise<Extraction | null> {
  const deadline = new AbortController();
  const timer = setTimeout(() => deadline.abort(), timeoutMs);
  const { signal } = deadline;
  try {
    const res = await guardedFetch(cdxQueryUrl(url), { signal });
    if (!res.ok) return null;
    const snapshot = parseCdx(await res.json(), url);
    if (!snapshot) return null;

    const archiveUrl = snapshotUrl(snapshot);
    const { bytes, contentType } = await downloadBytes(archiveUrl, MAX_ARCHIVED_HTML_BYTES, { signal });
    if (contentType && contentType !== "text/html") return null;

    const { text, title, readabilityUsed } = readableText(bytes.toString("utf8"), snapshot.original);
    if (!text) return null;

    const date = snapshotDate(snapshot.timestamp);
    const warnings = [
      `${url.host} blocked automated access, so this was read from the Internet Archive's copy ` +
        `of the page from ${date}. The live page may have changed since.`,
    ];
    if (!readabilityUsed) warnings.push("Readability found no main content; used raw body text");

    return {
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
    };
  } catch {
    return null;
  } finally {
    clearTimeout(timer);
    // Release anything still reading (e.g. a body we stopped consuming).
    deadline.abort();
  }
}
