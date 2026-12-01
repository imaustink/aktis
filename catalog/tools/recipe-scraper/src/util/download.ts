import { config } from "../config.js";
import { assertUrlAllowed, UrlGuardError } from "../security/url-guard.js";

/**
 * User-Agent for plain HTTP fetches (images, audio) when `RECIPE_USER_AGENT`
 * is unset. No browser is involved here, so nothing can contradict it; it
 * only has to look like a browser, because some CDNs refuse Node's default.
 */
const FETCH_USER_AGENT =
  "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/149.0.0.0 Safari/537.36";

export interface GuardedFetchOptions {
  method?: "GET" | "HEAD";
  headers?: Record<string, string>;
  timeoutMs?: number;
  /**
   * Caller's abort signal. Unlike the per-request timeout (cleared once
   * headers arrive), it stays attached to the response, so aborting it also
   * cancels a body read that is still in progress.
   */
  signal?: AbortSignal;
}

/**
 * Fetch that re-validates the target against the SSRF guard on every redirect
 * hop. `redirect: "manual"` is essential: without it, `fetch` would silently
 * follow a redirect from a public host to an internal one.
 */
export async function guardedFetch(
  rawUrl: string,
  options: GuardedFetchOptions = {},
): Promise<Response> {
  const method = options.method ?? "GET";
  const timeoutMs = options.timeoutMs ?? config.fetchTimeoutMs;
  let current = rawUrl;

  for (let hop = 0; hop <= config.maxRedirects; hop++) {
    options.signal?.throwIfAborted();
    const safe = await assertUrlAllowed(current);
    const controller = new AbortController();
    const timer = setTimeout(() => controller.abort(), timeoutMs);
    let res: Response;
    try {
      res = await fetch(safe.url, {
        method,
        headers: { "user-agent": config.userAgent ?? FETCH_USER_AGENT, ...options.headers },
        redirect: "manual",
        signal: options.signal ? AbortSignal.any([controller.signal, options.signal]) : controller.signal,
      });
    } finally {
      clearTimeout(timer);
    }

    const isRedirect = res.status >= 300 && res.status < 400;
    const location = res.headers.get("location");
    if (isRedirect && location) {
      current = new URL(location, safe.url).toString();
      continue;
    }
    return res;
  }

  throw new UrlGuardError(`Exceeded ${config.maxRedirects} redirects`);
}

export interface DownloadResult {
  bytes: Buffer;
  contentType: string;
}

/**
 * Downloads a URL into memory, aborting as soon as the byte cap is exceeded so
 * a malicious server cannot exhaust memory with an unbounded body.
 */
export async function downloadBytes(
  rawUrl: string,
  maxBytes: number,
  options: { signal?: AbortSignal } = {},
): Promise<DownloadResult> {
  const res = await guardedFetch(rawUrl, { signal: options.signal });
  if (!res.ok) {
    throw new Error(`Download failed with HTTP ${res.status}`);
  }

  const declared = res.headers.get("content-length");
  if (declared && Number(declared) > maxBytes) {
    throw new Error(`Content-Length ${declared} exceeds cap ${maxBytes}`);
  }

  const contentType = (res.headers.get("content-type") ?? "").split(";")[0]!.trim();
  const body = res.body;
  if (!body) throw new Error("Response had no body");

  const reader = body.getReader();
  const chunks: Buffer[] = [];
  let total = 0;
  for (;;) {
    const { done, value } = await reader.read();
    if (done) break;
    if (value) {
      total += value.byteLength;
      if (total > maxBytes) {
        await reader.cancel();
        throw new Error(`Download exceeded cap of ${maxBytes} bytes`);
      }
      chunks.push(Buffer.from(value));
    }
  }

  return { bytes: Buffer.concat(chunks), contentType };
}
