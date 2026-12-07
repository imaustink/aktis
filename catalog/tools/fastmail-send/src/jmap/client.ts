/**
 * A minimal JMAP (RFC 8620) client: fetch the session resource, then POST
 * method calls to its `apiUrl`. Every request carries the caller's Bearer
 * token, refuses redirects, has a timeout, and caps the response size.
 *
 * SSRF: the session URL is fixed operator config, but `apiUrl` comes back in
 * the session response. It is only followed when it has the session URL's own
 * origin, or its host is in the operator's explicit FASTMAIL_ALLOWED_API_HOSTS
 * allowlist -- and it must be https unless the session URL itself is http
 * (local fakes/tests).
 */

export const CAP_CORE = "urn:ietf:params:jmap:core";
export const CAP_MAIL = "urn:ietf:params:jmap:mail";
export const CAP_SUBMISSION = "urn:ietf:params:jmap:submission";

const MAX_RESPONSE_BYTES = 5 * 1024 * 1024;

/** Which failure class a JMAP problem belongs to; index.ts maps it to an ErrorCode. */
export type JmapErrorKind = "auth" | "jmap_error" | "transient";

export class JmapError extends Error {
  constructor(
    readonly kind: JmapErrorKind,
    message: string,
    readonly status?: number,
  ) {
    super(message);
  }
}

export interface JmapSession {
  apiUrl: string;
  username: string;
  capabilities: Record<string, unknown>;
  primaryAccounts: Record<string, string>;
}

/** One `[name, arguments, callId]` invocation (RFC 8620 §3.2). */
export type Invocation = [string, Record<string, unknown>, string];

export interface JmapClientConfig {
  sessionUrl: string;
  token: string;
  allowedApiHosts: string[];
  fetchTimeoutMs: number;
}

type FetchLike = typeof fetch;

export class JmapClient {
  constructor(
    private readonly cfg: JmapClientConfig,
    private readonly fetchImpl: FetchLike = fetch,
  ) {}

  async getSession(): Promise<JmapSession> {
    const body = await this.request("GET", this.cfg.sessionUrl, undefined, "session");
    const s = body as Partial<JmapSession> | null;
    if (
      !s ||
      typeof s.apiUrl !== "string" ||
      typeof s.username !== "string" ||
      typeof s.capabilities !== "object" ||
      s.capabilities === null ||
      typeof s.primaryAccounts !== "object" ||
      s.primaryAccounts === null
    ) {
      throw new JmapError("jmap_error", "Fastmail returned a malformed JMAP session object");
    }
    this.checkApiUrl(s.apiUrl);
    return s as JmapSession;
  }

  /** Throws unless `apiUrl` is safe to send the token to (see the file header). */
  checkApiUrl(apiUrl: string): void {
    let api: URL;
    let session: URL;
    try {
      api = new URL(apiUrl);
      session = new URL(this.cfg.sessionUrl);
    } catch {
      throw new JmapError("jmap_error", `JMAP session returned an unparseable apiUrl`);
    }
    const allowHttp = session.protocol === "http:";
    if (api.protocol !== "https:" && !(allowHttp && api.protocol === "http:")) {
      throw new JmapError("jmap_error", `refusing JMAP apiUrl with protocol ${api.protocol} (https required)`);
    }
    if (api.username || api.password) {
      throw new JmapError("jmap_error", "refusing JMAP apiUrl that embeds credentials");
    }
    const sameOrigin = api.origin === session.origin;
    const allowlisted = this.cfg.allowedApiHosts.includes(api.host.toLowerCase());
    if (!sameOrigin && !allowlisted) {
      throw new JmapError(
        "jmap_error",
        `refusing JMAP apiUrl on ${api.host}: not the session URL's origin and not in FASTMAIL_ALLOWED_API_HOSTS`,
      );
    }
  }

  /** POSTs one JMAP request and returns its `methodResponses`. */
  async call(apiUrl: string, using: string[], methodCalls: Invocation[], step: string): Promise<Invocation[]> {
    this.checkApiUrl(apiUrl);
    const body = (await this.request("POST", apiUrl, { using, methodCalls }, step)) as {
      methodResponses?: unknown;
    } | null;
    if (!body || !Array.isArray(body.methodResponses)) {
      throw new JmapError("jmap_error", "Fastmail returned a JMAP response without methodResponses");
    }
    return body.methodResponses as Invocation[];
  }

  private async request(method: string, url: string, payload: unknown, step: string): Promise<unknown> {
    const controller = new AbortController();
    const timer = setTimeout(() => controller.abort(), this.cfg.fetchTimeoutMs);
    let res: Response;
    let text: string;
    try {
      res = await this.fetchImpl(url, {
        method,
        headers: {
          authorization: `Bearer ${this.cfg.token}`,
          accept: "application/json",
          ...(payload !== undefined ? { "content-type": "application/json" } : {}),
        },
        // The target is fixed config (or an origin-checked apiUrl); never let
        // a 3xx re-point a request carrying the user's token.
        redirect: "error",
        signal: controller.signal,
        ...(payload !== undefined ? { body: JSON.stringify(payload) } : {}),
      });
      text = await res.text();
    } catch (err) {
      const why = (err as Error).name === "AbortError" ? "timed out" : (err as Error).message;
      throw new JmapError("transient", `${step} request to Fastmail failed: ${why}`, 0);
    } finally {
      clearTimeout(timer);
    }

    if (!res.ok) {
      throw httpError(res.status, step, text);
    }
    if (text.length > MAX_RESPONSE_BYTES) {
      throw new JmapError("jmap_error", `${step} response from Fastmail exceeded ${MAX_RESPONSE_BYTES} bytes`);
    }
    try {
      return JSON.parse(text);
    } catch {
      throw new JmapError("jmap_error", `${step} response from Fastmail was not JSON`);
    }
  }
}

/** Maps a non-2xx HTTP status (plus an RFC 7807 problem body, if any) to a JmapError. */
function httpError(status: number, step: string, text: string): JmapError {
  let detail = "";
  try {
    const p = JSON.parse(text) as { type?: unknown; detail?: unknown };
    const parts = [p.type, p.detail].filter((x): x is string => typeof x === "string");
    detail = parts.length ? `: ${parts.join(" -- ")}` : "";
  } catch {
    // Non-JSON error body -- ignore.
  }
  if (status === 401) {
    return new JmapError(
      "auth",
      `Fastmail rejected the access token (401) during ${step}. The linked Fastmail connection is missing, expired or revoked -- re-link Fastmail on the Connections page.${detail}`,
      status,
    );
  }
  if (status === 403) {
    return new JmapError(
      "auth",
      `Fastmail denied the request (403) during ${step}. The linked token likely lacks the JMAP mail/submission scopes -- re-link Fastmail on the Connections page.${detail}`,
      status,
    );
  }
  if (status === 429 || status >= 500) {
    return new JmapError("transient", `Fastmail returned ${status} during ${step}; try again later.${detail}`, status);
  }
  return new JmapError("jmap_error", `Fastmail returned ${status} during ${step}${detail}`, status);
}

/** Finds the response for `callId`, throwing on a JMAP method-level `error` (RFC 8620 §3.6.2). */
export function responseFor(
  responses: Invocation[],
  callId: string,
  expectedName: string,
): Record<string, unknown> {
  const hit = responses.find((r) => Array.isArray(r) && r[2] === callId && (r[0] === expectedName || r[0] === "error"));
  if (!hit) {
    throw new JmapError("jmap_error", `Fastmail's response had no ${expectedName} result`);
  }
  const [name, args] = hit;
  if (name === "error") {
    const type = typeof args.type === "string" ? args.type : "unknown";
    const desc = typeof args.description === "string" ? `: ${args.description}` : "";
    const kind: JmapErrorKind =
      type === "forbidden" || type === "accountNotFound" || type === "accountNotSupportedByMethod"
        ? "auth"
        : type === "serverUnavailable" || type === "serverFail"
          ? "transient"
          : "jmap_error";
    const hint =
      kind === "auth"
        ? " The linked token may lack the JMAP mail/submission scopes -- re-link Fastmail on the Connections page."
        : "";
    throw new JmapError(kind, `${expectedName} failed with JMAP error "${type}"${desc}.${hint}`);
  }
  return args;
}
