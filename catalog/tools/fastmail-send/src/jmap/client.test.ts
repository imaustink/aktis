import { describe, expect, it, vi } from "vitest";
import { JmapClient, JmapError, responseFor } from "./client.js";

function jsonResponse(body: unknown, status = 200): Response {
  return new Response(JSON.stringify(body), { status, headers: { "content-type": "application/json" } });
}

const SESSION_URL = "https://api.fastmail.com/jmap/session";
const CFG = { sessionUrl: SESSION_URL, token: "tok-secret", allowedApiHosts: [], fetchTimeoutMs: 5000 };

function session(apiUrl: string) {
  return {
    apiUrl,
    username: "me@example.com",
    capabilities: {},
    primaryAccounts: { "urn:ietf:params:jmap:mail": "u1" },
  };
}

describe("JmapClient.getSession", () => {
  it("sends the Bearer token, refuses redirects and accepts a same-origin apiUrl", async () => {
    const fetchImpl = vi.fn().mockResolvedValue(jsonResponse(session("https://api.fastmail.com/jmap/api/")));
    const client = new JmapClient(CFG, fetchImpl as unknown as typeof fetch);
    const s = await client.getSession();
    expect(s.apiUrl).toBe("https://api.fastmail.com/jmap/api/");
    const [url, init] = fetchImpl.mock.calls[0]!;
    expect(url).toBe(SESSION_URL);
    expect(init.headers.authorization).toBe("Bearer tok-secret");
    expect(init.redirect).toBe("error");
  });

  it.each([
    ["another host", "https://evil.example.com/jmap/api/"],
    ["a subdomain", "https://x.api.fastmail.com/jmap/api/"],
    ["plain http", "http://api.fastmail.com/jmap/api/"],
    ["another port", "https://api.fastmail.com:8443/jmap/api/"],
    ["embedded credentials", "https://u:p@api.fastmail.com/jmap/api/"],
    ["not a URL", "::nope"],
  ])("refuses an apiUrl on %s", async (_label, apiUrl) => {
    const fetchImpl = vi.fn().mockResolvedValue(jsonResponse(session(apiUrl)));
    const client = new JmapClient(CFG, fetchImpl as unknown as typeof fetch);
    await expect(client.getSession()).rejects.toMatchObject({ kind: "jmap_error" });
  });

  it("follows an apiUrl host the operator explicitly allowlisted", async () => {
    const fetchImpl = vi.fn().mockResolvedValue(jsonResponse(session("https://jmap.fastmail.com/api/")));
    const client = new JmapClient({ ...CFG, allowedApiHosts: ["jmap.fastmail.com"] }, fetchImpl as unknown as typeof fetch);
    await expect(client.getSession()).resolves.toMatchObject({ apiUrl: "https://jmap.fastmail.com/api/" });
  });

  it("allows http only when the session URL itself is http", async () => {
    const fetchImpl = vi.fn().mockResolvedValue(jsonResponse(session("http://127.0.0.1:8080/api")));
    const client = new JmapClient({ ...CFG, sessionUrl: "http://127.0.0.1:8080/session" }, fetchImpl as unknown as typeof fetch);
    await expect(client.getSession()).resolves.toBeTruthy();
  });

  it("maps 401 to auth with a re-link hint", async () => {
    const fetchImpl = vi.fn().mockResolvedValue(new Response("", { status: 401 }));
    const client = new JmapClient(CFG, fetchImpl as unknown as typeof fetch);
    const err = await client.getSession().catch((e: unknown) => e);
    expect(err).toBeInstanceOf(JmapError);
    expect(err).toMatchObject({ kind: "auth", status: 401 });
    expect((err as Error).message).toMatch(/re-link Fastmail on the Connections page/);
    expect((err as Error).message).not.toContain("tok-secret");
  });

  it.each([429, 500, 503])("maps %i to transient", async (status) => {
    const fetchImpl = vi.fn().mockResolvedValue(new Response("", { status }));
    const client = new JmapClient(CFG, fetchImpl as unknown as typeof fetch);
    await expect(client.getSession()).rejects.toMatchObject({ kind: "transient" });
  });

  it("maps a network failure to transient", async () => {
    const fetchImpl = vi.fn().mockRejectedValue(new Error("ECONNRESET"));
    const client = new JmapClient(CFG, fetchImpl as unknown as typeof fetch);
    await expect(client.getSession()).rejects.toMatchObject({ kind: "transient", status: 0 });
  });

  it("includes an RFC 7807 problem type on 400", async () => {
    const fetchImpl = vi
      .fn()
      .mockResolvedValue(jsonResponse({ type: "urn:ietf:params:jmap:error:notRequest", detail: "bad" }, 400));
    const client = new JmapClient(CFG, fetchImpl as unknown as typeof fetch);
    await expect(client.getSession()).rejects.toThrow(/notRequest -- bad/);
  });
});

describe("JmapClient.call", () => {
  it("re-checks the apiUrl origin before posting", async () => {
    const fetchImpl = vi.fn();
    const client = new JmapClient(CFG, fetchImpl as unknown as typeof fetch);
    await expect(client.call("https://evil.example.com/", [], [], "x")).rejects.toBeInstanceOf(JmapError);
    expect(fetchImpl).not.toHaveBeenCalled();
  });
});

describe("responseFor", () => {
  it("throws on a method-level error response", () => {
    expect(() =>
      responseFor([["error", { type: "invalidArguments", description: "nope" }, "c1"]], "c1", "Identity/get"),
    ).toThrow(/invalidArguments": nope/);
  });

  it("maps forbidden to auth", () => {
    try {
      responseFor([["error", { type: "forbidden" }, "c1"]], "c1", "Identity/get");
    } catch (e) {
      expect(e).toMatchObject({ kind: "auth" });
      return;
    }
    throw new Error("expected a throw");
  });

  it("throws when the call is missing", () => {
    expect(() => responseFor([], "c1", "Identity/get")).toThrow(/no Identity\/get result/);
  });
});
