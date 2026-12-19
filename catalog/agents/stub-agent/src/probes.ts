import http from "node:http";
import tls from "node:tls";
import { AgentFailure, startToolServer, type AgentSession } from "@aktis/agent-runtime";
import { Client } from "@modelcontextprotocol/sdk/client/index.js";
import { StreamableHTTPClientTransport } from "@modelcontextprotocol/sdk/client/streamableHttp.js";
import {
  loginAccessToken,
  oneLine,
  type ClaudeDirective,
  type FetchDirective,
  type ToolCallDirective,
} from "./directives.js";

/**
 * The network half of directives.ts. Every probe returns reply lines and never
 * throws, so a spec reads what happened off the reply. The one exception is
 * runClaudeCalls, which fails the run on a 401 the way the claude-code runtime does.
 */

/** Long enough for a human to answer an approval question inside a spec. */
const TOOL_CALL_TIMEOUT_MS = 10 * 60_000;
const FETCH_TIMEOUT_MS = 15_000;

/**
 * Calls each tool through the MCP shim, exactly as a CLI runtime would: one
 * MCP client against the local server `startToolServer` serves from the run's
 * config. Reports the tools the shim lists, then one line per call.
 */
export async function callToolsViaShim(
  session: Pick<AgentSession, "tools" | "callTool">,
  calls: readonly ToolCallDirective[],
): Promise<string[]> {
  if (calls.length === 0) return [];
  const lines: string[] = [];
  const server = await startToolServer(session);
  const client = new Client({ name: "stub-agent", version: "0.1.0" });
  try {
    await client.connect(new StreamableHTTPClientTransport(new URL(server.url)));
    const listed = await client.listTools();
    lines.push(`mcp tools: ${listed.tools.map((t) => t.name).sort().join(",") || "(none)"}`);
    for (const call of calls) {
      try {
        const res = await client.callTool({ name: call.tool, arguments: call.args }, undefined, {
          timeout: TOOL_CALL_TIMEOUT_MS,
        });
        const text = (Array.isArray(res.content) ? res.content : [])
          .map((c) => (c && typeof c === "object" && "text" in c ? String((c as { text: unknown }).text) : ""))
          .join(" ");
        lines.push(`tool ${call.tool}: ${res.isError ? "error" : "ok"} ${oneLine(text)}`);
      } catch (err) {
        lines.push(`tool ${call.tool}: error ${oneLine(err instanceof Error ? err.message : String(err))}`);
      }
    }
  } catch (err) {
    lines.push(`mcp: error ${oneLine(err instanceof Error ? err.message : String(err))}`);
  } finally {
    await client.close().catch(() => undefined);
    await server.close().catch(() => undefined);
  }
  return lines;
}

/** One line per fetch: `fetch <url>: <status> issuer=<CN> <body>` or `fetch <url>: error <message>`. */
export async function runFetches(fetches: readonly FetchDirective[], env: NodeJS.ProcessEnv = process.env): Promise<string[]> {
  const lines: string[] = [];
  for (const f of fetches) {
    const label = `fetch ${f.url}${f.direct ? " direct" : ""}`;
    try {
      const r = await fetchOnce(f, env);
      lines.push(`${label}: ${r.status} issuer=${r.issuer} ${oneLine(r.body)}`);
    } catch (err) {
      lines.push(`${label}: error ${oneLine(err instanceof Error ? err.message : String(err))}`);
    }
  }
  return lines;
}

/**
 * One line per call, `claude <url>: <status> <body>`. A 401 throws the AgentFailure
 * the claude-code runtime throws for a dead login (catalog/runtimes/claude-code
 * agent.ts), so the orchestrator's recovery for it runs against the stub.
 */
export async function runClaudeCalls(calls: readonly ClaudeDirective[], env: NodeJS.ProcessEnv = process.env): Promise<string[]> {
  const lines: string[] = [];
  for (const c of calls) {
    const token = loginAccessToken(env.CLAUDE_LOGIN_CREDENTIALS_JSON);
    if (!token) {
      lines.push(`claude ${c.url}: error no login in CLAUDE_LOGIN_CREDENTIALS_JSON`);
      continue;
    }
    let r: FetchResult;
    try {
      r = await fetchOnce({ url: c.url, direct: false, auth: true }, { ...env, STUB_FETCH_PLACEHOLDER: token });
    } catch (err) {
      lines.push(`claude ${c.url}: error ${oneLine(err instanceof Error ? err.message : String(err))}`);
      continue;
    }
    if (r.status === 401) {
      throw new AgentFailure("claude_remote_auth_expired", `Claude Code's credentials look expired or invalid: ${oneLine(r.body)}`);
    }
    lines.push(`claude ${c.url}: ${r.status} ${oneLine(r.body)}`);
  }
  return lines;
}

interface FetchResult {
  status: number;
  issuer: string;
  body: string;
}

/**
 * GET over TLS, through the proxy (CONNECT) or direct. Certificates are not
 * enforced here, so the reply can say WHO signed the one presented: the aktis
 * CA for an origin the proxy intercepts, the upstream's own CA for one it
 * only tunnels.
 */
async function fetchOnce(f: FetchDirective, env: NodeJS.ProcessEnv): Promise<FetchResult> {
  const target = new URL(f.url);
  const port = Number(target.port || 443);
  const socket = f.direct ? undefined : await connectThroughProxy(target.hostname, port, env);
  const secure = await new Promise<tls.TLSSocket>((resolve, reject) => {
    const s = tls.connect({
      ...(socket ? { socket } : { host: target.hostname, port }),
      servername: target.hostname,
      rejectUnauthorized: false,
    });
    s.setTimeout(FETCH_TIMEOUT_MS, () => s.destroy(new Error("TLS handshake timed out")));
    s.once("secureConnect", () => resolve(s));
    s.once("error", reject);
  });
  const peer = secure.getPeerCertificate();
  const issuer = (peer && peer.issuer && (peer.issuer.CN as string | undefined)) || "unknown";

  return new Promise<FetchResult>((resolve, reject) => {
    const req = http.request(
      {
        host: target.hostname,
        port,
        path: `${target.pathname}${target.search}`,
        method: "GET",
        headers: {
          host: target.host,
          connection: "close",
          ...(f.auth ? { authorization: `Bearer ${placeholder(env)}` } : {}),
        },
        // No agent: the request runs on the TLS socket opened above.
        createConnection: () => secure,
        timeout: FETCH_TIMEOUT_MS,
      },
      (res) => {
        const chunks: Buffer[] = [];
        res.on("data", (c: Buffer) => chunks.push(c));
        res.on("end", () => resolve({ status: res.statusCode ?? 0, issuer, body: Buffer.concat(chunks).toString("utf8") }));
        res.on("error", reject);
      },
    );
    req.on("timeout", () => req.destroy(new Error("request timed out")));
    req.on("error", reject);
    req.end();
  });
}

/**
 * What a runtime holding no real credential would send: a value only the proxy
 * can swap. It must carry the proxy's placeholder prefix ("aktis-placeholder-",
 * egressproxy/placeholders.go): the proxy passes any other Authorization value
 * through as a credential the client brought itself, untouched.
 */
function placeholder(env: NodeJS.ProcessEnv): string {
  return env.STUB_FETCH_PLACEHOLDER || "aktis-placeholder-stub";
}

/** A CONNECT tunnel through HTTPS_PROXY (with its userinfo as Proxy-Authorization). */
function connectThroughProxy(host: string, port: number, env: NodeJS.ProcessEnv): Promise<import("node:net").Socket> {
  const raw = env.HTTPS_PROXY || env.https_proxy || env.HTTP_PROXY || env.http_proxy;
  if (!raw) return Promise.reject(new Error("no HTTPS_PROXY in the environment"));
  const proxy = new URL(raw);
  const headers: Record<string, string> = { host: `${host}:${port}` };
  if (proxy.username) {
    const user = decodeURIComponent(proxy.username);
    const pass = decodeURIComponent(proxy.password);
    headers["proxy-authorization"] = `Basic ${Buffer.from(`${user}:${pass}`).toString("base64")}`;
  }
  return new Promise((resolve, reject) => {
    const req = http.request({
      // Not the global agent: with NODE_USE_ENV_PROXY (set on egress pods)
      // that one would itself route through the proxy.
      agent: false,
      host: proxy.hostname,
      port: Number(proxy.port || 80),
      method: "CONNECT",
      path: `${host}:${port}`,
      headers,
      timeout: FETCH_TIMEOUT_MS,
    });
    req.once("connect", (res, socket) => {
      if (res.statusCode === 200) return resolve(socket);
      socket.destroy();
      reject(new Error(`proxy refused CONNECT with ${res.statusCode}`));
    });
    req.once("timeout", () => req.destroy(new Error("CONNECT timed out")));
    req.once("error", reject);
    req.end();
  });
}
