import { createServer, type IncomingMessage, type ServerResponse } from "node:http";
import type { AddressInfo } from "node:net";
// The low-level Server, not McpServer: tools come with plain JSON Schemas from
// the run's config, and McpServer only takes zod schemas.
import { Server } from "@modelcontextprotocol/sdk/server/index.js";
import { StreamableHTTPServerTransport } from "@modelcontextprotocol/sdk/server/streamableHttp.js";
import { CallToolRequestSchema, ListToolsRequestSchema, type CallToolResult, type Tool } from "@modelcontextprotocol/sdk/types.js";
import type { ToolSpec } from "@aktis/messaging";
import type { AgentSession } from "./runtime.js";

export interface ToolServerOptions {
  /** Port to listen on (default 0: a random free port). */
  port?: number;
  /** Server name reported to MCP clients (default `aktis-tools`). */
  name?: string;
  /**
   * Also serve {@link ASK_TOOL_NAME}, which asks the user a question through
   * `session.ask()` (a non-final reply; the answer is the next prompt) and
   * returns the answer as the tool result. How a runtime whose CLI has no
   * question mechanism of its own supports human-in-the-loop. Needs
   * `session.ask`. Default false.
   */
  ask?: boolean;
}

/** The name of the built-in question tool served when `ask` is set. */
export const ASK_TOOL_NAME = "ask_user";

const ASK_TOOL: Tool = {
  name: ASK_TOOL_NAME,
  description:
    "Ask the user a question and wait for their answer. Use it when you cannot continue without a decision or information only the user has; the answer is returned as this tool's result.",
  inputSchema: {
    type: "object",
    properties: { question: { type: "string", description: "The question, complete and self-contained." } },
    required: ["question"],
  },
};

export interface ToolServer {
  /** The MCP Streamable HTTP endpoint, e.g. `http://127.0.0.1:43123/mcp`. */
  readonly url: string;
  /** Stops listening and drops open connections. */
  close(): Promise<void>;
}

/** The session surface the tool server needs (`ask` only with the `ask` option). */
export type ToolServerSession = Pick<AgentSession, "tools" | "callTool"> & Partial<Pick<AgentSession, "ask">>;

const LOOPBACK = "127.0.0.1";
const PATH = "/mcp";

/**
 * Serves `session.tools` as a local MCP server over Streamable HTTP (the "MCP
 * shim", docs/adr/0065 §3.3), so any runtime that speaks MCP (Claude Code,
 * opencode) can call the run's tools with no per-image code. Every call goes
 * through {@link AgentSession.callTool}, i.e. a `tool_call`/`tool_result`
 * round trip the orchestrator checks and dispatches.
 *
 * - A tool with an `inputSchema` advertises it as its MCP input schema, and
 *   its arguments are sent as `JSON.stringify(args)`.
 * - A tool without one takes a single string, `input`, which is sent as is.
 * - `requireApproval` is not enforced yet: the orchestrator does not gate
 *   bridged `tool_call`s on it (ADR 0065 phase 1), so it is not advertised.
 * - A failed call (`ToolCallError`, or any other error) is an MCP tool result
 *   with `isError: true`, so the model sees it and can carry on.
 *
 * Listens on 127.0.0.1 only, and refuses requests whose `Host` is not that
 * loopback address (DNS rebinding). Stateless: each POST gets its own MCP
 * server instance, so any number of clients may connect.
 */
export async function startToolServer(session: ToolServerSession, opts: ToolServerOptions = {}): Promise<ToolServer> {
  const name = opts.name ?? "aktis-tools";
  const byName = new Map(session.tools.map((t) => [t.name, t]));
  const ask = opts.ask ? session.ask : undefined;
  if (opts.ask && !ask) throw new Error("startToolServer: the ask option needs session.ask");
  if (ask && byName.has(ASK_TOOL_NAME)) throw new Error(`startToolServer: a run tool is already named "${ASK_TOOL_NAME}"`);
  const listed: Tool[] = [...session.tools.map(toMcpTool), ...(ask ? [ASK_TOOL] : [])];
  // session.ask holds one pending question, so a concurrent second call would
  // orphan the first (it never resolves). Shared by every per-request MCP
  // server below, questions are asked one at a time.
  let askQueue: Promise<unknown> = Promise.resolve();

  const newMcpServer = (): Server => {
    const server = new Server({ name, version: "1.0.0" }, { capabilities: { tools: {} } });
    server.setRequestHandler(ListToolsRequestSchema, () => ({ tools: listed }));
    server.setRequestHandler(CallToolRequestSchema, async (req): Promise<CallToolResult> => {
      if (ask && req.params.name === ASK_TOOL_NAME) {
        const question = req.params.arguments?.question;
        if (typeof question !== "string" || !question.trim()) return errorResult(`${ASK_TOOL_NAME} takes a string argument "question"`);
        try {
          const answer = askQueue.then(() => ask(question));
          askQueue = answer.catch(() => undefined);
          return { content: [{ type: "text", text: await answer }] };
        } catch (err) {
          return errorResult(err instanceof Error ? err.message : String(err));
        }
      }
      const tool = byName.get(req.params.name);
      if (!tool) return errorResult(`unknown tool "${req.params.name}"`);
      const args = req.params.arguments ?? {};
      let input: string;
      if (tool.inputSchema) {
        input = JSON.stringify(args);
      } else {
        const raw = args.input;
        if (typeof raw !== "string") return errorResult(`tool "${tool.name}" takes a string argument "input"`);
        input = raw;
      }
      try {
        return { content: [{ type: "text", text: resultText(await session.callTool(tool.name, input)) }] };
      } catch (err) {
        return errorResult(err instanceof Error ? err.message : String(err));
      }
    });
    return server;
  };

  let allowedHosts = new Set<string>();

  const handle = async (req: IncomingMessage, res: ServerResponse): Promise<void> => {
    if (!allowedHosts.has(req.headers.host ?? "")) {
      res.writeHead(403, { "content-type": "text/plain" }).end("forbidden host");
      return;
    }
    if ((req.url ?? "").split("?")[0] !== PATH) {
      res.writeHead(404, { "content-type": "text/plain" }).end("not found");
      return;
    }
    if (req.method !== "POST") {
      // Stateless: no server-initiated stream (GET) and no session to end (DELETE).
      res.writeHead(405, { allow: "POST", "content-type": "text/plain" }).end("method not allowed");
      return;
    }
    const server = newMcpServer();
    const transport = new StreamableHTTPServerTransport({ sessionIdGenerator: undefined, enableJsonResponse: true });
    res.on("close", () => {
      void transport.close();
      void server.close();
    });
    await server.connect(transport);
    await transport.handleRequest(req, res);
  };

  const http = createServer((req, res) => {
    handle(req, res).catch((err: unknown) => {
      console.error(`[agent-runtime] tool server request failed: ${err instanceof Error ? err.message : String(err)}`);
      if (!res.headersSent) res.writeHead(500, { "content-type": "text/plain" });
      res.end();
    });
  });

  await new Promise<void>((resolve, reject) => {
    http.once("error", reject);
    http.listen(opts.port ?? 0, LOOPBACK, () => {
      http.off("error", reject);
      resolve();
    });
  });
  const { port } = http.address() as AddressInfo;
  allowedHosts = new Set([`${LOOPBACK}:${port}`, `localhost:${port}`]);

  return {
    url: `http://${LOOPBACK}:${port}${PATH}`,
    close: () =>
      new Promise<void>((resolve, reject) => {
        http.close((err) => (err ? reject(err) : resolve()));
        http.closeAllConnections();
      }),
  };
}

function toMcpTool(tool: ToolSpec): Tool {
  // requireApproval is not enforced on bridged tool_call yet (ADR 0065 phase 1),
  // so the model is not told a human gate exists.
  const description = tool.description;
  const inputSchema: Tool["inputSchema"] = tool.inputSchema
    ? ({ ...tool.inputSchema, type: "object" } as Tool["inputSchema"])
    : {
        type: "object",
        properties: { input: { type: "string", ...(tool.input ? { description: tool.input } : {}) } },
        required: ["input"],
      };
  return { name: tool.name, ...(description ? { description } : {}), inputSchema };
}

function resultText(result: unknown): string {
  if (typeof result === "string") return result;
  if (result === undefined) return "";
  return JSON.stringify(result);
}

function errorResult(message: string): CallToolResult {
  return { content: [{ type: "text", text: message }], isError: true };
}
