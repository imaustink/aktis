import { afterEach, describe, expect, it } from "vitest";
import { Client } from "@modelcontextprotocol/sdk/client/index.js";
import { StreamableHTTPClientTransport } from "@modelcontextprotocol/sdk/client/streamableHttp.js";
import { ASK_TOOL_NAME, ToolCallError, startToolServer, type ToolServer, type ToolServerOptions, type ToolServerSession } from "./index.js";

const calls: Array<{ name: string; input: string }> = [];

const session: ToolServerSession = {
  tools: [
    { name: "web-search", description: "Search the web", input: "a search query" },
    {
      name: "create-issue",
      description: "Open an issue",
      inputSchema: { type: "object", properties: { title: { type: "string" } }, required: ["title"] },
      requireApproval: true,
    },
    { name: "denied" },
  ],
  callTool: async (name, input) => {
    calls.push({ name, input });
    if (name === "denied") throw new ToolCallError("not allowed for this run");
    if (name === "create-issue") return { number: 7 };
    return `results for ${input}`;
  },
};

let server: ToolServer | undefined;
let client: Client | undefined;

async function connect(s: ToolServerSession = session, opts: ToolServerOptions = {}): Promise<Client> {
  server = await startToolServer(s, opts);
  client = new Client({ name: "test", version: "1.0.0" });
  await client.connect(new StreamableHTTPClientTransport(new URL(server.url)));
  return client;
}

afterEach(async () => {
  await client?.close();
  await server?.close();
  client = undefined;
  server = undefined;
  calls.length = 0;
});

describe("startToolServer", () => {
  it("listens on loopback only", async () => {
    await connect();
    expect(new URL(server!.url).hostname).toBe("127.0.0.1");
  });

  it("lists the session's tools with their input schemas", async () => {
    const { tools } = await (await connect()).listTools();
    expect(tools.map((t) => t.name)).toEqual(["web-search", "create-issue", "denied"]);
    expect(tools[0]).toMatchObject({
      description: "Search the web",
      inputSchema: { type: "object", properties: { input: { type: "string", description: "a search query" } }, required: ["input"] },
    });
    expect(tools[1]!.inputSchema).toEqual({ type: "object", properties: { title: { type: "string" } }, required: ["title"] });
    // requireApproval is not enforced on bridged tool_call yet, so the model
    // is not told that a human approves the call.
    expect(tools[1]!.description).toBe("Open an issue");
  });

  it("sends a schemaless tool's input string as is", async () => {
    const res = await (await connect()).callTool({ name: "web-search", arguments: { input: "vitest" } });
    expect(calls).toEqual([{ name: "web-search", input: "vitest" }]);
    expect(res).toMatchObject({ content: [{ type: "text", text: "results for vitest" }] });
    expect(res.isError).toBeFalsy();
  });

  it("sends a schema tool's arguments as JSON", async () => {
    const res = await (await connect()).callTool({ name: "create-issue", arguments: { title: "flaky" } });
    expect(calls).toEqual([{ name: "create-issue", input: '{"title":"flaky"}' }]);
    expect(res).toMatchObject({ content: [{ type: "text", text: '{"number":7}' }] });
  });

  it("turns a failed call into an isError result", async () => {
    const res = await (await connect()).callTool({ name: "denied", arguments: { input: "x" } });
    expect(res).toMatchObject({ isError: true, content: [{ type: "text", text: "not allowed for this run" }] });
  });

  it("refuses an unknown tool without calling the session", async () => {
    const res = await (await connect()).callTool({ name: "nope", arguments: {} });
    expect(res.isError).toBe(true);
    expect(calls).toEqual([]);
  });

  it("refuses a request with a foreign Host header", async () => {
    await connect();
    const port = new URL(server!.url).port;
    const { request } = await import("node:http");
    const status = await new Promise<number | undefined>((resolve, reject) => {
      const req = request(
        { host: "127.0.0.1", port, path: "/mcp", method: "POST", headers: { host: "evil.example", "content-type": "application/json" } },
        (res) => {
          res.resume();
          resolve(res.statusCode);
        },
      );
      req.on("error", reject);
      req.end("{}");
    });
    expect(status).toBe(403);
  });

  it("serves ask_user only when asked, answering through session.ask", async () => {
    const plain = await (await connect()).listTools();
    expect(plain.tools.map((t) => t.name)).not.toContain(ASK_TOOL_NAME);
    await client!.close();
    await server!.close();

    const questions: string[] = [];
    const c = await connect({ ...session, ask: async (q) => (questions.push(q), "main") }, { ask: true });
    const { tools } = await c.listTools();
    expect(tools.map((t) => t.name)).toContain(ASK_TOOL_NAME);
    const res = await c.callTool({ name: ASK_TOOL_NAME, arguments: { question: "Which branch?" } });
    expect(questions).toEqual(["Which branch?"]);
    expect(res).toMatchObject({ content: [{ type: "text", text: "main" }] });
    expect(calls).toEqual([]);
    const bad = await c.callTool({ name: ASK_TOOL_NAME, arguments: {} });
    expect(bad.isError).toBe(true);
  });

  it("asks concurrent ask_user questions one at a time, answering each", async () => {
    let pending: ((answer: string) => void) | undefined;
    const asked: string[] = [];
    const ask = (q: string): Promise<string> => {
      if (pending) return Promise.reject(new Error("a question is already pending"));
      asked.push(q);
      return new Promise<string>((resolve) => {
        pending = (a) => {
          pending = undefined;
          resolve(a);
        };
      });
    };
    const c = await connect({ ...session, ask }, { ask: true });
    const first = c.callTool({ name: ASK_TOOL_NAME, arguments: { question: "one?" } });
    const second = c.callTool({ name: ASK_TOOL_NAME, arguments: { question: "two?" } });
    const answer = async (a: string): Promise<void> => {
      while (!pending) await new Promise((r) => setTimeout(r, 5));
      pending(a);
    };
    await answer("first answer");
    await answer("second answer");
    const results = await Promise.all([first, second]);
    expect(asked).toHaveLength(2);
    expect(results.every((r) => !r.isError)).toBe(true);
    const texts = results.map((r) => (r.content as Array<{ text: string }>)[0]!.text);
    // Each call gets the answer to its own question.
    expect(texts[asked.indexOf("one?")]).toBe("first answer");
    expect(texts[asked.indexOf("two?")]).toBe("second answer");
  });

  it("keeps asking after a failed ask_user question", async () => {
    let n = 0;
    const c = await connect({ ...session, ask: async () => (++n === 1 ? Promise.reject(new Error("cancelled")) : "ok") }, { ask: true });
    const results = await Promise.all([
      c.callTool({ name: ASK_TOOL_NAME, arguments: { question: "one?" } }),
      c.callTool({ name: ASK_TOOL_NAME, arguments: { question: "two?" } }),
    ]);
    // Whichever reached the server first failed; the other is still answered.
    expect(results.filter((r) => r.isError)).toHaveLength(1);
    expect(results.find((r) => !r.isError)).toMatchObject({ content: [{ type: "text", text: "ok" }] });
  });

  it("refuses the ask option without session.ask", async () => {
    await expect(startToolServer(session, { ask: true })).rejects.toThrow(/session.ask/);
  });
});
