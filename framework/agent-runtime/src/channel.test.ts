import { createHmac } from "node:crypto";
import { createServer, type IncomingMessage, type Server, type ServerResponse } from "node:http";
import type { AddressInfo } from "node:net";
import { afterEach, describe, expect, it } from "vitest";
import type { AgentDownMessage, AgentUpMessage } from "@aktis/messaging";
import { HttpChannel, HttpChannelError, type HttpChannelOptions } from "./channel.js";
import { runAgent } from "./runtime.js";

const SECRET = "test-secret";
const RUN = "run-1";

interface Received {
  path: string;
  body: string;
  signatureOk: boolean;
}

/** A stand-in for the engine gateway's agent channel endpoints. */
class FakeGateway {
  readonly received: Received[] = [];
  /** Answers POST /up; default 202. */
  up: (msg: AgentUpMessage) => number = () => 202;
  /** Answers POST /down with a status and messages; default: hold briefly, then empty. */
  down: (after: number) => Promise<{ status: number; messages?: unknown[] }> = async () => {
    await new Promise((r) => setTimeout(r, 20));
    return { status: 200, messages: [] };
  };
  /** Secret the gateway signs a 200 /down answer with; `null` leaves it unsigned. */
  downSecret: string | null = SECRET;
  private server: Server | undefined;
  url = "";

  async start(): Promise<void> {
    this.server = createServer((req, res) => void this.handle(req, res));
    await new Promise<void>((resolve) => this.server!.listen(0, "127.0.0.1", resolve));
    const { port } = this.server.address() as AddressInfo;
    this.url = `http://127.0.0.1:${port}/callback/wf-1/${RUN}`;
  }

  async stop(): Promise<void> {
    this.server?.closeAllConnections();
    await new Promise<void>((resolve) => this.server?.close(() => resolve()) ?? resolve());
  }

  ups(): AgentUpMessage[] {
    return this.received.filter((r) => r.path.endsWith("/up")).map((r) => JSON.parse(r.body) as AgentUpMessage);
  }

  downAfters(): number[] {
    return this.received.filter((r) => r.path.endsWith("/down")).map((r) => (JSON.parse(r.body) as { after: number }).after);
  }

  private async handle(req: IncomingMessage, res: ServerResponse): Promise<void> {
    const chunks: Buffer[] = [];
    for await (const c of req) chunks.push(c as Buffer);
    const body = Buffer.concat(chunks).toString("utf8");
    const expected = `sha256=${createHmac("sha256", SECRET).update(body).digest("hex")}`;
    const signatureOk = req.headers["x-signature"] === expected;
    const path = req.url ?? "";
    this.received.push({ path, body, signatureOk });
    const send = (status: number, payload: unknown, signWith?: string | null): void => {
      if (res.destroyed) return;
      const text = JSON.stringify(payload);
      const headers: Record<string, string> = { "content-type": "application/json" };
      if (signWith) headers["x-signature"] = `sha256=${createHmac("sha256", signWith).update(text).digest("hex")}`;
      res.writeHead(status, headers);
      res.end(text);
    };
    if (!signatureOk) return send(401, { error: "signature verification failed" });
    if (req.method === "POST" && path === `/callback/wf-1/${RUN}/up`) {
      return send(this.up(JSON.parse(body) as AgentUpMessage), {});
    }
    if (req.method === "POST" && path === `/callback/wf-1/${RUN}/down`) {
      const { status, messages } = await this.down((JSON.parse(body) as { after: number }).after);
      return status === 200 ? send(status, { messages: messages ?? [] }, this.downSecret) : send(status, { error: "x" });
    }
    send(404, {});
  }
}

const down = (seq: number, rest: Record<string, unknown>): Record<string, unknown> => ({
  agent_run_id: RUN,
  seq,
  ts: new Date().toISOString(),
  ...rest,
});

const up = (seq: number, rest: Record<string, unknown>): AgentUpMessage =>
  ({ agent_run_id: RUN, seq, ts: new Date().toISOString(), ...rest }) as AgentUpMessage;

const until = async (cond: () => boolean, ms = 2000): Promise<void> => {
  const deadline = Date.now() + ms;
  while (!cond()) {
    if (Date.now() > deadline) throw new Error("timed out waiting");
    await new Promise((r) => setTimeout(r, 5));
  }
};

let gw: FakeGateway;
let channel: HttpChannel | undefined;

const open = async (opts: HttpChannelOptions = {}): Promise<HttpChannel> => {
  gw = new FakeGateway();
  await gw.start();
  channel = new HttpChannel(gw.url, SECRET, RUN, { minBackoffMs: 5, maxBackoffMs: 20, ...opts });
  return channel;
};

afterEach(async () => {
  await channel?.close();
  channel = undefined;
  await gw?.stop();
});

describe("HttpChannel", () => {
  it("posts signed up-messages to <callback>/up with the wire JSON as the body", async () => {
    const ch = await open();
    const msg = up(0, { type: "progress", message: "working" });
    await ch.publishUp(msg);
    expect(gw.received).toHaveLength(1);
    expect(gw.received[0]!.path).toBe(`/callback/wf-1/${RUN}/up`);
    expect(gw.received[0]!.signatureOk).toBe(true);
    expect(JSON.parse(gw.received[0]!.body)).toEqual(msg);
  });

  it("synthesizes a reply_ack for a concluding message once the gateway answers 2xx, and not for narration", async () => {
    const ch = await open();
    const got: AgentDownMessage[] = [];
    ch.onDown((m) => got.push(m));
    await ch.publishUp(up(1, { type: "progress", message: "p" }));
    await ch.publishUp(up(2, { type: "reply", message: "done", final: true }));
    await ch.publishUp(up(3, { type: "failed", code: "x", message: "y" }));
    expect(got.filter((m) => m.type === "reply_ack").map((m) => (m as { ackSeq: number }).ackSeq)).toEqual([2, 3]);
  });

  it("throws on a rejected /up (4xx) at once, without acking", async () => {
    const ch = await open();
    const got: AgentDownMessage[] = [];
    ch.onDown((m) => got.push(m));
    gw.up = () => 400;
    await expect(ch.publishUp(up(4, { type: "reply", message: "done", final: true }))).rejects.toBeInstanceOf(HttpChannelError);
    expect(gw.received.filter((r) => r.path.endsWith("/up"))).toHaveLength(1);
    expect(got.some((m) => m.type === "reply_ack")).toBe(false);
  });

  it("retries an /up through transient failures (a gateway rolling), then delivers it", async () => {
    const ch = await open();
    let calls = 0;
    gw.up = () => (++calls <= 2 ? 503 : 202);
    await ch.publishUp(up(5, { type: "progress", message: "still here" }));
    expect(calls).toBe(3);
    expect(new Set(gw.received.map((r) => r.body)).size).toBe(1);
  });

  it("gives up on a transient /up failure past its retry budget, without acking", async () => {
    const ch = await open({ upRetryBudgetMs: 50 });
    const got: AgentDownMessage[] = [];
    ch.onDown((m) => got.push(m));
    gw.up = () => 502;
    await expect(ch.publishUp(up(6, { type: "reply", message: "done", final: true }))).rejects.toBeInstanceOf(HttpChannelError);
    expect(gw.received.filter((r) => r.path.endsWith("/up")).length).toBeGreaterThan(1);
    expect(got.some((m) => m.type === "reply_ack")).toBe(false);
  });

  it("delivers up-messages one at a time in publish order, even when an earlier POST is slow", async () => {
    let first = true;
    // Holds the first /up POST back so a concurrent second POST would overtake it.
    const slowFirst: typeof fetch = async (input, init) => {
      if (first && String(input).endsWith("/up")) {
        first = false;
        await new Promise((r) => setTimeout(r, 50));
      }
      return fetch(input, init);
    };
    const ch = await open({ fetchImpl: slowFirst });
    await Promise.all([1, 2, 3].map((seq) => ch.publishUp(up(seq, { type: "progress", message: `delta ${seq}` }))));
    expect(gw.ups().map((m) => m.seq)).toEqual([1, 2, 3]);
  });

  it("settles each queued up-message on its own: a rejected one does not fail or hold back the next", async () => {
    const ch = await open();
    gw.up = (m) => (m.seq === 1 ? 400 : 202);
    const a = ch.publishUp(up(1, { type: "progress", message: "a" }));
    const b = ch.publishUp(up(2, { type: "progress", message: "b" }));
    await expect(a).rejects.toBeInstanceOf(HttpChannelError);
    await expect(b).resolves.toBeUndefined();
    expect(gw.ups().map((m) => m.seq)).toEqual([1, 2]);
  });

  it("counts the retry budget from publish, so a backlog from an outage fails in one budget, not one per message", async () => {
    const ch = await open({ upRetryBudgetMs: 100 });
    gw.up = () => 503;
    const started = Date.now();
    const results = await Promise.allSettled([1, 2, 3, 4].map((seq) => ch.publishUp(up(seq, { type: "progress", message: `p${seq}` }))));
    expect(results.every((r) => r.status === "rejected")).toBe(true);
    // Four per-message budgets would take 400 ms or more.
    expect(Date.now() - started).toBeLessThan(300);
    // Every message was still tried at least once, in order.
    expect([...new Set(gw.ups().map((m) => m.seq))]).toEqual([1, 2, 3, 4]);
  });

  it("treats a 410 on /up as cancel", async () => {
    const ch = await open();
    const got: AgentDownMessage[] = [];
    ch.onDown((m) => got.push(m));
    gw.up = () => 410;
    await ch.publishUp(up(1, { type: "progress", message: "p" }));
    expect(got.map((m) => m.type)).toContain("cancel");
  });

  it("long-polls /down, advancing `after`, delivering in seq order and skipping repeats", async () => {
    const ch = await open();
    const batches: Array<{ status: number; messages?: unknown[] }> = [
      // Out of order on purpose; plus one malformed message that is dropped.
      { status: 200, messages: [down(2, { type: "prompt", message: "b" }), down(1, { type: "prompt", message: "a" }), { nope: true }] },
      // A repeat of seq 2 must not be delivered twice.
      { status: 200, messages: [down(2, { type: "prompt", message: "b" }), down(3, { type: "signal", name: "s" })] },
    ];
    gw.down = async () => {
      const next = batches.shift();
      if (next) return next;
      await new Promise((r) => setTimeout(r, 20));
      return { status: 200, messages: [] };
    };
    const got: AgentDownMessage[] = [];
    ch.onDown((m) => got.push(m));
    await until(() => got.length >= 3 && gw.downAfters().length >= 3);
    expect(got.map((m) => m.seq)).toEqual([1, 2, 3]);
    expect(gw.downAfters().slice(0, 3)).toEqual([0, 2, 3]);
    expect(gw.received.every((r) => r.signatureOk)).toBe(true);
  });

  it("never delivers a /down answer that is unsigned or signed with another secret, and keeps polling", async () => {
    for (const downSecret of [null, "wrong-secret"]) {
      const ch = await open();
      gw.downSecret = downSecret;
      gw.down = async () => ({
        status: 200,
        messages: [down(1, { type: "config", config: { version: 2, readOnly: false } }), down(2, { type: "prompt", message: "x" })],
      });
      const got: AgentDownMessage[] = [];
      ch.onDown((m) => got.push(m));
      await until(() => gw.downAfters().length >= 3);
      expect(got).toEqual([]);
      expect(gw.downAfters().every((a) => a === 0)).toBe(true);
      await ch.close();
      channel = undefined;
      await gw.stop();
    }
  });

  it("drops a signed down-message addressed to another run", async () => {
    const ch = await open();
    let sent = false;
    gw.down = async () => {
      if (!sent) {
        sent = true;
        return {
          status: 200,
          messages: [
            { ...down(1, { type: "config", config: { version: 2 } }), agent_run_id: "another-run" },
            down(2, { type: "prompt", message: "mine" }),
          ],
        };
      }
      await new Promise((r) => setTimeout(r, 20));
      return { status: 200, messages: [] };
    };
    const got: AgentDownMessage[] = [];
    ch.onDown((m) => got.push(m));
    await until(() => got.length === 1);
    expect(got[0]).toMatchObject({ seq: 2, type: "prompt", message: "mine" });
  });

  it("backs off and retries after a 5xx", async () => {
    const ch = await open();
    let calls = 0;
    gw.down = async () => {
      calls++;
      if (calls <= 2) return { status: 502 };
      return { status: 200, messages: [down(1, { type: "prompt", message: "x" })] };
    };
    const got: AgentDownMessage[] = [];
    ch.onDown((m) => got.push(m));
    await until(() => got.length === 1);
    expect(got[0]!.type).toBe("prompt");
  });

  it("delivers a 410 on /down as cancel and stops polling", async () => {
    const ch = await open();
    gw.down = async () => ({ status: 410 });
    const got: AgentDownMessage[] = [];
    ch.onDown((m) => got.push(m));
    await until(() => got.length === 1);
    expect(got[0]!.type).toBe("cancel");
    await new Promise((r) => setTimeout(r, 50));
    expect(gw.downAfters()).toHaveLength(1);
  });

  it("carries a whole runAgent run: ready, ask answered over /down, final reply acked by the 2xx", async () => {
    const ch = await open();
    let started = false;
    let answered = false;
    gw.down = async () => {
      // Answer ready with the run's config and goal (contract v2).
      if (!started && gw.ups().some((m) => m.type === "ready")) {
        started = true;
        return {
          status: 200,
          messages: [down(1, { type: "config", config: { version: 2 } }), down(2, { type: "prompt", message: "g" })],
        };
      }
      // Answer once the question has been posted.
      if (!answered && gw.ups().some((m) => m.type === "reply" && !m.final)) {
        answered = true;
        return { status: 200, messages: [down(3, { type: "prompt", message: "blue" })] };
      }
      await new Promise((r) => setTimeout(r, 10));
      return { status: 200, messages: [] };
    };
    await runAgent(async (s) => `you said ${await s.ask("colour?")}`, {
      channel: ch,
      config: { runId: RUN },
      replyAckRetryMs: 5,
      replyAckTimeoutMs: 5_000,
    });
    const types = gw.ups().map((m) => `${m.type}${m.type === "reply" ? (m.final ? ":final" : ":ask") : ""}`);
    // Each concluding message posted exactly once: its 2xx was the ack.
    expect(types).toEqual(["ready", "reply:ask", "reply:final"]);
    expect(gw.ups().at(-1)).toMatchObject({ type: "reply", message: "you said blue", final: true });
  });

  it("refuses to build without a secret or with a non-http URL", () => {
    expect(() => new HttpChannel("http://x/callback/a/b", "", RUN)).toThrow();
    expect(() => new HttpChannel("nats://x", SECRET, RUN)).toThrow();
    expect(() => HttpChannel.fromConfig({ runId: RUN })).toThrow();
  });
});
