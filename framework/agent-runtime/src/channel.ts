import { createHmac, timingSafeEqual } from "node:crypto";
import { AgentDownMessageSchema, type AgentDownMessage, type AgentUpMessage } from "@aktis/messaging";
import { AgentConfigError, type AgentRuntimeConfig } from "./config.js";

/**
 * Transport-agnostic two-way channel for one agent run. The runtime depends on
 * this interface, not on a transport: {@link HttpChannel} is the production
 * implementation, and `createInProcessChannel` runs an agent with no
 * orchestrator at all.
 */
export interface AgentChannel {
  /** Publish an up-message (agent -> orchestrator). */
  publishUp(msg: AgentUpMessage): Promise<void>;
  /** Register the handler invoked for each validated down-message (orchestrator -> agent). */
  onDown(handler: (msg: AgentDownMessage) => void): void;
  /** Stop receiving and release the connection. */
  close(): Promise<void>;
}

export interface HttpChannelOptions {
  /** Injectable for tests. */
  fetchImpl?: typeof fetch;
  /**
   * Timeout for one down long poll. The gateway holds an empty poll for ~25 s,
   * so this must sit comfortably above that (default 40 s).
   */
  pollTimeoutMs?: number;
  /** Timeout for one up POST (default 30 s). */
  upTimeoutMs?: number;
  /** First back-off after a failed poll (default 1 s); doubles up to {@link maxBackoffMs}. */
  minBackoffMs?: number;
  /** Back-off ceiling for failed polls and up retries (default 10 s). */
  maxBackoffMs?: number;
  /**
   * How long, from when it is published, one up-message is retried through transient failures (a
   * network error, 429 or 5xx -- a gateway pod rolling) before
   * {@link HttpChannel.publishUp} gives up and throws (default 120 s).
   * Retrying is safe: the workflow acts on each seq once.
   */
  upRetryBudgetMs?: number;
}

/** Thrown by {@link HttpChannel.publishUp} when the gateway does not accept a message. */
export class HttpChannelError extends Error {
  constructor(
    readonly status: number | undefined,
    message: string,
  ) {
    super(message);
    this.name = "HttpChannelError";
  }
}

/**
 * The agent channel over HTTP to the engine gateway (docs/adr/0064 §3). The
 * run's callback URL (`AKTIS_CALLBACK_URL`, `<base>/callback/<wf>/<runId>`)
 * is also its channel:
 *
 * - **Up:** `POST <callbackUrl>/up` with the message's wire JSON, signed
 *   `x-signature: sha256=<hmac-sha256(secret, body)>`. A transient failure
 *   (network error, 429, 5xx) is retried with back-off for up to
 *   `upRetryBudgetMs`, so a gateway rollout costs a delay, not the run; the
 *   workflow acts on each seq once. Any other non-2xx, or a failure past the
 *   budget, throws. Up-messages go one at a time, in publish order. A 2xx for a
 *   concluding message (`reply`/`failed`) means Temporal has it, so it is
 *   delivered to the runtime as that seq's `reply_ack` (ADR 0033): the gateway
 *   never sends one itself.
 * - **Down:** a loop of signed `POST <callbackUrl>/down` with
 *   `{"after": <highest down seq received>}`, answered with
 *   `{"messages": [...]}` (empty after ~25 s of nothing), signed by the gateway
 *   the same way over its exact body. An unsigned or mis-signed answer, or a
 *   message for another run, is never delivered. Failures back off
 *   1 s doubling to 10 s.
 *
 * A 410 from either side means the workflow is gone: the run is over, and it
 * is delivered as a `cancel`.
 */
export class HttpChannel implements AgentChannel {
  private readonly upUrl: string;
  private readonly downUrl: string;
  private readonly doFetch: typeof fetch;
  private readonly pollTimeoutMs: number;
  private readonly upTimeoutMs: number;
  private readonly minBackoffMs: number;
  private readonly maxBackoffMs: number;
  private readonly upRetryBudgetMs: number;
  private downHandler: ((msg: AgentDownMessage) => void) | undefined;
  /** Highest down seq delivered; the next poll's `after`. */
  private after = 0;
  private closed = false;
  private cancelled = false;
  private readonly stop = new AbortController();
  private loop: Promise<void> | undefined;
  /**
   * Tail of the up-message queue. Up-messages are POSTed one at a time, in
   * the order they were published: concurrent POSTs (and per-message
   * retries) could land signal N+1 at the workflow before signal N, and the
   * workflow de-duplicates by seq but never reorders, so streamed text would
   * reach the chat garbled.
   */
  private upQueue: Promise<void> = Promise.resolve();

  constructor(
    callbackUrl: string,
    private readonly secret: string,
    private readonly runId: string,
    opts: HttpChannelOptions = {},
  ) {
    let parsed: URL;
    try {
      parsed = new URL(callbackUrl);
    } catch {
      throw new AgentConfigError(`invalid callback URL: ${callbackUrl}`);
    }
    if (parsed.protocol !== "http:" && parsed.protocol !== "https:") {
      throw new AgentConfigError(`callback URL must be http(s): ${parsed.protocol}`);
    }
    if (!secret) throw new AgentConfigError("HttpChannel needs a callback secret (AKTIS_CALLBACK_SECRET)");
    const base = parsed.toString().replace(/\/+$/, "");
    this.upUrl = `${base}/up`;
    this.downUrl = `${base}/down`;
    this.doFetch = opts.fetchImpl ?? fetch;
    this.pollTimeoutMs = opts.pollTimeoutMs ?? 40_000;
    this.upTimeoutMs = opts.upTimeoutMs ?? 30_000;
    this.minBackoffMs = opts.minBackoffMs ?? 1_000;
    this.maxBackoffMs = opts.maxBackoffMs ?? 10_000;
    this.upRetryBudgetMs = opts.upRetryBudgetMs ?? 120_000;
  }

  /** Builds the channel from a loaded runtime config. */
  static fromConfig(config: AgentRuntimeConfig, opts?: HttpChannelOptions): HttpChannel {
    if (!config.callbackUrl || !config.callbackSecret) {
      throw new AgentConfigError("HttpChannel needs config.callbackUrl and config.callbackSecret (AKTIS_CALLBACK_URL, AKTIS_CALLBACK_SECRET)");
    }
    return new HttpChannel(config.callbackUrl, config.callbackSecret, config.runId, opts);
  }

  /**
   * Sends `msg` once every message published before it has had its final
   * answer (2xx, 410, a rejection or an exhausted retry budget). The returned
   * promise settles for this message alone; one message failing does not
   * hold back or fail the ones queued behind it. The retry budget counts
   * from here, not from when the message reaches the head of the queue, so
   * a backlog built up during an outage drains in one budget rather than
   * one budget per message.
   */
  publishUp(msg: AgentUpMessage): Promise<void> {
    const deadline = Date.now() + this.upRetryBudgetMs;
    const sent = this.upQueue.then(() => this.sendUp(msg, deadline));
    this.upQueue = sent.then(
      () => undefined,
      () => undefined,
    );
    return sent;
  }

  private async sendUp(msg: AgentUpMessage, deadline: number): Promise<void> {
    if (this.cancelled) return; // the run is over; nobody is listening
    const body = JSON.stringify(msg);
    let backoff = this.minBackoffMs;
    let res: Response;
    for (;;) {
      let failure: string;
      try {
        res = await this.post(this.upUrl, body, this.upTimeoutMs);
        if (!(res.status === 429 || res.status >= 500)) break;
        failure = `HTTP ${res.status}`;
      } catch (err) {
        if (this.closed) throw err;
        failure = err instanceof Error ? err.message : String(err);
      }
      if (this.closed || this.cancelled || Date.now() + backoff > deadline) {
        throw new HttpChannelError(undefined, `agent channel: POST /up (${msg.type}, seq ${msg.seq}) failed: ${failure}`);
      }
      console.error(`[agent-runtime] POST /up (${msg.type}, seq ${msg.seq}) failed (${failure}); retrying in ${backoff}ms`);
      await this.sleep(backoff);
      backoff = Math.min(backoff * 2, this.maxBackoffMs);
    }
    if (res.status === 410) {
      this.deliverCancel("the run is over (the gateway answered 410)");
      return;
    }
    if (!res.ok) {
      throw new HttpChannelError(res.status, `agent channel: POST /up (${msg.type}, seq ${msg.seq}) answered HTTP ${res.status}`);
    }
    if (msg.type === "reply" || msg.type === "failed") {
      this.deliver({ type: "reply_ack", ackSeq: msg.seq, agent_run_id: this.runId, seq: 0, ts: new Date().toISOString() });
    }
  }

  onDown(handler: (msg: AgentDownMessage) => void): void {
    this.downHandler = handler;
    this.loop ??= this.poll();
  }

  async close(): Promise<void> {
    this.closed = true;
    this.stop.abort();
    await this.loop;
  }

  private async poll(): Promise<void> {
    let backoff = this.minBackoffMs;
    while (!this.closed && !this.cancelled) {
      let failure: string;
      try {
        const res = await this.post(this.downUrl, JSON.stringify({ after: this.after }), this.pollTimeoutMs);
        if (res.status === 410) {
          this.deliverCancel("the run is over (the gateway answered 410)");
          return;
        }
        if (res.ok) {
          // The answer carries the run's config, its write gate among it, so
          // it is only used when the gateway signed its exact body.
          const text = await res.text();
          if (this.signatureMatches(text, res.headers.get("x-signature"))) {
            this.receive(JSON.parse(text));
            backoff = this.minBackoffMs;
            continue;
          }
          failure = "the response is unsigned or its signature does not match";
        } else {
          failure = `HTTP ${res.status}`;
        }
      } catch (err) {
        if (this.closed) return;
        failure = err instanceof Error ? err.message : String(err);
      }
      console.error(`[agent-runtime] down poll failed (${failure}); retrying in ${backoff}ms`);
      await this.sleep(backoff);
      backoff = Math.min(backoff * 2, this.maxBackoffMs);
    }
  }

  /** Whether `header` is this channel's HMAC of `body` (timing-safe). */
  private signatureMatches(body: string, header: string | null): boolean {
    if (!header) return false;
    const expected = Buffer.from(this.sign(body));
    const got = Buffer.from(header);
    return got.length === expected.length && timingSafeEqual(got, expected);
  }

  private sign(body: string): string {
    return `sha256=${createHmac("sha256", this.secret).update(body).digest("hex")}`;
  }

  /**
   * Delivers a poll's messages in seq order, dropping any already seen and
   * any addressed to another run (the callback secret is not per run, so a
   * signed answer captured from another run must not be replayed into this one).
   */
  private receive(body: unknown): void {
    const raw = (body as { messages?: unknown } | null)?.messages;
    if (!Array.isArray(raw)) return;
    const msgs: AgentDownMessage[] = [];
    for (const m of raw) {
      const parsed = AgentDownMessageSchema.safeParse(m);
      // Drop messages that don't match the protocol rather than crashing the
      // agent loop on a malformed control message.
      if (!parsed.success) continue;
      if (parsed.data.agent_run_id !== this.runId) {
        console.error(`[agent-runtime] dropping a down-message (seq ${parsed.data.seq}) addressed to run ${parsed.data.agent_run_id}, not ${this.runId}`);
        continue;
      }
      msgs.push(parsed.data as AgentDownMessage);
    }
    msgs.sort((a, b) => a.seq - b.seq);
    for (const m of msgs) {
      if (m.seq <= this.after) continue;
      this.after = m.seq;
      this.deliver(m);
      if (this.closed || this.cancelled) return;
    }
  }

  private deliverCancel(reason: string): void {
    if (this.cancelled) return;
    this.cancelled = true;
    this.deliver({ type: "cancel", reason, agent_run_id: this.runId, seq: 0, ts: new Date().toISOString() });
  }

  private deliver(msg: AgentDownMessage): void {
    if (msg.type === "cancel") this.cancelled = true;
    this.downHandler?.(msg);
  }

  private async post(url: string, body: string, timeoutMs: number): Promise<Response> {
    const signature = this.sign(body);
    return this.doFetch(url, {
      method: "POST",
      headers: { "content-type": "application/json", "x-signature": signature },
      body,
      signal: AbortSignal.any([this.stop.signal, AbortSignal.timeout(timeoutMs)]),
    });
  }

  private sleep(ms: number): Promise<void> {
    const signal = this.stop.signal;
    return new Promise((resolve) => {
      const done = (): void => {
        clearTimeout(timer);
        signal.removeEventListener("abort", done);
        resolve();
      };
      const timer = setTimeout(done, ms);
      signal.addEventListener("abort", done, { once: true });
    });
  }
}
