import { z } from "zod";

/**
 * Bidirectional control protocol for **agents** (sub-agent Jobs launched from
 * an `AgentRun`), distinct from the one-way {@link Event} stream that ordinary
 * tools emit. Where a tool runs once and reports `accepted -> progress* ->
 * succeeded|failed` in a single direction, an agent holds a live, two-way
 * conversation with the orchestrator for the life of its Job:
 *
 * - **up** (agent -> orchestrator): `ready`, `progress`, `warning`,
 *   `reply` (the concluding assistant message for the current turn), `failed`,
 *   `tool_call`.
 * - **down** (orchestrator -> agent): `prompt` (a user turn — the initial
 *   goal or any follow-up), `cancel`, `signal`, `reply_ack`, `tool_result`.
 *
 * `opencode_event`, `opencode_response`, `opencode_request`, `session_idle`
 * and `session_ended` are unused, kept only for wire compatibility
 * (docs/adr/0064).
 *
 * The protocol is transport-agnostic: messages are plain JSON validated by the
 * schemas below. The reference carrier is HTTP on the engine gateway's
 * callback port (docs/adr/0064 §3), reusing the run's callback URL and secret:
 * the agent sends each up-message with `POST <callbackUrl>/up` and long-polls
 * for down-messages with `POST <callbackUrl>/down`, every body HMAC-signed
 * (`x-signature: sha256=<hmac>`) exactly like a tool event.
 *
 * Human-in-the-loop is expressed WITHOUT a dedicated ask/answer message pair:
 * an agent asks the user a question simply by emitting a `reply` with
 * `final: false` (the question text becomes the turn's assistant message); the
 * user's answer arrives as the next `prompt`. The `@aktis/agent-runtime`
 * SDK layers an ergonomic `askUser()` helper over exactly this. Modeling a
 * question as "a non-final reply awaiting the next prompt" (rather than a
 * synchronous request/reply) is deliberate: a human may take arbitrarily long
 * and answer across chat turns, so no reply timeout can apply.
 *
 * **Live session tunnel (issue #81 follow-up, ADR 0026; unused since ADR
 * 0064).** An agent that runs
 * its own local HTTP+SSE server (today: `opencode-swe-agent` running
 * `opencode serve` on `127.0.0.1`, never exposed on the network) can be
 * driven live through this same up/down pair instead of a new network path:
 * the agent forwards every local SSE event as `opencode_event`, and the
 * orchestrator forwards an HTTP call into the local server as
 * `opencode_request`, correlated back via `opencode_response`. This is a
 * capability layered ON TOP of the ordinary `reply`/`prompt` contract, not a
 * replacement — an agent using it still emits a normal final `reply` when its
 * task concludes; `session_idle`/`session_ended` only describe whether the
 * agent is choosing to stay resident (and therefore tunnelable) afterward.
 * No agent or orchestrator sends these messages since ADR 0064; the types
 * stay in the schemas for wire compatibility.
 *
 * **Sub-agent tool calls (issue #87, docs/adr/0028).** `tool_call`/
 * `tool_result` is the same request/response shape as `opencode_request`/
 * `opencode_response` (correlated by an id, here `callId`) but for a
 * completely different purpose: letting a sub-agent's OWN internal loop call
 * a `Tool` CR named in its launching `Agent.spec.toolRefs`, dispatched by the
 * orchestrator exactly the way a Skill's tool call already is. The
 * `@aktis/agent-runtime` SDK layers `AgentSession.callTool()` over
 * this pair the same way it layers `askUser()` over a non-final `reply` --
 * the agent author never sees the up/down round-trip.
 */

/** Fields present on every agent protocol message, both directions. */
const AgentMessageBaseSchema = z.object({
  /** Correlation id = the AgentRun's name; shared by every message of one agent run. */
  agent_run_id: z.string(),
  /** Monotonic per-direction sequence number; ordering + dedupe. */
  seq: z.number().int().nonnegative(),
  /** ISO 8601 emission timestamp. */
  ts: z.string(),
});
type AgentMessageBase = z.infer<typeof AgentMessageBaseSchema>;

/** agent -> orchestrator. */
export const AgentUpMessageSchema = z.discriminatedUnion("type", [
  // Agent has booted, is receiving down-messages, and is ready to work.
  AgentMessageBaseSchema.extend({ type: z.literal("ready") }),
  // Incremental progress narration surfaced to the user.
  AgentMessageBaseSchema.extend({
    type: z.literal("progress"),
    stage: z.string().optional(),
    message: z.string(),
    pct: z.number().min(0).max(100).optional(),
  }),
  AgentMessageBaseSchema.extend({ type: z.literal("warning"), message: z.string() }),
  // The concluding assistant message for the current turn. `final: false`
  // means the agent is awaiting a further `prompt` (including the case where
  // `message` is a question to the user — HITL); `final: true` means the agent
  // considers the whole task complete and is exiting after this.
  AgentMessageBaseSchema.extend({
    type: z.literal("reply"),
    message: z.string(),
    final: z.boolean(),
    // Optional structured result for non-chat consumers (AgentRun status, etc.).
    result: z.unknown().optional(),
    // Runner-produced facts about the finished turn (docs/adr/0052 §2): a
    // JSON object, carried to the invocation record and the run-completion
    // event. Not the model's prose, and not `result` (a continuation token).
    outcome: z.record(z.string(), z.unknown()).optional(),
  }),
  // Terminal failure.
  AgentMessageBaseSchema.extend({
    type: z.literal("failed"),
    code: z.string(),
    message: z.string(),
  }),
  // One raw event read off the agent's local opencode server's `GET /event`
  // SSE stream, forwarded verbatim for a live viewer to render. Best-effort:
  // never required for the ordinary reply/prompt contract to function.
  // Unused; kept for wire compatibility (ADR 0064).
  AgentMessageBaseSchema.extend({
    type: z.literal("opencode_event"),
    event: z.unknown(),
  }),
  // Reply to a `opencode_request` down-message, correlated by `requestId`.
  // Unused; kept for wire compatibility (ADR 0064).
  AgentMessageBaseSchema.extend({
    type: z.literal("opencode_response"),
    requestId: z.string(),
    status: z.number().int(),
    body: z.unknown().optional(),
  }),
  // The agent has sent its final `reply` but is choosing to stay resident
  // (its local opencode server still tunnelable) until `liveUntil` unless it
  // sees more activity first. Purely informational -- the orchestrator uses
  // it to know a live tunnel still has somewhere to point.
  // Unused; kept for wire compatibility (ADR 0064).
  AgentMessageBaseSchema.extend({
    type: z.literal("session_idle"),
    liveUntil: z.string(),
  }),
  // The agent is about to exit (idle timeout or hard run timeout reached) --
  // lets the orchestrator proactively close any open live tunnel rather than
  // waiting for a stall/timeout on the consuming end.
  // Unused; kept for wire compatibility (ADR 0064).
  AgentMessageBaseSchema.extend({
    type: z.literal("session_ended"),
    reason: z.string(),
  }),
  // A sub-agent's own internal loop calling a Tool CR named in its launching
  // Agent's toolRefs (docs/adr/0028). Replied to via `tool_result`,
  // correlated by `callId` -- unlike `ask()`/`pendingAsk`, more than one may
  // be outstanding at once.
  AgentMessageBaseSchema.extend({
    type: z.literal("tool_call"),
    callId: z.string(),
    tool: z.string(),
    input: z.string(),
  }),
]);

/** orchestrator -> agent. */
export const AgentDownMessageSchema = z.discriminatedUnion("type", [
  // A user turn for the agent to act on: the initial goal (first `prompt`) or
  // any follow-up turn in the same conversation (HITL continuation).
  AgentMessageBaseSchema.extend({
    type: z.literal("prompt"),
    message: z.string(),
  }),
  // Ask the agent to stop and exit (user abandoned the conversation, timeout, etc.).
  AgentMessageBaseSchema.extend({
    type: z.literal("cancel"),
    reason: z.string().optional(),
  }),
  // Generic out-of-band control signal (extension point).
  AgentMessageBaseSchema.extend({
    type: z.literal("signal"),
    name: z.string(),
    data: z.unknown().optional(),
  }),
  // Forward an HTTP call into the agent's local opencode server (create/
  // continue a session, submit a prompt, fetch history, reply to a
  // permission request, ...). Replied to via `opencode_response`.
  // Unused; kept for wire compatibility (ADR 0064).
  AgentMessageBaseSchema.extend({
    type: z.literal("opencode_request"),
    requestId: z.string(),
    method: z.string(),
    path: z.string(),
    body: z.unknown().optional(),
  }),
  // Confirms a specific `reply`/`failed` up-message was actually RECEIVED,
  // identified by that message's `seq`. Only the concluding message carries
  // the turn's whole outcome, so losing it would turn a run that succeeded
  // into a turn that visibly failed; the agent therefore holds its concluding
  // message until this ack arrives. Over the HTTP carrier the gateway never
  // sends it: the agent-runtime's channel synthesizes it locally when the
  // gateway answers 2xx for a concluding message (meaning Temporal has the
  // signal), so the hold is a delivery retry -- the runtime re-sends until
  // that 2xx arrives. Narration (`progress`/`warning`) is deliberately NOT
  // acked: it is best-effort commentary, worthless once the turn it narrated
  // is over.
  AgentMessageBaseSchema.extend({
    type: z.literal("reply_ack"),
    ackSeq: z.number().int().nonnegative(),
  }),
  // Reply to a `tool_call` up-message, correlated by `callId` (docs/adr/0028).
  // Exactly one of `result`/`error` is meaningful depending on `ok`, mirroring
  // the up-message contract's own `reply`/`failed` split but folded into one
  // message type since it's always a direct reply to a specific call.
  AgentMessageBaseSchema.extend({
    type: z.literal("tool_result"),
    callId: z.string(),
    ok: z.boolean(),
    result: z.unknown().optional(),
    error: z.string().optional(),
  }),
]);

/** agent -> orchestrator message, parameterized by the agent's `final.result` shape. */
export type AgentUpMessage<TResult = unknown> =
  | (AgentMessageBase & { type: "ready" })
  | (AgentMessageBase & { type: "progress"; stage?: string; message: string; pct?: number })
  | (AgentMessageBase & { type: "warning"; message: string })
  | (AgentMessageBase & { type: "reply"; message: string; final: boolean; result?: TResult; outcome?: Record<string, unknown> })
  | (AgentMessageBase & { type: "failed"; code: string; message: string })
  // `event?` (not required) matches Zod's own inference for a `z.unknown()`
  // field (which admits `undefined`) -- keeping the hand-written type and
  // the schema's `z.infer` shape assignable to each other.
  | (AgentMessageBase & { type: "opencode_event"; event?: unknown })
  | (AgentMessageBase & { type: "opencode_response"; requestId: string; status: number; body?: unknown })
  | (AgentMessageBase & { type: "session_idle"; liveUntil: string })
  | (AgentMessageBase & { type: "session_ended"; reason: string })
  | (AgentMessageBase & { type: "tool_call"; callId: string; tool: string; input: string });

/** orchestrator -> agent message. */
export type AgentDownMessage =
  | (AgentMessageBase & { type: "prompt"; message: string })
  | (AgentMessageBase & { type: "cancel"; reason?: string })
  | (AgentMessageBase & { type: "signal"; name: string; data?: unknown })
  | (AgentMessageBase & { type: "reply_ack"; ackSeq: number })
  | (AgentMessageBase & { type: "opencode_request"; requestId: string; method: string; path: string; body?: unknown })
  | (AgentMessageBase & { type: "tool_result"; callId: string; ok: boolean; result?: unknown; error?: string });
