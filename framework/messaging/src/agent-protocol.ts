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
 * - **down** (orchestrator -> agent): `config` (everything the run needs,
 *   sent once after `ready`), `prompt` (a user turn — the initial goal or any
 *   follow-up), `cancel`, `signal`, `reply_ack`, `tool_result`.
 *
 * **Contract v2 (docs/adr/0065 §3).** The agent's `ready` declares the
 * `contractVersion` it implements; the orchestrator answers with one `config`
 * and then the goal as the first `prompt`. The pod's env carries only
 * bootstrap values (callback URL and secret, run id, telemetry).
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
 * **Sub-agent tool calls (issue #87, docs/adr/0028).** `tool_call`/
 * `tool_result` (correlated by `callId`) let a sub-agent's OWN internal loop
 * call a `Tool` CR named in its launching `Agent.spec.toolRefs`, dispatched by the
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
  // `contractVersion` is the runtime contract it implements (ADR 0065).
  AgentMessageBaseSchema.extend({
    type: z.literal("ready"),
    contractVersion: z.number().int().nonnegative().optional(),
  }),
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

/** The model a run uses (credentials reach the runtime separately). */
export const ModelSpecSchema = z.object({
  provider: z.string().optional(),
  model: z.string(),
  endpoint: z.string().optional(),
});
export type ModelSpec = z.infer<typeof ModelSpecSchema>;

/** One tool a run may call through `tool_call`. */
export const ToolSpecSchema = z.object({
  /** The name to send as `tool_call.tool`. */
  name: z.string(),
  description: z.string().optional(),
  /** What the tool takes, in words, when it has no `inputSchema`. */
  input: z.string().optional(),
  /** A JSON Schema for the tool's input; without one the input is a single string. */
  inputSchema: z.record(z.string(), z.unknown()).optional(),
  /** Informational: not yet enforced on bridged tool_call (ADR 0065 phase 1). */
  requireApproval: z.boolean().optional(),
});
export type ToolSpec = z.infer<typeof ToolSpecSchema>;

/** One skill materialised into the pod's filesystem. */
export const SkillSpecSchema = z.object({
  name: z.string(),
  /** Absolute path of the skill's directory in the pod. */
  path: z.string(),
});
export type SkillSpec = z.infer<typeof SkillSpecSchema>;

/**
 * The compiled configuration of one agent run (ADR 0065 §3), carried by the
 * down `config` message. A runtime uses what it can and ignores the rest.
 */
export const AgentRunConfigSchema = z.object({
  /** The contract version this config follows. 2 is the first. */
  version: z.number().int().nonnegative(),
  systemPrompt: z.string().optional(),
  model: ModelSpecSchema.optional(),
  tools: z.array(ToolSpecSchema).optional(),
  skills: z.array(SkillSpecSchema).optional(),
  /** A JSON Schema the final reply's `result` must satisfy, when set. */
  outputSchema: z.record(z.string(), z.unknown()).optional(),
  maxIterations: z.number().int().nonnegative().optional(),
  /** The run must not write (ADR 0048). */
  readOnly: z.boolean().optional(),
  /** Structured run parameters (ADR 0048). */
  params: z.record(z.string(), z.string()).optional(),
  /** The structured outcome the run reports (ADR 0055), e.g. "verdict". */
  outcome: z.string().optional(),
  /** Whose identity writes act as (ADR 0049), e.g. "user", "app". */
  identityMode: z.string().optional(),
  /** Telemetry may record prompt and output text (ADR 0050 §5). */
  captureContent: z.boolean().optional(),
  /**
   * Free-form runtime options from the AgentTemplate (ADR 0065 §4). Not
   * interpreted by the contract; each runtime documents the keys it reads.
   */
  runtimeOptions: z.record(z.string(), z.unknown()).optional(),
});
export type AgentRunConfig = z.infer<typeof AgentRunConfigSchema>;

/** orchestrator -> agent. */
export const AgentDownMessageSchema = z.discriminatedUnion("type", [
  // Everything this run needs, sent once after `ready` and before the first
  // `prompt` (ADR 0065 §3).
  AgentMessageBaseSchema.extend({
    type: z.literal("config"),
    config: AgentRunConfigSchema,
  }),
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
  | (AgentMessageBase & { type: "ready"; contractVersion?: number })
  | (AgentMessageBase & { type: "progress"; stage?: string; message: string; pct?: number })
  | (AgentMessageBase & { type: "warning"; message: string })
  | (AgentMessageBase & { type: "reply"; message: string; final: boolean; result?: TResult; outcome?: Record<string, unknown> })
  | (AgentMessageBase & { type: "failed"; code: string; message: string })
  | (AgentMessageBase & { type: "tool_call"; callId: string; tool: string; input: string });

/** orchestrator -> agent message. */
export type AgentDownMessage =
  | (AgentMessageBase & { type: "config"; config: AgentRunConfig })
  | (AgentMessageBase & { type: "prompt"; message: string })
  | (AgentMessageBase & { type: "cancel"; reason?: string })
  | (AgentMessageBase & { type: "signal"; name: string; data?: unknown })
  | (AgentMessageBase & { type: "reply_ack"; ackSeq: number })
  | (AgentMessageBase & { type: "tool_result"; callId: string; ok: boolean; result?: unknown; error?: string });
