# Pod agents

Two ways to run an agent that needs a real container environment. Both speak
the same parent-facing protocol, so a conversation cannot tell them apart.

| | When to use it |
| - | -------------- |
| **Bridged** (`durable-agents.dev/bridged: "true"`) | An **existing** upstream agent — `claude-code-swe-agent`, `opencode-swe-agent`. Launched as the ordinary `AgentRun` it always was, driven over its bidirectional agent protocol, carried over HTTP. |
| **Checkpoint-resume** (`durable-agents.dev/step-tool`) | A **new** agent, where no pod need exist while a human thinks. The rest of this document. |

## Bridged: an unmodified upstream agent

`BridgedAgentWorkflow` creates the `AgentRun` CR, and the agent talks to the
workflow over HTTP on the engine gateway's callback listener
([ADR 0064](../../../../docs/adr/0064-remove-nats-and-redis.md) §3,
[`internal/gateway/agentchannel.go`](../internal/gateway/agentchannel.go)).
The channel is the run's HMAC callback: the controller gives the pod
`AKTIS_CALLBACK_URL` (`<base>/callback/<workflowId>/<runId>`),
`AKTIS_CALLBACK_SECRET` and `AKTIS_RUN_ID`. With the telemetry variables
(`OTEL_*`, `TRACEPARENT`) and the Agent's own `env`/`secretEnv` plus the run's
credential `secretEnv`, that is the pod's whole environment: runtime contract
v2 ([ADR 0065](../../../../docs/adr/0065-agent-runtime-cr-hierarchy.md) §3).

- **Up:** the agent POSTs each message to `<callbackUrl>/up`, HMAC-signed like
  a tool event. The gateway validates it against the wire contract and
  signals the workflow (`agent-run-up::<runId>`). It answers 202 once Temporal
  has the signal, 410 if the workflow is gone, 401 for a bad signature, 400
  for a contract violation and 502 if the signal could not be delivered.
- **Down:** the workflow appends down-messages (`config`, `prompt`, `cancel`,
  `tool_result`) to an outbox in its own state and serves it from the
  `agent-down` query. The agent long-polls `<callbackUrl>/down` with the
  signed body `{"after": <highest seq it has>}`; the gateway queries the
  outbox every 500 ms and answers as soon as there is something newer, or with
  an empty list after 25 s. Queries write no history, so an idle agent costs
  the workflow nothing. A 200 answer is signed with the callback secret over
  its exact body (`x-signature`), since it carries the run's write gate; the
  runtime drops an unsigned or mis-signed answer and any message for another
  run.

### Startup: `ready`, `config`, goal

The agent's first message is `ready` with `contractVersion: 2`. On it the
workflow queues, once:

1. a `config` carrying everything the run needs (built by `runConfig` in
   [`bridged_agent_workflow.go`](../internal/temporal/workflows/bridged_agent_workflow.go)):

   | `config` field | From |
   | -------------- | ---- |
   | `version` | `2` |
   | `systemPrompt` | `Agent.spec.agentPrompt` |
   | `model.model` | `Agent.spec.model`, if set (no provider: the runtime knows it) |
   | `maxIterations` | `Agent.spec.maxIterations`, if set |
   | `tools` | the Agent's `toolRefs`, resolved for the run: name, description, input, an MCP tool's `inputSchema`, and `requireApproval` from the Tool's `approval` (or the Agent's `approvalDefault`; informational, not yet enforced on bridged `tool_call`) |
   | `skills` | `Agent.spec.skills`: each name and `/etc/aktis/skills/<name>`, where the controller mounts it |
   | `readOnly`, `params`, `outcome` | the run (its EventTrigger target) |
   | `identityMode` | the authorization pre-flight's decision |
   | `captureContent` | the launch's content decision after the deployment ceiling (ADR 0050 §5) |

2. the goal, as the first `prompt` after the `config`. A follow-up turn
   forwarded while the pod was still starting can sit in the outbox ahead of
   the `config`; the runtime drops it rather than take it for the goal.

A `ready` without `contractVersion`, or with one below 2, fails the run with
code `contract_version` and stops its `AgentRun`. An image built on an older
`@aktis/agent-runtime` never gets that far: it needs `RECIPE_CALLBACK_*`,
`AGENT_RUN_ID` and `AGENT_GOAL`, which the controller no longer sets, so its
pod exits at start-up and the run fails `not_ready`. The same values stay
on the `AgentRun` spec (`goal`, `readOnly`, `params`, ...) as a record of the
run; the controller does not put them in the pod. Runs started before
contract v2 replay without the config (workflow version
`agent-runtime-contract-v2`).

Because the workflow owns both sides, any gateway replica can carry any
message and a rollout strands nothing: there is no subscription to re-attach.

Upstream's ADR 0033 makes an agent **hold** its concluding `reply` (or
`failed`), re-offering it until acked. Over HTTP the 2xx for that POST *is*
the ack: `@aktis/agent-runtime`'s `HttpChannel` delivers it to the runtime as
the `reply_ack`, and since the gateway answers only after Temporal accepted
the signal, a gateway crash in between leaves the agent still holding, which
is the recoverable state. The hold is now just a delivery retry against a
gateway that is briefly unreachable. The workflow de-duplicates **every**
up-message by `seq`, since an HTTP retry after a lost response could otherwise
repeat a `tool_call` and run the tool twice.

The worker needs only `CALLBACK_BASE_URL`, which tool runs already require.
A ready agent that goes silent for `AGENT_IDLE_TIMEOUT_SECONDS` (default 10
minutes) is given up on and its `AgentRun` stopped.

## Checkpoint-resume: the contract for new agents

Heavyweight agents that need a real container environment (opencode-swe-agent
running git + a coding CLI) don't fit the declarative `AgentWorkflow` loop.
As bridged agents they run as long-lived `AgentRun` Jobs holding a
bidirectional conversation — including idling alive while a human
answers `session.ask()`. Here they become **checkpoint-resume Jobs**:

- Each work step is one ordinary tool Job (a `ToolRun`), launched by
  `PodAgentWorkflow` and reported over the ordinary HMAC event stream.
- A step that needs the human returns a **question envelope** and exits.
  The workflow waits durably; nothing runs while the human thinks.
- The next step is a fresh Job carrying the agent's continuation token, so
  state rides git/the token (branch-as-state), never a live process.

## Wiring an agent

1. Ship the agent's step image as a **Tool CR** (e.g. `swe-step`). It is a
   normal tool: input on argv, events to `RECIPE_CALLBACK_URL`, HMAC-signed.
   It needn't be retrievable — no skill has to reference it.
2. Declare the **Agent CR** as usual (description, allowedRoles,
   orchestratorPrompt, identityProviders…) and add the annotation:

   ```yaml
   metadata:
     annotations:
       durable-agents.dev/step-tool: swe-step
   ```

   catalog-sync decodes this into `AgentDescriptor.StepToolRef`, which
   routes delegation to `PodAgentWorkflow` instead of the declarative loop.

## The step contract (what the image must do)

Input: argv[1] is the step input. It may begin with a leading
`<!-- continuation: <token> -->` marker — the agent's own opaque resume
state from the previous step (strip it; its content is yours). The first
step of an episode gets the user's goal; later steps get the user's answer
to your question.

Output: emit the usual `accepted → progress* → succeeded|failed` stream.
The `succeeded` event's `result` is the envelope:

```json
{
  "status": "question" | "final",
  "message": "the question for the user, or the final answer",
  "continuation": "opaque resume token (repo/branch/PR/session…)"
}
```

Then **exit 0**. `status: "question"` means: the workflow relays `message`
to the user, waits (hours are fine — no pod exists), and launches the next
step with the answer + your `continuation`. `status: "final"` ends the
episode; the token is banked per-agent in the conversation and prepended to
this agent's next episode.

A plain string `result` is treated as `{"status": "final"}` — any ordinary
tool can serve as a degenerate one-shot agent.

## Identity gate

If the Agent CR declares `identityProviders`, the authorization pre-flight
runs in the **parent conversation** before any child starts (upstream ADR
0030 — one owner, plain control flow, no model call involved). Missing links
→ the turn's reply is the link instruction, and the pending anchor captures
the original goal so the resume re-delegates what the user actually asked
for. Whether a link completed is decided by re-running the pre-flight, never
by the user saying they linked it.

`PodAgentWorkflow` performs no gate of its own — a second one would be a
second copy of credential keying. What arrives is a **reference** to the
Secret holding this run's caller-scoped credentials, attached to every step
Job as `ToolRunSpec.secretEnv`. Values never enter workflow state, because
anything a workflow holds is written to Temporal event history in the clear.

Real store: `IDENTITY_LINK_GATEWAY_URL` / `IDENTITY_LINK_GATEWAY_TOKEN`
pointing at Aktis's integration-gateway. Dev fallback:
`IDENTITY_LINKS` / `IDENTITY_LINK_URLS` env JSON.

## Adapting opencode-swe-agent (upstream follow-ups)

The current image speaks `@aktis/agent-runtime`'s two-way channel. The
adapter change: replace `runAgent(handler)` with the tool contract —
`extractContinuationToken(argv[1])` (already exists as `marker.ts` +
`continuation.ts` logic), run one opencode step, and emit the envelope via
the existing `@aktis/messaging` CallbackSink instead of a channel
reply. `session.ask()` becomes "return a question envelope and exit."

Known upstream gaps:

1. ~~**Per-user token injection**~~ — **closed.** `ToolRunSpec.secretEnv` landed
   upstream with ADR 0032 §1; `LaunchSpec.SecretEnv` carries it here, and A4's
   authorization pre-flight resolves the token and writes it to the per-run
   Secret the step Job references. End to end, no gap left.
2. ~~**opencode image adaptation**~~ — **no longer required.** ADR 0002's D2
   keeps the bridged `AgentRun` channel alongside checkpoint-resume, so
   `opencode-swe-agent` and `claude-code-swe-agent` run unchanged via the
   bridge. Adapting an image to the step contract is now an optimisation (no
   pod idles on a human), not a precondition for anything.
