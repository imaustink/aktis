# Agents: builtin and pod

An Agent is offered and launched from its **serving AgentRevision**
(`Agent.status.servingRevision`, [ADR
0065](../../../../docs/adr/0065-agent-runtime-cr-hierarchy.md) §2): the
immutable config core-controller compiled from the Agent, its AgentTemplate,
AgentRuntime, ModelConfig, Tools, MCPServers and Skills. catalog-sync watches
Agents and AgentRevisions and indexes one descriptor per Agent whose serving
revision is `Ready`. An Agent without one is not offered, so it cannot be
delegated to or forced.

The revision's runtime type picks the workflow:

| `spec.runtime.type` | Workflow | Where it runs |
| ------------------- | -------- | ------------- |
| `builtin` | `AgentWorkflow` | in the engine: the plan/act loop on the revision's model |
| `claudeCode`, `opencode`, `byo` | `BridgedAgentWorkflow` | an `AgentRun` pod, driven over the runtime contract |

Both speak the same parent-facing protocol, so a conversation cannot tell
them apart.

## What both take from the revision

- **Prompt:** `spec.systemPrompt`. The builtin loop appends each skill's
  markdown; a pod reads skills from `/etc/aktis/skills/<name>`.
- **Tools:** `spec.tools`, the compiled manifest. Each entry has its name
  (an MCP tool is `<server>__<tool>`), kind (`Tool` or `MCPServer`), target,
  description, input/`inputSchema`, effective `approval` and effective
  `access`. Before the episode starts, `ResolveAgentTools` drops every entry
  whose access does not admit the **caller**, and reads a local Tool's
  package from the catalog. What remains is the only set the agent may call:
  a call naming anything else is refused (builtin: a failed action; pod:
  `tool_result` with `ok: false`).
- **Approval:** an entry whose approval is `always` pauses for a human
  before it runs, whichever runtime asked. The turn's reply is the approval
  prompt and the next turn's answer decides; a denial or a timeout
  (`approvalTimeoutSeconds`) is reported as a refusal, and the tool never
  runs.
- **Dispatch:** an MCP tool goes through the mcp-broker
  (`POST /servers/<server>/tools/<remoteName>/call`, carrying the caller's
  roles and principals, which the broker checks against the MCPServer's
  per-tool access), a local Tool runs in its executor sidecar, a job Tool runs
  as a `ToolRun`. A tool that declares identity providers is credential-gated
  first.
- **Sub-agents:** `spec.subAgents`, each resolved under the caller's access.

## Builtin

`AgentWorkflow` plans each step with `PlanAgentAction` on the revision's
model (`spec.model`, from its ModelConfig). Providers `openai` and
`openai-compatible` (with `endpoint`) are supported; the API key is read per
call from the ModelConfig's `credential.secretKeyRef`, in the ModelConfig's
namespace, so the worker needs `get` on that Secret. A per-caller credential
(`identityProvider`) is not supported by the builtin loop yet. An Agent with
no ModelConfig cannot plan: core-controller refuses to compile one for a
builtin runtime, and the engine fails the step if it ever sees one.

## Pod: `BridgedAgentWorkflow`

`BridgedAgentWorkflow` creates the `AgentRun` CR with `agentRef` and
`revisionRef` (the revision the engine offered, so the pod starts on exactly
that config), and the agent talks to the workflow over HTTP on the engine
gateway's callback listener
([ADR 0064](../../../../docs/adr/0064-remove-nats-and-redis.md) §3,
[`internal/gateway/agentchannel.go`](../internal/gateway/agentchannel.go)).
The channel is the run's HMAC callback: the controller gives the pod
`AKTIS_CALLBACK_URL` (`<base>/callback/<workflowId>/<runId>`),
`AKTIS_CALLBACK_SECRET` (this run's own key, from the `<run>-callback-<random>`
Secret the worker writes; see
[`internal/messaging/runkey.go`](../internal/messaging/runkey.go)) and
`AKTIS_RUN_ID`. With the telemetry variables
(`OTEL_*`, `TRACEPARENT`) and the revision's own `env`/`secretEnv` plus the
run's credential `secretEnv`, that is the pod's whole environment: runtime
contract v2 (ADR 0065 §3).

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

   | `config` field | From the serving AgentRevision, or the run |
   | -------------- | ------------------------------------------ |
   | `version` | `2` |
   | `systemPrompt` | `spec.systemPrompt` |
   | `model` | `spec.model`: provider, model, endpoint (the pod reads its own credential from env) |
   | `maxIterations` | `spec.maxIterations`, if set |
   | `outputSchema` | `spec.outputSchema`, if set |
   | `runtimeOptions` | `spec.runtimeOptions`, if set, unchanged (the generic runtimes read `workflow` from it) |
   | `tools` | `spec.tools` after the caller's access: name, description, input, `inputSchema`, and `requireApproval` when the effective approval is `always` |
   | `skills` | `spec.skills`: each name and its path (`/etc/aktis/skills/<name>`, where the controller mounts it) |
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

### Tool calls

A `tool_call` naming a tool outside the run's resolved list is answered
`ok: false` at once. One that needs approval waits for the human as above,
while later up-messages queue; the `tool_result` then carries the result, or
`ok: false` with `approval_denied` / `approval_timeout`. The agent's own
`requireApproval` handling is a convenience: the engine enforces approval
whatever the runtime does.

### Delivery

Because the workflow owns both sides, any gateway replica can carry any
message and a rollout strands nothing: there is no subscription to re-attach.

Upstream's ADR 0033 makes an agent **hold** its concluding `reply` (or
`failed`), re-offering it until acked. Over HTTP the 2xx for that POST *is*
the ack: `@aktis/agent-runtime`'s `HttpChannel` delivers it to the runtime as
the `reply_ack`, and since the gateway answers only after Temporal accepted
the signal, a gateway crash in between leaves the agent still holding, which
is the recoverable state. The workflow de-duplicates **every** up-message by
`seq`, since an HTTP retry after a lost response could otherwise repeat a
`tool_call` and run the tool twice.

The worker needs `CALLBACK_BASE_URL`, which tool runs already require.
Without it only builtin agents can run. A ready agent that goes silent for
`AGENT_IDLE_TIMEOUT_SECONDS` (default 10 minutes) is given up on and its
`AgentRun` stopped.

## Identity gate

If the revision declares `identity.identityProviders`, the authorization
pre-flight runs in the **parent conversation** before any child starts
(upstream ADR 0030: one owner, plain control flow, no model call involved).
Missing links → the turn's reply is the link instruction, and the pending
anchor captures the original goal so the resume re-delegates what the user
actually asked for. Whether a link completed is decided by re-running the
pre-flight, never by the user saying they linked it.

What reaches the run is a **reference** to the Secret holding its
caller-scoped credentials (`AgentRun.spec.secretEnv`). Values never enter
workflow state, because anything a workflow holds is written to Temporal
event history in the clear.

Real store: `IDENTITY_LINK_GATEWAY_URL` / `IDENTITY_LINK_GATEWAY_TOKEN`
pointing at Aktis's integration-gateway. Dev fallback:
`IDENTITY_LINKS` / `IDENTITY_LINK_URLS` env JSON.

## Replay and the v1alpha2 cutover

A conversation's history records the agent descriptor of each delegation. A
descriptor recorded before v1alpha2 has no runtime type; it is routed from
its old `bridged` / `stepToolRef` fields, so a replaying conversation starts
the child type it started then. `AgentWorkflow` and `BridgedAgentWorkflow`
runs in flight at the cutover are not replay-compatible (their input and
tool resolution changed): drain them before upgrading.

## History

Until ADR 0065 phase 2b the workflow was picked by Agent annotations:
`durable-agents.dev/bridged` for an AgentRun pod, and
`durable-agents.dev/step-tool` for `PodAgentWorkflow`, which ran a pod agent
as a sequence of one-shot "checkpoint-resume" step Jobs. No agent shipped
with a step tool, and `PodAgentWorkflow` was removed with the annotations.
Tools, approvals and the prompt came from `Agent.spec` (`toolRefs`,
`approvalDefault`, `agentPrompt`, `model`) rather than a compiled revision.
