# 0064. NATS and Redis are removed: agents talk to their workflow over HTTP, and session state lives in workflows

Date: 2026-12-04

## Status

Proposed. Finishes what the engine's own ADR 0001 §6 decided ("NATS is
dropped") and its ADR 0002 deferred, and the move onto Temporal that
[0057](0057-event-runs-on-temporal.md) and
[0058](0058-more-durable-work-on-temporal.md) began. Supersedes
[0026](0026-live-opencode-session-nats-tunnel.md) (the live opencode tunnel)
and retires the transport half of [0033](0033-resumable-agent-turns.md).

## Context

After 0058 and [0063](0063-rest-of-orchestrator-in-go.md), Temporal holds the
durable state of every turn, event run and sync loop. Two other stateful
systems are still deployed beside it, each kept alive by a few remaining
callers.

**Redis** has two:

1. **agent-orchestrator's sticky read-only flag** (`facade.RedisSessionStore`).
   The flag is already decided and stored by `ConversationWorkflow`
   (`applyReadOnly`), at the head of the turn's update, before anything
   launches. The facade's copy only matters once the workflow has ended, and
   both expire after the same 30 idle minutes, so the copy adds nothing that
   lasts.
2. **integration-gateway's session pages** (`sessionpage.RedisStore`): the
   page's token, the issue it replies to, and the turn list.

Credentials left Redis in [0034](0034-durable-credential-store.md). Langfuse's
own Redis (an optional third-party chart, off by default) is not ours and is
unaffected.

**NATS** has one real caller: the bridged pod agents (`claude-code-swe-agent`
and `opencode-swe-agent`, both `durable-agents.dev/bridged: "true"`). A
worker-side bridge subscribes to each run's `agent.<run>.up` subject, turns
messages into workflow signals, and publishes down-messages. Everything else
on NATS is already dead or unused:

- **Tools report over the HMAC HTTP callback.** The engine never sets a
  ToolRun's `callback.natsSubject`, so `NatsSink` and the controller's NATS
  delivery mode have no caller.
- **The live opencode tunnel (0026) has no consumer.** The Go agent-orchestrator
  answers `GET /sessions/live` with `{live: false}` and serves none of
  `/agent-runs/:id/events` or `/agent-runs/:id/opencode`;
  `BridgedAgentWorkflow` ignores `opencode_event`, `opencode_response`,
  `session_idle` and `session_ended`. The session page's live branch can never
  be reached.

What the bridged channel actually carries is control traffic: `ready`,
progress, the question or final reply, `failed` and sub-agent `tool_call`s
going up; `prompt`, `cancel`, `tool_result` and `reply_ack` coming down. Every
up-message already ends as a workflow signal. NATS sits between an agent and
a workflow only to be re-translated, and it brings costs of its own:

- **Core NATS drops a message nobody is subscribed to.** 0033's
  re-offer-until-acked hold exists for that reason alone.
- **The subscription lives in one worker process.** After a rollout the new
  worker has none, so the bridged workflow re-attaches on a backoff whenever an
  agent goes quiet.
- **NATS subjects are unauthenticated.** Anyone in the cluster who knows a run
  id can publish a reply on its behalf. Tool callbacks are HMAC-signed.

## Decision

### 1. `ConversationWorkflow` is the session entity

The conversation workflow stops completing after 30 quiet minutes. Its idle
timeout becomes `CONVERSATION_IDLE_TIMEOUT_SECONDS` on the worker, default
**7 days**, read once at startup like `AGENT_IDLE_TIMEOUT_SECONDS`. A
mid-episode wait uses the longer of that and the existing 24 hours.
Continue-as-new every 40 turns still bounds history.

So the conversation's read-only mode, its per-tool and per-agent continuation
tokens and its event log outlive a lunch break. `SeedHistory` stays as the
fallback for a conversation older than the timeout.

agent-orchestrator's `SessionStore` (both implementations) is deleted with
`AGENT_REDIS_URL`, `AGENT_SESSION_TTL_SECONDS` and
`AGENT_SESSION_MAX_ENTRIES`. The facade no longer writes the flag before a
turn or reads it after; the workflow's `applyReadOnly` is the only place it is
decided. That keeps 0048's guarantee: the update records the mode before
`runAgentTurn` launches anything, and the update is durable.

### 2. A session page is a `SessionPage` workflow

Each page is one long-lived workflow on integration-gateway's worker, id
`<taskQueue>/session-page:<sessionId>`. This is the entity pattern 0058 §2
already uses for a Corpus.

- **The trigger's acknowledgement** starts it with the issue it replies to
  (signal-with-start, so a second acknowledgement finds the first page).
- **A turn** is an update that appends a pending turn and returns its index.
  The update is refused for a session with no page, which keeps today's rule:
  a session gets a page only once a trigger declaring
  `reply.github.sessionPage` has run on it.
- **A turn's outcome** is a signal.
- **The page itself** is a query.
- The workflow completes after 30 idle days, the TTL the Redis entries had, and
  continues as new every 200 turns.
- It keeps its latest 50 turns, numbered from the session's first, and caps
  each request, result and error at 8 KiB. Its state is carried across
  continue-as-new and returned by every query, so it has to stay well under
  Temporal's payload limit; the full result is in the issue comment anyway.

The in-memory store stays, for tests only. A committed history of the page
workflow is replayed by the package's tests, as 0057 §7 does for the run
workflows.

**The token is `<base64url session id>.<32 random bytes, base64url>`.** The
random half is generated once, in the workflow, and stored in its state. A
request decodes the session id, queries that page and compares the random half
in constant time. The token keeps its capability strength without a
token-to-session index and without a new signing secret. It reveals the
session id, which identifies the issue the link is posted on.

The live branch (the `LIVE` badge, `/sessions/:token/live-events`,
`/sessions/:token/live-prompt`, `Entry.Live`) and the orchestrator client's
`CheckLive`, `ProbeLive`, `OpenEventStream` and `ForwardOpencode` are deleted,
along with the facade's `/sessions/live`.

### 3. A pod agent talks to its workflow over HTTP

The agent channel moves onto the engine gateway's callback listener, the
cluster-internal port that already turns tool events into signals. An
AgentRun Job already receives `RECIPE_CALLBACK_URL`
(`<base>/callback/<workflowId>/<runId>`) and `RECIPE_CALLBACK_SECRET`, because
the CRD requires a callback. The channel reuses both, so the controller
injects nothing new:

- **Up: `POST <callbackUrl>/up`**, the agent message as the body, signed like a
  tool event (`x-signature: sha256=<hmac of the raw body>`). The gateway
  checks the wire contract, signals `agent-run-up::<runId>` to the workflow,
  and answers 202 once Temporal has the signal. It answers 410 when the
  workflow is gone, 401 for a bad signature, 400 for a contract violation and
  502 when the signal could not be delivered.
- **Down: `POST <callbackUrl>/down`** with the signed body
  `{"after": <highest down seq received>}`. The gateway queries the workflow's
  `agent-down` outbox every 500 ms for messages with a greater `seq` and
  answers as soon as there are some, or with an empty list after 25 s. It
  answers 410 when the workflow is closed. Queries write no history, so an
  idle agent's long poll costs the workflow nothing.

**The workflow owns both sides.** `BridgedAgentWorkflow` appends
down-messages to an outbox in its own state (`seq` from 1, `ts` from
`workflow.Now`) instead of running a `SendAgentDown` activity per message,
and serves the outbox from the `agent-down` query. It de-duplicates
**every** up-message by `seq`, not only concluding ones, because an HTTP
retry after a lost response can now repeat a `tool_call`, and a repeated tool
call would run the tool twice. The bridge, its subscriptions, `AttachAgentRun`,
`DetachAgentRun` and the quiet-time re-attach backoff are deleted: any gateway
replica can answer any agent, so there is nothing to re-attach.

**The agent's half is an `HttpChannel` in `@aktis/agent-runtime`,** which
replaces `NatsChannel` behind the existing `AgentChannel` interface:

- `publishUp` posts, and retries a network error, 429 or 5xx with back-off
  for up to two minutes, so a gateway rollout delays a message rather than
  failing the run (NATS used to buffer across a reconnect; plain HTTP would
  otherwise have regressed that). It throws on any other non-2xx, or once the
  budget is spent.
- A 2xx for a concluding message (`reply` or `failed`) is delivered to the
  runtime as that `seq`'s `reply_ack`. 0033's hold therefore becomes a plain
  delivery retry: the runtime re-sends every `AGENT_REPLY_ACK_RETRY_MS` until
  the gateway confirms Temporal has it, for at most
  `AGENT_REPLY_ACK_TIMEOUT_MS`. Agents keep their code.
- Down-messages arrive from a long-poll loop that backs off 1 s to 10 s on
  errors. A 410 is delivered as `cancel`, since the run is over.

`loadConfig` requires `RECIPE_CALLBACK_URL` and `RECIPE_CALLBACK_SECRET`
instead of `AGENT_NATS_URL`. `AGENT_NATS_URL`, `AGENT_NATS_SUBJECT_PREFIX` and
`agentSubjects` are removed.

**`opencode-swe-agent` moves onto `runAgent`.** It bypassed the runtime only to
stay resident for the tunnel, and that also meant its final reply was never
held. It now exits after its reply, which is held like every other agent's. It
stops forwarding its local server's event stream: as signals, every SSE event
would be a history event. The narration derived from those events is still
sent as `progress`.

**Bridged agents are always available.** The worker no longer gates
`BridgedAgentWorkflow` on `AGENT_NATS_URL`; it needs only `CALLBACK_BASE_URL`,
which tool runs already require.

### 4. NATS leaves the framework, the tools, the controller and the chart

- **`@aktis/messaging`:** `NatsSink` and `NATS_RECONNECT_OPTIONS` are deleted,
  along with the `nats` dependency. Every catalog tool loses its `nats`
  transport (`RECIPE_TRANSPORT=nats`, `RECIPE_NATS_SUBJECT`,
  `RECIPE_NATS_URL`).
- **`ToolRun` and `AgentRun` `callback.natsSubject` and `callback.natsUrl`**
  stay in the CRD schema, marked deprecated, so existing objects still decode.
  core-controller fails a run that sets them, saying the NATS transport was
  removed, rather than silently using HTTP. A later release can drop the
  fields.
- **core-controller** stops injecting `AGENT_NATS_URL` and
  `AGENT_NATS_SUBJECT_PREFIX`, and stops reading them.
- **The `aktis` chart** drops the `nats` subchart, agent-orchestrator's
  `redis.yaml`, and every `nats`, `redisUrl`, `AGENT_REDIS_URL`,
  `SESSION_PAGE_REDIS_URL` and `AGENT_NATS_*` value and env var.

**The protocol keeps its message types.** `opencode_event`,
`opencode_response`, `opencode_request`, `session_idle` and `session_ended`
stay in `agent_protocol.proto` and the zod schema, documented as unused:
removing them would be a `buf breaking` change to a published contract and
gains nothing until another carrier wants them. The protocol's documentation
names HTTP, not NATS, as the reference carrier.

### 5. Changing a running workflow is versioned

`BridgedAgentWorkflow` gates the HTTP channel on
`workflow.GetVersion(ctx, "agent-http-channel", DefaultVersion, 1)`. A run
started before this change replays its old path, so its history stays valid.
Its `SendAgentDown`, `AttachAgentRun` and `DetachAgentRun` activities are kept
registered as stubs: the down one fails, saying NATS was removed, and the
other two do nothing. Such a run cannot hear its agent once NATS is gone, so
it ends through the ordinary silence timeout, which stops the AgentRun. The
stubs and the legacy branch can be deleted one release later.

The conversation idle timeout is a timer duration. Temporal does not compare
durations on replay, so an open conversation picks up the new value at its
next wait.

## Consequences

- **Two stateful dependencies go away:** NATS, and Redis outside Langfuse. So
  do their chart values, the bridge, the facade's session store, the session
  page's Redis store and the dead live tunnel. Each of them carried its own
  failure modes and its own restart story. Temporal is now the one place the
  orchestrator keeps state, besides Kubernetes Secrets for credentials and
  Qdrant for vectors.
- **The agent channel is authenticated.** Up and down are HMAC-signed with the
  callback secret tool events already use. A NATS subject was a capability
  anyone in the cluster could guess from a run id.
- **A worker rollout no longer strands an agent.** Up-messages go through
  whichever gateway replica answers, into a workflow that does not move.
  0033's hold stays in the runtime, but now only as a retry against a gateway
  that is briefly unreachable.
- **Down latency rises from milliseconds to at most 500 ms.** Prompts and tool
  results are not latency-sensitive at that scale. Each waiting agent costs
  the gateway two queries a second. That is fine at this deployment's scale,
  and the poll interval is one constant to change if it stops being.
- **Every up-message is still a history event**, as it was through the bridge.
  Dropping `opencode_event` means no new per-event traffic.
- **Conversations live longer.** An idle open workflow costs Temporal a row, not
  a worker. A change to `ConversationWorkflow` now has to replay against
  week-old histories, so 0057 §7's `GetVersion` and replay-test discipline
  matters more. Large tool results still meet Temporal's ~2 MB payload limit.
- **At the rollout:**
  - A bridged run in flight fails after its silence timeout and has to be
    re-run.
  - A session page link posted before the rollout stops resolving, because its
    random token was a Redis key. The next acknowledgement on that session
    posts a new link.
  - The sticky read-only flag of a conversation already over 30 minutes idle is
    lost, exactly as it would have been without this change.
- **e2e changes:**
  - `identity-redis-restart` tested a Redis that no longer exists and is
    deleted; credential durability is covered by the Secret-backed store.
  - Specs that reset a session by deleting its Redis key now end the
    conversation workflow (`e2e/support/temporal.ts`), which also clears the
    state the Redis key never did.
  - The stub agent runs on the runtime's `HttpChannel` unchanged, so the
    bridged-agent and resilience specs keep their assertions.
  - `resilience-rollout` restarts the engine's gateway and worker mid-turn
    (previously a skipped NATS-bounce test) and expects the run to finish.
  - The e2e values keep conversations to 30 idle minutes, because many specs
    pick an issue number from the clock and must not land on an earlier run's
    conversation.
  - The cluster specs need the `temporal` CLI on the PATH.
