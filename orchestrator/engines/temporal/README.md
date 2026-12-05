# temporal-engine

> Setup: [setup-instructions.md](setup-instructions.md) — local dev with
> zero cluster, and the full k3s deployment checklist.

AI agents as **Temporal workflows** that can spin up other Temporal-workflow
agents — the successor to
[Aktis](https://github.com/imaustink/aktis)'s
pod-based agent loop. Tools stay as one-shot Kubernetes Jobs (launched via
Aktis's `ToolRun` CRs), and skill/tool selection stays RAG-based
over Qdrant. See
[docs/adr/0001](docs/adr/0001-agents-as-temporal-workflows.md) for the full
design and milestone plan.

## Components

| Path | What it is |
| ---- | ---------- |
| `cmd/gateway` | Stateless HTTP front door: OpenAI Chat Completions-compatible facade and the `/invoke` accept/poll pair, both → per-session conversation workflow via update-with-start. Also hosts the HMAC callback→signal bridge for tool Jobs and the bridged pod agents' HTTP channel (signed `up` signals, `down` long-polls the workflow's outbox), and watches `EventTrigger` CRs to match event envelopes posted by direct callers (ADR 0048). |
| `cmd/worker` | Temporal worker hosting workflows and activities. |
| `cmd/catalog-sync` | Watches Aktis's Tool/Skill/Agent CRs (dynamic informers) and mirrors them into Qdrant with derived skill access roles. |
| `cmd/corpus-sync` | Indexes each Corpus from one long-lived `CorpusSync` workflow (`internal/corpussync`, docs/adr/0059): lists and fetches through connection-broker with the Corpus's sync token, chunks, embeds, reconciles against Qdrant and records the Corpus's status. Every point carries an index version (`corpussync.IndexerVersion`, the `EMBEDDING_MODEL`, and the broker's extraction version); bump `IndexerVersion` when a chunker or payload change must replace what is indexed, and each Corpus re-indexes on rollout (docs/adr/0063 §3). Deployed by the connection-broker subchart. |
| `internal/catalog` | CR decoding, skill-access derivation (ADR 0011 port), indexer. |
| `internal/vectorstore` | Store port + Qdrant adapter; RBAC filters baked into every read. |
| `internal/messaging` | The tool event stream, HMAC callback signing and turn lifecycle envelope. Validity is decided by the canonical wire contract (`framework/protocol`, ADR 0047) via `CheckContract`; the structs here carry messages that passed it. |
| `internal/toolrun` | ToolRun CR launcher (k8s dynamic client) + fake mode for cluster-less dev. |
| `internal/temporal` | Shared Temporal client/config for gateway + worker. |
| `internal/temporal/workflows` | Deterministic workflow code only: `ConversationWorkflow` plus three agent execution styles (declarative, checkpoint-resume, and bridged upstream pod agents). |
| `internal/agentrun` | Launches upstream `AgentRun` CRs and defines the bridged agent channel (up signal, down outbox query), so `claude-code-swe-agent` and `opencode-swe-agent` run on their own protocol over HTTP. See [docs/pod-agents.md](docs/pod-agents.md). |
| `internal/authz` | The authorization pre-flight: one owner, plain control flow, credentials written to a Secret so a value never enters workflow state. |
| `internal/identitylink` | Client for Aktis's integration-gateway credential API. |
| `internal/callertools` | Consumer-supplied tools over the OpenAI facade (upstream ADR 0035). |
| `internal/temporal/activities` | All non-deterministic work (LLM calls; later: Qdrant, ToolRun CRs, identity). |
| `internal/llm` | Minimal OpenAI-compatible chat client (base URL overridable). |
| `orchestrator/charts/aktis/charts/temporal-engine` | Helm subchart (repo root): worker, gateway, catalog-sync. Off by default; takes a Temporal address rather than bundling a server. |

## How a turn flows

1. `POST /v1/chat/completions` (optionally with `X-OpenWebUI-Chat-Id` or
   `X-Session-Id` for conversation continuity; bearer token resolved to a
   subject + roles, fail closed).
2. The gateway does **update-with-start** on `conversation-<session-id>`:
   starts the workflow if absent, then sends the turn as a `user-turn`
   Update.
3. The workflow runs the ported agent loop, every LLM/RAG/k8s call an
   activity: active-skill fit check (skips retrieval on a hit) → capability
   gate (conversational turns answer directly) → RBAC-filtered skill
   retrieval from Qdrant → skill selection → resolve the skill's declared
   tools → plan ⇄ runTool loop (max 4 steps; tool ids re-validated; ToolRun
   CR + durable signal wait per call) → compose the reply around the
   verbatim tool result.
4. The workflow idles for `CONVERSATION_IDLE_TIMEOUT_SECONDS` (default 7
   days; then completes) and continues-as-new after 40 turns to bound event
   history.

No session store and no in-memory pending state — the workflow *is* the
session, including the active skill, the sticky read-only mode and the
continuation tokens.

## Caller-supplied tools

Any OpenAI-compatible client can offer its own functions in the request body
and have them selected alongside the in-cluster catalog (upstream ADR 0035).
The client executes them; this system only decides one fits, returns
`finish_reason: "tool_calls"`, and picks the conversation back up when the
client resends with `role: "tool"` results.

Costs nothing when unused: definitions are keyed by content hash, so identical
tools embed once ever, and a caller sending at most `AGENT_CALLER_TOOL_TOP_K`
(default 5) tools never touches the store at all. Their own `caller_tools`
collection, never the catalog's — one caller's ephemeral definitions must not
enter another's candidate set. A skill can refuse them with
`allowCallerTools: false`.

## Event-driven turns (`/invoke`)

`/invoke` takes one of two shapes (Aktis ADR 0048,
`docs/event-triggers.md` §5):

- **A resolved turn** from agent-orchestrator, which matched the event
  itself: `request` (the rendered prompt), `sessionId`, and
  `forcedSkillId | forcedAgentId | forcedToolId`, `toolInput`, `readOnly`,
  `params`, `triggerName`, `targetRepository`. Nothing is matched here.
- **A raw event envelope** from a direct caller, matched here against
  `EventTrigger` CRs (CEL via `cel-go`):

```bash
curl -s -XPOST localhost:8080/invoke -H 'Content-Type: application/json' -d '{
  "event": {"source":"github","kind":"webhook","id":"d-1","time":"2026-10-13T12:00:00Z",
            "headers":{"x-github-event":"pull_request"},
            "body":{"action":"labeled","label":{"name":"ai-review"},
                    "pull_request":{"number":42},"repository":{"full_name":"acme/widgets"}},
            "sender":{"login":"octocat","isBot":false},"repository":"acme/widgets"}
}'
# 202 {"id":"conversation-github-acme-widgets-42.<uuid>","status":"pending",
#      "trigger":{"name":"github-pr-review","sessionId":"github:acme/widgets#42","reply":{...},
#                 "params":{"number":"42","repo":"acme/widgets"},"onComplete":{"emitTo":"runs"}}}
# 200 {"status":"ignored"}                 — no trigger matched: no turn, no RAG fallback
# 422 {"status":"failed","error":"..."}    — matched, but params/templates failed

curl -s localhost:8080/invoke/<id>
# {"id":"...","status":"succeeded","result":"...","outcome":{...}}
```

`onComplete` appears only when the trigger sets it. `outcome` (docs/adr/0052
§2) is a forced `agentRef` run's final-reply outcome object, when it sent
one; anything that is not a JSON object of at most 8192 bytes compact is
dropped. A `target.none` trigger is accepted (202, same `trigger` object)
but runs nothing and skips the identity check; its poll reports
`{"status":"succeeded","result":""}` straight away.

A forced target is re-resolved under the caller's roles and a miss fails the
turn. A `toolRef` runs its tool once with `toolInput`, skipping the planner.
`readOnly` is sticky for the conversation: every AgentRun/ToolRun the turn
(and every later turn in that session) launches gets `spec.readOnly`, and the
caller's GitHub token is withheld from the run. Set `EVENT_TRIGGERS=false` to
skip the trigger watch (envelopes are then refused with 503).

The invocation id names a workflow update, so a poll is answered from
Temporal rather than from process memory: any replica can serve it, and a
gateway that dies mid-turn costs the caller nothing. This is upstream's
ADR 0006 restart/scale-out gap, and the "durable invocation records, which
this does not attempt" that ADR 0033 closes on.

`event.sender.login` says which human triggered the turn, and therefore which
stored credentials the run may receive. Set
`GATEWAY_SENDER_ASSERTION_SECRET` on both this gateway and
integration-gateway to require it signed (`x-gateway-user-assertion`,
wire-compatible with upstream); unset, the unsigned envelope field is trusted
and both processes warn at startup.

For cluster-less development: `go run ./cmd/dev-seed` populates Qdrant with
a sample catalog, `TOOLRUN_MODE=fake` logs tool launches instead of creating
ToolRun CRs, and you play the tool by posting HMAC-signed events to the
callback listener.

## Local development

Prereqs: Go 1.24+, [Temporal CLI](https://docs.temporal.io/cli), an OpenAI
API key (or any OpenAI-compatible endpoint via `OPENAI_BASE_URL`).

```bash
temporal server start-dev          # terminal 1 — Temporal at localhost:7233

export OPENAI_API_KEY=sk-...
go run ./cmd/worker                # terminal 2

go run ./cmd/gateway               # terminal 3 — listens on :8080

# terminal 4 — two turns in one durable conversation
curl -s localhost:8080/v1/chat/completions \
  -H 'Content-Type: application/json' -H 'X-Session-Id: demo' \
  -d '{"model":"durable-agents","messages":[{"role":"user","content":"Remember the number 41."}]}'
curl -s localhost:8080/v1/chat/completions \
  -H 'Content-Type: application/json' -H 'X-Session-Id: demo' \
  -d '{"model":"durable-agents","messages":[{"role":"user","content":"What number did I ask you to remember?"}]}'
```

Inspect the conversation in the Temporal UI (http://localhost:8233):
workflow id `conversation-demo`, query `conversation-state`.

```bash
make build test vet   # checks
make docker           # build both images
```

### Live provider tests (connection-broker)

The broker's drivers are unit-tested against mocks; the `TestLive...` tests
drive them against **real** Slack, Confluence and Google Drive tenants (the Go
port of the TypeScript broker's `scripts/` harnesses). They skip unless
`BROKER_LIVE=1` is set **and** their credentials are present, so a plain
`go test ./...` and CI never call a real API.

Credentials come from the process environment or a `.env` file, searched for
in this checkout and then the main checkout at
`orchestrator/engines/temporal/internal/broker/livetest/.env`, then the old
`orchestrator/apps/connection-broker/.env` (or set `BROKER_LIVE_ENV=<path>`).
The keys and the provider-side setup (scopes, the
`http://localhost:9099/callback` redirect) are in
[`internal/broker/livetest/env.example`](internal/broker/livetest/env.example).
Atlassian and Google user tokens come from a browser OAuth approval on the
first run; the refresh token is cached in `.oauth-cache.json` beside the
`.env` (gitignored, same format as the TypeScript harnesses' cache, which is
still read).

| Test | Package | Needs |
| ---- | ------- | ----- |
| `TestLiveSlack` | `internal/broker/drivers/slack` | `SLACK_BOT_TOKEN`, `SLACK_USER_TOKEN`, `SLACK_CHANNEL_ID`, `SLACK_WORKSPACE_URL` |
| `TestLiveReadSurface` (HTTP routes → live Slack) | `internal/broker/server` | same as Slack |
| `TestLiveGDrive`, `TestLiveGDriveShortcuts` | `internal/broker/drivers/gdrive` | `GOOGLE_CLIENT_ID`, `GOOGLE_CLIENT_SECRET`, `GDRIVE_FOLDER_ID`; `pdftotext` on PATH |
| `TestLiveConfluenceSearch`, `...StorageConversion`, `...APIShapes`, `...SearchEndpoints`, `...PageStorage`, `TestLiveAtlassianDiscover` | `internal/broker/drivers/confluence` | `ATLASSIAN_CLIENT_ID`, `ATLASSIAN_CLIENT_SECRET` (`CONFLUENCE_SPACE`, default `BITOVI`) |
| `TestLiveCorpusRetrieval` | `internal/vectorstore` | `OPENAI_API_KEY`, `RETRIEVAL_COLLECTION`, a Qdrant at `QDRANT_URL` |

```bash
BROKER_LIVE=1 go test -v -count=1 -timeout 20m -run TestLive ./internal/broker/...
BROKER_LIVE=1 go test -v -count=1 -run TestLiveAtlassianDiscover ./internal/broker/drivers/confluence
```

`-v` shows what each step found (the inspection tests only log); `-timeout`
leaves room for a browser approval.

## Deploying

Ships as a subchart of the umbrella `aktis` chart, off by default.
Enabling it is deliberately two steps, so the engine can be deployed and
watched before any turn depends on it:

```yaml
# orchestrator/charts/aktis/values.yaml (or your overlay)
temporal-engine:
  enabled: true                                   # 1. deploy worker + gateway
  temporal: { address: temporal-frontend.temporal.svc:7233 }
  qdrant: { host: agent-controller-qdrant, collectionPrefix: te- }

agent-orchestrator:
  config:
    temporalEngineUrl: http://agent-controller-temporal-engine-gateway:8080  # 2. where turns go
```

Both are required: agent-orchestrator has no other agent loop (ADR 0053). Assumes a reachable Temporal cluster; no
server is bundled, so enabling this adds no stateful component.

Consumers keep talking to agent-orchestrator either way — its OpenAI facade,
`/invoke`, identity resolution, RBAC and credential store are shared by both
engines. See [docs/adr/0002](docs/adr/0002-upstream-integration.md).

## Roadmap

Milestone plan lives in
[docs/adr/0001](docs/adr/0001-agents-as-temporal-workflows.md#milestones):
catalog/RAG activities → ToolRun execution with callback→signal bridge →
full agent-loop parity → child-workflow sub-agents with HITL signals →
checkpoint-resume pod agents.
