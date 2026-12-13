# 0065. AgentRuntime, AgentTemplate and Agent: one runtime image serves many agents

Date: 2026-12-10

## Status

Proposed. Breaking: a new API version, `core.aktis.ai/v1alpha2`, replaces
`v1alpha1` with no conversion and no compatibility fields. aktis is early
alpha with two users, so we cut over in one release instead of carrying both
shapes.

## Context

Today one `Agent` CR is a catalog entry, a pod spec and an LLM loop at once,
and the pod is told almost nothing:

- **Each agent is its own image.** The prompt, phases and GitHub workflow of
  `claude-code-swe-agent` and `opencode-swe-agent` are compiled in. Nothing
  about *how* an agent runs can be reused by a second agent.
- **The spec doesn't reach the pod.** The controller passes env only
  (`AGENT_GOAL`, `AGENT_PARAMS`, `RECIPE_CALLBACK_*`, ...). `spec.model` and
  `spec.agentPrompt` are read by no code that launches a pod; the model comes
  from `CLAUDE_CODE_MODEL`/`OPENCODE_MODEL` in env and the declarative loop
  uses the engine-wide `OPENAI_MODEL`. The pod is never told which tools it
  may call, so neither SWE agent uses `callTool`, and pods have no MCP access.
- **The run mode is an annotation** (`durable-agents.dev/bridged`,
  `durable-agents.dev/step-tool`), not part of the spec.
- **The two SWE agents are copy-pasted.** `outcome.ts`, `phases.ts`,
  `reviewSettle.ts` and `closingRef.ts` are byte-identical; `continuation.ts`,
  `marker.ts`, `identityDelegation.ts`, `redact.ts`, `git.ts` nearly so.
- **Fields repeat across kinds.** Agent, Tool, LocalTool and MCPTool each
  declare description, input, output, allowedRoles, allowedPrincipals, tier
  and approval. "Skill" means two things (`skillRefs` and ConfigMap `skills`).
  AgentRun borrows `ToolRunCallback` and `ToolRunPhase`.
- **Pods hold real credentials.** Model keys, the Claude OAuth credential and
  GitHub tokens arrive as env or are written to disk by an initContainer, and
  pod egress is unrestricted.

kagent 1.0 splits the same problem well: a **Harness** (how to run: runtime
kind, image, infrastructure), an **AgentTemplate** (what the agent does:
prompt, model, tools, skills) and an **Agent** that pairs them. The
controller compiles each Agent into an immutable revision in the runtime's own
format, and credentials never enter the runtime. We take that shape. We don't
take: the name "Harness" (overloaded; we say *agent runtime*), its hard
dependency on Substrate, a runtime CR without status, literal-only env,
approval per MCP server instead of per tool, a private gRPC/TaskStore contract
for bring-your-own runtimes, and feature gaps reported at runtime instead of
at admission.

## Decision

### 1. CRs (`core.aktis.ai/v1alpha2`)

| Kind | Holds |
| ---- | ----- |
| **AgentRuntime** | `type`: exactly one of `builtin` (the Temporal-hosted loop, no pod), `claudeCode`, `opencode`, `byo`. `workload`: image (by digest), command, args, serviceAccountName, resources, env, secretEnv, initContainers. `identityProviders`, default `egressPolicyRefs`. Has status (image resolved, conformance version, Ready). |
| **ModelConfig** | provider, model, endpoint, credential (`secretKeyRef` or `identityProvider`), `allowedNamespaces`. The only place a model is named. |
| **AgentTemplate** | `description` and `input` from the catalog block (not `output`, which `outputSchema` replaces, and not the access fields or `approval`: access is set only on the Agent, tool approval only by `approvalDefault` and the bindings, and admission rejects those fields on a template), `orchestratorPrompt`, `systemPrompt` or `systemPromptFrom`, `modelConfigRef`, `outputSchema`, `maxIterations`, `approvalDefault`, `approvalTimeoutSeconds`, `tools[]`, `skills[]`, `subAgents[]`. Portable across runtimes. |
| **Agent** | `runtimeRef`, `template` (exactly one of `inline`, `ref`), access (allowedRoles, allowedPrincipals, tier), `defaultIdentity` and `allowedIdentities` (same modes and CEL rule as v1alpha1), `observability`, `egressPolicyRefs`. Nothing else. |
| **Tool** | `kind`: `job`, `local` (absorbs LocalTool) or `agent` (replaces `spec.agentRef`: `agentRef` names a same-namespace Agent and each call dispatches an AgentRun). Has the full catalog block; `job` Tools share the workload block with AgentRuntime, plus `timeoutSeconds`, `identityProviders` and `defaultIdentity` as today. |
| **MCPServer** | transport, url, auth, `allowedNamespaces`; `spec.tools[]` per-tool policy (remote name, allowedRoles, allowedPrincipals, tier, approval; unlisted tools inherit the server's); `status.discoveredTools`. MCPTool is removed. |
| **Skill** | one concept: markdown inline or from a ConfigMap or OCI artifact, plus `toolRefs`. The ConfigMap `Agent.skills[]` variant is removed. |
| **EgressPolicy** | `destinations[]{origin, auth{header, prefix, secretKeyRef \| identityProvider}}`. |
| **AgentRevision** | written by the controller: the compiled, immutable config for one Agent and the resolved content of everything it references (§2). |

The **catalog block** is description, input, output, allowedRoles,
allowedPrincipals, tier and `approval` (`never | always | auto`, with the
v1alpha1 meanings). Tool and MCPServer use all of it. An Agent's catalog
entry is its template's `description`, `input` and `outputSchema` plus the
Agent's own access fields, so there is one source for each setting and no
precedence between template and Agent to define. Every v1alpha1 Agent and Tool field the engine reads has
a home above, except these, which are removed on purpose: `Agent.spec.model`
and `agentPrompt` (read by nothing; replaced by ModelConfig and
`systemPrompt`), `skillRefs`/`toolRefs`/`skills[]` (replaced by the typed
`tools[]` and `skills[]`), and the bridged/step-tool annotations (replaced by
the runtime `type`).

Typed references replace the per-kind ref lists:

```yaml
tools:
  - toolRef: { kind: Tool, name: web-fetch }
  - toolRef: { kind: MCPServer, name: signoz }
    tools: [query_logs, query_traces]   # subset; omitted = all the caller may use
    requireApproval: [query_traces]     # per tool
```

Unions are `ExactlyOneOf` with CEL. A binding is rejected at admission when
the runtime type can't honour it (for example a feature only `builtin`
supports) or when it names an MCP tool outside the server's policy.
Cross-namespace references to ModelConfig, MCPServer and Tool need the
target's `allowedNamespaces` to list the referrer. `runtimeRef`,
`template.ref`, `egressPolicyRefs`, Tool `agentRef` and Skill refs are
same-namespace only (rejected at admission otherwise), because AgentRuntime
and EgressPolicy carry a service account and credentials. A `secretKeyRef`
in an EgressPolicy, ModelConfig or AgentRuntime resolves only in that
object's own namespace, and a ModelConfig's or MCPServer's credential is used
by the proxy or engine on the referrer's behalf, never mounted into the
referrer's pod. The exception is the providers the proxy can't inject yet
(§5: Bedrock, Vertex, Claude OAuth), whose credential the pod gets from its
own AgentRuntime's same-namespace `secretEnv`.

Unchanged in spirit, reworked for the new types: AgentRun (own phase and
callback types), ToolRun, EventSource, EventTrigger, Connection, Corpus,
KnowledgeBase, IdentityProvider.

### 2. Revisions and status

The controller compiles each Agent into an AgentRevision: the template
resolved, refs resolved, tool manifest built from Tool schemas and MCP
discovery. A revision is keyed by a hash of its resolved content: the
compiled config itself, including the referenced objects' specs (Agent,
AgentTemplate, AgentRuntime, ModelConfig, Tool, Skill, EgressPolicy,
MCPServer, including its `url`, transport, auth and per-tool policy), the
ConfigMap and OCI-digest content of skills and `systemPromptFrom`, and each
MCPServer's `status.discoveredTools`. It is never keyed by
generations, which don't move when ConfigMap content changes and restart at
1 when an object is deleted and recreated, so a stale retained revision
could otherwise match and serve again. OCI tags are resolved to a digest at
compile time. The controller watches those objects and ConfigMaps, so a
dependency change produces a new revision without touching the Agent. New
runs use the latest Ready revision; a failed edit leaves the last good
revision serving, and a running AgentRun stays on the revision it started
with. Agent conditions: `Accepted`, `ResolvedRefs`, `Compatible`,
`Ready`, with `observedGeneration`, `latestRevision`, `servingRevision`.
AgentRuntime and MCPServer report their own conditions, so a broken runtime
shows on the runtime, not only on each Agent.

Retention: the controller keeps the serving revision, the latest revision,
every revision still referenced by a non-terminal AgentRun, and the 10 most
recent others (configurable); older revisions are garbage-collected. Revisions
are owned by their Agent, so deleting the Agent deletes them once no running
AgentRun references them (a finalizer holds them until then).

### 3. Runtime contract v2 (`framework/protocol`)

1. **Bootstrap env only** (agent pods): `AKTIS_CALLBACK_URL`,
   `AKTIS_CALLBACK_SECRET`, `AKTIS_RUN_ID`, `AKTIS_REVISION`, telemetry. The
   agent pod's `RECIPE_*` names and `AGENT_GOAL`/`AGENT_PARAMS`/
   `AGENT_OUTCOME`/... env are removed. Tool Jobs keep the ToolRun
   `RECIPE_*` contract (`RECIPE_CALLBACK_URL`, `RECIPE_CALLBACK_SECRET`,
   `RECIPE_TRANSPORT`, `RECIPE_JOB_ID`, ...) unchanged, so catalog tools need
   no change.
2. **`config` down-message**, sent once after `ready` and before the first
   `prompt`: the revision's system prompt, model (provider, model, endpoint,
   placeholder credential), tool manifest (name, description, JSON schema,
   approval), skills (name, path), output schema, limits, run params,
   read-only flag and identity mode. Its schema is versioned; a runtime
   declares the version it implements in `ready`. The conformance suite
   records that version on the AgentRuntime's status, and the revision
   compiler sets `Compatible=False` (no new revision serves) when the runtime
   implements an older schema than the revision needs. If a pod's `ready`
   reports a version older than the one the revision was compiled for (an
   image changed under a tag, or a `byo` image regressed), the workflow
   fails the run at once with reason `RuntimeContractMismatch` instead of
   sending `config` and waiting. A newer version is accepted: schema
   versions within v2 are backward compatible, so a runtime upgraded to a
   newer contract keeps serving existing revisions without a recompile.
3. **Tools over MCP:** `@aktis/agent-runtime` serves the tool manifest as a
   local MCP server backed by the existing `tool_call`/`tool_result` pair. Any
   runtime that speaks MCP (Claude Code, opencode) gets every Tool, local
   tool and MCP-server tool with no per-image code. The workflow still checks
   each call against the revision and the caller's RBAC.
4. **Approval** is enforced by the workflow, not the runtime. A tool's
   effective approval is the strictest (`never` < `auto` < `always`) of its
   owner's setting (Tool `approval`, or the MCPServer's per-tool or
   server-wide `approval`), the AgentTemplate's `approvalDefault` (applied
   only when the owner sets nothing, as in v1alpha1), and the binding's
   `requireApproval`, which means `always`. A binding or template can tighten
   but never relax the owner's setting. `always` pauses as a human-in-the-loop
   question and only runs once approved; `auto` keeps its v1alpha1 meaning
   (an evaluator, escalating to a human; `always` until one is configured).
   The wait is bounded by `approvalTimeoutSeconds`, and a timeout is a failed
   tool result, as today.
5. **Skills** are materialised to a directory before the runtime starts.
6. The unused `opencode_*`, `session_idle` and `session_ended` types are
   deleted.
7. A conformance suite in `framework/protocol/conformance` covers the
   contract; `byo` runtimes pass it to be Ready. `stub-agent` is its fixture.

### 4. Runtimes

- `builtin`: today's declarative `AgentWorkflow`, now taking the model from
  ModelConfig.
- `claudeCode` and `opencode`: two **generic** images
  (`catalog/runtimes/claude-code`, `catalog/runtimes/opencode`), the SDK plus
  the CLI, with no agent prompts. Each starts the MCP shim and points its
  CLI at it, and hands the CLI the `config`'s system prompt (added to the
  CLI's own), model, skills (copied into the CLI's skills directory) and
  `maxIterations` (Claude Code `--max-turns`, opencode agent `steps`).
- **`runtimeOptions`** (amended in phase 3): a free-form object on the
  AgentTemplate (`spec.runtimeOptions`, schemaless) that the revision copies
  and the `config` carries as `runtimeOptions` (`google.protobuf.Struct`,
  field 13). The generic runtimes read `runtimeOptions.workflow` to pick a
  **built-in workflow** from `framework/swe` (`@aktis/swe`):
  - `task` (the default): one CLI turn on the goal, progress streamed, an
    `ask_user` MCP tool for human-in-the-loop questions, and the reply as the
    result; with an `outputSchema`, the result is parsed and validated
    against it (`invalid_result` otherwise).
  - `swe`: the SWE workflow. The code that must stay code (identity modes,
    read/write tokens, the gh shim, git, outcome, phases, review settle,
    closing ref, continuation, redaction, the deny-listed commands) lives in
    `framework/swe` behind a `CodingAgent { runTurn }` interface that each
    image implements, with code-owned turn scaffolding (the task as data,
    the repository being continued, what the pod is set up with). The
    agent's persona and rules are the template's system prompt. Its other
    keys are the workflow's settings (e.g. `github.appSlug`, `aws.profiles`),
    never credentials.
  An unknown workflow fails the run (`config_error`). Other runtimes ignore
  `runtimeOptions` or define their own keys. The catalog chart's one SWE
  AgentTemplate (`runtimeOptions: {workflow: swe}`) runs on both runtimes.

### 5. Egress and credentials

- Every agent pod gets a default-deny egress NetworkPolicy allowing only DNS,
  the callback and the **aktis egress proxy**, and runs with `HTTPS_PROXY`
  and the proxy's CA bundle (`NODE_EXTRA_CA_CERTS`, `SSL_CERT_FILE`).
- **Attribution.** At run start the workflow mints a random per-run proxy
  credential and records only its hash, with the run's id, actor and
  revision, on the AgentRun's status. Every proxy replica reads AgentRuns
  through an informer (no shared cache; ADR 0064 removed Redis), so a new
  credential and its revocation reach all replicas within one watch event.
  The workflow delivers the credential in a per-run Secret mounted only into
  the run's pod, never in the Pod spec (where anyone with `get pods` could
  read it). The Secret is owned by the AgentRun, so it is garbage-collected
  with the run, and the workflow deletes it when the run reaches a terminal
  phase. The SDK reads it and sets `HTTPS_PROXY` userinfo
  (`http://<run-id>:<token>@aktis-egress-proxy...`) for the runtime it
  spawns. The proxy authenticates
  every CONNECT and plain request with `Proxy-Authorization` against that
  record and applies that run's allowlist and credentials. It never maps a
  connection to a run by source IP. A missing, unknown or revoked credential
  is denied (407) and logged. The credential is revoked when the run reaches
  a terminal phase (the proxy rejects it as soon as its informer sees that
  phase), and it expires at the run's deadline in any case, which the proxy
  checks itself so an informer lag cannot extend it.
- The proxy allows the origins implied by the revision (model endpoint and
  skill sources) plus those in the Agent's and runtime's EgressPolicies, per
  run. MCP servers are never directly reachable from the pod: MCP tools go
  only through the shim and the workflow (§3.3), so the `tools:` subset,
  per-tool RBAC and approval cannot be bypassed. This is enforced per
  revision, where the bindings are known, not by EgressPolicy admission
  (a policy can't see which Agents will bind which MCPServers, a runtime's
  policy is shared by every Agent on it, and an MCPServer's `url` can change
  later). The revision compiler removes every bound MCPServer's origin from
  the run's allowlist, whichever EgressPolicy or implied origin named it,
  and sets `Compatible=False` if that would also remove a required origin
  (the model endpoint or a skill source). Because the MCPServer's `url` is
  part of the revision hash (§2), a `url` change recompiles the revision.
- For a destination with `auth`, the proxy terminates TLS and sets the real
  header, so the pod sees only placeholders for every credential the proxy
  injects: Anthropic and OpenAI-compatible model keys, `GH_TOKEN` and
  git-over-HTTPS credentials. Per-user credentials
  (identity link, ADRs 0022/0030) are fetched from connection-broker for the
  run's actor. Rotation needs no restart.
- The first release injects static header credentials only:
  `auth{header, prefix}` covers bearer and API-key headers (Anthropic and
  OpenAI-compatible keys, `GH_TOKEN`, git-over-HTTPS basic auth). Request
  signing (Bedrock SigV4), short-lived provider tokens (Vertex) and
  client-refreshed OAuth (the Claude Code subscription credential, whose
  client may try to refresh a placeholder) are not proxy-injected yet; those
  providers keep using the AgentRuntime's `secretEnv`, so their pods still
  hold a real credential, until a later ADR adds signing and token minting
  to the proxy.
- This replaces `secretEnv` for header-injected model credentials and GitHub
  credentials, and the credential-seeding initContainer. `secretEnv` remains
  for the providers above and for values a runtime must hold in-process.
- The CNI must enforce NetworkPolicy; the chart documents it.

#### As built (phase 4)

Where the implementation refines or departs from the bullets above:

- **Where it runs.** `orchestrator/engines/temporal/cmd/egress-proxy`, a
  Deployment of the `aktis` chart (`egress.*`, on by default). core-controller
  reads its settings from the `<release>-egress` ConfigMap; with it absent or
  `EGRESS_ENABLED=false`, runs are as before phase 4.
- **Run identity.** Each run gets a Secret `<run>-egress` holding its proxy
  URL, `http://<run>:<token>@<proxy>`, where the token is an HMAC of the run's
  namespace and name under a key only the controller and proxy read. The pod
  references it for `HTTPS_PROXY`/`HTTP_PROXY`; the proxy also checks the
  source IP against the run's pods.
- **Placeholders.** Deterministic, non-secret strings
  (`aktis-placeholder-secret-<hash>`, `aktis-placeholder-idp-<name>`,
  `aktis-placeholder-githubapp-<hash>`) computed the same way by controller
  and proxy. The controller swaps a `secretEnv` entry for its placeholder when
  a destination in the run's policies (or the ModelConfig credential) uses the
  same Secret key, IdentityProvider, or GitHub App private key; everything
  else stays a real `secretEnv`.
- **Credential sources.** `auth` gains `githubApp` (the proxy mints
  installation tokens, cached, scoped to the run's target repository, with
  `contents: read`/`metadata: read`/`pull_requests: write`/`issues: write` on
  a read-only run) and `scheme` (`raw`, `bearer`, `basic-x-access-token` for
  git). `alternateAuth` lists further credentials for one origin; the proxy
  uses the one whose placeholder the request presents, else `auth`. This is
  how a hybrid run reads as the user and writes as the App through one host.
- **Per-user credentials** come from the run's credential Secret the engine
  already writes (keyed by env var name, referenced in the AgentRun's
  `secretEnv`), not from connection-broker: no new path for user tokens.
- **Secrets** are read with `get` on demand behind a 30 s cache instead of
  informers, so the proxy needs no list/watch on Secrets. Rotation lands
  within the TTL.
- **TLS.** Destinations without `auth` are tunnelled (CONNECT, no
  interception). The proxy keeps its CA in a Secret it creates and publishes
  `ca.crt` plus a full bundle (system roots + CA) in a ConfigMap the pods
  mount, so no initContainer is needed.
- **Exception: Claude Remote Control.** `claude-remote`
  (`CLAUDE_LOGIN_CREDENTIALS_JSON`) is a full claude.ai login whose refresh
  token rotates in-pod and is written back; it cannot be injected from
  outside. Its seeding initContainer stays, and `claude.ai` is a tunnelled
  origin when Remote Control is on. The inference credential
  (`CLAUDE_CODE_OAUTH_TOKEN`, from `claude setup-token`) is an ordinary
  injected bearer token.

## Consequences

- One runtime image serves every agent of its type; a new agent is YAML.
- Swapping Claude Code for opencode is a one-line `runtimeRef` change when
  the ModelConfig's provider is one both runtimes support (Claude Code speaks
  only Anthropic, Bedrock and Vertex). `Compatible` checks the
  runtime×provider pair and reports a mismatch at admission.
- Pods can call tools and MCP servers for the first time, under the same
  RBAC as the orchestrator.
- A compromised agent pod can reach only allowed origins and holds no
  reusable credential: its only secret for egress is the per-run proxy
  credential, which works only through the proxy, only for that run's
  allowlist, and dies with the run. Providers still on `secretEnv` (above)
  are the exception until the proxy supports them.
- Every v1alpha1 object, the catalog chart and deployments' catalog values
  are rewritten in one cutover (below). There is no conversion webhook, and
  v1alpha1 is not kept as a served version: with the `None` strategy the API
  server would serve old objects as v1alpha2 with their fields pruned.
- The egress proxy is new critical path for every pod agent; it needs to be
  HA and observable.

## Plan

1. Contract v2: `config` message, versioned schema, MCP shim in
   `@aktis/agent-runtime`, conformance suite.
2. v1alpha2 CRDs, revision compiler, statuses, admission (CEL + webhook);
   the engine reads revisions and picks the workflow from the runtime type.
3. `framework/swe`, the generic `claudeCode` and `opencode` images, the SWE
   AgentTemplate.
4. Egress proxy, EgressPolicy, per-run NetworkPolicy, credential injection.
5. Rewrite `community-components` and cut deployments over, in this order:
   1. Stop new work: disable EventTriggers and the facade's run endpoints.
      Let running AgentRuns and ToolRuns finish (or cancel them after a
      deadline), and terminate open `ConversationWorkflow` sessions (ADR
      0064) and in-flight event and delegate workflows that refer to
      v1alpha1 agents; their users start a new conversation after cutover.
   2. Delete every v1alpha1 object (uninstall `community-components`, then
      delete what remains: Agent, Tool, MCPTool, LocalTool, Skill, MCPServer,
      AgentRun, ToolRun and the other kinds). Objects of the kinds that are
      only reworked (EventSource, EventTrigger, Connection, Corpus,
      KnowledgeBase, IdentityProvider) are exported first and re-applied as
      v1alpha2 in step 5.
   3. Delete the v1alpha1 CRDs themselves, including MCPTool and LocalTool.
      Recreating a CRD resets its `status.storedVersions`, which is the only
      way to drop `v1alpha1` from it: the API server refuses a CRD update that
      removes a version still listed there, and won't remove the current
      storage version from the list either.
   4. Apply the v1alpha2 CRDs, with `v1alpha2` as the only served and stored
      version, so `storedVersions` starts as `[v1alpha2]`.
   5. Deploy the v1alpha2 controller and engine, then install the rewritten
      catalog and re-enable triggers.

   The CRDs reach clusters through the chart's `crds/` (Argo CD syncs them;
   `release.yml` only publishes the charts), and against the existing
   v1alpha1 CRDs that apply would be refused. The release that ships v1alpha2
   therefore documents steps 1-3 as a manual pre-upgrade step for the two
   deployments, with Argo CD automated sync paused so it doesn't recreate the
   v1alpha1 CRDs deleted in step 3 (docs/crds.md, "Migrating from
   v1alpha1"). The next sync then does step 4.
