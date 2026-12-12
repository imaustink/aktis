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
| **AgentTemplate** | the shared catalog block, `systemPrompt` or `systemPromptFrom`, `modelConfigRef`, `outputSchema`, `maxIterations`, `tools[]`, `skills[]`, `subAgents[]`. Portable across runtimes. |
| **Agent** | `runtimeRef`, `template` (exactly one of `inline`, `ref`), access (allowedRoles, allowedPrincipals, tier), identity, `egressPolicyRefs`. Nothing else. |
| **Tool** | `kind`: `job` or `local` (absorbs LocalTool). Shares the catalog block with AgentTemplate and the workload block with AgentRuntime. |
| **MCPServer** | transport, url, auth, `allowedNamespaces`; `spec.tools[]` per-tool policy and default-deny allowlist (remote name, allowedRoles, allowedPrincipals, tier, approval; unlisted tools are not exposed unless `exposeUnlistedTools` opts in, and then inherit the server's); `status.discoveredTools`. MCPTool is removed. |
| **Skill** | one concept: markdown inline or from a ConfigMap or OCI artifact, plus typed `tools[]` and `subAgents[]` bindings. The ConfigMap `Agent.skills[]` variant is removed. |
| **EgressPolicy** | `destinations[]{origin, auth{header, prefix, secretKeyRef \| identityProvider}}`. |
| **AgentRevision** | written by the controller: the compiled, immutable config for one Agent generation. |

Typed references replace the per-kind ref lists:

```yaml
tools:
  - toolRef: { kind: Tool, name: web-fetch }
  - toolRef: { kind: MCPServer, name: signoz }
    tools: [query_logs, query_traces]   # subset; omitted = all the caller may use
    requireApproval: [query_traces]     # per tool
```

Shape rules run at admission as CEL: unions (`ExactlyOneOf`), formats, and
immutability of an AgentRevision and of an AgentRun's `revisionRef`. Rules
that depend on other objects run in the controller and show as conditions,
since admission can't see a referenced object's current state: a binding the
runtime type can't honour (for example a feature only `builtin` supports)
sets the Agent's `Compatible=False`, and a ref that is missing, not allowed
or names an MCP tool outside the server's policy sets `ResolvedRefs=False`.
Either way no revision is compiled, and an AgentRun naming a revision that
isn't Ready is not started. Cross-namespace references to ModelConfig,
MCPServer, Tool and Skill need the target's `allowedNamespaces` to list the
referrer.

Unchanged in spirit, reworked for the new types: AgentRun (own phase and
callback types), ToolRun, EventSource, EventTrigger, Connection, Corpus,
KnowledgeBase, IdentityProvider.

### 2. Revisions and status

The controller compiles each Agent generation into an AgentRevision: the
template resolved, refs resolved, tool manifest built from Tool schemas and
MCP discovery. New runs use the latest Ready revision; a failed edit leaves
the last good revision serving, and a running AgentRun stays on the revision
it started with. Agent conditions: `Accepted`, `ResolvedRefs`, `Compatible`,
`Ready`, with `observedGeneration`, `latestRevision`, `servingRevision`.
AgentRuntime and MCPServer report their own conditions, so a broken runtime
shows on the runtime, not only on each Agent.

### 3. Runtime contract v2 (`framework/protocol`)

1. **Bootstrap env only:** `AKTIS_CALLBACK_URL`, `AKTIS_CALLBACK_SECRET`,
   `AKTIS_RUN_ID`, `AKTIS_REVISION`, telemetry. The `RECIPE_*` names and
   `AGENT_GOAL`/`AGENT_PARAMS`/`AGENT_OUTCOME`/... env are removed.
2. **`config` down-message**, sent once after `ready` and before the first
   `prompt`: the revision's system prompt, model (provider, model, endpoint,
   placeholder credential), tool manifest (name, description, JSON schema,
   approval), skills (name, path), output schema, limits, run params,
   read-only flag and identity mode. Its schema is versioned; a runtime
   declares the version it implements in `ready`.
3. **Tools over MCP:** `@aktis/agent-runtime` serves the tool manifest as a
   local MCP server backed by the existing `tool_call`/`tool_result` pair. Any
   runtime that speaks MCP (Claude Code, opencode) gets every Tool, local
   tool and MCP-server tool with no per-image code. The workflow still checks
   each call against the revision and the caller's RBAC.
4. **Approval** is enforced by the workflow, not the runtime: a call to a
   tool marked `requireApproval` pauses as a human-in-the-loop question and
   only runs once approved.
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
- The proxy allows the origins implied by the revision (model endpoint, bound
  MCP servers, skill sources) plus those in the Agent's and runtime's
  EgressPolicies, per run.
- For a destination with `auth`, the proxy terminates TLS and sets the real
  header. The pod only ever sees placeholders: model keys, the Claude OAuth
  token, `GH_TOKEN`, git-over-HTTPS credentials. Per-user credentials
  (identity link, ADRs 0022/0030) are fetched from connection-broker for the
  run's actor. Rotation needs no restart.
- This replaces `secretEnv` for model and GitHub credentials and the
  credential-seeding initContainer (Remote Control's claude.ai login
  included: `claudeOAuth`, below). `secretEnv` remains for values a runtime
  must hold in-process.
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
- **Callback key.** `AKTIS_CALLBACK_SECRET` is a key for the pod's own run
  only, not the engine's callback secret: HMAC-SHA256 of the master
  (`AGENT_CALLBACK_SECRET`) over the run's kind (`agentrun`/`toolrun`),
  workflow ID and run ID, the IDs its callback URL
  `<base>/callback/<workflowId>/<runId>` carries. The engine's worker writes
  it into a Secret `<run>-callback`, owned by the run, and names that Secret
  in `spec.callback.secretRef`; the gateway derives the key again from the
  request path and verifies with it. A pod that reads its env can sign only
  for its own run: not another run's events, `up` messages or `down` polls,
  and the master key itself verifies nowhere. Tool runs get the same.
- **Placeholders.** Deterministic, non-secret strings
  (`aktis-placeholder-secret-<hash>`, `aktis-placeholder-idp-<name>`,
  `aktis-placeholder-githubapp-<hash>`, `aktis-placeholder-claudeoauth-<id>`,
  `aktis-placeholder-serviceaccount-token`) computed the same way by controller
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
- **No ServiceAccount token in the pod.** Agent pods in egress mode set
  `automountServiceAccountToken: false`; they still run as their
  ServiceAccount. `auth.serviceAccountToken: {}` is the way back to the
  Kubernetes API: the proxy mints a token for the run pod's own
  ServiceAccount (TokenRequest, 30 minutes, bound to the pod, default
  audience, cached until 10 minutes before expiry), sends it only to an
  `https` upstream verified with the cluster CA (the proxy's own
  `ca.crt`, or `CLUSTER_CA_FILE`), and presents its own leaf to the pod,
  with an IP SAN when the origin is an IP such as the `kubernetes` Service.
  The proxy's Role adds `serviceaccounts/token` create in the run
  namespace (`egress.tokenServiceAccounts` narrows it by name). For the
  first such destination the controller writes a kubeconfig into
  `<run>-egress` (server the origin, CA the proxy's, `proxy-url` the run's
  proxy URL, no credentials), mounts it alone at `/etc/aktis/kube/config`,
  sets `KUBECONFIG`, and drops `egress.noProxy` entries that would cover the
  API server. Outside egress mode the pod keeps its token (it holds its
  real credentials anyway). Tool pods are unchanged.
- **Pocket ID passkey (`pocketIDPasskey`).** An agent that tests a preview
  environment signs in to it through Pocket ID as a test user. The user's
  passkey (Chrome's virtual-authenticator export: credential id, PKCS#8
  ES256 key, rpId, userHandle, backup flags) stays with the proxy:
  - `auth.pocketIDPasskey.secretKeyRef` on the Pocket ID origin. The auth
    takes no `header`, `scheme` or `prefix` (CEL); `header` is required for
    every other source. The pod gets nothing for it; a `secretEnv` entry
    that still references the passkey's Secret key gets a placeholder
    (`aktis-placeholder-pocketidpasskey-<hash>`).
  - The proxy signs in itself: `GET /api/webauthn/login/start` (challenge,
    `__Host-session`), an assertion with clientDataJSON origin the
    destination's origin, flags UP|UV (BE and BS as exported, BS only with
    BE), signed over authenticatorData and the clientDataJSON hash, the
    userHandle as exported; `POST /api/webauthn/login/finish` with
    `Origin`. It keeps `__Host-access_token` until two minutes before the
    JWT's `exp` (read unverified) or a 401 from Pocket ID, and
    `__Host-known_browser` for later logins. One login per passkey and
    origin at a time, shared by every run; a failed one is not retried for
    5 s (Pocket ID rate limits finish).
  - It sets `__Host-access_token` only on `GET`/`POST /authorize`,
    `GET /api/users/me` and `POST /api/oidc/interactions/<id>/complete`
    (unescaped paths only), a built-in list, so the run can't enrol a
    passkey or mint an API key with the session. It drops
    `__Host-access_token`, `__Host-session`, `__Host-known_browser` and
    `__Secure-reauthentication_token` from every request the pod sends
    there and their `Set-Cookie` from every answer.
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
- **Claude Remote Control (`claudeOAuth`).** Remote Control authenticates
  with a full claude.ai login (`~/.claude/.credentials.json`) whose refresh
  token rotates on every refresh. The pod never holds it:
  - `auth.claudeOAuth` names the login: `identityProvider` (the caller's
    linked `claude-remote` login, from the run's credential Secret) or
    `secretKeyRef` (one static `.credentials.json`). core-controller drops
    the real `CLAUDE_LOGIN_CREDENTIALS_JSON` and the run's credential grant
    (`CLAUDE_CREDENTIALS_WRITEBACK_URL`/`_TOKEN`) from the pod and sets
    `CLAUDE_LOGIN_CREDENTIALS_JSON` to a placeholder copy: the same
    non-secret fields (scopes, subscription, rate-limit tier), access token
    `aktis-placeholder-claudeoauth-<id>`, refresh token
    `aktis-placeholder-claudeoauth-refresh-<id>`, `expiresAt` in 2100. The
    runtime writes it to `~/.claude/.credentials.json` (mode 0600) and
    refuses a file whose tokens are not placeholders. The seeding
    initContainer is gone.
  - The community chart puts the login on `api.anthropic.com` (an alternate
    there), `claude.ai`, `platform.claude.com`, `console.anthropic.com` and
    `bridge.claudeusercontent.com`. The proxy injects it only where a request
    presents the access-token placeholder; Remote Control's own session
    tokens (`session_ingress_token`, the bridge's JWTs) and anything else
    pass through untouched. WebSocket upgrades and long-lived streams are
    intercepted like any request (HTTP/1.1 upstream, spliced after the 101).
  - The CLI should never refresh (the placeholder never expires). If it does,
    the proxy answers `POST /v1/oauth/token` with the refresh placeholder
    itself, with placeholders and a year's `expires_in`; a refresh carrying a
    placeholder never leaves the cluster. A placeholder in a URL query is
    refused (400). Token-shaped values in request bodies are not swapped.
  - The proxy redacts the real token from response headers and from
    non-streaming response bodies on these destinations, and drops its cached
    copy on a 401.
  - Renewal. A linked login is renewed only by integration-gateway (its
    `claudeCredentialRefresh` workflow, one per subject): near expiry (10
    min) the proxy calls `POST /claude-auth/api/credential` with the run's
    grant (which reads only that subject's login, until the run's timeout
    plus 15 min) and uses the fresh copy. The pod no longer writes logins
    back; the old `/claude-auth/api/refresh` route is gone. A static login
    the proxy renews itself, as Claude Code does (`POST
    https://platform.claude.com/v1/oauth/token`, JSON `grant_type`
    `refresh_token`, client ID `9d1c250a-e61b-44d9-88ed-5944d1962f5e`),
    single-flight per Secret: in-process, and across replicas by a lease
    annotation (`egress.aktis.ai/claude-refresh-lease`) taken with a
    resourceVersion-conditional update; it writes the rotated tokens back
    (other fields kept) and releases the lease. It needs `update` on that
    Secret (`egress.writableSecrets`).
  - Remote Control requires egress: the chart fails `remoteControl.enabled`
    without `egress.enabled`, and the runtime refuses to start a Remote
    Control run without `AKTIS_EGRESS=proxy`.
  - The inference credential (`CLAUDE_CODE_OAUTH_TOKEN`, from `claude
    setup-token`) is an ordinary injected bearer token.

## Consequences

- One runtime image serves every agent of its type; a new agent is YAML.
- Swapping Claude Code for opencode is a one-line `runtimeRef` change.
- Pods can call tools and MCP servers for the first time, under the same
  RBAC as the orchestrator.
- A compromised agent pod can reach only allowed origins and holds no
  reusable credential.
- Every v1alpha1 object, the catalog chart and deployments' catalog values
  are rewritten in one cutover. Running AgentRuns are drained first.
- The egress proxy is new critical path for every pod agent; it needs to be
  HA and observable.

## Plan

1. Contract v2: `config` message, versioned schema, MCP shim in
   `@aktis/agent-runtime`, conformance suite.
2. v1alpha2 CRDs, revision compiler, statuses, CEL admission plus
   controller conditions for cross-object rules (no webhook); the engine
   reads revisions and picks the workflow from the runtime type.
3. `framework/swe`, the generic `claudeCode` and `opencode` images, the SWE
   AgentTemplate.
4. Egress proxy, EgressPolicy, per-run NetworkPolicy, credential injection.
5. Rewrite `community-components` and cut deployments over.
