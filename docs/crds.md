# Custom resource reference

Every workload and every piece of catalog in this system is a Kubernetes custom
resource in the group **`core.aktis.ai/v1alpha2`**. They are all
**namespaced**. The CRD definitions ship in the `core-controller` chart's
`crds/` directory (generated from
`orchestrator/controllers/core-controller/api/v1alpha2/*_types.go`), so installing that chart
registers every kind below. `v1alpha2` replaced `v1alpha1` with no conversion
([ADR 0065](adr/0065-agent-runtime-cr-hierarchy.md)); to move a cluster
across, see [Upgrading to v1alpha2](#upgrading-to-v1alpha2).

Two kinds of actor reconcile them:

- **The `core-controller` operator** (`orchestrator/controllers/core-controller`) watches most
  kinds. It compiles each `Agent` into an immutable `AgentRevision`; only
  `ToolRun` and `AgentRun` create Kubernetes Jobs; a cron `EventSource` creates
  a tick CronJob (a `Corpus` is synced by a Temporal workflow that the connection-broker's corpus-sync worker runs, docs/adr/0058, 0059); every other controller only validates the spec and sets conditions.
- **Out-of-cluster brokers.** The `connection-broker` reads `Connection`/`Corpus`
  for ingestion and retrieval, and its `corpus-sync` worker reads `Corpus` and
  writes its sync status; the `mcp-broker` discovers each `MCPServer`'s tools
  into its status and proxies calls to them ([ADR 0045](adr/0045-mcp-server-proxied-tools.md));
  `integration-gateway` reads `EventSource`s to serve webhooks. The Temporal
  engine reads `AgentRevision`s to run agents, and its `catalog-sync` process
  reads the catalog kinds into a vector store for RAG retrieval.

Most kinds are **operator-authored** (hand-deployed catalog / GitOps). Three are
**system-written**: `AgentRevision` (one per compiled Agent generation, by
core-controller) and `ToolRun` and `AgentRun` (one per invocation, by the
engine). `Skill` is usually operator-authored but is also **derived** from each
`KnowledgeBase`.

## Validation: admission and conditions

Shape rules run at admission as CEL: unions ("exactly one of"), formats,
`self == oldSelf` on an AgentRevision's spec and on an AgentRun's
`revisionRef`. Rules that depend on another object run in the controller and
show as conditions, because admission can't see a referenced object's current
state. An Agent whose refs don't resolve, or whose runtime can't honour a
binding, gets `ResolvedRefs=False` or `Compatible=False`, no new revision is
compiled, and the last good revision keeps serving. An AgentRun is started
only from a `Ready` revision of its own Agent.

Conditions used across kinds: `Ready` (usable), `Accepted` (spec valid in
context), `ResolvedRefs`, `Compatible`. Each carries `observedGeneration`.

Cross-namespace references (to a `ModelConfig`, `Tool` or `MCPServer`) need
the target's `spec.allowedNamespaces` to list the referrer's namespace, or
`"*"`. Everything else is same-namespace, and the schema has no namespace
field for it: `runtimeRef`, `template.ref`, `skillRef`, `egressPolicyRefs`,
`subAgents[].agentRef` and a `kind: agent` Tool's `agentRef`
([ADR 0065](adr/0065-agent-runtime-cr-hierarchy.md) §1). A `Tool` or
`MCPServer` bound through a Skill must allow the Agent's namespace too.

## At a glance

| Kind | Purpose | Authored by | Acted on by | ADR |
| --- | --- | --- | --- | --- |
| [AgentRuntime](#agentruntime) | How agents run: `builtin`, `claudeCode`, `opencode` or `byo`, and the pod workload | operator | agentruntime controller | [0065](adr/0065-agent-runtime-cr-hierarchy.md) |
| [ModelConfig](#modelconfig) | A model, its endpoint and credential | operator | modelconfig controller + engine | [0065](adr/0065-agent-runtime-cr-hierarchy.md) |
| [EgressPolicy](#egresspolicy) | Extra origins agent pods may reach, with injected auth | operator | (enforced when the chart's `egress.enabled`) | [0065](adr/0065-agent-runtime-cr-hierarchy.md) |
| [AgentTemplate](#agenttemplate) | What an agent does: catalog entry, prompt, model, tools, skills, sub-agents | operator | compiled by agent controller | [0065](adr/0065-agent-runtime-cr-hierarchy.md) |
| [Agent](#agent) | Pairs a runtime with a template, plus access and identity | operator | agent controller | [0065](adr/0065-agent-runtime-cr-hierarchy.md) |
| [AgentRevision](#agentrevision) | One Agent generation compiled and frozen | **system (core-controller)** | engine + agentrun controller | [0065](adr/0065-agent-runtime-cr-hierarchy.md) |
| [AgentRun](#agentrun) | One agent invocation → a Job | system (engine) | agentrun controller | [0065](adr/0065-agent-runtime-cr-hierarchy.md) |
| [Tool](#tool) | A catalog tool run as a Job or as packaged code in a sidecar | operator | tool controller + engine | [0010](adr/0010-crd-catalog-and-tool-controller.md), [0014](adr/0014-local-tool-sidecar-execution.md) |
| [ToolRun](#toolrun) | One `job` Tool invocation → a Job | system (engine) | toolrun controller | [0010](adr/0010-crd-catalog-and-tool-controller.md) |
| [Skill](#skill) | Instructions plus the tools and sub-agents they need | operator (or derived) | skill controller + agent controller | [0008](adr/0008-skill-mediated-tool-retrieval.md) |
| [MCPServer](#mcpserver) | An authenticated route to one MCP server, with per-tool policy | operator | mcp-broker (discovery, Ready) + core-controller (Accepted) | [0045](adr/0045-mcp-server-proxied-tools.md) |
| [Connection](#connection) | An authenticated route to one external system | operator | connection controller + connection-broker | [0043](adr/0043-connection-corpus-knowledgebase.md) |
| [Corpus](#corpus) | One scoped subset of a Connection, indexed for RAG | operator | corpus controller + connection-broker | [0043](adr/0043-connection-corpus-knowledgebase.md) |
| [KnowledgeBase](#knowledgebase) | A queryable composition of Corpora | operator | knowledgebase controller + engine | [0039](adr/0039-knowledgebase-crd-composed-corpora.md) |
| [EventSource](#eventsource) | How events arrive (verified webhook or cron) and how far they are trusted | operator | eventsource controller + integration-gateway | [0048](adr/0048-generic-event-triggers.md) |
| [EventTrigger](#eventtrigger) | CEL match on an event → orchestrator / Skill / Agent / Tool | operator | eventtrigger controller + engine | [0048](adr/0048-generic-event-triggers.md) |
| [IdentityProvider](#identityprovider) | How a per-user credential is resolved and injected | operator | identityprovider controller + engine | [0032](adr/0032-tool-level-identity-delegation-and-github-cli-tool.md) |

## How they relate

![The custom resources by group and the references between them: an Agent names an AgentRuntime (runtimeRef) and an AgentTemplate (template.ref), which names a ModelConfig, Skills, Tools and MCPServers and sub-agents; the Agent compiles to an immutable AgentRevision that AgentRuns name; ToolRuns name Tools; the runtime names EgressPolicies; a KnowledgeBase derives a Skill from Corpora and Connections; an EventTrigger names an EventSource and targets an Agent, Skill or Tool; Tool, MCPServer, Agent, AgentRuntime, ModelConfig and Connection reference IdentityProvider](diagrams/crds-light.svg#gh-light-mode-only)
![The custom resources by group and the references between them: an Agent names an AgentRuntime (runtimeRef) and an AgentTemplate (template.ref), which names a ModelConfig, Skills, Tools and MCPServers and sub-agents; the Agent compiles to an immutable AgentRevision that AgentRuns name; ToolRuns name Tools; the runtime names EgressPolicies; a KnowledgeBase derives a Skill from Corpora and Connections; an EventTrigger names an EventSource and targets an Agent, Skill or Tool; Tool, MCPServer, Agent, AgentRuntime, ModelConfig and Connection reference IdentityProvider](diagrams/crds-dark.svg#gh-dark-mode-only)

### Shared blocks

Defined once and reused:

- **Catalog** (inlined in AgentTemplate, Tool, Skill): `description`
  (**required**, embedded for RAG), `input`, `output`, `orchestratorPrompt`.
- **Access** (`access` on Agent, Tool, MCPServer and MCPServer `tools[]`):
  `allowedRoles` (**required**, ≥1), `allowedPrincipals` ([ADR 0060](adr/0060-user-scoped-private-resources.md)), `tier`.
- **Workload** (AgentRuntime `workload`, Tool `job`): `image` (pin by digest;
  a tag is a warning), `command`, `args`, `serviceAccountName` (**required**),
  `resources`, `env` (literal), `secretEnv` (`{name, secretRef{name, key}}`),
  `initContainers`.
- **Approval**: `never` | `always` | `auto`. Bindings only tighten it: a tool's
  effective approval is the strictest of its own, its binding's and (for an
  MCP tool named in `requireApproval`) `always`.
- **ToolBinding** (AgentTemplate and Skill `tools[]`): `toolRef{kind: Tool|MCPServer, name, namespace}`;
  for an MCPServer, `tools` (subset; omitted = all it exposes) and
  `requireApproval` (⊆ `tools`); `approval`. **CEL:** `tools`/`requireApproval` only for MCPServer.

---

## Runtimes and models

### AgentRuntime

How an agent runs. One runtime serves every agent of its type.

- **Key spec fields:**
  - `type` (**required**, enum `builtin;claudeCode;opencode;byo`). `builtin` is the engine-hosted loop with no pod.
  - `workload` (Workload) — the pod. **CEL:** required for every type but `builtin`, forbidden for `builtin`.
  - `identityProviders` — the providers its pods may act with: the model credential (e.g. `claude`) and those its Agents' runs use on a caller's behalf (e.g. `github`).
  - `egressPolicyRefs` — default EgressPolicies for its agents.
- **Status:** `image`, `warnings` (e.g. image not pinned by digest), `Ready` (ServiceAccount exists, resources parse, IdentityProviders and EgressPolicies exist).
- **Sample:** `config/samples/core_v1alpha2_agentruntime.yaml`.

### ModelConfig

The only place a model is named.

- **Key spec fields:** `provider` (**required**, enum `anthropic;openai;openai-compatible`), `model` (**required**), `endpoint` (`^https?://`; **CEL:** required for `openai-compatible`), `credential` (exactly one of `secretKeyRef` or `identityProvider`; optional), `allowedNamespaces`.
- **Status:** `Ready` (credential IdentityProvider exists).
- A `secretKeyRef` Secret must be labelled `core.aktis.ai/model-credential=true`. The ModelConfig's author also picks the endpoint the key is sent to, so the Secret's owner opting in is what stops a ModelConfig from sending an unrelated Secret to a host its author controls; the builtin runtime refuses an unlabelled one.
- The builtin runtime reads a `secretKeyRef` Secret only from the engine's catalog namespace (the worker's Secret `get` is a Role there), so a builtin agent can't use a ModelConfig shared from another namespace with a `secretKeyRef`: its plan steps fail on the credential read.
- The model endpoint's origin (or the provider's default API origin) joins the revision's egress origins.
- **Sample:** `config/samples/core_v1alpha2_modelconfig.yaml`.

### EgressPolicy

Origins agent pods may reach beyond those a revision implies, and the
credential the aktis egress proxy injects for each. Enforced when the `aktis`
chart's `egress.enabled` is on (the default): each AgentRun pod gets a
default-deny NetworkPolicy and goes through the proxy, which allows the
revision's implied origins plus its runtime's and Agent's EgressPolicies, and
holds only placeholders for the credentials below (ADR 0065 §5,
[security.md](security.md#agent-pod-egress-adr-0065-5)). With egress off the
policy is recorded on revisions and nothing more.

- **Key spec fields:** `destinations[]` (**required**, ≥1, keyed by `origin`):
  - `origin` (`scheme://host[:port]`, lowercase, optional leading `*.`, no path).
  - `auth`: `header` (required except with `pocketIDPasskey`), `scheme` (`raw` default, `bearer`, `basic-x-access-token`), `prefix` (raw only), exactly one source: `secretKeyRef`, `identityProvider` (the caller's linked token from the run's credential Secret), `githubApp` (`appIdSecretKeyRef`, `privateKeySecretKeyRef`, optional `installationId` / `installationIdSecretKeyRef` / `apiURL` / `readOnlyPermissions`; the proxy mints installation tokens), `claudeOAuth` (a Claude Code claude.ai login for Remote Control, from exactly one of `identityProvider` (e.g. `claude-remote`, the caller's linked login) or `secretKeyRef` (a static `.credentials.json`); the pod gets a placeholder credentials file, the proxy injects and renews the real token, [ADR 0065 §5](adr/0065-agent-runtime-cr-hierarchy.md)), or `serviceAccountToken: {}` (the proxy mints a 30-minute token for the run pod's own ServiceAccount through the TokenRequest API, bound to the pod, with the API server's default audience, and sends it only to an `https` upstream the cluster CA verifies; for the cluster's API server, with `scheme: bearer`), or `pocketIDPasskey` (`secretKeyRef` to a passkey as Chrome's virtual authenticator exports it; the destination is a Pocket ID instance: the proxy signs in with the passkey itself and sets the session cookie only on `GET`/`POST /authorize`, `GET /api/users/me`, `GET /api/oidc/interactions/<id>` and `POST /api/oidc/interactions/<id>/complete`, and drops Pocket ID's session cookies from everything else in both directions; no `header`, `scheme` or `prefix`).
  - `alternateAuth[]` (≤8, needs `auth`): more credentials for the same origin; the proxy uses the one whose placeholder the request presents, else `auth`.
- **Placeholders:** the controller replaces a run's `secretEnv` entry with a literal `aktis-placeholder-…` value when a destination uses the same Secret key, IdentityProvider env var, App private key, or Pocket ID passkey.
- **API server access:** agent pods in egress mode mount no ServiceAccount token. For the first destination (in policy order) whose `auth` is `serviceAccountToken`, the controller adds a kubeconfig to the run's `<run>-egress` Secret and mounts it alone at `/etc/aktis/kube/config` (`KUBECONFIG`): server the destination's origin, the proxy CA, the proxy as `proxy-url`, the run's namespace, no credentials. `NO_PROXY` stays as configured: kubectl and other client-go clients use the kubeconfig's `proxy-url` whatever `NO_PROXY` says, and the controller logs `egress.noProxy` entries that cover that host.
- **Status:** none.
- **Sample:** `config/samples/core_v1alpha2_egresspolicy.yaml`.

---

## Agents

### AgentTemplate

What an agent does, portable across runtimes. Referenced by Agents
(`template.ref`) or written inline (`template.inline`, same shape).

- **Key spec fields:**
  - `description` (**required**), `input`, `orchestratorPrompt`. No `output`
    (`outputSchema` replaces it), access fields or `approval`: access is set on
    the Agent, tool approval by `approvalDefault` and the bindings.
  - `systemPrompt` or `systemPromptFrom.configMapKeyRef` (**CEL:** not both).
  - `modelConfigRef` (`{name, namespace}`), `outputSchema` (JSON Schema), `maxIterations`.
  - `runtimeOptions`: a free-form object for the runtime, passed through the revision into the run's `config` unchanged. The generic `claudeCode`/`opencode` runtimes read `workflow` (`task`, the default, or `swe`) and that workflow's settings (e.g. `{workflow: swe, github: {appSlug: my-app}}`); no credentials ([ADR 0065 §4](adr/0065-agent-runtime-cr-hierarchy.md#4-runtimes)). Apply the CRDs before the templates that set it: a CRD without the field prunes `runtimeOptions` on admission (so does an engine without it on the way to the run), and the run silently falls back to `task`. The runtime logs the resolved workflow (`[workflow] ...`) at start.
  - `approvalDefault` (Approval, for tools that set none), `approvalTimeoutSeconds`.
  - `tools[]` (ToolBinding, ≤128), `skills[]` (`skillRef{name}`, same namespace, ≤64), `subAgents[]` (`agentRef{name}`, `description`, ≤64).
- **Status:** none; problems show on the Agents that use it.
- **Sample:** `config/samples/core_v1alpha2_agenttemplate.yaml`.

### Agent

A deployable agent: a runtime, a template and who may use it.

- **Key spec fields:**
  - `runtimeRef` (**required**), `template` (**CEL:** exactly one of `inline` / `ref`).
  - `access` (**required**, Access).
  - `defaultIdentity` (`agent;delegated;hybrid`), `allowedIdentities` (**CEL:** must include `defaultIdentity`); [ADR 0049](adr/0049-configurable-agent-identity-mode.md). The identity providers its runs can use are its AgentRuntime's `identityProviders`.
  - `observability.capture` (`metadata;content`), `egressPolicyRefs`.
- **Status:** `observedGeneration`, `latestRevision` (newest compiled), `servingRevision` (newest Ready; what new runs use), `warnings`, conditions `Accepted`, `ResolvedRefs`, `Compatible`, `Ready` (`Serving`, or why not, "still serving X" when an older revision is).
- **Acted on by:** `agent_controller.go`: compiles on any change to the Agent or anything it references (field indexes over template, skill and tool refs, plus ConfigMap metadata), creates the revision, keeps the newest 10 plus the serving revision and any a live AgentRun uses. Deleting an Agent deletes its revisions once no live AgentRun uses them.
- **Sample:** `config/samples/core_v1alpha2_agent.yaml`.

### AgentRevision

The compiled, immutable config for one Agent generation, written by
core-controller and owned by the Agent. Its name is `<agent>-<10 hex>`, a
hash of its content, which includes `sourceDigest`: a hash of the spec of
everything the compile read (the Agent, template, runtime, ModelConfig,
Tools, Skills, EgressPolicies, MCPServers with their `discoveredTools`). So
recompiling an unchanged Agent reuses it, and changing anything it
references (an MCPServer's `url`, a Tool's image) makes a new one. Labelled
`core.aktis.ai/agent-uid`. Every revision carries the
`core.aktis.ai/revision-in-use` finalizer: a deleted revision (retention, or
its Agent's deletion) stays, with its skills ConfigMap, until no
non-terminal AgentRun names it (`agentrevision_controller.go`). Only
core-controller removes that finalizer, so delete namespaces with Agents
before uninstalling or scaling it down; otherwise the namespace stays
`Terminating` until you remove the finalizers by hand:
`kubectl get agentrevisions.core.aktis.ai -n <ns> -o name | xargs -r kubectl patch -n <ns> --type=merge -p '{"metadata":{"finalizers":null}}'`.
**Do not write these by hand.**

- **Spec (CEL: immutable):**
  - `agent` (`name`, `uid`, `generation`), `runtime` (`name`, `type`, `workload`, `identityProviders`).
  - `catalog`, `systemPrompt` (resolved from `systemPromptFrom`), `model` (`configRef`, `provider`, `model`, `endpoint`, `credential`).
  - `tools[]`, sorted: `name` (`<tool>`, or `<server>__<tool>` for an MCP tool, ≤64 chars), `kind`, `target`, `execution` (`job;local;agent`), `agent` (for `agent`: the Agent each call runs), `remoteName`, `description`, `input`, `inputSchema`, effective `approval`, effective `access`, `identity`, `grantedBy` (`template` or `skill:<ns>/<name>`).
  - `skills[]`: `name`, `skillRef`, `description`, `markdown` (inline skills), `files` (bundle paths), `ociReference`, `digest`, `path` (`/etc/aktis/skills/<name>`), `allowCallerTools`.
  - `subAgents[]` (`name`, `description`, `grantedBy`), `outputSchema`, `maxIterations`, `runtimeOptions`, `approvalTimeoutSeconds`, `access`, `identity`, `observability`, `egress` (`origins` implied by the model endpoint; `deniedOrigins`, the bound MCP servers' origins, which the egress proxy removes from the run's allowlist whatever names them, so MCP tools go only through the workflow; `policyRefs` from runtime and Agent), `sourceDigest`. An MCP server on the model endpoint's origin is `Compatible=False/EgressOriginConflict`.
- **Status:** `skillsConfigMap` (`<revision>-skills`, owned by the revision; holds every file-based skill's files for pod runtimes), `Ready`.
- **Engine limits on `tools[]`:** the engine runs a revision's tools by name: a Tool in its catalog namespace (`catalog.namespace`, else the release namespace) and an MCPServer through the mcp-broker in the MCP namespace (`global.knowledgeBaseNamespace` / `mcp-broker.mcpNamespace`, else the catalog namespace). So it does not offer a Tool entry whose `target` is outside the catalog namespace, or an MCPServer entry whose `target` is outside the MCP namespace (an object shared through `allowedNamespaces`): running the same-named object of its own namespace would apply this entry's approval and access to a different tool. It also does not offer an `execution: agent` entry yet: there is no dispatch path for it, and a ToolRun of it fails `ToolNotJob`. Neither is offered to the builtin loop or listed in a pod runtime's `config.tools`.
- **Read by:** the engine (the run's `config` message) and `agentrun_controller.go` (the Job).

### AgentRun

One agent invocation. Created by the engine; its Job is built from the
revision's runtime workload.

- **Key spec fields:** `agentRef`, `revisionRef` (**required**, immutable; must name a `Ready` revision of `agentRef`), `goal`, `callback` (`url` **required** `^https?://`, `secretRef` **required**), `secretEnv` (merged over the workload's by name), `readOnly`, `params`, `outcome` (`verdict;coordination;plan`), `identityMode`, `contentCapture`, `launch` (immutable once set), `telemetry`, `timeoutSeconds`.
- **Job env (bootstrap only):** `AKTIS_CALLBACK_URL`, `AKTIS_CALLBACK_SECRET`, `AKTIS_RUN_ID`, `AKTIS_REVISION`, telemetry. Everything else reaches the agent in the `config` message.
- **Status:** `phase` (`Pending;Running;Succeeded;Failed`), `jobName`, `startTime`, `completionTime`, `message`, `Ready`. A run whose revision is missing or being deleted (`RevisionNotFound`), belongs to another Agent (`RevisionAgentMismatch`) or is `builtin` (`NoPodRuntime`) fails without a Job; one whose revision isn't Ready yet waits.
- **Sample:** `config/samples/core_v1alpha2_agentrun.yaml`.

---

## Tools

### Tool

A catalog tool. `kind: job` runs a container Job per call; `kind: local` runs
packaged code in an executor sidecar of the engine pod ([ADR 0014](adr/0014-local-tool-sidecar-execution.md));
`kind: agent` runs an AgentRun of the Agent named by `agentRef` (same
namespace), from its serving revision.

- **Key spec fields:**
  - `kind` (**required**, `job;local;agent`); **CEL:** `job` needs only `job`, `local` only `local`, `agent` only `agentRef` (and no `timeoutSeconds` or `identity`: it runs as its Agent).
  - Catalog; `inputSchema`; `access` (**required**); `approval`; `timeoutSeconds`.
  - `identity`: `identityProviders`, `defaultIdentity` (`agent;delegated`).
  - `job` (Workload).
  - `local`: `runtime` (`node;python;go;shell`), `package` + `version` (or, for `shell`, `sourceURL` + `checksum`; **CEL**), `entry`, `env`, `secretEnv`, `network`, `resources`. Creating a local Tool runs third-party code: gate it with RBAC.
  - `allowedNamespaces`.
- **Status:** `warnings`, `Ready` (job: ServiceAccount exists, resources parse; kind `agent`: the Agent exists and isn't `Ready=False`; `agent` identity: every resource provider has an `agentCredential`).
- **Samples:** `config/samples/core_v1alpha2_tool.yaml`, `core_v1alpha2_tool_local.yaml`, `core_v1alpha2_tool_agent.yaml`.

### ToolRun

One invocation of a `job` Tool. Created by the engine.

- **Key spec fields:** `toolRef`, `args`, `callback` (`url`, `secretRef`, both **required**), `secretEnv`, `readOnly` (→ `TOOL_READ_ONLY`), `timeoutSeconds`.
- **Status:** `phase`, `jobName`, times, `message`, `Ready`. A ToolRun of a `local` Tool fails (`ToolNotJob`).
- **Sample:** `config/samples/core_v1alpha2_toolrun.yaml`.

---

## Skills

### Skill

Instructions an agent loads on demand, plus the tools and sub-agents they need.
Binding a Skill grants its tools and sub-agents too (`grantedBy: skill:<ns>/<name>`).
Skills are bound only from their own namespace.

- **Key spec fields:**
  - Catalog.
  - Content, **CEL:** exactly one of `markdown`, `markdownFrom.configMapKeyRef`, or `source`: `configMap{name, files[]{key, path}}` (a bundle; paths relative, no `..`) or `oci.reference` (pinned `repo@sha256:…`, mounted as an image volume).
  - ConfigMap content (`markdownFrom`, `source.configMap`; with `files` unset,
    every key) is copied by the controller into the AgentRevision and its
    skills ConfigMap, which the Agent's runs mount. Whoever can create a Skill
    and an Agent in a namespace can therefore expose any ConfigMap there to
    their agent, whatever their own ConfigMap RBAC is. Don't keep data in
    those namespaces' ConfigMaps that Skill authors shouldn't read; see
    [security.md](security.md#skill-content-from-configmaps).
  - `tools[]` (ToolBinding), `subAgents[]` (`agentRef`, same namespace only), `allowedPrincipals`, `allowCallerTools`.
- **Status:** `Ready` (content ConfigMap and keys exist, same-namespace refs exist).
- **In a revision:** markdown becomes a `SKILL.md` with generated frontmatter; ConfigMap files are copied into the revision's skills ConfigMap, so a later edit to the source needs a recompile (automatic) and never changes a running agent's files.
- **Sample:** `config/samples/core_v1alpha2_skill.yaml`.

---

## MCP

### MCPServer

An authenticated route to one MCP server. **Privileged:** it introduces an
externally controlled call path reachable by agents. The `mcp-broker` is the
only component that speaks MCP; MCPTool is gone, and agents bind a server's
tools directly through a ToolBinding.

- **Key spec fields:**
  - `transport` (**required**, `streamable-http`), `url` (**required**, `^https?://`), `displayName`.
  - `secretEnv` — the shared **discovery** credential (`tools/list` only).
  - `identity` (`identityProviders`, `defaultIdentity` `agent;delegated`) — the **invocation** credential, per call; fails closed, never falls back to the discovery credential.
  - `access` (**required**), `approval` — server-wide defaults.
  - `tools[]` (keyed by `name`, the remote name) — the **allowlist; exposure is default-deny**. A discovered tool not listed is not exposed and can't be bound (`ResolvedRefs=False`, `ToolNotExposed`; a binding that names no tools gets only exposed ones). Each entry: `disabled` (withdraws it, keeping the policy on record), `access`, `approval`, `hidden`.
  - `exposeUnlistedTools` (bool, default `false`) — opt in to exposing every discovered tool not in `tools[]`, with the server's `access` and `approval`. `disabled` entries stay withdrawn.
  - `allowedNamespaces`.
- **Status:** `discoveredTools[]` (`name`, `description`, `inputSchema`) and `Ready`/`Degraded`, written by the mcp-broker; `Accepted` (invocation IdentityProviders exist and, for `agent` identity, have credentials), written by core-controller.
- **Sample:** `config/samples/core_v1alpha2_mcpserver.yaml`.

---

## Runtime compatibility

The agent controller checks these at compile time (`Compatible=False` with the
reason shown):

| | `builtin` | `claudeCode` | `opencode` | `byo` |
| --- | --- | --- | --- | --- |
| Workload | none (forbidden) | required | required | required |
| `modelConfigRef` | **required** (`ModelRequired`) | optional (image default) | optional | optional |
| Model provider | `openai`, `openai-compatible` (`ProviderUnsupported`) | `anthropic` (`ProviderUnsupported`) | any | any |
| Skills | `markdown`/`markdownFrom` only (`SkillSourceUnsupported`) | any (files under `/etc/aktis/skills`) | any | any |
| Tools, MCP tools, sub-agents | yes | yes (MCP shim) | yes (MCP shim) | yes, if it implements contract v2 |
| `outputSchema`, approval | enforced by the workflow | approval enforced; `outputSchema` validated by the `task` workflow, ignored by `swe` | same | same |
| `maxIterations` | loop limit | passed in `config` (`--max-turns`) | passed in `config` (agent `steps`) | passed in `config` |
| `runtimeOptions` | ignored | passed in `config`; `workflow` picks `task` or `swe` | same | passed in `config` |

---

## Knowledge base

The knowledge-base subsystem is a three-tier split
([ADR 0038](adr/0038-connection-crd-scoped-external-resources.md),
[0043](adr/0043-connection-corpus-knowledgebase.md)): a **Connection** is the
credentialed route, a **Corpus** is a scoped subset of it, and a
**KnowledgeBase** composes Corpora into the thing an agent queries. All three
live in one namespace with their credential Secrets; the `connection-broker` (not
the in-cluster controllers) does the actual listing, fetching and per-user
retrieval.

### Connection

An authenticated route to **one** external system — one per Slack workspace /
Confluence site / Drive account, not per channel or space. Holds the provider,
address and ingestion credential.

- **Authored by:** operator (holds the ingestion credential).
- **Key spec fields:**
  - `provider` (string, **required**, enum `confluence;slack;gdrive`).
  - `site` — `baseURL` (**required**, `^https://`, used for citations only) + `cloudId` (required for Confluence custom domains).
  - `allowedScopes` — an allowlist capping which subsets its Corpora may reach (`spaces` / `channels` / `folderIDs`).
  - `autoJoin` (bool, slack-only) — the credential self-joins a channel on a refused read (a write).
  - `secretEnv` — the shared-service **ingestion** credential.
  - `identityProviders` ([]string) — per-user **retrieval** delegation; copied into each Corpus status.
  - **CEL:** confluence ⇒ `site` required; `autoJoin` only for slack.
- **Status:** `corpora` (count of referencing Corpora — makes deletion refusable), `observedGeneration`, `Ready` condition.
- **Referenced by:** `Corpus.connectionRef`.
- **Acted on by:** `connection_controller.go` (ref-counts Corpora, blocks deletion while any remain); `connection-broker`.
- **Sample:** `config/samples/core_v1alpha2_connection.yaml` (+ `_slack`, `_gdrive`).

### Corpus

**One scoped subset** of a Connection — this Confluence space, this Slack channel,
this Drive folder. Several per provider are normal; each owns one vector-store
collection, stamped with the Corpus's roles at ingest.

- **Authored by:** operator; status fields are controller-written.
- **Key spec fields:**
  - `connectionRef` (string, **required**) — the Connection it draws from.
  - `description` (**required**); `displayName` (defaults to the name; distinct within a KB for citations).
  - `allowedRoles` ([]string, **required**, ≥1) — RBAC, stamped on every chunk.
  - `allowedPrincipals` ([]string, optional) — privately scopes the Corpus to named callers; checked per member before any chunk is searched or read ([ADR 0060](adr/0060-user-scoped-private-resources.md)).
  - `scope` (**required**) — exactly one of `space` / `channel` / `folderID`; the security boundary.
  - `sync` — `mode` (enum `webhook;poll;none`), `reconcileInterval`, `backfill.since`.
  - `api` — the live GET face: `enabled` (default false), `methods` (enum `GET`).
  - **CEL:** exactly one scope unit; `sync.reconcileInterval` required unless `mode: none`.
- **Status:** `provider` + `identityProviders` (copied from the Connection), `collection`, `resources` (indexed count), `lastSyncTime`, `lastReconcileTime`, `indexVersion` (indexer version and embedding model the last full pass ran under; when it is not the running worker's, `corpus-sync` re-indexes the Corpus, [ADR 0063 §3](adr/0063-rest-of-orchestrator-in-go.md)), `webhook`, `Ready` + `Synced` conditions.
- **Referenced by:** `KnowledgeBase.corpusRefs`.
- **Acted on by:** `corpus_controller.go` (collection, inherited fields; deletes a legacy sync CronJob); `connection-broker`, and its Go `corpus-sync` worker, whose per-Corpus `CorpusSync` Temporal workflow runs every pass and writes `resources`/`lastSyncTime`/`lastReconcileTime`/`indexVersion` (docs/adr/0058, 0059, 0063).
- **Sample:** `config/samples/core_v1alpha2_corpus.yaml` (+ `_slack`, `_gdrive`).

### KnowledgeBase

Composes multiple Corpora into the queryable unit an agent asks (e.g. a client
engagement) — many-to-many. The indexer **derives a `Skill`** from it whose tools
are its search/fetch tools plus each member's GET face. Like `Skill` it has **no
`allowedRoles`**: its audience is the **union** of its members, enforced by
per-chunk role filtering at the vector store ([ADR 0039](adr/0039-knowledgebase-crd-composed-corpora.md) §4).
The same union applies to members' `allowedPrincipals`, and every search or read
re-checks each member ([ADR 0060](adr/0060-user-scoped-private-resources.md)).

- **Authored by:** operator; status counts are controller-written.
- **Key spec fields:**
  - `description` (**required**) — the **subject matter**, so the planner can tell knowledge bases apart.
  - `displayName`, `aliases` (alternate names, embedded).
  - `corpusRefs` ([]string, **required**, ≥1, set) — the member Corpora (an explicit list, not a selector).
  - `chunk` — defaults for `maxTokens` (800) and `overlap` (100).
  - `disclosePartialVisibility` (*bool, default true) — report how many members were withheld by role.
  - **CEL:** `chunk.overlap < chunk.maxTokens`.
- **Status:** `documents` (total), `perCorpus` (per-member counts + sync times), `staleCorpora`, `missingCorpora` (dangling refs), `Ready` condition.
- **Acted on by:** `knowledgebase_controller.go` (aggregates counts/staleness); the engine consumes the derived Skill.
- **Sample:** `config/samples/core_v1alpha2_knowledgebase.yaml`.

---

## Events & identity

Event-driven dispatch is two kinds split by trust, like `Connection`/`Corpus`: the privileged, credential-bearing **source** and
the many cheap **triggers** that read from it
([ADR 0048](adr/0048-generic-event-triggers.md)). The implementation contract —
envelope, CEL subset, matching, `/invoke` shape, gateway endpoints, cron — is
[docs/event-triggers.md](event-triggers.md). Both kinds live in the release
namespace.

### EventSource

How events arrive and how far they are trusted. The object name is the route:
a webhook source is served by `integration-gateway` at `POST /webhooks/<name>`;
a cron source becomes a core-controller-owned `CronJob` that ticks
`POST /events/<name>/tick`. Every source produces the same normalized envelope
(`source`, `kind`, `id`, `time`, `headers`, `body`, `sender`, `repository`).

- **Authored by:** operator (privileged: it names the verification Secret).
- **Key spec fields** (exactly one of `webhook` / `cron`):
  - `webhook.verify` — `scheme` (`hmacSha256` | `slackV0` | `bearer`; there is no "none": unauthenticated is not a source), `header` (required for `hmacSha256`; `bearer` defaults to `authorization`), `prefix` (stripped before the hex compare), `secretRef` (`{name, key}`, same namespace).
  - `webhook.deliveryIdHeader` — becomes `envelope.id` (else a uuid).
  - `cron` — `schedule` (5-field), `timeZone`, `suspend`, `payload` (any JSON object, delivered as `envelope.body`).
  - `sender` (webhook only) — `provider: github`, CEL `loginFrom` / `isBotFrom` / `repositoryFrom` / `accountIdFrom` (the immutable account id, e.g. `body.sender.id`, resolved to the subject the sender linked under; [ADR 0049](adr/0049-configurable-agent-identity-mode.md) §5), `dropBots` (default `true`). A login is only forwarded as the turn's principal after the provider verifies it; a source without `sender` runs as the gateway's service identity.
- **Status:** `Ready` condition; cron sources also `status.cronJobName` (`eventsource-<name>`). A cron source is `Ready=False` (`TickNotConfigured`) when core-controller has no `EVENT_TICK_URL`.
- **Acted on by:** `eventsource_controller.go` (validates, owns the cron `CronJob`); `integration-gateway` serves and verifies webhooks from it.
- **Examples:** `examples/event-triggers/eventsource-*.yaml`.

```yaml
apiVersion: core.aktis.ai/v1alpha2
kind: EventSource
metadata: { name: github }              # POST /webhooks/github
spec:
  webhook:
    verify:
      scheme: hmacSha256
      header: x-hub-signature-256
      prefix: "sha256="
      secretRef: { name: integration-gateway-secrets, key: GITHUB_WEBHOOK_SECRET }
    deliveryIdHeader: x-github-delivery
  sender:
    provider: github
    loginFrom: body.sender.login
    isBotFrom: body.sender.type == "Bot"
    repositoryFrom: body.repository.full_name
---
apiVersion: core.aktis.ai/v1alpha2
kind: EventSource
metadata: { name: nightly-sweep }
spec:
  cron:
    schedule: "0 7 * * *"
    payload: { repo: imaustink/aktis, limit: 25 }
```

### EventTrigger

What a matching event dispatches. The orchestrator (both engines) evaluates every
`Ready` trigger's CEL against the envelope; the highest `priority` (then name)
wins, and **no match is a clean no-op** (`200 {"status":"ignored"}`), never a RAG
fallback.

- **Authored by:** operator.
- **Key spec fields:**
  - `sourceRef` — restricts to one EventSource; `priority` — tie-break.
  - `match.cel` — a `bool` CEL expression over the envelope (absent = every event from `sourceRef`). A compile failure is `Ready=False`; an evaluation error is a non-match.
  - `params` — name → CEL, evaluated to typed values; rendered into every `{{name}}` template.
  - `sessionKey` — template for the turn's session id (else `event:<source>:<id>`).
  - `target` — **CEL:** exactly one of `orchestrator: {}` (ordinary conversational turn), `skillRef`, `agentRef`, `toolRef` (runs the Tool once with `params` as its input, skipping the planner); `promptTemplate` (required unless `toolRef`); `readOnly` — the deterministic write gate, carried onto every `AgentRun`/`ToolRun` the turn launches; `identity` (`agent` | `delegated` | `hybrid`) — identity-mode override for every agent the turn authorizes, must be in the target Agent's `allowedIdentities` (`IdentityNotAllowed` otherwise), invalid with `toolRef`, signed-dispatch only ([ADR 0049](adr/0049-configurable-agent-identity-mode.md)).
  - `reply.github` — `repository`, `issueNumber`, `ack` (+ `sessionPage`), `result`, `removeLabel` (on every outcome, durably), `onIdentityError` (post the printable message of an identity `403` as a comment; ADR 0049 §6). `reply.http` — a **literal** `url` (never templated) + optional signing `secretRef`. Executed by `integration-gateway`.
- **Status:** `Ready` condition (CEL compiles, refs resolve).
- **Acted on by:** `eventtrigger_controller.go` (compile + ref check); agent-orchestrator and the Temporal gateway match and dispatch.
- **Examples:** bare manifests in `examples/event-triggers/` (not part of any chart).

```yaml
apiVersion: core.aktis.ai/v1alpha2
kind: EventTrigger
metadata: { name: github-pr-review }
spec:
  sourceRef: github
  match:
    cel: >-
      headers["x-github-event"] == "pull_request" &&
      body.action == "labeled" && body.label.name == "ai-review"
  params:
    repository: body.repository.full_name
    number: body.pull_request.number
    label: body.label.name
  sessionKey: "github:{{repository}}#{{number}}"
  target:
    agentRef: claude-code-swe-agent
    readOnly: true
    promptTemplate: Review pull request {{repository}}#{{number}} ...
  reply:
    github:
      repository: "{{repository}}"
      issueNumber: "{{number}}"
      ack: "🤖 Starting work on this now."
      sessionPage: true
      result: true
      removeLabel: "{{label}}"
```
### IdentityProvider

Declares, once per provider (e.g. `github`), how the orchestrator resolves and
injects that provider's **per-user** credential. Replaced a hardcoded map in the
orchestrator so this is cluster config, watched like the catalog kinds
([ADR 0032](adr/0032-tool-level-identity-delegation-and-github-cli-tool.md)).

- **Authored by:** operator (cluster config).
- **Key spec fields:**
  - `envVar` (string, **required**, `^[A-Z][A-Z0-9_]*$`) — the env var the resolved token is injected as on a run's `secretEnv`.
  - `label` (string, **required**) — human-facing name in link prompts; unique per namespace.
  - `flow` (enum `oauth;claude-cli-setup-token;claude-remote-login`, default `oauth`) — which link flow backs it ([ADR 0027](adr/0027-per-user-claude-oauth-setup-token-delegation.md)).
  - `crossEntryPoint` (bool) — key the credential by principal vs raw entry-point subject ([ADR 0030](adr/0030-authorization-preflight-outside-the-llm.md) §6).
  - `agentCredential.secretRef` ({name, key}) — the operator's own credential for the provider, used by `agent`-identity Tools and MCPServers ([ADR 0049](adr/0049-configurable-agent-identity-mode.md) step 5). The Secret must be labelled `core.aktis.ai/agent-credential=true`, so an IdentityProvider alone cannot point the engine at an unrelated Secret.
- **Status:** `conditions`.
- **Referenced by:** `identityProviders` on `Tool.identity`, `MCPServer.identity`, `AgentRuntime`, `Connection`; `ModelConfig.credential.identityProvider`; `EgressPolicy` `auth.identityProvider` and `auth.claudeOAuth.identityProvider`.
- **Acted on by:** `identityprovider_controller.go` (uniqueness, and the `agentCredential` Secret's existence, key and opt-in label); the orchestrator reads it, and the Temporal worker reads `agentCredential` per agent-identity tool call.
- **Sample:** none.

---

## Upgrading to v1alpha2

`v1alpha2` is a clean break: no conversion webhook, no compatibility fields,
and `v1alpha2` is the only version the CRDs serve and store. An existing
cluster can't move its CRDs to it in place: the API server refuses a CRD
update that drops a version still in `status.storedVersions`. So the cutover
deletes the v1alpha1 objects and CRDs and recreates them
([ADR 0065](adr/0065-agent-runtime-cr-hierarchy.md), implementation step 5).
The CRD apply (Argo CD syncing the chart's `crds/`, or `kubectl apply` of
`config/crd/bases/`) fails against the old CRDs until steps 1-3 are done, so
run them by hand before upgrading. On Argo CD, first turn off automated sync
(and self-heal) on the Applications that install the `aktis` and
`community-components` charts, or Argo CD recreates the v1alpha1 CRDs you
delete in step 3 and step 4 is refused; turn it back on, at the v1alpha2
chart version, in step 5:

1. **Stop new work.** Disable EventTriggers and the facade's run endpoints.
   Let running AgentRuns and ToolRuns finish, or cancel them after a
   deadline, and terminate open `ConversationWorkflow` sessions and in-flight
   event and delegate workflows that refer to v1alpha1 agents. Their users
   start a new conversation after the cutover.
2. **Export, then delete every v1alpha1 object.** Export the kinds that are
   only reworked, which you'll re-apply in step 5. Qualify every resource
   name with `.core.aktis.ai` (a bare `eventsources` resolves to Argo
   Events' kind where it is installed), drop the server-set fields (a create
   is refused if `resourceVersion` is set) and set the new `apiVersion`:
   `kubectl get eventsources.core.aktis.ai,eventtriggers.core.aktis.ai,connections.core.aktis.ai,corpora.core.aktis.ai,knowledgebases.core.aktis.ai,identityproviders.core.aktis.ai -A -o json | jq '.items |= map(del(.metadata.resourceVersion, .metadata.uid, .metadata.creationTimestamp, .metadata.generation, .metadata.managedFields, .metadata.finalizers, .metadata.ownerReferences, .status) | .apiVersion = "core.aktis.ai/v1alpha2")' > keep.json`.
   Then uninstall `community-components` and delete what remains: Agent,
   Tool, MCPTool, LocalTool, Skill, MCPServer, AgentRun, ToolRun and the
   exported kinds. A deleted Corpus drops out of the knowledge-base index and
   is re-synced in full when it's re-applied.
3. **Delete the v1alpha1 CRDs**, including `localtools` and `mcptools`
   (deleting a CRD deletes any object of its kind still left):
   `kubectl get crd -o name | grep '\.core\.aktis\.ai$' | xargs kubectl delete`.
   Recreating a CRD is what resets its `storedVersions`.
4. **Apply the v1alpha2 CRDs**, so `storedVersions` starts as `[v1alpha2]`.
   Argo CD applies them from the chart's `crds/`. With plain Helm, which
   never upgrades CRDs, apply them yourself:
   `kubectl apply --server-side --force-conflicts -f orchestrator/controllers/core-controller/config/crd/bases/`.
   (The chart's `crds/` directory is empty in a checkout; it is filled by
   `make sync-crds` or the release job.)
5. **Deploy the v1alpha2 controller and engine** (on Argo CD, turn automated
   sync back on at the v1alpha2 chart version), re-apply the exported
   objects, whose fields are unchanged (`kubectl apply -f keep.json`),
   install the rewritten catalog (`community-components`, or your own
   manifests rewritten with the table below), and re-enable triggers.
   - **Tool images move in the same sync.** Every Tool image must read
     `AKTIS_TRANSPORT`, `AKTIS_CALLBACK_URL`, `AKTIS_CALLBACK_SECRET` (and the
     other `AKTIS_*` names in [messaging.md](messaging.md#configuration)): the
     `RECIPE_*` names are gone, with no fallback, and a Tool that reads the
     old names falls back to stdout, so its result never reaches the
     orchestrator and the ToolRun stalls until it times out. That includes
     the catalog Tool images in your `community-components` values
     (`githubTool.image`, `webSearch.image`, `sshTool.image`, ...): bump them
     to this release's builds, along with any custom Tool image.
   - **Check the egress prerequisites.** Agent pod egress is on by default
     (`egress.enabled`, [ADR 0065 §5](adr/0065-agent-runtime-cr-hierarchy.md)):
     your CNI must enforce NetworkPolicy, or pods are not isolated (the proxy
     still enforces origins for traffic sent to it);
     `egress.networkPolicy.dnsPodLabels` must match your cluster DNS pods
     (default `k8s-app: kube-dns`; check with
     `kubectl -n kube-system get pods --show-labels`), or agent pods cannot
     resolve anything (`null` allows port 53 to any destination); every
     origin an agent reaches must come from its revision (model endpoint) or
     an `EgressPolicy` on its Agent or AgentRuntime; and a private upstream
     CA goes in `egress.upstreamCA`. Set `egress.enabled: false` to upgrade
     first and turn egress on later.

| v1alpha1 | v1alpha2 |
| --- | --- |
| `Agent` `description`, `input`, `orchestratorPrompt` | `AgentTemplate` (or `Agent.template.inline`) fields |
| `Agent.output` | removed: `template.outputSchema`, or say what it returns in `orchestratorPrompt` |
| `Agent` `image`, `command`, `args`, `serviceAccountName`, `resources`, `env`, `secretEnv`, `initContainers` | `AgentRuntime.workload`; `Agent.runtimeRef` |
| `durable-agents.dev/bridged`, `…/step-tool` annotations | `AgentRuntime.type` |
| `Agent.agentPrompt` | `template.systemPrompt` / `systemPromptFrom` |
| `Agent.model`, engine-wide `OPENAI_MODEL`, `CLAUDE_CODE_MODEL`, `OPENCODE_MODEL` | `ModelConfig`; `template.modelConfigRef` |
| `Agent.toolRefs`, `skillRefs` (strings) | `template.tools[]` (`toolRef{kind, name}`), `template.skills[]` |
| `Agent.skills[]` (ConfigMap bundles) | a `Skill` with `source.configMap`, bound in `template.skills[]` |
| `Agent.maxIterations`, `approvalDefault`, `approvalTimeoutSeconds` | the template |
| `Agent.allowedRoles`, `allowedPrincipals`, `tier` | `Agent.access` |
| `Agent.identityProviders` | `AgentRuntime.identityProviders` |
| `Agent.defaultIdentity`, `allowedIdentities` | unchanged, on the Agent |
| `Tool` `image` … `serviceAccountName` | `kind: job` + `job` (Workload) |
| `Tool.agentRef` (agent-backed tool) | `kind: agent` + `agentRef{name}` (same namespace), or bind the agent in `subAgents[]` |
| `Tool` `allowedRoles`, `allowedPrincipals`, `tier` / `identityProviders`, `defaultIdentity` | `access` / `identity` |
| `LocalTool` | `Tool` `kind: local` + `local` |
| `MCPServer.exposure[]` (default deny) | `tools[]`, still a default-deny allowlist: `remoteToolName` → `name`, `expose: false` → `disabled: true`, `allowedRoles`/`allowedPrincipals`/`tier` → `access` (optional; the server's `access` otherwise). `toolID` is gone. `exposeUnlistedTools: true` opts in to the rest. Bind a subset with `ToolBinding.tools` |
| `MCPServer.identityProviders`, `defaultIdentity` | `MCPServer.identity` |
| `MCPTool` (derived) | removed: the revision's tool manifest lists MCP tools as `<server>__<tool>` |
| `Skill.toolRefs`, `agentRefs` (strings) | `Skill.tools[]` (ToolBinding), `Skill.subAgents[]` |
| `AgentRun.callback` (`ToolRunCallback`, NATS fields) | `AgentRunCallback{url, secretRef}`, both required; plus `revisionRef` |
| `ToolRun.callback` NATS fields | removed |
| `AgentRun`/`ToolRun` `status.phase` type `ToolRunPhase` | `AgentRunPhase` / `ToolRunPhase` (same values) |
| `Connection`, `Corpus`, `KnowledgeBase`, `EventSource`, `EventTrigger`, `IdentityProvider` | unchanged but for `apiVersion`; exported and re-applied (steps 2 and 5) |

## Adding or changing a CRD

1. Edit the Go type in `orchestrator/controllers/core-controller/api/v1alpha2/<kind>_types.go`
   (the doc comments on each field are the source of truth for this reference).
   Keep CEL rules cheap: bound every list and string a rule walks
   (`MaxItems`, `MaxLength`), or the API server rejects the CRD for exceeding
   its cost budget; prefer `Pattern` to `matches()`.
2. Run `make manifests generate` in `orchestrator/controllers/core-controller` — this
   regenerates the CRD YAML, the deepcopy methods, and **syncs the CRDs into the
   chart's `crds/`** automatically. The controller tests apply every
   `config/samples` and `examples/` manifest against the CRDs.
3. The chart's hand-maintained RBAC (`charts/.../rbac.yaml` for each process that
   watches the kind) is **not** generated — update it in the same change
   (`e2e/specs/rbac-parity.e2e.ts` checks core-controller's), and
   bump the umbrella `Chart.yaml` version so Argo re-renders.
4. Keep this reference in step with the new or changed fields.
