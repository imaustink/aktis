<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/brand/aktis-lockup-white.svg">
  <img alt="Aktis" src="docs/brand/aktis-lockup.svg" width="320">
</picture>

# Aktis

> [github.com/imaustink/aktis](https://github.com/imaustink/aktis)

**Agents that work as your people, managed like your infrastructure.**

**Aktis** is an open-source, modular platform for building and running AI
agents in the enterprise:

- **They act as the person who asked.** Each user links their own GitHub,
  Atlassian, Google Drive or Slack account, and an agent works with that
  user's access rather than a shared service token, so an answer only cites
  what that person can read. Tool calls pass authorization checks and
  approval policies first.
- **You run them like the rest of your cluster.** Agents, tools and skills are
  Kubernetes custom resources you deploy through GitOps, and every tool call
  runs in its own short-lived pod with only the secrets it needs.
- **Long work survives.** On the default [Temporal](https://temporal.io) engine
  ([ADR 0036](docs/adr/0036-temporal-execution-engine.md)) every turn is a
  durable workflow, so a pod restart, a deploy or a day-long wait for approval
  loses nothing.

Take the whole platform or only the parts you need
([ADR 0047](docs/adr/0047-decouple-framework-from-orchestrator.md)):

- **Aktis SDK** ([`framework/`](framework/)): the wire protocol, agent runtime
  and messaging transports you build an agent or tool with. It runs anywhere,
  in-process included.
- **Aktis orchestrator** ([`orchestrator/`](orchestrator/)): runs agents in
  production on Kubernetes: the controller and CRDs, the execution engines, the
  gateways and brokers, and the Helm charts.
- **Aktis catalog** ([`catalog/`](catalog/)): ready-made agents and tools to use
  as they are or copy.

The name is the Greek *aktís*, a ray of light. The project was called
agent-controller. The repository and the system chart are renamed; image paths
(`ghcr.io/imaustink/agent-controller/*`) and the default Helm release name
(`agent-controller`) still carry the old name, because changing them would
rename running resources.

The Aktis orchestrator is a Kubernetes-native way to run production AI agents. Tools, Skills,
and Agents are declared as **custom resources** and launched as one-shot Jobs by
a dedicated controller — so operators manage the catalog declaratively and the
orchestrator stays focused on reasoning, not infrastructure.

## Why a controller + CRDs?

Hard-coding tool definitions and Job-launching logic inside an orchestrator
couples infrastructure concerns to application code: rotating a secret, tuning
resource limits, or adding a new tool all require an image rebuild and
redeployment. It also means the orchestrator's ServiceAccount needs broad
`batch/jobs create` permissions, every configuration change bypasses version
control, and there is no Kubernetes-native way to inspect what the agent has
been doing.

Modelling tools and agents as custom resources flips this:

| Concern | Baked into orchestrator | With core-controller |
| ------- | ----------------------- | ---------------------- |
| Tool definition | Config files / env vars | `Tool` CR — live-editable, `kubectl`-discoverable |
| Secret injection | Orchestrator builds the full Job spec | Declared once on the CR; controller injects at run time |
| Job RBAC | Orchestrator SA needs `batch/jobs create` | Controller's SA creates Jobs; orchestrator only needs `toolruns create` |
| Lifecycle visibility | Orchestrator polls Job status | `ToolRun.status.phase` + `conditions` — any cluster tenant can read |
| Skill / Agent catalog | Static code or restart-requiring config | `Skill` and `Agent` CRs — `kubectl apply`, no rebuild |
| Audit trail | Application logs only | Kubernetes events + per-invocation CR status |

**Operational benefits:**
- Change a tool's description, roles, or limits with `kubectl apply` — no image rebuild.
- Operators control the catalog; developers control the orchestrator. Neither needs the other's access.
- Tools and full sub-agent loops share one execution architecture. Adding a new workload kind is a new CRD, not new Job-launching code.
- `kubectl get toolruns`, `kubectl describe agentrun`, and standard controller metrics work out of the box.

## System architecture

Two separate things touch the Tool / Skill / Agent catalog. **Indexing**
watches the custom resources continuously and embeds them into Qdrant
([ADR 0020](docs/adr/0020-crd-catalog-hot-reload-via-k8s-watch.md)). **Lookup** happens on
every turn, inside the agent loop, and chooses which skill, tool or sub-agent
(if any) handles the request.

```mermaid
graph TD
    User([User / Chat client])
    Orchestrator[agent-orchestrator\nfacade · identity · event triggers]
    Gateway[Temporal engine gateway\nHMAC callback → signal bridge]
    Worker[Temporal worker\nConversationWorkflow = per-turn agent loop]
    CatalogSync[catalog-sync\nwatches CRs live]
    Controller[core-controller\nDeployment]

    subgraph CRDs["Custom Resources (core.aktis.ai/v1alpha1)"]
        ToolCR[Tool CR\nimage · SA · secretEnv · allowedRoles]
        SkillCR[Skill CR\nmarkdown · toolRefs]
        AgentCR[Agent CR\nimage · SA · skillRefs · toolRefs]
        ToolRunCR[ToolRun CR\ntoolRef · args · callback]
        AgentRunCR[AgentRun CR\nagentRef · goal · callback]
    end

    subgraph Qdrant["Qdrant (vector store)"]
        SkillsCol[(skills collection\n+ derived audience roles)]
        ToolsCol[(tools + agents collections\nallowedRoles per record)]
    end

    subgraph Jobs["Kubernetes Jobs (one-shot)"]
        ToolJob[Tool Job pod]
        AgentJob[Agent Job pod]
    end

    %% Indexing: continuous, not per turn
    ToolCR & SkillCR & AgentCR -.->|watch, ADR 0020| CatalogSync
    CatalogSync -.->|embed skills; audience = ∩ of tools' allowedRoles, ADR 0011| SkillsCol
    CatalogSync -.->|upsert tools / agents| ToolsCol

    %% Per turn
    User -->|POST /v1/chat/completions · /invoke| Orchestrator
    Orchestrator -->|signed caller identity + turn| Gateway
    Gateway -->|update-with-start| Worker
    Worker -->|RAG over skills, filtered to caller's roles| SkillsCol
    Worker -->|RAG over agents + tools, ADR 0037;\ngetByIds on the chosen skill's toolIds, RBAC re-check| ToolsCol
    Worker -->|create, only if the plan calls one| ToolRunCR & AgentRunCR
    Controller -->|watches + reconciles| ToolRunCR & AgentRunCR & ToolCR & SkillCR & AgentCR
    Controller -->|creates Job with secret injection| ToolJob & AgentJob
    ToolJob & AgentJob -->|HMAC POST /callback/:id| Gateway
    Gateway -->|signal| Worker
    Worker -->|reply| Orchestrator
    Orchestrator -->|final SSE chunk| User
```

Dotted edges are indexing, which runs all the time. Solid edges are one turn.

### How a turn finds its skill, tool or agent

The loop runs as a durable Temporal workflow
([ADR 0036](docs/adr/0036-temporal-execution-engine.md)). Every LLM,
Qdrant and Kubernetes call in it is an activity. The steps match the agent
core in [docs/orchestrator.md](docs/orchestrator.md#1-agent-core), which also
has a step-by-step [sequence diagram](docs/orchestrator.md#high-level-flow).

```mermaid
flowchart TD
    Start([Turn arrives]) --> Identity[resolve identity → subject + roles\nfail closed]
    Identity --> Active{Conversation has an\nactive skill? ADR 0012}
    Active -->|yes| Fit[re-fetch skill under the caller's current roles\n+ cheap fit check]
    Fit -->|fits| Load
    Fit -->|miss, not an error| Gate
    Active -->|no| Gate{Capability gate:\nconversational turn?}
    Gate -->|yes| Done
    Gate -->|needs capabilities| Retrieve[retrieve, each filtered to the caller's roles:\nskills · agents · bare tools\ntools fit-gated, ADR 0008 / 0011 / 0037]
    Retrieve -->|nothing matched| Fallback([noMatchFallback])
    Retrieve -->|only skills matched| SelectSkill[select-skill]
    Retrieve -->|agents or tools matched| Delegate{SelectDelegate\nskill · agent · tool}
    Delegate -->|skill| Load
    Delegate -->|agent| DelegateAgent([delegateToAgent\nwhole turn goes to the agent])
    Delegate -->|tool| RunTool([runSelectedTool\nplan the call, run that one tool])
    Delegate -->|no choice| Fallback
    SelectSkill -->|skill| Load
    SelectSkill -->|none| Fallback
    Load[load-skill-tools\nresolve skill.toolIds + agentRefs directly with getByIds,\nno second semantic search; RBAC re-checked]
    Load --> Plan{plan-action\nskill markdown as system prompt}
    Plan -->|respond| Done([Reply: no Job launched])
    Plan -->|call a tool| Kind{What does the chosen\ncandidate point at?}
    Kind -->|container tool| ToolRun[ToolRun CR → Tool Job]
    Kind -->|agent-backed tool or skill agentRef| Child[child agent workflow:\ndeclarative loop, step Jobs,\nor AgentRun CR → Agent Job]
    Kind -->|LocalTool, ADR 0014| Local[executor sidecar activity\nno Job]
    Kind -->|knowledge-base tool, ADR 0039| KB[in-worker search / lookup / read\nno Job]
    Kind -->|MCP tool, ADR 0045| MCP[mcp-broker activity\nno Job]
    Kind -->|caller tool, ADR 0035| CallerTool([turn ends: client runs the tool\nno Job])
    ToolRun --> Await[await result\nHMAC callback → workflow signal]
    Child --> Await
    Await --> Fold[fold result into state]
    Local --> Fold
    KB --> Fold
    MCP --> Fold
    Fold -->|up to 8 plan steps| Plan
```

Things that are easy to miss:

- **Retrieval is mostly skill-mediated.** Skills, agents and (fit-gated)
  bare tools are each retrieved, and one combined selector picks among them
  ([ADR 0037](docs/adr/0037-tools-compete-directly-in-delegate-selection.md)).
  Once a skill is chosen, its tools are looked up by id, with no second search.
- **RBAC applies before anything reaches the LLM.** Skills have no
  `allowedRoles` of their own. A skill's audience is the intersection of its
  tools' `allowedRoles`, computed at index time. The Qdrant filter uses it,
  and tool ids are checked again when they are resolved.
- **Many turns end at `plan-action` and launch no Job.** Not every tool call
  launches one either: LocalTools, knowledge-base tools and MCP tools run as
  activities, and a caller tool ends the turn for the client to run.
- **Sub-agents reach a turn two ways.** The combined selector can delegate
  the whole turn to a retrieved agent directly. Inside a skill, an
  agent-backed tool or one of the skill's own `agentRefs` (ADR 0021) is a
  plan candidate like any tool and runs as a child workflow under the same
  plan/await step.

> The diagram shows the original five CRDs. The full custom-resource reference —
> all 14 kinds across tools, agents, knowledge bases, MCP, events and identity —
> is in **[docs/crds.md](docs/crds.md)**.

This is an **npm workspace** monorepo (plus standalone Go modules) in three
layers ([ADR 0047](docs/adr/0047-decouple-framework-from-orchestrator.md)):
the **framework** you build agents and tools with, a **catalog** of reference
agents and tools built on it, and the **orchestrator** that runs them on
Kubernetes. Either half can be adopted without the other.

## Repository layout

```
.
├── README.md                   # this file — general overview & conventions
├── package.json                # npm workspaces root
├── boundaries.json             # which layer every component belongs to (CI-enforced)
├── docs/                       # cross-cutting docs + Architecture Decision Records (adr/)
├── framework/                  # depends on nothing else in this repo
│   ├── protocol/               # the canonical wire contract (.proto) + generated TS/Go + conformance fixtures
│   ├── messaging/              # @aktis/messaging — tool event stream, sinks, zod schemas
│   ├── agent-runtime/          # @aktis/agent-runtime — the agent SDK (runAgent, in-process runs)
│   └── github-app-auth/        # @aktis/github-app-auth — GitHub App JWT/token auth
├── catalog/                    # built on the framework; deployed by the orchestrator
│   ├── agents/                 # stub-agent, claude-code-swe-agent, opencode-swe-agent
│   ├── tools/                  # on-demand tool containers (recipe-scraper, github, web-search, …)
│   └── tools-local/            # in-pod LocalTool examples (Go, Node, Python, shell)
├── orchestrator/               # runs agents at scale; depends only on the framework
│   ├── apps/                   # mcp-broker (Go module), fake-mcp-server (e2e fixture)
│   ├── engines/temporal/       # Go module: the Temporal engine and every orchestrator service (agent-orchestrator, integration-gateway, connection-broker, corpus-sync, …)
│   ├── controllers/core-controller/  # Go controller — CRDs + reconcilers, launches Jobs
│   ├── sidecars/localtool-executor/  # in-pod LocalTool executor
│   └── charts/                 # Helm: aktis (system) + community-components (catalog CRs)
├── examples/event-triggers/     # bare EventSource/EventTrigger manifests (webhooks, cron), not in any chart
├── e2e/                        # end-to-end suites across every layer
└── scripts/                    # dev and CI helpers
```

General, cross-cutting documentation lives at the repo root (`README.md` and
`docs/`). Anything specific to a single tool — its inputs, configuration,
build/run steps, and troubleshooting — lives in that tool's own `README.md`.
Code shared by more than one tool belongs in `framework/`, not copied between
tools.

Every component belongs to one layer — **framework**, **catalog** or
**orchestrator** ([ADR 0047](docs/adr/0047-decouple-framework-from-orchestrator.md)) —
assigned in [`boundaries.json`](boundaries.json). The framework depends on
nothing else in the repo; the catalog and the orchestrator may depend only on the
framework. `npm run check:boundaries` enforces this in CI across package.json
dependencies, imports, tsconfig paths, Go imports and Dockerfile `COPY`s, and
also fails on a new workspace, Go module or Dockerfile that hasn't been assigned
a layer.

## Components

### Controller

| Component | Language | Docs |
| --------- | -------- | ---- |
| **core-controller** | Go (kubebuilder) | [orchestrator/controllers/core-controller/README.md](orchestrator/controllers/core-controller/README.md) |

The controller watches `Tool`, `Skill`, `Agent`, `ToolRun`, and `AgentRun` CRs
(API group `core.aktis.ai/v1alpha1`) and manages all Job creation,
secret injection, and lifecycle tracking.

### Orchestrator

| App | Docs |
| --- | ---- |
| **agent-orchestrator** | [orchestrator/engines/temporal/cmd/agent-orchestrator/README.md](orchestrator/engines/temporal/cmd/agent-orchestrator/README.md) |

The long-lived front door: the OpenAI-compatible chat API, `POST /invoke`,
event-trigger routing and caller identity. It forwards every turn to the
[Temporal engine](orchestrator/engines/temporal/), which runs the agent loop:
selects a Skill via RAG, plans an action, and creates a `ToolRun` or
`AgentRun` CR for the controller to execute (ADR 0036, 0053).

### Example tools

| Tool | Input | Output | Docs |
| ---- | ----- | ------ | ---- |
| **recipe-scraper** | any recipe URL (web page, video, or image) | recipe Markdown | [catalog/tools/recipe-scraper/README.md](catalog/tools/recipe-scraper/README.md) |
| **recipe-publisher** | recipe Markdown | published/updated recipe in a Mealie instance | [catalog/tools/recipe-publisher/README.md](catalog/tools/recipe-publisher/README.md) |
| **github** | a single `gh` CLI command line | `gh`'s own output, authenticated as the calling user's own linked GitHub identity | [catalog/tools/github/README.md](catalog/tools/github/README.md) |
| **glyph** | a JSON note/task command (create/read/update/search) | a Markdown summary of the result, authenticated as the calling user's own linked Glyph identity | [catalog/tools/glyph/README.md](catalog/tools/glyph/README.md) |

## Shared standards

Every tool container is expected to conform to these repo-wide standards:

- **[Message passing](docs/messaging.md)** — the event protocol
  (`accepted → progress* / warning* → succeeded | failed`), the transports
  (stdout / file / HTTP callback), and the correlation/idempotency rules.
  Implemented once as the [@aktis/messaging](framework/messaging/) package.
- **[Security model](docs/security.md)** — SSRF defense, prompt-injection
  containment, the hardened container run contract, and secret handling.

`recipe-scraper` is the reference implementation of both standards.

## Deploying

Two independent Helm charts cover the full system:

| Chart | What it installs |
| ----- | ---------------- |
| [orchestrator/charts/aktis](orchestrator/charts/aktis/) | The system: CRDs + core-controller operator Deployment/RBAC, the agent-orchestrator Deployment/Services, and optional Redis/Qdrant/NATS/Open WebUI |
| [orchestrator/charts/community-components](orchestrator/charts/community-components/) | The catalog: Tool/Skill/Agent custom resources (recipe-scraper, recipe-publisher, recipe-refining skill, opencode-swe-agent) |

Install the `aktis` chart first (it owns the CRDs), then
`community-components` on top of it. See each chart's README for
prerequisites and values. Tools are never deployed as long-running pods — the
controller launches them as one-shot Jobs via `ToolRun`/`AgentRun` CRs.

> **Turning on the software factory** (label an issue `ai-triage`, get a
> reviewed PR assigned back to you)? Follow
> [docs/software-factory.md](docs/software-factory.md). Coding agents can use
> the [`configure-software-factory`](.claude/skills/configure-software-factory/SKILL.md)
> skill.

> **Upgrading a cluster installed before the Aktis rename?** The CRD API
> group moved from `core.controller-agent.dev` to `core.aktis.ai`. Follow
> [docs/aktis-migration.md](docs/aktis-migration.md) **before** upgrading,
> or the new release starts with an empty catalog and no linked accounts.

Production (the homelab) runs both charts through Argo CD from this repo's
`production` branch; see [orchestrator/charts/aktis/README.md](orchestrator/charts/aktis/README.md#production).
From a local checkout:

```bash
helm install agent-controller orchestrator/charts/aktis -n controller-agent --create-namespace
helm install community-components orchestrator/charts/community-components -n controller-agent
```

Both charts are also published as OCI artifacts to GitHub Container Registry
on every merge to `main` that touches `orchestrator/charts/**` (see
[.github/workflows/release.yml](.github/workflows/release.yml)),
so you can install without cloning the repo:

```bash
helm install agent-controller oci://ghcr.io/imaustink/charts/aktis --version 0.1.0 \
  -n controller-agent --create-namespace
helm install community-components oci://ghcr.io/imaustink/charts/community-components --version 0.1.0 \
  -n controller-agent
```

### Container images

Every image is published publicly to GitHub Container Registry by
[.github/workflows/release.yml](.github/workflows/release.yml) on each merge to
`main` that touches its sources. No login is needed to pull. Each is tagged
`latest` (tracks `main`) and with the full commit SHA (immutable, for pinning),
e.g. `docker pull ghcr.io/imaustink/agent-controller/agent-orchestrator:latest`.
The chart defaults are bare `<name>:latest`, so point `image` values at these
paths (as `values-production.yaml` does).

| Image | Built from |
| ----- | ---------- |
| `ghcr.io/imaustink/agent-controller/agent-orchestrator` | [orchestrator/engines/temporal/Dockerfile.agent-orchestrator](orchestrator/engines/temporal/Dockerfile.agent-orchestrator) |
| `ghcr.io/imaustink/agent-controller/opencode-swe-agent` | [catalog/agents/opencode-swe-agent/Dockerfile](catalog/agents/opencode-swe-agent/Dockerfile) |
| `ghcr.io/imaustink/agent-controller/claude-code-swe-agent` | [catalog/agents/claude-code-swe-agent/Dockerfile](catalog/agents/claude-code-swe-agent/Dockerfile) |
| `ghcr.io/imaustink/agent-controller/integration-gateway` | [orchestrator/engines/temporal/Dockerfile.integration-gateway](orchestrator/engines/temporal/Dockerfile.integration-gateway) |
| `ghcr.io/imaustink/agent-controller/connection-broker` | [orchestrator/engines/temporal/Dockerfile.connection-broker](orchestrator/engines/temporal/Dockerfile.connection-broker) |
| `ghcr.io/imaustink/agent-controller/recipe-scraper` | [catalog/tools/recipe-scraper/Dockerfile](catalog/tools/recipe-scraper/Dockerfile) |
| `ghcr.io/imaustink/agent-controller/recipe-publisher` | [catalog/tools/recipe-publisher/Dockerfile](catalog/tools/recipe-publisher/Dockerfile) |
| `ghcr.io/imaustink/agent-controller/web-search` | [catalog/tools/web-search/Dockerfile](catalog/tools/web-search/Dockerfile) |
| `ghcr.io/imaustink/agent-controller/web-fetch` | [catalog/tools/web-fetch/Dockerfile](catalog/tools/web-fetch/Dockerfile) |
| `ghcr.io/imaustink/agent-controller/image-gen` | [catalog/tools/image-gen/Dockerfile](catalog/tools/image-gen/Dockerfile) |
| `ghcr.io/imaustink/agent-controller/kubectl-readonly` | [catalog/tools/kubectl-readonly/Dockerfile](catalog/tools/kubectl-readonly/Dockerfile) |
| `ghcr.io/imaustink/agent-controller/signoz-query` | [catalog/tools/signoz-query/Dockerfile](catalog/tools/signoz-query/Dockerfile) |
| `ghcr.io/imaustink/agent-controller/github` | [catalog/tools/github/Dockerfile](catalog/tools/github/Dockerfile) |
| `ghcr.io/imaustink/agent-controller/glyph` | [catalog/tools/glyph/Dockerfile](catalog/tools/glyph/Dockerfile) |
| `ghcr.io/imaustink/agent-controller/ssh` | [catalog/tools/ssh/Dockerfile](catalog/tools/ssh/Dockerfile) |
| `ghcr.io/imaustink/agent-controller/core-controller` | [orchestrator/controllers/core-controller/Dockerfile](orchestrator/controllers/core-controller/Dockerfile) |
| `ghcr.io/imaustink/agent-controller/temporal-engine-worker` | [orchestrator/engines/temporal/Dockerfile.worker](orchestrator/engines/temporal/Dockerfile.worker) |
| `ghcr.io/imaustink/agent-controller/temporal-engine-gateway` | [orchestrator/engines/temporal/Dockerfile.gateway](orchestrator/engines/temporal/Dockerfile.gateway) |
| `ghcr.io/imaustink/agent-controller/temporal-engine-catalog-sync` | [orchestrator/engines/temporal/Dockerfile.catalog-sync](orchestrator/engines/temporal/Dockerfile.catalog-sync) |
| `ghcr.io/imaustink/agent-controller/localtool-executor-node` | [orchestrator/sidecars/localtool-executor/Dockerfile](orchestrator/sidecars/localtool-executor/Dockerfile) |
| `ghcr.io/imaustink/agent-controller/localtool-executor-python` | [orchestrator/sidecars/localtool-executor/Dockerfile](orchestrator/sidecars/localtool-executor/Dockerfile) |
| `ghcr.io/imaustink/agent-controller/localtool-executor-go` | [orchestrator/sidecars/localtool-executor/Dockerfile](orchestrator/sidecars/localtool-executor/Dockerfile) |
| `ghcr.io/imaustink/agent-controller/localtool-executor-shell` | [orchestrator/sidecars/localtool-executor/Dockerfile](orchestrator/sidecars/localtool-executor/Dockerfile) |

The list comes from [.github/release-images.json](.github/release-images.json);
adding an entry there publishes a new image.

### Local quick-start

[scripts/dev-up.sh](scripts/dev-up.sh) automates the full local deploy (start
a local cluster, build images, install/upgrade both Helm releases, apply CRs).
The cluster is [ferry](https://github.com/imaustink/ferry) on an Apple-silicon
Mac (install it first; there is no Docker Desktop fallback) and minikube elsewhere; kind or a cluster of your own
slot in with one setting — see [docs/local-cluster.md](docs/local-cluster.md).

The only step the script can't do for you is creating secrets — do this once
per fresh cluster, in your own terminal (never paste real secrets into chat or
files). Start the cluster first so there is something to create them in:

```bash
./scripts/cluster/cluster.sh up
```

```bash
# Generate a random callback HMAC secret
CALLBACK_SECRET=$(openssl rand -hex 32)
# ...and the secret the gateway signs a webhook's sender login with, which the
# orchestrator verifies (docs/adr/0030 §6). ONE value, set on both sides: it
# decides which human a webhook turn acts as, and hence whose stored Claude
# credentials the run gets. Left unset, that login is trusted unsigned.
SENDER_ASSERTION_SECRET=$(openssl rand -hex 32)

kubectl create namespace controller-agent

# OpenAI key + callback HMAC secret (used by the orchestrator)
kubectl -n controller-agent create secret generic agent-orchestrator-secrets \
  --from-literal=OPENAI_API_KEY=<your-openai-api-key> \
  --from-literal=AGENT_CALLBACK_SECRET="$CALLBACK_SECRET" \
  --from-literal=AGENT_SENDER_ASSERTION_SECRET="$SENDER_ASSERTION_SECRET"

# Mealie long-lived API token (create at /user/profile/api-tokens in your Mealie instance)
kubectl -n controller-agent create secret generic recipe-publisher-secrets \
  --from-literal=MEALIE_API_TOKEN=<your-mealie-api-token>

# Google OAuth client secret (from Google Cloud Console)
kubectl -n controller-agent create secret generic agent-orchestrator-openwebui-google-oauth \
  --from-literal=client-secret=<your-google-oauth-client-secret>
```

Then run:

```bash
./scripts/dev-up.sh
```

These secrets survive stopping and starting the cluster
(`./scripts/cluster/cluster.sh down` / `up`). If the cluster itself is deleted
(`down --purge`, `minikube delete`), all secrets are lost and must be
re-created before running the script again.

## Adding a new tool

1. Create `catalog/tools/<tool-name>/` with its own `Dockerfile`, source, and `README.md`.
2. Add it to the root `package.json` workspaces (covered by the `catalog/tools/*` glob)
   and depend on [@aktis/messaging](framework/messaging/) for the
   [event protocol](docs/messaging.md) — see
   `catalog/tools/recipe-scraper/src/messaging/index.ts` for the wiring pattern.
3. Follow the [security model](docs/security.md): treat all input as untrusted,
   guard outbound requests (SSRF), constrain any LLM output, ship a hardened
   `run.sh`.
4. If the Dockerfile depends on a `framework/*` library, build from the **repo
   root**: `docker build -f catalog/tools/<tool-name>/Dockerfile -t <name>:latest .`
5. Create a `Tool` CR in `catalog/tools/<tool-name>/tool.yaml` referencing the image
   and any required `secretEnv` entries, then `kubectl apply -f` it — the
   controller picks it up immediately, and the orchestrator indexes it on next
   restart. No manifest file, no orchestrator rebuild required (ADR 0010).
6. Document tool-specific inputs, config, and build/run steps in the tool's
   `README.md`.

## Conventions

- **Language:** TypeScript (Node, ESM). Prefer it unless a tool's core
  dependencies dictate otherwise.
- **Isolation:** each tool is self-contained (its own dependencies, image, and
  run contract); tools do not import from one another.
- **Untrusted by default:** a tool never trusts its input or the content it
  fetches, and never needs more secrets than the single credential its job
  requires.
