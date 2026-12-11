# core-controller

> Part of [github.com/imaustink/aktis](https://github.com/imaustink/aktis)

A Kubernetes controller that makes AI agents and tools **first-class cluster
citizens**. Instead of hard-coding agent behaviour into application code, you
declare **Tools**, **Skills**, **Agents**, and their invocation records
(**ToolRun** / **AgentRun**) as Kubernetes custom resources. The controller
watches those resources and owns all Job creation, secret injection, and
lifecycle tracking — the orchestrator only needs to create a CR and wait for
the result.

## Why a controller + CRDs?

### The problem with ad-hoc Job launching

When an LLM orchestrator launches tool containers directly via the Kubernetes
API, every concern — secret injection, RBAC, resource limits, retry policy,
result correlation — must be implemented and audited inside the orchestrator
itself. Changing any of those concerns requires redeploying the orchestrator.
Worse, the authoritative definition of a tool (its image, service account,
required secrets) lives in application code rather than the cluster, making
drift between declaration and reality invisible.

### What CRDs give you

| Concern | Without a controller | With core-controller |
| ------- | -------------------- | ---------------------- |
| Tool definition | Baked into orchestrator config / manifest files | `Tool` CR — live-editable, version-controlled, `kubectl`-discoverable |
| Secret injection | Orchestrator constructs the full Job spec including secret refs | Declared once on the `Tool` CR; controller injects at run time |
| Job RBAC | Orchestrator's ServiceAccount must have `batch/jobs create` | Controller's SA creates Jobs; orchestrator only needs `toolruns create` |
| Lifecycle visibility | Orchestrator polls Job status | `ToolRun.status.phase` and `conditions` — readable by any cluster tenant |
| Skill/Agent catalog | Static code or config files | `Skill` and `Agent` CRs — patch in-place, no image rebuild |
| Audit trail | Application logs only | Kubernetes events + CR status per invocation |

### Operational benefits

- **Live updates without rebuilds.** Changing a tool's description, RBAC
  roles, or resource limits is a `kubectl apply` — the orchestrator picks up
  the change on its next startup (or watch cycle, once a watch loop is added).
- **Separation of concerns.** Operators control what tools exist and what
  secrets they need. Developers control the orchestrator logic. Neither group
  needs access to the other's concerns.
- **Uniform execution model.** Tools and full agent loops (sub-agents) share
  the same Job-per-invocation execution architecture. The controller
  implements the pattern once; adding a new kind of workload is a new CR
  kind, not new Job-launching code.
- **Kubernetes-native observability.** `kubectl get toolruns`, `kubectl
  describe agentrun`, and standard controller-manager metrics work out of the
  box — no custom dashboards required to see what the agent has been doing.

## System architecture

![core-controller: agent-orchestrator selects skills from Qdrant, reads Tool, Skill and AgentRevision CRs, creates ToolRun and AgentRun CRs; core-controller compiles each Agent into an AgentRevision and creates Tool and Agent Jobs (from the revision) with secret injection; Jobs POST HMAC callbacks to the CallbackReceiver, which resolves the pending turn](../../../docs/diagrams/core-controller-light.svg#gh-light-mode-only)
![core-controller: agent-orchestrator selects skills from Qdrant, reads Tool, Skill and AgentRevision CRs, creates ToolRun and AgentRun CRs; core-controller compiles each Agent into an AgentRevision and creates Tool and Agent Jobs (from the revision) with secret injection; Jobs POST HMAC callbacks to the CallbackReceiver, which resolves the pending turn](../../../docs/diagrams/core-controller-dark.svg#gh-dark-mode-only)

## Custom resource kinds

The API is `core.aktis.ai/v1alpha2`; the full reference is
[docs/crds.md](../../../docs/crds.md). What this controller does with each:

- **Agent** (with **AgentRuntime**, **AgentTemplate**, **ModelConfig**,
  **Tool**, **MCPServer**, **Skill**, **EgressPolicy**): compiles each Agent
  generation into an immutable **AgentRevision** (prompt, model, tool
  manifest, skills, sub-agents, egress origins), plus a `<revision>-skills`
  ConfigMap holding file-based skills for pod runtimes. Sets the Agent's
  `Accepted`, `ResolvedRefs`, `Compatible` and `Ready` conditions; a failed
  edit leaves the last good revision serving
  ([ADR 0065](../../../docs/adr/0065-agent-runtime-cr-hierarchy.md) §2).
- **AgentRuntime**, **ModelConfig**, **Tool**, **Skill**: `Ready` from their
  own references (ServiceAccount, IdentityProviders, ConfigMaps).
  **MCPServer**: `Accepted` only; discovery and `Ready` belong to the
  mcp-broker.
- **AgentRun**: a hardened Job from its `revisionRef`'s runtime workload, and
  the skill volumes. **ToolRun**: a Job from a `kind: job` Tool.
- **Connection**, **Corpus**, **KnowledgeBase**, **EventSource**,
  **EventTrigger**, **IdentityProvider**: validation and status, as before.

## Result reporting

Tools and agents report results over the
[@aktis/messaging](../../../framework/messaging/) HMAC callback protocol
(ADR 0006), POSTing signed payloads back to the orchestrator's callback
receiver on port 8080. The controller wires the callback in by env:

| Job | Env |
| --- | --- |
| `ToolRun` | `AKTIS_TRANSPORT=callback`, `AKTIS_CALLBACK_URL`, `AKTIS_CALLBACK_SECRET` (secretKeyRef), `TOOL_READ_ONLY` when read-only, plus the Tool's `env`/`secretEnv` |
| `AgentRun` | `AKTIS_CALLBACK_URL`, `AKTIS_CALLBACK_SECRET` (secretKeyRef), `AKTIS_RUN_ID`, `AKTIS_REVISION`, the telemetry variables (`OTEL_*`, `TRACEPARENT`) when the engine set an endpoint, plus the runtime workload's `env`/`secretEnv` and the run's `secretEnv`. Nothing else: the agent's channel to its workflow (ADR 0064) carries the rest. |

`AKTIS_CALLBACK_SECRET` comes from whatever `spec.callback.secretRef` names.
The temporal engine points it at a Secret `<run>-callback` it writes per run,
holding a key valid for that run only; the gateway rejects any other key,
the engine's master included ([docs/security.md](../../../docs/security.md)).
A run created by hand needs that run's key, not the master.

A revision's skills are mounted read-only at `/etc/aktis/skills/<name>`
(from the revision's skills ConfigMap, or an OCI image volume); their paths
reach the agent in its `config`, not as an env var.
The `ToolRun`/`AgentRun` status phase (derived from the owned Job) is the
authoritative lifecycle signal; callback payloads carry the actual result
content.

## Getting Started

### Prerequisites

- Go v1.24.6+
- Docker 17.03+
- kubectl v1.11.3+
- Kubernetes v1.11.3+ cluster (local: minikube with Docker driver)

### Building locally (minikube)

Build straight into minikube's Docker daemon — no registry push needed with
`imagePullPolicy: IfNotPresent`:

```sh
eval $(minikube docker-env)
docker build -f orchestrator/controllers/core-controller/Dockerfile   -t core-controller:latest orchestrator/controllers/core-controller/
```

### Installing CRDs

```sh
# From orchestrator/controllers/core-controller/
make install
```

Or apply the synced copy in the Helm chart directly:

```sh
kubectl apply -f ../../charts/aktis/charts/core-controller/crds/
```

> **Note:** That `crds/` directory is generated, not committed (see its
> README.md) — run `make manifests` (or `make sync-crds` if
> `config/crd/bases/` is already current) to populate it first. Helm's
> `crds/` directory is also install-only — `helm upgrade` never updates CRDs
> already on the cluster. After any `*_types.go` change, run `make
> manifests`, then `kubectl apply -f
> ../../charts/aktis/charts/core-controller/crds/<changed>.yaml`
> by hand.

### Deploying

```sh
make deploy IMG=<registry>/core-controller:tag
```

Or via the bundled Helm chart:

```sh
helm install core-controller charts/core-controller -n controller-agent
```

### Applying sample resources

```sh
kubectl apply -k config/samples/
```

### To Uninstall

```sh
kubectl delete -k config/samples/
make uninstall
make undeploy
```

## Development

### After editing `*_types.go`

```sh
make generate   # regenerate DeepCopy methods (zz_generated.deepcopy.go)
make manifests  # regenerate CRDs + RBAC from kubebuilder markers, and sync them into the Helm chart's crds/ dir
```

### Running tests

```sh
make test
```

### Lint

```sh
make lint-fix
```

## Project layout

```
orchestrator/controllers/core-controller/
  api/v1alpha2/             CRD schemas (*_types.go); shared_types.go holds the shared blocks
  api/v1alpha1/             unserved placeholders kept for storedVersions (docs/crds.md)
  internal/controller/
    agent_compile.go        Agent -> AgentRevision compiler
    agent_controller.go     Agent reconciler: revisions, conditions, history
    agentruntime_controller.go  AgentRuntime, ModelConfig, MCPServer status
    agentrun_controller.go  AgentRun -> Job from its revision
    toolrun_controller.go   ToolRun -> Job
    run_job.go              Shared hardened Job-spec builder
  internal/migrate/         migrate-aktis hook: relabel, finalizers, storage version
  config/crd/bases/        Generated CRDs (do not edit directly)
  config/samples/          Example CRs
  Dockerfile
  Makefile
```

## License

Copyright 2026.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
