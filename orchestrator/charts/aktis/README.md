# aktis (system chart)

Deploys the **Aktis system** as a single Helm release, using the
subcharts pattern — each component is a subchart that can be toggled
independently:

| Subchart (values key) | What it deploys | Default |
| --------------------- | --------------- | ------- |
| `agent-orchestrator` | Parent orchestrator Deployment, invoke/callback Services, RBAC; bundles an optional [Qdrant](charts/agent-orchestrator/) under `agent-orchestrator.qdrant.*` | on |
| `core-controller` | The Go/kubebuilder operator + the `core.aktis.ai/v1alpha2` CRDs (AgentRuntime, ModelConfig, AgentTemplate, Agent, AgentRevision, AgentRun, Tool, ToolRun, Skill, MCPServer, ...; from its `crds/` dir) | on |
| `openwebui` | Optional [Open WebUI](https://github.com/open-webui/open-webui) chat UI in front of the orchestrator's OpenAI-compatible facade | off |
| `reloader` | Optional [Stakater Reloader](https://github.com/stakater/Reloader), scoped to the release namespace: restarts the chart's workloads when a Secret or ConfigMap they use changes | off |

The Tool/Skill/Agent **catalog** (the actual custom resources tools/skills/
agents are registered as) is a separate top-level chart —
[orchestrator/charts/community-components](../community-components/) — installed as its
own release on top of this one.

## Layout

```
orchestrator/charts/aktis/
├── Chart.yaml                  # local file:// subcharts plus 2 remote: open-webui, langfuse
├── values.yaml                 # per-subchart passthrough + enable toggles
├── values-minikube-demo.yaml   # the local demo overrides, any local cluster (not packaged)
├── templates/NOTES.txt         # aggregate post-install guidance
└── charts/
    ├── agent-orchestrator/     # local subchart (with its own qdrant dependency)
    ├── core-controller/        # local subchart (ships the CRDs)
    │   └── crds/               # generated from orchestrator/controllers/core-controller, not committed (gitignored) -- see its README.md
    ├── open-webui-*.tgz        # fetched remote dependency (gitignored)
    └── langfuse-*.tgz          # fetched remote dependency (gitignored)
```

## Prerequisites

- A Kubernetes cluster and `helm` 3.
- A Secret created out-of-band (never via `--set`) with `OPENAI_API_KEY` +
  `AGENT_CALLBACK_SECRET`. With default values this must be named
  `agent-orchestrator` (`agent-orchestrator.fullnameOverride`, since
  `agent-orchestrator.secrets.existingSecret` is unset) — the demo values file
  overrides this to `agent-orchestrator-secrets` instead
  (`values-minikube-demo.yaml`'s `secrets.existingSecret`), so match whichever
  values file you actually install with.
- Your own images for `agent-orchestrator.image`/`core-controller.image` (and,
  for `community-components`, `recipeScraper`/`recipePublisher`/`webSearch`/
  `opencodeSweAgent`). Every chart default is a bare `<name>:latest` with no
  registry prefix, which resolves against Docker Hub and 404s.
  `.github/workflows/release.yml` publishes every image publicly to GHCR as
  `ghcr.io/imaustink/agent-controller/<name>`, tagged `latest` (tracks main)
  and `<commit sha>` (pinned) — so set e.g. `image.repository:
  ghcr.io/imaustink/agent-controller/agent-orchestrator`, or `image:
  ghcr.io/imaustink/agent-controller/recipe-scraper:latest` for
  `community-components`.

## Fetching dependencies

Helm does **not** recurse into nested subchart dependencies, so fetch the
orchestrator subchart's Qdrant first, then this chart's own dependencies:

```bash
helm dependency update orchestrator/charts/aktis/charts/agent-orchestrator   # qdrant
helm dependency update orchestrator/charts/aktis                             # open-webui, langfuse
```

> The Qdrant archive (`charts/agent-orchestrator/charts/qdrant-*.tgz`) is
> committed so Argo CD can render the chart; the other fetched archives aren't.
>
> `helm dependency update` also writes redundant local subchart `.tgz` files
> next to the unpacked subchart dirs. These are harmless (gitignored, and Helm
> dedupes dir-vs-tgz at render time) — leave them or delete them, either works.
> Prefer `helm dependency build` (with `helm repo add open-webui
> https://helm.openwebui.com/` once) if you want to avoid touching the lock.

## Production

The homelab runs the published chart through Argo CD, not `helm install`, as
[balsa](https://github.com/imaustink/balsa/tree/main/components/aktis)'s `aktis` component: release `agent-controller` in namespace
`aktis`, following the newest published version, with its own values (in
imaustink/homelab). `.github/workflows/release.yml` gives every platform image
a `:<commit>` tag (`scripts/release-tag-images.sh`), then publishes the chart
with those tags set in its `values.yaml` and `appVersion` set to the commit.
The core-controller CRDs ship in the core-controller subchart's `crds/`; the
published copies carry `argocd.argoproj.io/sync-options: Prune=false,Delete=false`,
since deleting a CRD deletes every object of its kind.

## Install

```bash
helm install agent-controller orchestrator/charts/aktis -n controller-agent --create-namespace \
  -f orchestrator/charts/aktis/values-minikube-demo.yaml
```

Then install the catalog on top: see
[orchestrator/charts/community-components/README.md](../community-components/README.md).

### Installing the published chart

This chart is also published as an OCI artifact to GHCR after every release
(`.github/workflows/release.yml`), from the released commit:

```bash
helm install agent-controller oci://ghcr.io/imaustink/charts/aktis \
  --version 0.1.0 -n controller-agent --create-namespace -f my-values.yaml
```

For the local workflow (start a local cluster, build images into it, apply
CRDs, then this install/upgrade), use
[scripts/dev-up.sh](../../../scripts/dev-up.sh); which cluster that is —
ferry, minikube, kind or your own — is
[docs/local-cluster.md](../../../docs/local-cluster.md).

Always upgrade with the same values file so previously-set overrides aren't
dropped (see the header comment in `values-minikube-demo.yaml`):

```bash
helm upgrade agent-controller orchestrator/charts/aktis -n controller-agent \
  -f orchestrator/charts/aktis/values-minikube-demo.yaml
```

## Notable behaviors

- **Stable Service/Deployment names.** `agent-orchestrator.fullnameOverride` and
  `core-controller.fullnameOverride` pin the orchestrator's
  `agent-orchestrator-invoke`/`-callback` Services and the `core-controller` /
  `agent-orchestrator` Deployment names regardless of the release name — the
  Open WebUI base URL and the in-cluster callback URL depend on those names.
- **Ordering.** The controller's CRDs install first (Helm processes every
  subchart's `crds/` dir before any templated resource). Install this chart
  before `community-components`, whose Tool/Skill/Agent CRs require those
  CRDs to already exist.
- **`extraManifests` escape hatch.** Arbitrary manifests listed under
  `extraManifests` are installed as part of this release
  (`templates/extra-manifests.yaml`). Entries are YAML maps, or strings when
  you need templating across several documents; both are passed through `tpl`,
  so `.Release.*` / `.Values.*` work inside them. Prefer this over
  `kubectl apply` for release-scoped extras (an ExternalSecret feeding
  `agent-orchestrator.secrets.existingSecret`, a ServiceMonitor, an extra
  NetworkPolicy) — a hand-applied Helm-templated object has no
  `meta.helm.sh/release-name` annotations and fails the next `helm upgrade`'s
  ownership check. See the example block in [values.yaml](values.yaml).
- **No NATS or Redis of its own.** Temporal holds every conversation, session
  page and agent channel ([ADR 0064](../../../docs/adr/0064-remove-nats-and-redis.md)).
  When upgrading, drop these keys from override files; Helm ignores them, so a
  leftover does nothing: `nats.*`, `temporal-engine.nats.*`,
  `core-controller.nats.*`, `agent-orchestrator.redis.*`,
  `agent-orchestrator.config.redisUrl`,
  `integration-gateway.identityLink.redisUrl` and
  `integration-gateway.sessionPage.redisUrl`. How long an idle conversation
  keeps its state is `temporal-engine.conversationIdleTimeoutSeconds`
  (default 7 days). Langfuse's and Open WebUI's own Redis are unaffected.
- **Restart on Secret/ConfigMap changes (Reloader).** The chart's own
  long-running Deployments/StatefulSets carry `reloader.stakater.com/auto: "true"`
  (`global.reloadOnChange`, on by default; the upstream openwebui, its Redis
  and the optional Langfuse web/worker get it from their own values in
  [values.yaml](values.yaml)).
  The annotation does nothing by itself: a
  [Stakater Reloader](https://github.com/stakater/Reloader) watching the
  namespace acts on it. If your cluster already runs one, that's all you need.
  Otherwise set `reloader.enabled: true` for one scoped to this namespace
  (a Role, no ClusterRole; opt-in workloads only; Jobs and CronJobs never
  restarted). The bundled qdrant has no annotation: it only uses its own
  ConfigMap, which its chart already rolls the pod on. Langfuse's bundled
  stores (Postgres, Valkey, SeaweedFS, ClickHouse) aren't opted in either.
- **Agent egress is enforced by default** (`egress.enabled: true`,
  [docs/security.md](../../../docs/security.md#agent-pod-egress-adr-0065-5)).
  When upgrading from a release without it: every AgentRun pod can now reach
  only the origins its revision implies (model endpoint, telemetry) plus its
  AgentRuntime's and Agent's EgressPolicies, never a bound MCP server's. The
  community-components runtimes ship theirs; any other AgentRuntime or Agent
  with no `egressPolicyRefs` will see its first run fail with 403s from the
  proxy (`X-Aktis-Egress: denied`). Before upgrading, add EgressPolicies for
  those runtimes, or set `egress.enabled: false`. Enforcement also needs a CNI
  that enforces NetworkPolicy, and a ModelConfig whose `secretKeyRef` lives
  outside `egress.runNamespace` is refused (`EgressUnsupported`).
- **CRDs are never removed by Helm.** Uninstalling this release leaves the
  CRDs (and thus any surviving `community-components` CRs) in place; delete
  them explicitly if you want a full teardown.

## Values

See [values.yaml](values.yaml) for the full set. Each top-level key maps to a
subchart and is passed straight through; consult the subcharts' own
`values.yaml` files for their complete knobs.
