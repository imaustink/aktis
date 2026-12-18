#!/usr/bin/env bash
# up.sh — bring the whole e2e stack up on the local cluster, from nothing to
# ready. Which cluster that is -- ferry, minikube, kind, your own -- is
# docs/local-cluster.md; this script starts it if it is not running.
#
# Usage:  ./e2e/scripts/up.sh
#
# This is the ONE entry point for the e2e environment. It exists because
# getting here by hand requires knowing three non-obvious things, each of
# which produced a confusing failure the first time through:
#
#   1. Helm does not recurse into file:// subcharts. `skaffold run` builds
#      orchestrator/charts/aktis's dependencies but NOT agent-orchestrator's own
#      qdrant dependency, so qdrant is silently never deployed and the
#      orchestrator crashloops on "qdrant startup check failed" while Helm
#      reports the far less helpful "context deadline exceeded".
#   2. The gateway secret must be created BEFORE the deploy and must not use
#      the chart's own generated name, or Helm refuses to adopt it
#      ("invalid ownership metadata") and rolls the release back.
#   3. The default skaffold profile never builds integration-gateway, because
#      the demo profile leaves that component disabled — but the e2e suite's
#      entry point is a webhook hitting exactly that gateway.
#
# Idempotent: safe to re-run after a failure or a code change.
#
# E2E_SKIP_WEB_FETCH_BUILD=1 skips building the web-fetch Tool image (see below).
#
# E2E_PREBUILT_ARTIFACTS=<file> builds NOTHING: every image is already on the
# cluster's nodes (CI loads them; e2e/scripts/ci-images.mjs lists them and
# writes this skaffold build-artifacts file), and skaffold only deploys.

set -euo pipefail

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
NS="controller-agent"

step() { echo ""; echo "▶ $*"; }

# shellcheck source=../../scripts/cluster/lib.sh
source "$REPO_ROOT/scripts/cluster/lib.sh"
cluster_load

step "Starting the local cluster (provider: $AKTIS_CLUSTER)..."
cluster_up
# Everything below creates and deletes objects in whatever kubectl points at.
cluster_require_context

step "Adding the charts' Helm repositories..."
# skaffold builds the umbrella chart's dependencies with `helm dependency
# build`, which needs every https repository the charts name already added --
# true on a machine that once ran it by hand, never on a fresh one (a CI
# runner): "no repository definition for https://helm.openwebui.com/".
# Named by URL hash, so this never renames or clobbers a repo you added.
grep -rhoE 'repository: *"?https://[^" ]+' "$REPO_ROOT/orchestrator/charts" --include=Chart.yaml \
  | sed -E 's/repository: *"?//' | sort -u | while read -r url; do
  if ! helm repo list -o json 2>/dev/null | grep -q "\"url\":\"${url%/}/\?\""; then
    helm repo add "aktis-$(printf '%s' "$url" | shasum | cut -c1-8)" "$url" >/dev/null
    echo "  ✓ $url"
  fi
done

step "Fetching nested subchart dependencies (Helm won't recurse into these)..."
# The top-level chart's deps are handled by skaffold (skipBuildDependencies:
# false). This is the nested one it cannot see -- see note 1 in the header.
helm dependency update "$REPO_ROOT/orchestrator/charts/aktis/charts/agent-orchestrator" >/dev/null
echo "  ✓ qdrant"

step "Applying CRDs..."
# Helm's crds/ directory is INSTALL-ONLY -- `helm upgrade` never touches it.
# So a cluster whose release predates a newly-added CRD never gets it, and the
# orchestrator crashloops with a bare `404 page not found` from the API server
# while listing that resource. This is exactly how `integrationroutes` came to
# be missing here: every other CRD existed, from an older install.
#
# NOTE: dev-up.sh applies these from orchestrator/charts/aktis/charts/
# core-controller/crds/, which no longer exists. The generated bases below are
# the real source.
for crd in "$REPO_ROOT"/orchestrator/controllers/core-controller/config/crd/bases/*.yaml; do
  kubectl apply -f "$crd" --server-side --force-conflicts >/dev/null
done
echo "  ✓ $(ls "$REPO_ROOT"/orchestrator/controllers/core-controller/config/crd/bases/*.yaml | wc -l | tr -d ' ') CRDs"

step "Creating throwaway secrets..."
"$REPO_ROOT/e2e/scripts/bootstrap-secrets.sh"

step "Deploying the Temporal dev server (e2e/manifests/temporal-dev-server.yaml)..."
# Every turn routes through the Temporal engine's worker/gateway
# (docs/adr/0036, 0053) -- but no
# subchart bundles an actual Temporal server. Without one reachable BEFORE the
# release below, the worker/gateway Pods crashloop on their first connection
# attempt and every agent turn in the suite hangs. Applied idempotently, same
# as the CRDs above.
kubectl apply -n "$NS" -f "$REPO_ROOT/e2e/manifests/temporal-dev-server.yaml" >/dev/null
kubectl -n "$NS" wait --for=condition=Available --timeout=120s deploy/temporal-dev-server >/dev/null
echo "  ✓ temporal-dev-server"

step "Building and deploying the OpenAI stand-in (e2e/fakes/openai)..."
# Before the release: catalog-sync embeds the catalog as soon as it starts, and
# the planner's first turn follows. Everything that would call OpenAI calls
# this instead (values-e2e.yaml), so the suite needs no key. E2E_OPENAI_MODE=
# record is for e2e/scripts/record-openai.sh only.
if [[ -z "${E2E_PREBUILT_ARTIFACTS:-}" ]]; then
  (cd "$REPO_ROOT" && ./scripts/cluster/build-image.sh -t fake-openai:e2e -f e2e/fakes/openai/Dockerfile e2e/fakes/openai >/dev/null)
fi
sed "s/REPLACED_MODE/${E2E_OPENAI_MODE:-replay}/" "$REPO_ROOT/e2e/manifests/fake-openai.yaml" | kubectl apply -n "$NS" -f - >/dev/null
kubectl -n "$NS" rollout status deploy/fake-openai --timeout=180s >/dev/null
echo "  ✓ fake-openai (${E2E_OPENAI_MODE:-replay})"

step "Deploying the fake providers (e2e/manifests/fake-*.yaml)..."
# The connection-broker is pointed at this by values-e2e.yaml. It must exist
# BEFORE the release, or the first sync CronJob fires against a Service with no
# endpoints and the corpus comes up empty for a reason no assertion names.
for fake in fake-confluence fake-slack fake-gdrive fake-jazzhr; do
  kubectl apply -n "$NS" -f "$REPO_ROOT/e2e/manifests/$fake.yaml" >/dev/null
  kubectl -n "$NS" wait --for=condition=Available --timeout=120s "deploy/$fake" >/dev/null
  echo "  ✓ $fake"
done
# fake-sink: where the event triggers' reply.http side-effects land
# (values-e2e.yaml points them at it). Applied with the same config checksum
# e2e/support/fake-sink.ts's ensureFakeSink() computes (sha256 of the file,
# first 16 hex), so the spec's own re-apply is a no-op instead of a roll.
SINK="$REPO_ROOT/e2e/manifests/fake-sink.yaml"
SINK_SUM="$(shasum -a 256 "$SINK" | cut -c1-16)"
sed "s/REPLACED_AT_APPLY/$SINK_SUM/" "$SINK" | kubectl apply -n "$NS" -f - >/dev/null
kubectl -n "$NS" rollout status deploy/fake-sink --timeout=120s >/dev/null
echo "  ✓ fake-sink"
# fake-https-echo: the HTTPS upstream egress.e2e.ts reaches through the egress
# proxy. Its TLS Secret comes from bootstrap-secrets.sh above.
kubectl apply -n "$NS" -f "$REPO_ROOT/e2e/manifests/fake-https-echo.yaml" >/dev/null
kubectl -n "$NS" rollout status deploy/fake-https-echo --timeout=120s >/dev/null
echo "  ✓ fake-https-echo"

step "Building the web-fetch Tool image into the cluster..."
# The generic-hmac -> web-fetch EventTrigger runs this Tool as a ToolRun Job,
# and the Tool CR (values-minikube-demo.yaml enables it) pins `web-fetch:latest`
# -- but the e2e skaffold profile does not build it, so on a fresh cluster the
# run sits in ErrImageNeverPull/ImagePullBackOff and the spec times out naming
# neither. Built through the same provider hook skaffold's artifacts use; run
# Jobs pull IfNotPresent.
if [[ "${E2E_SKIP_WEB_FETCH_BUILD:-}" == "1" || -n "${E2E_PREBUILT_ARTIFACTS:-}" ]]; then
  echo "  - skipped (prebuilt, or E2E_SKIP_WEB_FETCH_BUILD=1)"
else
  (cd "$REPO_ROOT" && ./scripts/cluster/build-image.sh -t web-fetch:latest -f catalog/tools/web-fetch/Dockerfile . >/dev/null)
  echo "  ✓ web-fetch:latest"
fi

step "Adopting hand-created objects into Helm..."
# dev-up.sh creates these ServiceAccounts with `kubectl create serviceaccount`,
# but community-components' templates also declare them. Helm refuses to adopt
# an object it didn't create ("invalid ownership metadata") and fails the
# WHOLE release, so any cluster that ever ran dev-up.sh blocks this deploy.
#
# Labelling is non-destructive and preserves existing RoleBindings, unlike
# deleting and letting Helm recreate them.
for sa in recipe-scraper recipe-publisher opencode-swe-agent web-search claude-code-swe-agent; do
  if kubectl -n "$NS" get sa "$sa" >/dev/null 2>&1; then
    kubectl -n "$NS" label sa "$sa" app.kubernetes.io/managed-by=Helm --overwrite >/dev/null
    kubectl -n "$NS" annotate sa "$sa" \
      meta.helm.sh/release-name=community-components \
      meta.helm.sh/release-namespace="$NS" --overwrite >/dev/null
  fi
done
echo "  ✓ ServiceAccounts"

step "Mapping core.aktis.ai/v1alpha1 out of the Helm release records..."
# A cluster deployed before v1alpha2 has releases whose last manifest names
# core.aktis.ai/v1alpha1, which the CRDs above no longer serve, and helm
# upgrade then refuses to start ("resource mapping not found"). Same remedy an
# operator runs (docs/crds.md "Upgrading to v1alpha2"); a no-op otherwise.
for release in agent-controller community-components; do
  "$REPO_ROOT/scripts/helm-map-v1alpha2.sh" "$NS" "$release"
done

step "Building images and deploying (skaffold profile: e2e)..."
# If you are ever debugging behaviour that "the code clearly does not do any
# more", suspect the image before the logic. Skaffold decides whether to rebuild
# an artifact from a dependency list IT resolves from the Dockerfile + the
# .dockerignore, and a .dockerignore it can't evaluate yields a list that never
# changes -- so it silently re-tags an old image for every new commit. That
# shipped an eight-day-old core-controller here, presenting as a rendered Job
# missing its per-run secretEnv (see orchestrator/controllers/core-controller/.dockerignore).
#
# Check with:  skaffold diagnose -p e2e | grep -A3 'artifact: <name>'
# A dependency count far below the artifact's real source-file count is the tell.
#
# --tolerate-failures-until-deadline: skaffold stamps a fresh run-id label on
# every pod template, so EVERY run rolls Qdrant alongside the orchestrator,
# which can exit once while it comes back. Without the flag the
# status check fails the whole run on that first exit, although the stack
# converges seconds later.
#
# AKTIS_EGRESS_VERIFY_SOURCE_IP: the egress proxy also checks that a request
# comes from its run's pod IP. ferry's shared machine nodes masquerade pod
# traffic to another node's pods (the pod's address becomes its node's), so
# whenever the run's pod and the proxy land on different nodes, every request
# is refused "does not come from the run's pod" and egress.e2e.ts fails --
# or passes, when the scheduler happens to co-locate them. No spec tests the
# source-IP check, and the run token still authenticates every request.
if [[ "${AKTIS_CLUSTER:-}" == ferry ]]; then
  export AKTIS_EGRESS_VERIFY_SOURCE_IP="${AKTIS_EGRESS_VERIFY_SOURCE_IP:-false}"
fi
if [[ -n "${E2E_PREBUILT_ARTIFACTS:-}" ]]; then
  "$REPO_ROOT/scripts/cluster/cluster.sh" skaffold deploy -p e2e --build-artifacts="$E2E_PREBUILT_ARTIFACTS" --tolerate-failures-until-deadline
else
  "$REPO_ROOT/scripts/cluster/cluster.sh" skaffold run -p e2e --tolerate-failures-until-deadline
fi

step "Applying the example EventSources/EventTriggers..."
# examples/event-triggers is not in any chart (ADR 0048); the suite runs the
# shipped examples through an overlay that only swaps in hermetic agents,
# Secrets and reply sinks. After skaffold, so the CRDs and the Agents/Skills/
# Tools the triggers name already exist.
applied="$(kubectl apply -n "$NS" -k "$REPO_ROOT/e2e/manifests/event-triggers" -o name | sort)"
# `apply` never deletes, so a source or trigger the overlay stopped rendering
# (or a per-test CR a crashed spec left behind) would keep matching on an
# existing cluster and only vanish on a fresh one. Converge to exactly what
# the overlay renders. That is how the run-completion chain the overlay
# removes stays removed on a cluster that already had it.
existing="$(kubectl get -n "$NS" eventtriggers,eventsources -o name | sort)"
stale="$(comm -13 <(printf '%s\n' "$applied") <(printf '%s\n' "$existing") | grep -v '^$' || true)"
if [[ -n "$stale" ]]; then
  # shellcheck disable=SC2086 # one name per word, by construction
  kubectl delete -n "$NS" --wait=false $stale >/dev/null
  echo "  ✓ removed $(wc -l <<<"$stale" | tr -d ' ') event CR(s) the overlay no longer renders"
fi
# A NotReady trigger dispatches nothing, and every spec that drives it then
# times out at its full budget instead of failing here. (Removing a source a
# trigger still names -- e.g. its `onComplete.emitTo` -- does exactly that.)
# ci-failure-skill is the one expected exception: its Skill is applied by its
# own spec, so it is TargetNotFound until then.
if ! kubectl wait -n "$NS" --for=condition=Ready --timeout=60s \
    $(grep '^eventtrigger' <<<"$applied" | grep -v '/ci-failure-skill$') >/dev/null; then
  kubectl get -n "$NS" eventtriggers \
    -o custom-columns='NAME:.metadata.name,READY:.status.conditions[?(@.type=="Ready")].status,REASON:.status.conditions[?(@.type=="Ready")].reason,MESSAGE:.status.conditions[?(@.type=="Ready")].message' >&2
  echo "e2e: event triggers are not Ready -- see above" >&2
  exit 1
fi
echo "  ✓ e2e/manifests/event-triggers"

step "Restarting integration-gateway to re-read its webhook secrets..."
# bootstrap-secrets.sh regenerates GITHUB_WEBHOOK_SECRET on every run, and the
# gateway now reads EventSource secrets through the API rather than from env.
# If skaffold found nothing to roll, a gateway that cached the old value would
# 401 every signed delivery the suite sends -- indistinguishable from a
# verification bug. A restart makes "the cluster verifies with what's in the
# Secret" true by construction.
kubectl -n "$NS" rollout restart deploy/agent-controller-integration-gateway >/dev/null
kubectl -n "$NS" rollout status deploy/agent-controller-integration-gateway --timeout=300s >/dev/null
echo "  ✓ integration-gateway"

step "Checking both Helm releases installed..."
# Skaffold installs the releases in order and stops at the first failure, so a
# problem in agent-controller used to leave community-components -- the release
# that owns every Tool/Skill/Agent CR -- simply not installed. That presents to
# a test as a turn that never dispatches, not as a deploy error, and costs a
# whole run to work out. Checked here, by name, so it reads as what it is.
missing_releases=()
for release in agent-controller community-components; do
  status="$(helm -n "$NS" status "$release" -o json 2>/dev/null | sed -n 's/.*"status":"\([^"]*\)".*/\1/p' | head -1)"
  [[ "$status" == "deployed" ]] || missing_releases+=("$release (${status:-not installed})")
done
if [[ ${#missing_releases[@]} -gt 0 ]]; then
  echo "" >&2
  echo "✗ Helm releases not deployed:" >&2
  for r in "${missing_releases[@]}"; do echo "    - $r" >&2; done
  echo "" >&2
  echo "  helm -n $NS list --all" >&2
  exit 1
fi
# The catalog itself, not just the release: an installed community-components
# with zero CRs would dispatch nothing, and the suite's failure for that is a
# silent timeout rather than a missing-object error.
cr_count="$(kubectl -n "$NS" get tools,skills,agents,agentruntimes --no-headers 2>/dev/null | wc -l | tr -d ' ')"
if [[ "$cr_count" -eq 0 ]]; then
  echo "" >&2
  echo "✗ community-components is deployed but no Tool/Skill/Agent/AgentRuntime CRs exist." >&2
  echo "  Nothing can be dispatched, so every agent turn in the suite would time out." >&2
  exit 1
fi
echo "  ✓ both releases deployed, $cr_count Tool/Skill/Agent/AgentRuntime CRs"
# Same reasoning for the event-trigger catalog (docs/adr/0048): with no
# EventSources the gateway serves no /webhooks/* route, and every webhook spec
# fails on a 404 that reads like a routing bug.
es_count="$(kubectl -n "$NS" get eventsources --no-headers 2>/dev/null | wc -l | tr -d ' ')"
et_count="$(kubectl -n "$NS" get eventtriggers --no-headers 2>/dev/null | wc -l | tr -d ' ')"
if [[ "$es_count" -eq 0 || "$et_count" -eq 0 ]]; then
  echo "" >&2
  echo "✗ found $es_count EventSource(s) and $et_count EventTrigger(s)." >&2
  echo "  The 'Applying the example EventSources/EventTriggers' step above should have created them." >&2
  exit 1
fi
echo "  ✓ $es_count EventSources, $et_count EventTriggers"

step "Waiting for the stack to be ready..."
# `helm --wait` already gates on this, but it is re-checked explicitly so a
# partially-ready cluster fails HERE with a readable pod list rather than
# inside a test's waitFor timeout, where it looks like a product bug.
# Everything, not just the entry points: in CI qdrant once came up a minute
# late, the engine worker and catalog-sync sat in crash back-off waiting for
# it, and the first specs found agents "not visible" and empty KB retrieval.
kubectl -n "$NS" wait --for=condition=Available --timeout=300s deploy --all
for sts in $(kubectl -n "$NS" get statefulset -o name); do
  kubectl -n "$NS" rollout status "$sts" --timeout=300s
done

step "Pre-pulling agent images onto every node..."
# Every agent run's FIRST pod on a node pulls and extracts its image there.
# claude-code-swe-agent is ~770 MiB compressed and several times that unpacked,
# and the local cluster's nodes have ~8 GiB of disk: extracting it while other
# agent pods are already using that disk failed with "no space left on device",
# and the run sat in ImagePullBackOff until its spec timed out. The specs run
# concurrently, so that overlap is the normal case, not bad luck. Doing every
# pull here, on an idle cluster, means no spec ever waits on one.
agent_images="$(kubectl -n "$NS" get agentruntimes -o jsonpath='{range .items[*]}{.spec.workload.image}{"\n"}{end}' | sort -u | grep -v '^$' || true)"
if [[ -n "$agent_images" ]]; then
  init_containers=""
  i=0
  while IFS= read -r image; do
    init_containers+="
      - name: pull-$i
        image: \"$image\"
        imagePullPolicy: IfNotPresent
        command: [\"sh\", \"-c\", \"exit 0\"]"
    i=$((i + 1))
  done <<<"$agent_images"
  kubectl -n "$NS" delete daemonset e2e-image-prepull --ignore-not-found --wait=true >/dev/null
  kubectl -n "$NS" apply -f - >/dev/null <<EOF
apiVersion: apps/v1
kind: DaemonSet
metadata:
  name: e2e-image-prepull
spec:
  selector:
    matchLabels: {app: e2e-image-prepull}
  template:
    metadata:
      labels: {app: e2e-image-prepull}
    spec:
      tolerations: [{operator: Exists}]
      initContainers:$init_containers
      containers:
      - name: done
        image: "$(head -1 <<<"$agent_images")"
        command: ["sh", "-c", "sleep 3600"]
EOF
  if kubectl -n "$NS" rollout status daemonset/e2e-image-prepull --timeout=300s >/dev/null 2>&1; then
    echo "  ✓ $i agent image(s) present on every node"
  else
    # Warned, not fatal: the usual cause is a node whose disk cannot hold the
    # image at all (ferry machines have a fixed ~8 GiB), which nothing here
    # can fix, and the suite can still pass when no agent pod lands there.
    # But any spec whose agent pod DOES land there will time out on
    # ImagePullBackOff, so say which node and why, up front.
    echo "  ⚠ some nodes could not pull every agent image:" >&2
    kubectl -n "$NS" get pods -l app=e2e-image-prepull \
      -o custom-columns='NODE:.spec.nodeName,STATUS:.status.initContainerStatuses[*].state.waiting.reason' --no-headers \
      | grep -v '<none>' | sed 's/^/      /' >&2 || true
    kubectl get events -n "$NS" --field-selector reason=Failed -o custom-columns=M:.message --no-headers 2>/dev/null \
      | grep -o 'no space left on device' | head -1 | sed 's/^/      cause: /' >&2 || true
    echo "    Agent runs scheduled on those nodes will sit in ImagePullBackOff." >&2
    echo "    Free disk there (or recreate the node), then re-run this script." >&2
  fi
  kubectl -n "$NS" delete daemonset e2e-image-prepull --wait=false >/dev/null
fi

echo ""
echo "✓ e2e stack is up. Run the suite with:"
echo "    npm run e2e -w e2e"
