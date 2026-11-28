#!/usr/bin/env bash
# Give every platform image an immutable :<commit> tag for COMMIT, so the
# homelab's Argo CD Application can run all of them at that commit
# (image tag = $ARGOCD_APP_REVISION). Used by release.yml's `release` job.
#
#   scripts/release-tag-images.sh COMMIT
#
# release.yml only rebuilds images whose sources changed, and publish-images
# tags those :<commit>. For the others this finds the newest first-parent
# ancestor of COMMIT that has a :<ancestor> tag (the build that is still
# current for that image) and aliases it to :<commit>, registry-side.
# Ancestry, not :latest, so a newer run can never pick up an image from a run
# that hasn't finished; release.yml also waits for older runs first.
#
# Env: DRY_RUN=1 prints what would be tagged without pushing.
#      REGISTRY (ghcr.io), IMAGE_PREFIX (imaustink/agent-controller),
#      MAX_ANCESTORS (1000). Needs git, curl, jq, docker buildx (unless DRY_RUN).
set -euo pipefail

COMMIT="${1:?usage: $0 COMMIT}"
[[ "$COMMIT" =~ ^[0-9a-f]{40}$ ]] || { echo "✗ COMMIT must be a full SHA, got '$COMMIT'" >&2; exit 1; }
REGISTRY="${REGISTRY:-ghcr.io}"
PREFIX="${IMAGE_PREFIX:-imaustink/agent-controller}"
MAX="${MAX_ANCESTORS:-1000}"

# The images the aktis chart's production values run (the Deployments in
# orchestrator/charts/aktis/values-production.yaml). Keep in sync with the
# homelab Application's image parameters.
IMAGES=(
  agent-orchestrator
  core-controller
  integration-gateway
  temporal-engine-worker
  temporal-engine-gateway
  temporal-engine-catalog-sync
)

# All tags of one repository (GHCR, anonymous pull token; paginated).
list_tags() {
  local repo="$1" token url
  token="$(curl -fsS --retry 5 --retry-all-errors "https://${REGISTRY}/token?scope=repository:${repo}:pull" | jq -r .token)"
  url="https://${REGISTRY}/v2/${repo}/tags/list?n=1000"
  while [[ -n "$url" ]]; do
    curl -fsS --retry 5 --retry-all-errors -D "$TMP/headers" -H "Authorization: Bearer ${token}" "$url" | jq -r '.tags[]?'
    url="$(tr -d '\r' <"$TMP/headers" | awk -F'[<>]' 'tolower($0) ~ /^link:/ {print $2}')"
    if [[ -n "$url" && "$url" != http* ]]; then
      url="https://${REGISTRY}${url}"
    fi
  done
}

TMP="$(mktemp -d)"
trap 'rm -rf "$TMP"' EXIT
git rev-list --first-parent --max-count="$MAX" "$COMMIT" >"$TMP/ancestry"

for image in "${IMAGES[@]}"; do
  repo="${PREFIX}/${image}"
  list_tags "$repo" | grep -E '^[0-9a-f]{40}$' | sort -u >"$TMP/tags"
  src="$(grep -m1 -F -x -f "$TMP/tags" "$TMP/ancestry" || true)"
  if [[ -z "$src" ]]; then
    echo "✗ ${repo}: no :<commit> tag among the last ${MAX} first-parent commits of ${COMMIT}" >&2
    exit 1
  fi
  if [[ "$src" == "$COMMIT" ]]; then
    echo "▸ ${repo}:${COMMIT} built in this run"
    continue
  fi
  echo "▸ ${repo}:${COMMIT} <- :${src}"
  if [[ "${DRY_RUN:-}" != 1 ]]; then
    # Retried: ghcr.io occasionally drops a request under load.
    for attempt in 1 2 3 4 5; do
      docker buildx imagetools create -t "${REGISTRY}/${repo}:${COMMIT}" "${REGISTRY}/${repo}:${src}" && break
      if (( attempt == 5 )); then exit 1; fi
      sleep $(( attempt * 10 + RANDOM % 10 ))
    done
  fi
done
echo "✓ every platform image has :${COMMIT}"
