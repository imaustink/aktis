#!/usr/bin/env bash
# helm-map-v1alpha2.sh — let `helm upgrade` past a release whose last manifest
# still names core.aktis.ai/v1alpha1 (docs/crds.md "Upgrading to v1alpha2").
#
# Usage:  scripts/helm-map-v1alpha2.sh <namespace> <release> [--dry-run]
#
# The v1alpha2 cutover deletes the v1alpha1 CRDs, so the API server no longer
# maps `core.aktis.ai/v1alpha1`. A release that was not uninstalled before the
# cutover (docs/crds.md "Upgrading to v1alpha2" uninstalls
# community-components) still records v1alpha1 objects in its last deployed
# manifest. Helm diffs an upgrade against those objects, cannot build them,
# and fails the whole upgrade with
#
#   UPGRADE FAILED: unable to build kubernetes objects from current release
#   manifest: resource mapping not found ... "core.aktis.ai/v1alpha1"
#
# Only Helm's record is stale. This is Helm's documented remedy for a removed
# API version (https://helm.sh/docs/topics/kubernetes_apis/, the same thing
# the helm-mapkubeapis plugin does): rewrite the apiVersion in the deployed
# release's stored manifest, after which the upgrade recreates the objects at
# v1alpha2. Nothing in the cluster but that one Helm release Secret changes,
# and the next upgrade replaces it anyway. e2e/scripts/up.sh runs it on every
# bring-up, where it is a no-op unless such a stale release is found.
#
# Only the top-level apiVersion of each manifest document is rewritten, and
# only for kinds v1alpha2 still has: LocalTool and MCPTool documents stay on
# v1alpha1, with a warning, since no v1alpha2 kind could replace them. The
# rewrite is scripts/helm-map-v1alpha2.mjs, so this needs node.
#
# Idempotent: a release with no v1alpha1 document left to map is left alone.

set -euo pipefail

command -v node >/dev/null || { echo "helm-map-v1alpha2.sh: node is required" >&2; exit 1; }
here="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"

ns="${1:?usage: $0 <namespace> <release> [--dry-run]}"
release="${2:?usage: $0 <namespace> <release> [--dry-run]}"
dry_run="${3:-}"

secret="$(kubectl -n "$ns" get secret -l "owner=helm,name=$release,status=deployed" -o name | head -1)"
if [[ -z "$secret" ]]; then
  echo "  - no deployed Helm release $release in $ns"
  exit 0
fi

tmp="$(mktemp -d)"
trap 'rm -rf "$tmp"' EXIT
# A Helm release Secret holds base64(gzip(release JSON)), base64'd again by the API.
kubectl -n "$ns" get "$secret" -o jsonpath='{.data.release}' | base64 -d | base64 -d | gunzip >"$tmp/release.json"

count="$(node "$here/helm-map-v1alpha2.mjs" "$tmp/release.json" "$tmp/mapped.json")"
if [[ "$count" -eq 0 ]]; then
  echo "  - $release: no core.aktis.ai/v1alpha1 document to map"
  exit 0
fi
if [[ "$dry_run" == "--dry-run" ]]; then
  echo "  would map $count core.aktis.ai/v1alpha1 document(s) in $secret"
  exit 0
fi

gzip -c "$tmp/mapped.json" | base64 | tr -d '\n' >"$tmp/release.b64"
printf '{"data":{"release":"%s"}}' "$(base64 <"$tmp/release.b64" | tr -d '\n')" >"$tmp/patch.json"
kubectl -n "$ns" patch "$secret" --type merge --patch-file "$tmp/patch.json" >/dev/null
echo "  ✓ $release: mapped $count core.aktis.ai/v1alpha1 document(s) to v1alpha2 in $secret"
