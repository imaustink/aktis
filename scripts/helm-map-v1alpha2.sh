#!/usr/bin/env bash
# helm-map-v1alpha2.sh — let `helm upgrade` past a release whose last manifest
# still names core.aktis.ai/v1alpha1 (docs/crds.md "Upgrading to v1alpha2").
#
# Usage:  scripts/helm-map-v1alpha2.sh <namespace> <release> [--dry-run]
#
# v1alpha2 keeps v1alpha1 only as an UNSERVED placeholder, so the API server no
# longer maps `core.aktis.ai/v1alpha1`. Helm diffs an upgrade against the
# objects of the release's last deployed manifest, cannot build them, and fails
# the whole upgrade with
#
#   UPGRADE FAILED: unable to build kubernetes objects from current release
#   manifest: resource mapping not found ... "core.aktis.ai/v1alpha1"
#
# The objects themselves are fine: the CRDs convert them to v1alpha2 (and the
# migrate-aktis hook rewrites their storage). Only Helm's record is stale. This
# is Helm's documented remedy for a removed API version
# (https://helm.sh/docs/topics/kubernetes_apis/, the same thing the
# helm-mapkubeapis plugin does): rewrite the apiVersion in the deployed
# release's stored manifest. Nothing in the cluster but that one Helm release
# Secret changes, and the next upgrade replaces it anyway.
#
# Idempotent: a release whose manifest names no v1alpha1 is left alone.

set -euo pipefail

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

count="$( { grep -o 'core.aktis.ai/v1alpha1' "$tmp/release.json" || true; } | wc -l | tr -d ' ')"
if [[ "$count" -eq 0 ]]; then
  echo "  - $release: manifest names no core.aktis.ai/v1alpha1"
  exit 0
fi
if [[ "$dry_run" == "--dry-run" ]]; then
  echo "  would map $count core.aktis.ai/v1alpha1 reference(s) in $secret"
  exit 0
fi

sed 's#core\.aktis\.ai/v1alpha1#core.aktis.ai/v1alpha2#g' "$tmp/release.json" | gzip -c | base64 | tr -d '\n' >"$tmp/release.b64"
printf '{"data":{"release":"%s"}}' "$(base64 <"$tmp/release.b64" | tr -d '\n')" >"$tmp/patch.json"
kubectl -n "$ns" patch "$secret" --type merge --patch-file "$tmp/patch.json" >/dev/null
echo "  ✓ $release: mapped $count core.aktis.ai/v1alpha1 reference(s) to v1alpha2 in $secret"
