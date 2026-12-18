#!/usr/bin/env bash
# record-openai.sh — run the e2e suite once against the REAL OpenAI API and
# keep what it said, as the sample data the fake is held to.
#
# Usage:  OPENAI_API_KEY=sk-... ./e2e/scripts/record-openai.sh [vitest args...]
#
# fake-openai switches to record mode: it forwards every call to the real API
# with your key and keeps each exchange next to what its policy WOULD have
# answered. Afterwards this script writes
#
#   e2e/fakes/openai/recordings/chat.jsonl          (committed: the sample data)
#   e2e/fakes/openai/recordings/embeddings.jsonl.gz (gitignored: inputs + vectors)
#
# prints the agreement report (agreement.mjs), and puts the fake back in
# replay mode. The key reaches only the fake-openai pod, through a Secret this
# script creates from your environment and deletes again; the stack never
# sees it. It is never read from a live cluster.
#
# Costs real tokens: a full suite run is a few hundred planner calls plus the
# corpus and catalog embeddings.

set -euo pipefail

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
NS="controller-agent"
OUT="$REPO_ROOT/e2e/fakes/openai/recordings"

# shellcheck source=../../scripts/cluster/lib.sh
source "$REPO_ROOT/scripts/cluster/lib.sh"
cluster_load
cluster_require_context

if [[ -z "${OPENAI_API_KEY:-}" ]]; then
  echo "record-openai.sh: set OPENAI_API_KEY in your environment (it is passed to the fake-openai pod only)" >&2
  exit 1
fi

apply_fake() {
  sed "s/REPLACED_MODE/$1/" "$REPO_ROOT/e2e/manifests/fake-openai.yaml" | kubectl apply -n "$NS" -f - >/dev/null
  kubectl -n "$NS" rollout status deploy/fake-openai --timeout=180s >/dev/null
}

restore() {
  echo "▶ Back to replay mode..."
  kubectl -n "$NS" delete secret fake-openai-upstream --ignore-not-found >/dev/null
  apply_fake replay
  # A pod restart drops the fake's in-memory log; the stack does not care.
}
trap restore EXIT

echo "▶ fake-openai -> record mode"
# From stdin, so the key never appears in a process list or a manifest.
printf '%s' "$OPENAI_API_KEY" | kubectl -n "$NS" create secret generic fake-openai-upstream \
  --from-file=OPENAI_API_KEY=/dev/stdin --dry-run=client -o yaml | kubectl -n "$NS" apply -f - >/dev/null
apply_fake record

echo "▶ Running the suite (real API)..."
status=0
(cd "$REPO_ROOT" && npm run e2e -w e2e -- "$@") || status=$?

echo "▶ Saving recordings..."
mkdir -p "$OUT"
port=18977
kubectl -n "$NS" port-forward svc/fake-openai "$port:80" >/dev/null 2>&1 &
pf=$!
for _ in $(seq 1 50); do curl -sf "localhost:$port/healthz" >/dev/null && break; sleep 0.2; done
curl -sf "localhost:$port/_e2e/recordings" >"$OUT/all.jsonl"
kill "$pf" 2>/dev/null || true
node -e '
  const fs = require("node:fs");
  const zlib = require("node:zlib");
  const [all, out] = process.argv.slice(1);
  const lines = fs.readFileSync(all, "utf8").split("\n").filter(Boolean).map((l) => JSON.parse(l));
  const chat = lines.filter((l) => l.kind === "chat");
  const emb = lines.filter((l) => l.kind === "embeddings");
  fs.writeFileSync(`${out}/chat.jsonl`, chat.map((l) => JSON.stringify(l)).join("\n") + "\n");
  fs.writeFileSync(`${out}/embeddings.jsonl.gz`, zlib.gzipSync(emb.map((l) => JSON.stringify(l)).join("\n") + "\n"));
  fs.unlinkSync(all);
  console.log(`  ✓ ${chat.length} chat exchanges, ${emb.length} embedding calls`);
' "$OUT/all.jsonl" "$OUT"

node "$REPO_ROOT/e2e/fakes/openai/agreement.mjs" "$OUT/chat.jsonl" || true
[[ $status -eq 0 ]] || echo "⚠ the suite itself failed against the real API (exit $status); the recordings are still saved." >&2
exit "$status"
