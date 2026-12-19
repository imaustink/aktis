#!/usr/bin/env bash
# bootstrap-secrets.sh — create the throwaway secrets the e2e stack needs on
# the local cluster, and report (without creating) the one that needs a real
# human key.
#
# Usage:  ./e2e/scripts/bootstrap-secrets.sh
#
# Every value generated here is disposable and scoped to the local cluster
# (docs/local-cluster.md). Re-running regenerates them, which is fine: the stack reads them at
# pod start, so a `helm upgrade`/rollout picks up new values.
#
# That includes OPENAI_API_KEY: the stack talks to the in-cluster OpenAI
# stand-in (e2e/fakes/openai), which ignores it. The one real key, used only
# to RECORD the stand-in's sample data, lives in its own Secret that only
# fake-openai mounts (e2e/scripts/record-openai.sh creates it from your
# environment, never from a live cluster).

set -euo pipefail

NS="controller-agent"

# Same guard as the test suite (e2e/support/guard.ts), for the same reason:
# this script CREATES cluster objects, and the default context on this machine
# is a live cluster.
# shellcheck source=../../scripts/cluster/lib.sh
source "$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)/scripts/cluster/lib.sh"
cluster_load
cluster_require_context
CTX="$(provider_context)"

kubectl get namespace "$NS" >/dev/null 2>&1 || kubectl create namespace "$NS"

# `create --dry-run | apply` so re-running updates in place instead of
# erroring on AlreadyExists.
upsert() {
  local name="$1"; shift
  kubectl -n "$NS" create secret generic "$name" "$@" --dry-run=client -o yaml | kubectl -n "$NS" apply -f - >/dev/null
  echo "  ✓ $name"
}

rand() { openssl rand -hex 32; }
# Fixed, and for the same reason as the two below it: the orchestrator presents
# this to the broker on every probe and every user read, and the broker checks
# it. Two independently-generated values would 401 every retrieval, which
# surfaces as "the knowledge base found nothing" rather than as an auth error —
# the exact silence that hid a routing bug in this path once already.
CONNECTION_BROKER_TOKEN="e2e-connection-broker-token"
# Fixed for the same reason: the engines present this to the mcp-broker on every
# tool call, and the broker checks it. Two independently-generated values would
# 401 every MCP call, which surfaces as a tool that silently never runs rather
# than as an auth error. e2e/specs/mcp-crd.e2e.ts reads this exact value.
MCP_BROKER_TOKEN="e2e-mcp-broker-token"

# Fixed, not random: this exact value must appear on BOTH sides of the
# orchestrator<->gateway identity-link channel (the gateway's
# GATEWAY_IDENTITY_LINK_TOKEN and the orchestrator's
# IDENTITY_LINK_GATEWAY_TOKEN). Generating it independently per secret would
# leave every /identity-link call 401ing, which surfaces as "no credential
# flow ever starts" rather than as an auth error.
IDENTITY_LINK_TOKEN="e2e-identity-link-token"
# Also fixed, and for the same reason: the gateway SIGNS the sender assertion
# with this and the orchestrator VERIFIES with it (docs/adr/0030 §6). Two
# independently-generated values would make every assertion fail verification,
# which presents as "the sender login vanished" rather than as a signature
# error.
SENDER_ASSERTION_SECRET="e2e-sender-assertion-secret"
# IDENTITY_LINK_ENCRYPTION_KEY must decode to EXACTLY 32 bytes for AES-256-GCM
# (decodeEncryptionKey throws at startup otherwise, which surfaces as a
# crashlooping gateway rather than an obvious config error).
key32() { openssl rand -base64 32; }

echo "Creating throwaway e2e secrets in $NS (context: $CTX)..."

# Prerequisites dev-up.sh hard-fails without. Only the orchestrator one is on
# the triage path the specs exercise; the other three are dummies purely to
# satisfy that check.
upsert recipe-publisher-secrets --from-literal=MEALIE_API_TOKEN="e2e-not-a-real-token"
upsert agent-controller-openwebui-google-oauth --from-literal=client-secret="e2e-not-a-real-secret"
upsert searxng-secrets --from-literal=secret-key="$(rand)"

# The connection-broker's two halves of auth.
#
# orchestratorToken is what a retrieval caller presents; the sync-tokens secret
# is keyed BY CORPUS NAME, because a sync worker is trusted for exactly one
# corpus and a single shared token would let any of them drive any other's
# ingestion credential.
upsert e2e-connection-broker-secrets \
  --from-literal=orchestratorToken="$CONNECTION_BROKER_TOKEN"
# The mcp-broker's gate: the engines present this on every tools/call, and the
# broker checks it (ADR 0045 §5). Distinct from the per-user delegated token the
# engines forward per call, which no e2e secret holds.
upsert e2e-mcp-broker-secrets \
  --from-literal=orchestratorToken="$MCP_BROKER_TOKEN"
# alpha-docs is the corpus the knowledge-base specs create; see
# e2e/specs/knowledge-base-*.e2e.ts.
# Keys are the ENV VAR NAMES the broker reads: every key in this Secret is
# mounted verbatim via envFrom, and the broker matches SYNC_TOKEN_<CORPUS>,
# lowercasing and turning underscores back into hyphens. A key named for the
# corpus alone becomes an env var the broker never looks at, and the sync then
# fails with "unrecognized bearer token" — which reads as a wrong VALUE rather
# than a wrong NAME.
upsert e2e-connection-broker-sync-tokens \
  --from-literal=SYNC_TOKEN_ALPHA_DOCS="e2e-sync-token-alpha" \
  --from-literal=SYNC_TOKEN_BETA_DOCS="e2e-sync-token-beta" \
  --from-literal=SYNC_TOKEN_ENG_CHAT="e2e-sync-token-eng" \
  --from-literal=SYNC_TOKEN_DELIVERY_DRIVE="e2e-sync-token-drive" \
  --from-literal=SYNC_TOKEN_ALL_CANDIDATES="e2e-sync-token-jazzhr"
# The credential the fake Confluence accepts for INGESTION. Its user-facing
# counterparts are seeded per-test into the identity-link store, because which
# caller holds which is the thing under test.
upsert e2e-connection-alpha \
  --from-literal=token="e2e-service-token"
# The Slack and Drive equivalents, one Secret per Connection.
upsert e2e-connection-slack \
  --from-literal=token="e2e-slack-bot"
upsert e2e-connection-gdrive \
  --from-literal=token="e2e-gdrive-service"
# JazzHR's ingestion credential is its REST API key, carried in its own Secret
# key (apiKey, matching the sample). The fake JazzHR accepts exactly this value.
upsert e2e-connection-jazzhr \
  --from-literal=apiKey="e2e-jazzhr-key"

# The gateway's own secret, referenced by values-e2e.yaml via
# `secrets.existingSecret`. The name deliberately avoids the chart's own
# generated name (agent-controller-integration-gateway): Helm refuses to adopt
# an object it doesn't own, so colliding there fails the whole release. GATEWAY_ORCHESTRATOR_TOKEN must equal the token in that file's
# agent-orchestrator staticIdentities map, or every relayed /invoke 401s.
upsert e2e-integration-gateway-secrets \
  --from-literal=GITHUB_WEBHOOK_SECRET="$(rand)" \
  --from-literal=GATEWAY_ORCHESTRATOR_TOKEN="e2e-gateway-token" \
  --from-literal=GATEWAY_IDENTITY_LINK_TOKEN="$IDENTITY_LINK_TOKEN" \
  --from-literal=IDENTITY_LINK_ENCRYPTION_KEY="$(key32)" \
  --from-literal=IDENTITY_LINK_STATE_SECRET="$(rand)" \
  --from-literal=GITHUB_APP_CLIENT_SECRET="e2e-not-a-real-secret" \
  --from-literal=GATEWAY_SENDER_ASSERTION_SECRET="$SENDER_ASSERTION_SECRET" \
  --from-literal=GITHUB_TOKEN="e2e-not-a-real-token" \
  --from-literal=ATLASSIAN_CLIENT_SECRET="e2e-not-a-real-secret"

# The example EventSources' verification secrets and the reply.http signing
# secret (e2e/manifests/event-triggers; docs/event-triggers.md).
# Names are the examples' own. FIXED values, unlike GITHUB_WEBHOOK_SECRET
# above: the gateway reads these through the API and may cache a verified
# secret, so a value rotated under a running gateway would 401 every delivery
# until it re-read -- a failure that looks like a verification bug. The specs
# read them back from the cluster (e2e/support/events.ts) rather than assuming.
upsert slack-event-source --from-literal=signingSecret="e2e-slack-signing-secret"
upsert ci-event-source --from-literal=token="e2e-ci-bearer-token"
upsert generic-hmac-event-source --from-literal=secret="e2e-generic-hmac-secret"
upsert e2e-event-reply --from-literal=secret="e2e-event-reply-signing-secret"
# Cron ticks need no Secret: each authenticates as its source's own
# ServiceAccount (issuer-key verified), which core-controller creates.

# The HS256 secret a chat turn's forwarded-user JWT is signed with. Fixed, and
# read back out of the cluster by e2e/support/chat.ts rather than duplicated
# there: the suite has to sign with whatever the orchestrator verifies against,
# or identity resolution fails closed and the turn 401s in a way that reads as a
# product bug rather than a config mismatch.
upsert e2e-openwebui-forward-jwt \
  --from-literal=AGENT_OPENWEBUI_USER_JWT_SECRET="e2e-openwebui-forward-jwt-secret"

# claude-code-swe-agent's static secret. The GITHUB_APP_* values are
# placeholders: no e2e run mints a real installation token.
upsert claude-code-swe-secrets \
  --from-literal=GITHUB_TOKEN="e2e-not-a-real-token" \
  --from-literal=GITHUB_APP_ID="0" \
  --from-literal=GITHUB_APP_INSTALLATION_ID="0" \
  --from-literal=GITHUB_APP_PRIVATE_KEY="e2e-not-a-real-key"

# The egress spec's HTTPS upstream (e2e/manifests/fake-https-echo.yaml): a
# throwaway CA and a server certificate it signs. The CA goes in the ConfigMap
# the egress proxy trusts upstream (egress.upstreamCA in values-e2e.yaml), the
# keypair in the echo server's Secret. Generated once and kept: the proxy reads
# its upstream CA at start, so a fresh CA on every run would need a proxy
# restart to match.
if ! kubectl -n "$NS" get secret fake-https-echo-tls >/dev/null 2>&1 \
    || ! kubectl -n "$NS" get configmap e2e-egress-upstream-ca >/dev/null 2>&1; then
  tls_dir="$(mktemp -d)"
  trap 'rm -rf "$tls_dir"' EXIT
  openssl req -x509 -newkey rsa:2048 -nodes -days 3650 -subj "/CN=aktis e2e upstream CA" \
    -keyout "$tls_dir/ca.key" -out "$tls_dir/ca.crt" >/dev/null 2>&1
  openssl req -newkey rsa:2048 -nodes -subj "/CN=fake-https-echo" \
    -keyout "$tls_dir/tls.key" -out "$tls_dir/tls.csr" >/dev/null 2>&1
  printf 'subjectAltName=DNS:fake-https-echo,DNS:fake-https-echo.%s,DNS:fake-https-echo.%s.svc,DNS:fake-https-echo.%s.svc.cluster.local\nextendedKeyUsage=serverAuth\n' \
    "$NS" "$NS" "$NS" >"$tls_dir/ext.cnf"
  openssl x509 -req -in "$tls_dir/tls.csr" -CA "$tls_dir/ca.crt" -CAkey "$tls_dir/ca.key" -CAcreateserial \
    -days 3650 -extfile "$tls_dir/ext.cnf" -out "$tls_dir/tls.crt" >/dev/null 2>&1
  kubectl -n "$NS" create secret tls fake-https-echo-tls --cert="$tls_dir/tls.crt" --key="$tls_dir/tls.key" \
    --dry-run=client -o yaml | kubectl -n "$NS" apply -f - >/dev/null
  kubectl -n "$NS" create configmap e2e-egress-upstream-ca --from-file=ca.crt="$tls_dir/ca.crt" \
    --dry-run=client -o yaml | kubectl -n "$NS" apply -f - >/dev/null
fi
echo "  ✓ fake-https-echo-tls + e2e-egress-upstream-ca"

echo ""
# The stack's OPENAI_API_KEY is a placeholder: every OpenAI call goes to
# fake-openai (values-e2e.yaml). Created once and then only patched, so a
# cluster that predates the stand-in keeps whatever it had.
if kubectl -n "$NS" get secret agent-orchestrator-secrets >/dev/null 2>&1; then
  kubectl -n "$NS" patch secret agent-orchestrator-secrets \
    -p "{\"stringData\":{\"IDENTITY_LINK_GATEWAY_TOKEN\":\"$IDENTITY_LINK_TOKEN\",\"AGENT_SENDER_ASSERTION_SECRET\":\"$SENDER_ASSERTION_SECRET\"}}" >/dev/null
  echo "  ✓ agent-orchestrator-secrets (patched IDENTITY_LINK_GATEWAY_TOKEN + AGENT_SENDER_ASSERTION_SECRET)"
else
  kubectl -n "$NS" create secret generic agent-orchestrator-secrets \
    --from-literal=OPENAI_API_KEY="e2e-fake-openai" \
    --from-literal=AGENT_CALLBACK_SECRET="$(openssl rand -hex 32)" \
    --from-literal=IDENTITY_LINK_GATEWAY_TOKEN="$IDENTITY_LINK_TOKEN" \
    --from-literal=AGENT_SENDER_ASSERTION_SECRET="$SENDER_ASSERTION_SECRET" >/dev/null
  echo "  ✓ agent-orchestrator-secrets (OPENAI_API_KEY is a placeholder; fake-openai answers)"
fi

echo ""
echo "Done. Next:"
echo "  ./e2e/scripts/up.sh      # builds, deploys, and re-runs this script"
echo "  npm run e2e -w e2e"
