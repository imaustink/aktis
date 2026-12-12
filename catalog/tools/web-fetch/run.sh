#!/usr/bin/env bash
#
# Hardened run contract for the web-fetch subagent container.
#
# The container is the security boundary for untrusted content: all Linux
# capabilities are dropped, the root filesystem is read-only, privilege
# escalation is disabled, and resource limits cap the blast radius.
#
# SSRF note: the in-process URL guard blocks private/metadata addresses, but a
# DNS-rebinding attacker could still win the TOCTOU race. For defense in depth,
# run this container on a network whose egress is restricted to public hosts
# (e.g. a dedicated egress firewall / proxy).
#
# Usage: ./run.sh <url>
#
# NOTE: the AKTIS_* messaging env vars below are core-controller's wire
# protocol for every tool (see src/config.ts and docs/messaging.md).

set -euo pipefail

# Auto-load a local .env (KEY=VALUE lines) if present, without overriding
# variables already set in the environment.
ENV_FILE="$(dirname "$0")/.env"
if [[ -f "$ENV_FILE" ]]; then
  set -a
  # shellcheck disable=SC1090
  source "$ENV_FILE"
  set +a
fi

URL="${1:?usage: ./run.sh <url>}"
IMAGE="${WEB_FETCH_IMAGE:-web-fetch:latest}"

exec docker run --rm \
  --name web-fetch \
  --env "AKTIS_TRANSPORT=${AKTIS_TRANSPORT:-}" \
  --env "AKTIS_JOB_ID=${AKTIS_JOB_ID:-}" \
  --env "AKTIS_CALLBACK_URL=${AKTIS_CALLBACK_URL:-}" \
  --env "AKTIS_CALLBACK_SECRET=${AKTIS_CALLBACK_SECRET:-}" \
  --env "AKTIS_CALLBACK_ALLOWED_HOSTS=${AKTIS_CALLBACK_ALLOWED_HOSTS:-}" \
  --cap-drop ALL \
  --security-opt no-new-privileges \
  --read-only \
  --tmpfs /tmp:rw,noexec,nosuid,size=64m \
  --pids-limit 128 \
  --memory 256m \
  --memory-swap 256m \
  --cpus 1 \
  "$IMAGE" "$URL"
