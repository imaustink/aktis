#!/usr/bin/env bash
#
# Hardened run contract for the fastmail-send tool container.
#
# The container is the security boundary: all Linux capabilities are dropped,
# the root filesystem is read-only, privilege escalation is disabled, and
# resource limits cap the blast radius. FASTMAIL_TOKEN authenticates the
# request as whoever the token belongs to -- in production this is the calling
# user's own OAuth-delegated Fastmail token, injected per-invocation via
# ToolRunSpec.secretEnv, never a value baked into this script/image.
#
# THIS SENDS REAL EMAIL. Use "action":"draft" to only save to Drafts.
#
# Usage: FASTMAIL_TOKEN=... \
#          ./run.sh '{"action":"draft","to":["a@example.com"],"subject":"Hi","body":"Hello"}'
#    or: put FASTMAIL_TOKEN in a .env file next to this script.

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

FASTMAIL_COMMAND="${1:?usage: ./run.sh '<json-input>'}"
IMAGE="${FASTMAIL_SEND_TOOL_IMAGE:-fastmail-send:latest}"

: "${FASTMAIL_TOKEN:?FASTMAIL_TOKEN is not set (add it to .env or export it)}"

exec docker run --rm \
  --name fastmail-send-tool \
  --env FASTMAIL_TOKEN \
  --env "FASTMAIL_SESSION_URL=${FASTMAIL_SESSION_URL:-}" \
  --env "FASTMAIL_ALLOWED_API_HOSTS=${FASTMAIL_ALLOWED_API_HOSTS:-}" \
  --env "FASTMAIL_FETCH_TIMEOUT_MS=${FASTMAIL_FETCH_TIMEOUT_MS:-}" \
  --env "RECIPE_TRANSPORT=${RECIPE_TRANSPORT:-}" \
  --env "RECIPE_JOB_ID=${RECIPE_JOB_ID:-}" \
  --env "RECIPE_CALLBACK_URL=${RECIPE_CALLBACK_URL:-}" \
  --env "RECIPE_CALLBACK_SECRET=${RECIPE_CALLBACK_SECRET:-}" \
  --env "RECIPE_CALLBACK_ALLOWED_HOSTS=${RECIPE_CALLBACK_ALLOWED_HOSTS:-}" \
  --cap-drop ALL \
  --security-opt no-new-privileges \
  --read-only \
  --tmpfs /tmp:rw,noexec,nosuid,size=64m \
  --pids-limit 128 \
  --memory 256m \
  --memory-swap 256m \
  --cpus 1 \
  "$IMAGE" "$FASTMAIL_COMMAND"
