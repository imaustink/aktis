# syntax=docker/dockerfile:1
#
# The generic Claude Code runtime (docs/adr/0065 §4). Build from the REPO ROOT:
#
#   ./scripts/cluster/build-image.sh -t runtime-claude-code:dev -f catalog/runtimes/claude-code/Dockerfile .
#
# The agent SDK plus the Claude Code CLI and a general dev toolset, with no
# agent prompts and no per-agent logic: the run's config (runtime contract
# v2, docs/adr/0065 §3) carries the system prompt, model, tools and skills,
# and `runtimeOptions.workflow` picks a built-in workflow from @aktis/swe
# (a generic task loop, or the SWE workflow). Every Claude Code agent runs
# on this one image.
#
# A PRIVILEGED runtime (docs/security.md) when an agent uses it for GitHub
# work: it needs outbound network to GitHub and the model API, a writable
# workspace (/tmp emptyDir), and credentials from the AgentRuntime's
# secretEnv until the egress proxy holds them (ADR 0065 §5).
#
# The Claude Code CLI's headless `--output-format stream-json` shape isn't a
# stable public API across versions -- CLAUDE_CODE_VERSION below is pinned
# deliberately; treat bumping it as something to re-test (see
# claude-runner.test.ts), not a routine version bump.

############################
# Build stage
############################
# node:22: @anthropic-ai/claude-code requires Node >=22.
FROM node:22-bookworm-slim@sha256:c88745c2d38bc82ba20d2bdfdb18423b1d2b8968dbcfc6dbae140044ed14b31e AS build
WORKDIR /repo

COPY package.json package-lock.json* ./
COPY framework/messaging/package.json   framework/messaging/package.json
COPY framework/agent-runtime/package.json framework/agent-runtime/package.json
COPY framework/github-app-auth/package.json framework/github-app-auth/package.json
COPY framework/swe/package.json framework/swe/package.json
COPY catalog/runtimes/claude-code/package.json catalog/runtimes/claude-code/package.json
RUN --mount=type=cache,target=/root/.npm npm ci --no-audit --no-fund

COPY framework/messaging   framework/messaging
COPY framework/agent-runtime framework/agent-runtime
COPY framework/github-app-auth framework/github-app-auth
COPY framework/swe framework/swe
COPY catalog/runtimes/claude-code/tsconfig.json catalog/runtimes/claude-code/tsconfig.json
COPY catalog/runtimes/claude-code/src           catalog/runtimes/claude-code/src

RUN npm run build --workspace=@aktis/messaging \
  && npm run build --workspace=@aktis/agent-runtime \
  && npm run build --workspace=@aktis/github-app-auth \
  && npm run build --workspace=@aktis/swe \
  && npm run build --workspace=runtime-claude-code \
  && npm prune --omit=dev \
  # Materialize workspace packages as real directories (not symlinks) so they
  # survive the copy into the runtime stage.
  && rm -rf node_modules/@aktis/messaging \
  && mkdir -p node_modules/@aktis/messaging \
  && cp -r framework/messaging/dist        node_modules/@aktis/messaging/dist \
  && cp framework/messaging/package.json   node_modules/@aktis/messaging/package.json \
  && rm -rf node_modules/@aktis/agent-runtime \
  && mkdir -p node_modules/@aktis/agent-runtime \
  && cp -r framework/agent-runtime/dist    node_modules/@aktis/agent-runtime/dist \
  && cp framework/agent-runtime/package.json node_modules/@aktis/agent-runtime/package.json \
  && rm -rf node_modules/@aktis/github-app-auth \
  && mkdir -p node_modules/@aktis/github-app-auth \
  && cp -r framework/github-app-auth/dist        node_modules/@aktis/github-app-auth/dist \
  && cp framework/github-app-auth/package.json   node_modules/@aktis/github-app-auth/package.json \
  && rm -rf node_modules/@aktis/swe \
  && mkdir -p node_modules/@aktis/swe \
  && cp -r framework/swe/dist        node_modules/@aktis/swe/dist \
  && cp framework/swe/package.json   node_modules/@aktis/swe/package.json

############################
# Runtime stage
############################
FROM node:22-bookworm-slim@sha256:c88745c2d38bc82ba20d2bdfdb18423b1d2b8968dbcfc6dbae140044ed14b31e AS runtime

# One layer per tool rather than one ~700 MB layer for all of them, ordered
# from least to most often changed, each ARG declared right above the one layer
# that reads it. Bumping a version then rebuilds that layer and the ones after
# it, and a node that already has the image pulls only those; the rest come
# from its cache. Separate layers also download in parallel, where one big
# layer is fetched and unpacked as a single stream. Each layer deletes its own
# downloads, so the split adds no size.
#
# Common dev-tool baseline for the agent's own use during a task (build
# tooling, archive handling, JSON munging, searching a checkout, editing) --
# so Claude Code doesn't discover a missing tool mid-task and try to apt-get
# install it itself (slow, and it may not know it's even allowed to). The
# community SWE AgentTemplate's system prompt lists exactly this toolset, and
# the opencode runtime image installs the same one, so one template runs on
# both. Keep the two Dockerfiles' tool lists in step.
RUN apt-get update \
  && apt-get install -y --no-install-recommends \
     ca-certificates curl git python3 python3-pip make build-essential \
     jq unzip zip less ripgrep \
     # util-linux provides `script`, which the Remote Control path uses to
     # give interactive `claude --remote-control` a real pty (see
     # claude-runner.ts).
     util-linux \
     # Headless browser so the agent can screenshot the UI it changes (e.g.
     # verifying a mobile-layout fix) instead of reasoning about geometry
     # blind. Debian's `chromium` package pulls in the exact matching shared
     # libraries (libnss3, libgbm1, libasound2, the X/GTK stack, ...), which
     # is why a Playwright/Puppeteer-downloaded Chromium failed at runtime
     # here -- those libs weren't present and the read-only rootfs + non-root
     # uid leave no way to add them mid-task. fonts-liberation gives it a
     # sane default font so rendered text isn't tofu. Drive it via the
     # `screenshot` helper below (it sets the flags the hardened Job needs).
     chromium fonts-liberation \
     # certutil: in egress mode the run adds the egress proxy's CA to
     # Chromium's NSS database ($HOME/.pki/nssdb), the only trust store
     # Chromium on Linux reads (@aktis/swe browserTrust.ts).
     libnss3-tools \
  # curl is kept at runtime -- the agent's tasks routinely need it (hitting
  # APIs, downloading assets) and network egress is already unrestricted for
  # this Job (docs/security.md), so purging it would only cost the agent a
  # working tool without adding any real containment. The layers below use it.
  && apt-get clean \
  && rm -rf /var/lib/apt/lists/*

# Go toolchain -- installed from the official tarball; arch is detected at
# build time. Its own tests, API listings and docs are not needed to build or
# test anything, only to work on Go itself.
ARG GO_VERSION=1.24.5
RUN curl -fsSL --retry 5 --retry-all-errors --retry-delay 2 \
     "https://go.dev/dl/go${GO_VERSION}.linux-$(dpkg --print-architecture).tar.gz" \
     -o /tmp/go.tar.gz \
  && tar -xzf /tmp/go.tar.gz -C /usr/local \
  && rm -rf /tmp/go.tar.gz /usr/local/go/test /usr/local/go/api /usr/local/go/doc

# AWS CLI v2 -- official installer. No credentials or ~/.aws config are baked
# in; the run pod gets them from its ServiceAccount (EKS Pod Identity / IRSA)
# where the deployment grants one. Its zip uses uname-style arch names.
ARG AWS_CLI_VERSION=2.31.0
RUN curl -fsSL --retry 5 --retry-all-errors --retry-delay 2 \
     "https://awscli.amazonaws.com/awscli-exe-linux-$(uname -m)-${AWS_CLI_VERSION}.zip" \
     -o /tmp/awscliv2.zip \
  && unzip -q /tmp/awscliv2.zip -d /tmp \
  && /tmp/aws/install -i /usr/local/aws-cli -b /usr/local/bin \
  && rm -rf /tmp/awscliv2.zip /tmp/aws

# GitHub CLI -- installed from the official release tarball for a hermetic build.
# curl retries transient network resets (common on flaky CI runners) instead
# of failing the whole build on a single dropped connection. Arch is
# detected at build time so this also builds correctly on amd64 runners/nodes.
ARG GH_VERSION=2.63.2
RUN curl -fsSL --retry 5 --retry-all-errors --retry-delay 2 \
     "https://github.com/cli/cli/releases/download/v${GH_VERSION}/gh_${GH_VERSION}_linux_$(dpkg --print-architecture).tar.gz" \
     -o /tmp/gh.tar.gz \
  && tar -xzf /tmp/gh.tar.gz -C /tmp \
  && rm -f /tmp/gh.tar.gz \
  && mv "/tmp/gh_${GH_VERSION}_linux_$(dpkg --print-architecture)/bin/gh" /usr/local/bin/gh \
  && rm -rf "/tmp/gh_${GH_VERSION}_linux_$(dpkg --print-architecture)"

# kubectl -- official release binary, checksum-verified. Pinned to the
# deployed EKS minor (kubectl supports +/-1 minor of skew). No kubeconfig is
# baked in: the agent builds one at runtime (e.g. `aws eks update-kubeconfig`)
# under $HOME, which is on the writable /tmp emptyDir.
ARG KUBECTL_VERSION=1.36.6
RUN curl -fsSL --retry 5 --retry-all-errors --retry-delay 2 \
     "https://dl.k8s.io/release/v${KUBECTL_VERSION}/bin/linux/$(dpkg --print-architecture)/kubectl" \
     -o /usr/local/bin/kubectl \
  && echo "$(curl -fsSL --retry 5 --retry-all-errors --retry-delay 2 \
     "https://dl.k8s.io/release/v${KUBECTL_VERSION}/bin/linux/$(dpkg --print-architecture)/kubectl.sha256")  /usr/local/bin/kubectl" \
     | sha256sum -c - \
  && chmod 755 /usr/local/bin/kubectl

# 2.1.280+ is required for claude-opus-5-5; the API rejects older CLIs with
# "does not support this model". 2.1.322 re-checked against claude-runner's
# contracts: stream-json system/init, assistant text+tool_use, result
# is_error/subtype/result (a new rate_limit_event type is ignored); the
# interactive transcript's bridgeSessionId + system/turn_duration; and
# `agents --json --all` entries' sessionId/cwd/kind/status.
ARG CLAUDE_CODE_VERSION=2.1.322
# Claude Code CLI, pinned (see the note above this Dockerfile's header).
RUN npm install -g "@anthropic-ai/claude-code@${CLAUDE_CODE_VERSION}" \
  && npm cache clean --force

WORKDIR /app
ENV NODE_ENV=production
ENV PATH="/usr/local/go/bin:$PATH"
ENV GOPATH="/tmp/go"

# Point the common browser-automation libraries at the system Chromium and stop
# them trying to download their own (which would fail on the read-only rootfs).
ENV CHROME_BIN=/usr/bin/chromium
ENV PUPPETEER_EXECUTABLE_PATH=/usr/bin/chromium
ENV PUPPETEER_SKIP_DOWNLOAD=true
ENV PLAYWRIGHT_SKIP_BROWSER_DOWNLOAD=1

# `screenshot <url> [out.png] [w] [h]` -- headless-Chromium capture helper that
# bakes in the flags this hardened Job requires (see the script header).
COPY --chmod=755 catalog/runtimes/claude-code/bin/screenshot /usr/local/bin/screenshot

COPY --from=build /repo/node_modules                        ./node_modules
COPY --from=build /repo/catalog/runtimes/claude-code/dist      ./dist
COPY --from=build /repo/catalog/runtimes/claude-code/package.json ./package.json

# The core-controller's hardened Job securityContext runs as uid 10001 with a
# read-only root filesystem + emptyDir at /tmp. All writable state (workspace,
# git credentials, Claude Code's own config dir) goes under
# /tmp.
USER node

ENTRYPOINT ["node", "dist/index.js"]
