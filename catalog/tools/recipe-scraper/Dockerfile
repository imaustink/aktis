# syntax=docker/dockerfile:1
#
# Build from the REPO ROOT (this tool depends on the shared
# @aktis/messaging workspace package):
#
#   docker build -f catalog/tools/recipe-scraper/Dockerfile -t recipe-scraper:latest .

# The browser below is installed by Playwright's own CLI at this version, and
# must be the build its npm package (package.json's exact "playwright" pin)
# drives; the build stage fails if the two drift apart.
ARG PLAYWRIGHT_VERSION=1.65.1

############################
# Build stage
############################
FROM node:22-bookworm-slim@sha256:c88745c2d38bc82ba20d2bdfdb18423b1d2b8968dbcfc6dbae140044ed14b31e AS build
ARG PLAYWRIGHT_VERSION
WORKDIR /repo

# Browsers already ship in the runtime image; don't download them here.
ENV PLAYWRIGHT_SKIP_BROWSER_DOWNLOAD=1

# Install across the whole workspace so the local @aktis/messaging
# package resolves without hitting the registry.
COPY package.json package-lock.json* ./
COPY framework/messaging/package.json framework/messaging/package.json
COPY catalog/tools/recipe-scraper/package.json catalog/tools/recipe-scraper/package.json
RUN --mount=type=cache,target=/root/.npm npm ci --no-audit --no-fund

COPY framework/messaging framework/messaging
COPY catalog/tools/recipe-scraper/tsconfig.json catalog/tools/recipe-scraper/tsconfig.json
COPY catalog/tools/recipe-scraper/src catalog/tools/recipe-scraper/src

RUN locked="$(node -p "require('./node_modules/playwright/package.json').version")" \
  && if [ "$locked" != "$PLAYWRIGHT_VERSION" ]; then \
       echo "playwright is $locked in package-lock.json but PLAYWRIGHT_VERSION is $PLAYWRIGHT_VERSION: bump them together" >&2; exit 1; \
     fi \
  && npm run build --workspace=@aktis/messaging \
  && npm run build --workspace=recipe-scraper \
  && npm prune --omit=dev \
  # Materialize the workspace package into a real directory (not the npm-created
  # symlink) so it survives being copied into the runtime stage below.
  && rm -rf node_modules/@aktis/messaging \
  && mkdir -p node_modules/@aktis/messaging \
  && cp -r framework/messaging/dist node_modules/@aktis/messaging/dist \
  && cp framework/messaging/package.json node_modules/@aktis/messaging/package.json

############################
# Runtime stage
############################
# The same node:22 base as every other Node image here (its layers are pulled
# once per node and shared), plus ONLY the browser this tool launches.
#
# Not mcr.microsoft.com/playwright: that image ships Chromium, Firefox and
# WebKit (~940 MB compressed) on Ubuntu, and the extractors only ever call
# `chromium.launch()` headless with no `channel`, which runs Playwright's
# chromium-headless-shell. `--only-shell` installs just that build, and
# `--with-deps` the Debian libraries it links against.
FROM node:22-bookworm-slim@sha256:c88745c2d38bc82ba20d2bdfdb18423b1d2b8968dbcfc6dbae140044ed14b31e AS runtime
ARG PLAYWRIGHT_VERSION
# Where both the install below and the runtime's `chromium.launch()` look. The
# default (~/.cache/ms-playwright) would be under the run's HOME, i.e. empty.
ENV PLAYWRIGHT_BROWSERS_PATH=/ms-playwright
RUN npx -y "playwright@${PLAYWRIGHT_VERSION}" install --with-deps --only-shell chromium \
  && chmod -R a+rX /ms-playwright \
  && rm -rf /root/.npm /var/lib/apt/lists/*

# yt-dlp + ffmpeg for audio extraction/transcription.
# yt-dlp must stay current: YouTube/TikTok et al. change constantly, so an old
# build breaks (e.g. "Sign in to confirm you're not a bot", TikTok's
# "Unexpected response from webpage request"). Defaults to the latest release;
# set YT_DLP_VERSION to a tag (e.g. 2026.10.26) to pin for reproducibility.
#
# We install the self-contained PyInstaller build, NOT the zipapp `yt-dlp`:
#   - the zipapp runs on the system Python, and this image has none (current
#     yt-dlp needs 3.11+ anyway);
#   - the standalone build bundles curl_cffi, which TikTok's extractor needs
#     for browser impersonation -- without it TikTok serves a challenge page.
# It's the *onedir* (.zip) variant on purpose: the onefile binary unpacks its
# shared libraries into /tmp at startup, which fails on the hardened runtime's
# noexec /tmp ("failed to map segment from shared object").
ARG YT_DLP_VERSION=latest
ARG TARGETARCH
RUN apt-get update \
  && apt-get install -y --no-install-recommends ffmpeg ca-certificates curl unzip \
  && case "$TARGETARCH" in \
       amd64) YT_DLP_ASSET="yt-dlp_linux" ;; \
       arm64) YT_DLP_ASSET="yt-dlp_linux_aarch64" ;; \
       *) echo "unsupported TARGETARCH '$TARGETARCH'" >&2; exit 1 ;; \
     esac \
  && if [ "$YT_DLP_VERSION" = "latest" ]; then \
       YT_DLP_URL="https://github.com/yt-dlp/yt-dlp/releases/latest/download/${YT_DLP_ASSET}.zip"; \
     else \
       YT_DLP_URL="https://github.com/yt-dlp/yt-dlp/releases/download/${YT_DLP_VERSION}/${YT_DLP_ASSET}.zip"; \
     fi \
  && curl -fsSL --retry 5 --retry-all-errors --retry-delay 2 "$YT_DLP_URL" -o /tmp/yt-dlp.zip \
  && mkdir -p /opt/yt-dlp \
  && unzip -q /tmp/yt-dlp.zip -d /opt/yt-dlp \
  && rm /tmp/yt-dlp.zip \
  && chmod -R a+rX /opt/yt-dlp \
  && chmod a+rx "/opt/yt-dlp/${YT_DLP_ASSET}" \
  && ln -s "/opt/yt-dlp/${YT_DLP_ASSET}" /usr/local/bin/yt-dlp \
  # Fail the build (not a user's job) if the binary can't run or lost impersonation.
  && yt-dlp --version \
  # (targets are listed even without curl_cffi, suffixed "(unavailable)").
  && yt-dlp --list-impersonate-targets | grep -i chrome | grep -qv unavailable \
  && apt-get purge -y curl unzip \
  && apt-get autoremove -y \
  && rm -rf /var/lib/apt/lists/*

WORKDIR /app
ENV NODE_ENV=production

COPY --from=build /repo/node_modules ./node_modules
COPY --from=build /repo/catalog/tools/recipe-scraper/dist ./dist
COPY --from=build /repo/catalog/tools/recipe-scraper/package.json ./package.json

# node:22-bookworm-slim ships an unprivileged 'node' user (uid 1000, the same
# uid the Playwright image's 'pwuser' had).
USER node

ENTRYPOINT ["node", "dist/index.js"]
