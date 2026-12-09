# syntax=docker/dockerfile:1
#
# Build from the REPO ROOT (this tool depends on the shared
# @aktis/messaging workspace package):
#
#   docker build -f catalog/tools/fastmail-send/Dockerfile -t fastmail-send:latest .
#
# For the local ferry cluster use the provider wrapper instead:
#
#   ./scripts/cluster/build-image.sh -t fastmail-send:latest -f catalog/tools/fastmail-send/Dockerfile .

############################
# Build stage
############################
FROM node:20-bookworm-slim AS build
WORKDIR /repo

# Install across the whole workspace so the local @aktis/messaging
# package resolves without hitting the registry.
COPY package.json package-lock.json* ./
COPY framework/messaging/package.json framework/messaging/package.json
COPY catalog/tools/fastmail-send/package.json catalog/tools/fastmail-send/package.json
RUN npm ci

COPY framework/messaging framework/messaging
COPY catalog/tools/fastmail-send/tsconfig.json catalog/tools/fastmail-send/tsconfig.json
COPY catalog/tools/fastmail-send/src catalog/tools/fastmail-send/src

RUN npm run build --workspace=@aktis/messaging \
  && npm run build --workspace=fastmail-send \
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
# No browser/CLI needed -- this tool only calls Fastmail's JMAP API over HTTPS.
FROM node:20-bookworm-slim AS runtime

RUN apt-get update \
  && apt-get install -y --no-install-recommends ca-certificates \
  && apt-get clean \
  && rm -rf /var/lib/apt/lists/*

WORKDIR /app
ENV NODE_ENV=production

COPY --from=build /repo/node_modules ./node_modules
COPY --from=build /repo/catalog/tools/fastmail-send/dist ./dist
COPY --from=build /repo/catalog/tools/fastmail-send/package.json ./package.json

# node:20-bookworm-slim ships an unprivileged 'node' user.
USER node

ENTRYPOINT ["node", "dist/index.js"]
