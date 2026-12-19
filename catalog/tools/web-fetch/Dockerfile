# syntax=docker/dockerfile:1
#
# Build from the REPO ROOT (this tool depends on the shared
# @aktis/messaging workspace package):
#
#   docker build -f catalog/tools/web-fetch/Dockerfile -t web-fetch:latest .

############################
# Build stage
############################
FROM node:22-bookworm-slim@sha256:c88745c2d38bc82ba20d2bdfdb18423b1d2b8968dbcfc6dbae140044ed14b31e AS build
WORKDIR /repo

# Install across the whole workspace so the local @aktis/messaging
# package resolves without hitting the registry.
COPY package.json package-lock.json* ./
COPY framework/messaging/package.json framework/messaging/package.json
COPY catalog/tools/web-fetch/package.json catalog/tools/web-fetch/package.json
RUN --mount=type=cache,target=/root/.npm npm ci --no-audit --no-fund

COPY framework/messaging framework/messaging
COPY catalog/tools/web-fetch/tsconfig.json catalog/tools/web-fetch/tsconfig.json
COPY catalog/tools/web-fetch/src catalog/tools/web-fetch/src

RUN npm run build --workspace=@aktis/messaging \
  && npm run build --workspace=web-fetch \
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
# No browser needed here -- this tool only does a plain HTTP GET + Readability
# extraction, never JS rendering (see README's known limitations).
FROM node:22-bookworm-slim@sha256:c88745c2d38bc82ba20d2bdfdb18423b1d2b8968dbcfc6dbae140044ed14b31e AS runtime

RUN apt-get update \
  && apt-get install -y --no-install-recommends ca-certificates \
  && apt-get clean \
  && rm -rf /var/lib/apt/lists/*

WORKDIR /app
ENV NODE_ENV=production

COPY --from=build /repo/node_modules ./node_modules
COPY --from=build /repo/catalog/tools/web-fetch/dist ./dist
COPY --from=build /repo/catalog/tools/web-fetch/package.json ./package.json

# node:22-bookworm-slim ships an unprivileged 'node' user.
USER node

ENTRYPOINT ["node", "dist/index.js"]
