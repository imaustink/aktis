# syntax=docker/dockerfile:1
# fake-openai: the OpenAI API stand-in for the e2e suite (e2e/README.md).
# Built from this directory: ./scripts/cluster/build-image.sh -t fake-openai:e2e e2e/fakes/openai
FROM node:22-bookworm-slim@sha256:c88745c2d38bc82ba20d2bdfdb18423b1d2b8968dbcfc6dbae140044ed14b31e

WORKDIR /srv
COPY package.json package-lock.json ./
# onnxruntime-node ships binaries for every OS; keep this platform's only.
# onnxruntime-web (140 MB) is transformers.js's browser backend; under Node it
# loads onnxruntime-node and never touches it.
RUN --mount=type=cache,target=/root/.npm npm ci --omit=dev --no-audit --no-fund \
 && arch="$(node -p process.arch)" \
 && find node_modules/onnxruntime-node/bin -mindepth 2 -maxdepth 2 -type d ! -name linux -exec rm -rf {} + \
 && find node_modules/onnxruntime-node/bin -mindepth 3 -maxdepth 3 -type d ! -name "$arch" -exec rm -rf {} + \
 && rm -rf node_modules/onnxruntime-web

COPY *.mjs ./
# Bake the embedding model in: the running fake never touches the network.
RUN node bake-model.mjs

USER node
ENV FAKE_OPENAI_MODE=replay PORT=8080
EXPOSE 8080
CMD ["node", "server.mjs"]
