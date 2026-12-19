# syntax=docker/dockerfile:1

# Per-language local Tool (kind: local) executor sidecar (ADR 0013). ONE image per runtime,
# selected at build time via RUNTIME (node, python, go or shell). The executor
# logic is a single static Go binary copied into that runtime's base image
# (which supplies the language's toolchain: npm/pip/go/sh). bubblewrap
# provides the per-invocation sandbox (namespaces, read-only fs, cleared env).
#
# Build all four (from this directory):
#   docker build --build-arg RUNTIME=node   -t localtool-executor-node:latest   .
#   docker build --build-arg RUNTIME=python -t localtool-executor-python:latest .
#   docker build --build-arg RUNTIME=go     -t localtool-executor-go:latest     .
#   docker build --build-arg RUNTIME=shell  -t localtool-executor-shell:latest  .

ARG RUNTIME=shell

# Each runtime's base, pinned by digest like every other base in the repo
# (Dependabot moves the pins, .github/dependabot.yml), and named here rather
# than passed in as a build arg so the pin lives in one place. BuildKit builds
# and pulls only the stage RUNTIME selects.
#
# node is the same node:22-bookworm-slim, at the same digest, as every other
# Node image here (the tools, the runtimes, integration-gateway), so a node
# that runs any of them already has this base's layers.
FROM node:22-bookworm-slim@sha256:c88745c2d38bc82ba20d2bdfdb18423b1d2b8968dbcfc6dbae140044ed14b31e AS base-node
FROM python:3.12-slim-bookworm@sha256:632b142d1919e68b62ff253ce73cec78dc0ea7ae7809f096f50e36311ac3d0b2 AS base-python
FROM golang:1.24-bookworm@sha256:1a6d4452c65dea36aac2e2d606b01b4a029ec90cc1ae53890540ce6173ea77ac AS base-go
FROM debian:bookworm-slim@sha256:8fc23199a66929a35c183c2592c022cd5a99f07fd512fc0e1b9cee4b7329fe2c AS base-shell

FROM --platform=$BUILDPLATFORM golang:1.24-bookworm@sha256:1a6d4452c65dea36aac2e2d606b01b4a029ec90cc1ae53890540ce6173ea77ac AS build
ARG TARGETOS TARGETARCH
WORKDIR /src
COPY . .
RUN --mount=type=cache,target=/go/pkg/mod --mount=type=cache,target=/root/.cache/go-build \
    CGO_ENABLED=0 GOOS=$TARGETOS GOARCH=$TARGETARCH \
    go build -trimpath -ldflags="-s -w" -o /out/localtool-executor ./cmd/localtool-executor

FROM base-${RUNTIME} AS runtime
ARG RUNTIME
ENV LOCALTOOL_RUNTIME=${RUNTIME}
ENV LOCALTOOL_SOCKET_DIR=/run/localtool
ENV LOCALTOOL_CACHE_DIR=/var/cache/localtool
# bubblewrap: per-invocation sandbox. curl/jq/ca-certificates: for shell tools +
# TLS trust. Installed on every runtime image for uniformity (small footprint).
RUN apt-get update \
 && apt-get install -y --no-install-recommends bubblewrap ca-certificates curl jq \
 && rm -rf /var/lib/apt/lists/*
COPY --from=build /out/localtool-executor /usr/local/bin/localtool-executor
# Non-root, mirroring the orchestrator's hardened posture. The socket dir and
# cache dir are writable volumes provided by the Helm chart.
RUN useradd -u 10001 -m executor \
 && mkdir -p /run/localtool /var/cache/localtool \
 && chown -R 10001:10001 /run/localtool /var/cache/localtool
USER 10001
ENTRYPOINT ["/usr/local/bin/localtool-executor"]
