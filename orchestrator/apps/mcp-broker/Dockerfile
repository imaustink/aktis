# syntax=docker/dockerfile:1
#
# Build from the REPO ROOT (skaffold.yaml, .github/release-images.json and
# release.yml all use context "."):
#
#   docker build -f orchestrator/apps/mcp-broker/Dockerfile -t mcp-broker:latest .
#
# This is a SEPARATE image from the engines on purpose (ADR 0045 §3). The
# broker is the only process that links an MCP client and holds MCP sessions;
# the engines hold the deterministic agent loop and cluster RBAC. Keeping them
# in one pod would let a malformed or hostile MCP server reach the loop's
# process, secrets or identity — the containment this split exists to provide.

############################
# Build stage
############################
# Compiled on the build machine's own arch and cross-compiled to the target
# (no QEMU for a foreign-arch image); the cache mounts keep modules and
# compiled packages between builds.
FROM --platform=$BUILDPLATFORM golang:1.26-alpine@sha256:4d2cf55d41880773be5cf6ad35fbdd53d3555d44e476a7892594482eac973bbe AS build
ARG TARGETOS TARGETARCH
WORKDIR /src

COPY orchestrator/apps/mcp-broker/go.mod orchestrator/apps/mcp-broker/go.sum ./
RUN --mount=type=cache,target=/go/pkg/mod go mod download

COPY orchestrator/apps/mcp-broker/ ./
RUN --mount=type=cache,target=/go/pkg/mod --mount=type=cache,target=/root/.cache/go-build \
    CGO_ENABLED=0 GOOS=$TARGETOS GOARCH=$TARGETARCH \
    go build -trimpath -ldflags="-s -w" -o /out/mcp-broker .

############################
# Runtime stage
############################
# Static and shell-less. The chart pins runAsUser 10001 with a read-only root
# filesystem; the binary writes nothing to disk, so either uid works.
FROM gcr.io/distroless/static-debian12:nonroot@sha256:afa5c872c891853ca7fcf1f12c3edb23f7eeef36189728842dd51042ff57f7ab
COPY --from=build /out/mcp-broker /mcp-broker
USER 65532:65532
EXPOSE 8080
ENTRYPOINT ["/mcp-broker"]
