# 0063. integration-gateway and connection-broker move to Go; indexes carry a version

Date: 2026-12-02

## Status

Proposed. Reverses [0056](0056-agent-orchestrator-in-go.md) §4 for the two
orchestrator services it kept in TypeScript, and finishes what
[0059](0059-corpus-sync-in-go.md) started for the broker.

## Context

After 0056 and 0059, every orchestrator service was Go except two:

- **integration-gateway** (~24k lines with tests): webhook relay, identity
  linking, the Claude credential flows and the Connections page. Since
  [0057](0057-event-runs-on-temporal.md) it also runs a **TypeScript Temporal
  worker**: `eventRun`, `heldRunEvent`, `runQueue`, `conflictSweep`,
  `claudeCredentialRefresh` and `claudeCredentialSweep`. The software factory
  ([0055](0055-factory-coordination.md), [0061](0061-phased-factory-work.md),
  [0062](0062-factory-waits-for-checks.md)) keeps adding to these workflows.
- **connection-broker** (~11k lines with tests): the Confluence, Slack, Drive
  and JazzHR drivers, and PDF, HTML and Office extraction.

0056 kept the gateway in TypeScript for its OAuth flows and `node-pty`. Go
has mature OAuth, OIDC and JOSE libraries, and `creack/pty` does what
`node-pty` does. 0059 named the cost of two Temporal SDKs (two replay
harnesses, `patched()` against `GetVersion`, a workflow bundling step, a
native core that pins the image to glibc) and removed it from the broker. The
gateway still pays it, with more workflows than the broker had.

0056 and 0059 kept the broker in TypeScript because Go has nothing as good as
pdf.js for PDF text. That is still true of pure-Go libraries. Poppler's
`pdftotext` is close to pdf.js in quality and ships as a standalone binary.

Changing the extractor changes the text that gets indexed. Today a full pass
re-fetches and re-extracts every resource, and point ids are content hashes,
so changed text is re-embedded at the next full pass. Some changes that
should re-index don't change any hash: a new embedding model, or a new
payload layout. And nothing triggers a pass when the indexer changes; the
next `reconcileInterval` does.

## Decision

### 1. integration-gateway is a Go binary in the engine module

`cmd/integration-gateway`, with packages under `internal/integrationgw/`,
image `Dockerfile.integration-gateway`. It is a drop-in replacement: same
Service, port, routes, bodies, status codes, environment variables, Redis key
spaces, assertion headers, and Secret names, keys and field encryption, so
stored links and Claude credentials keep working. GitHub App authentication
(`framework/github-app-auth`) gets a Go counterpart in `internal/githubapp`;
the TypeScript package stays for the agents that use it. Sender assertions
reuse `internal/rbac`.

The `claude setup-token` and login flows still drive the pinned Claude Code
CLI through a PTY, now `creack/pty`. The image keeps Node only to run that
CLI.

The run workflows move to the Go SDK with the same workflow types, ids, task
queue, signals and payloads. **No migration**: there is no beta deployment,
so in-flight TypeScript executions are not replayed or drained. The
pre-Temporal Redis drain (0057 "Migration": `legacy-drain`, the in-flight,
deferred-event and label stores) is deleted rather than ported.

`@aktis/event-triggers` loses its last user and is deleted.

### 2. connection-broker is a Go binary in the engine module

`cmd/connection-broker`, packages under `internal/broker/`, image
`Dockerfile.connection-broker`. Same routes, bodies, auth, webhooks and
Temporal client calls. The names 0059 §4 shared across two languages are now
one Go declaration in `internal/corpussync`.

- **PDF**: `pdftotext` (poppler-utils) as a subprocess, with a timeout, a
  size cap and no shell. The broker image is Debian slim with poppler instead
  of distroless.
- **HTML**: `golang.org/x/net/html`. **OOXML**: `archive/zip` and
  `encoding/xml`.

The e2e specs that imported the broker's TypeScript drivers drive the Go code
through `e2e/support/go-test.ts`, as 0056 did.

### 3. Indexed points carry an index version, and a change re-indexes

- Each extractor declares a version (`pdftotext/1`, `ooxml-docx/1`, `confluence-storage/1`, ...; in
  `internal/broker/extract`). The
  broker returns it on every fetch as `extraction`.
- `corpus-sync` declares an indexer version (`corpussync.IndexerVersion`,
  `indexer/1`) that covers the chunker and the payload layout, and folds in
  the configured embedding model (`EMBEDDING_MODEL`), so changing the model
  by configuration re-indexes too: `indexer/1@text-embedding-3-small`. A
  point's `indexVersion` adds the document's extraction version when it has
  one (`indexer/1@text-embedding-3-small+pdftotext/1`). It is stored as a
  payload field beside the descriptor, which the retrieval side never reads.
- `Reconcile` treats a point whose `indexVersion` differs from the current
  one as changed. It is re-embedded and upserted under the same id, so a
  version bump re-indexes even when the text is identical. Points written
  before this have no version and re-index once.
- A full pass records the version it ran under (indexer and model, not the
  per-document extraction) in the Corpus's `status.indexVersion`. The
  once-a-minute ensure loop in `corpus-sync` compares it with its own and,
  when they differ, sends the Corpus's loop a `recheck` signal, once per
  worker process. The loop re-reads the Corpus and, finding it stale, moves
  its next full pass forward, so a release that changes the indexer
  re-indexes within a minute of rollout instead of at the next interval.
  The decision is the loop's, not the ensure loop's, because only the loop
  knows whether a pass is already running: it forces at most one full pass
  per version (carried across continue-as-new), so a forced pass that fails
  or cannot read every resource is not retried at once against a source
  that is down; the interval's passes finish the job.

Bumping a version constant is the whole procedure for "this change needs a
re-index". For the indexer version and the embedding model, that re-index
starts within a minute of rollout. An extractor version lives only on the
points, not in `status.indexVersion`, so bumping one re-embeds the affected
documents at each Corpus's next scheduled full pass (`reconcileInterval`),
not promptly.

## Consequences

- **The orchestrator is one language.** Every service and every Temporal
  workflow is Go, with one replay and versioning convention. TypeScript
  remains in `framework/` (the agent SDK and wire contract), the catalog
  agents and tools, and the e2e suite, which stays the black-box
  compatibility check for both swaps.
- **The first rollout re-indexes every PDF**, because `pdftotext` and pdf.js
  produce different text. With §3 it happens on rollout. It costs one
  embedding call per changed chunk.
- **PDF quality is close but not identical.** Layout-heavy PDFs may chunk
  differently. A regression would show up in retrieval, not in a test.
- **The broker image carries poppler** (GPL, a separate binary we call; not
  linked).
- **Workflow types and ids stay the same names**, but nothing replays across
  the swap. A deployment running the TypeScript gateway at upgrade time loses
  its in-flight runs. Acceptable only because no such deployment exists
  outside our control.

## Alternatives

- **Keep a small TypeScript extractor for PDFs only.** Same bytes and no
  re-index, but Node stays in the broker and the broker stays two languages.
- **A pure-Go PDF library.** No external binary, but noticeably worse text on
  real documents.
- **MuPDF through cgo.** Good text, but cgo, and an AGPL license.
- **Re-index by hand** (delete the collection, or a `syncNow` per Corpus)
  when the indexer changes. Easy to forget, and it does nothing about a stale
  model or payload whose text hash didn't change.
