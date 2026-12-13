# Message Passing

How a tool-call container communicates with its parent orchestrator. Each
container is one ephemeral tool call: some input goes in, a stream of
structured events comes out.

The protocol is implemented **once**, as the shared
[@aktis/messaging](../framework/messaging/) workspace package (`Sink`,
`JobEmitter`, `StdoutSink`/`FileSink`/`CallbackSink`, `EventSchema`). Any tool
depends on it rather than reimplementing the protocol; `recipe-scraper`
([catalog/tools/recipe-scraper/src/messaging/index.ts](../catalog/tools/recipe-scraper/src/messaging/index.ts))
is the reference example of the thin, tool-specific wiring layer on top (its
own result type, `Stage`/`ErrorCode` vocabulary, and stronger secret-redacting
`sanitize` function).

## Why not just stdout?

The original contract wrote a single JSON envelope to stdout. That works for a
one-shot local run but is fragile as a real message channel:

- Subprocesses (Playwright, yt-dlp, ffmpeg) or stray runtime warnings can
  interleave bytes into stdout and corrupt the JSON.
- No progress/streaming for long jobs (video download → transcription).
- No durability, correlation, cancellation, or backchannel.
- Binary/large payloads can't ride a text channel.

The design demotes **stdout/stderr to logs** and moves the result onto a
transport-agnostic **event stream**.


## Event protocol

Every message is a small, self-describing JSON object validated by
`EventSchema` ([framework/messaging/src/event.ts](../framework/messaging/src/event.ts)). A single job emits an ordered
stream:

```
accepted → progress* → warning* → (succeeded | failed)
```

Common fields on every event:

| Field    | Meaning                                             |
| -------- | --------------------------------------------------- |
| `job_id` | Correlation id shared by every event of one call.   |
| `seq`    | Monotonic per-job sequence number (ordering/dedupe).|
| `ts`     | ISO 8601 emission timestamp.                        |
| `type`   | Discriminator (`accepted`/`progress`/…).            |

Event-specific payloads:

- **accepted** — `{ url }`
- **progress** — `{ stage, pct?, message? }`
- **warning** — `{ message }`
- **succeeded** — `{ result, artifacts? }`, where `artifacts` are `ArtifactRef`s
  (large/binary payloads are referenced, never inlined)
- **failed** — `{ code, message }`

At the library level, `stage`, `code`, and `result` are intentionally generic
(plain strings / `unknown`) — each tool defines its own vocabulary and result
shape and narrows them with TypeScript generics on `JobEmitter<TResult, TStage,
TCode>`. `recipe-scraper`'s vocabulary, for example ([schema.ts](../catalog/tools/recipe-scraper/src/schema.ts)):

- `stage ∈ classify|extract|transcribe|format`
- `code ∈ usage|blocked_url|extraction|formatting|general` (mirrors its process
  exit codes so the parent can branch on failure class regardless of
  transport):

| exit | code          | meaning                    |
| ---- | ------------- | -------------------------- |
| 2    | `usage`       | bad invocation             |
| 3    | `blocked_url` | SSRF/scheme guard rejected |
| 4    | `extraction`  | extractor failed           |
| 5    | `formatting`  | LLM formatting failed      |
| 1    | `general`     | unexpected error           |

The terminal `succeeded`/`failed` event is authoritative; the exit code is a
backstop.

## Transports (sinks)

Selected with `AKTIS_TRANSPORT`. All implement the same `Sink` interface, so
the same container code runs everywhere.

| `AKTIS_TRANSPORT`  | Sink           | Framing                        | Use case                          |
| ------------------ | -------------- | ------------------------------ | --------------------------------- |
| `stdout` (default) | `StdoutSink`   | final recipe envelope only     | legacy/back-compat, local dev     |
| `events`           | `StdoutSink`   | NDJSON (one event per line)    | local dev with full stream        |
| `file`             | `FileSink`     | NDJSON appended to a file      | mounted volume, durable, no broker|
| `callback`         | `CallbackSink` | one HTTP POST per event        | in-cluster runs, async notification |
| (in-process)       | `MemorySink`   | none: events kept in memory    | tests, embedding a tool           |

In a cluster, core-controller always sets `callback`: the engine's gateway
turns each signed POST into a signal to the workflow that launched the run
([ADR 0064](adr/0064-remove-nats-and-redis.md)). There is no broker.

## Running without infrastructure

Both halves of the framework run with no broker and no cluster:

- **A tool:** give its `JobEmitter` a `MemorySink`. Every event is still
  JSON round-tripped and validated against the wire schema, so a stream that
  works in memory works on the wire.
- **An agent:** `startLocalAgent(handler, { goal, config, onAsk, tools })`
  from `@aktis/agent-runtime` runs a handler to completion against an
  in-process peer that plays the orchestrator's part. It answers `ready` with
  `config` and the goal, acknowledges replies, answers `session.ask()` through
  `onAsk`, and serves `session.callTool()` from `tools`. For finer control,
  `createInProcessChannel()` returns the channel to hand `runAgent` and a
  `peer` to drive it from.

```ts
import { startLocalAgent } from "@aktis/agent-runtime";

const { outcome } = startLocalAgent(myAgent, {
  goal: "Summarize the open issues",
  config: { readOnly: true, params: { repo: "acme/widgets" } },
  onAsk: (question) => prompt(question),
  tools: { "web-search": async (input) => search(JSON.parse(input).q) },
});
console.log(await outcome); // { status: "replied", message, result }
```

The same handler runs unchanged in a cluster, where `runAgent()` reads its
bootstrap values from the environment and talks to its workflow over HTTP
(see [Agents in a cluster](#agents-in-a-cluster)).

## Agents in a cluster

A pod agent's conversation with its workflow is two-way. It rides the run's
callback URL and secret, named for agents `AKTIS_CALLBACK_URL`
(`<base>/callback/<workflowId>/<runId>`) and `AKTIS_CALLBACK_SECRET`, with the
run id in `AKTIS_RUN_ID`. That and telemetry (`OTEL_EXPORTER_OTLP_ENDPOINT`,
`TRACEPARENT`) is all the pod's env carries (runtime contract v2,
ADR 0065 §3). `HttpChannel` in
[`@aktis/agent-runtime`](../framework/agent-runtime/src/channel.ts) is the
runtime's side; the engine gateway's
[agentchannel.go](../orchestrator/engines/temporal/internal/gateway/agentchannel.go)
is the other ([ADR 0064](adr/0064-remove-nats-and-redis.md) §3).
`AKTIS_CALLBACK_SECRET` is a key for this run alone, derived by the engine
from its master key and the workflow and run IDs in the URL; the gateway
verifies each request with the key of the run its path names
([security.md](security.md)).

- **Up:** `POST <callbackUrl>/up`, the agent message as the body, signed
  `x-signature: sha256=<hmac>` like a tool event. The gateway validates it and
  signals the workflow; a 2xx means Temporal has the message. A network
  error, 429 or 5xx (a gateway pod rolling) is retried with back-off for up to
  two minutes before the post fails, so a rollout delays a message rather than
  failing the run. For a `reply` or `failed`, that 2xx is the `reply_ack`, so
  the runtime re-sends a concluding message until it gets one
  (`AGENT_REPLY_ACK_RETRY_MS`, up to `AGENT_REPLY_ACK_TIMEOUT_MS`).
- **Down:** a long poll, `POST <callbackUrl>/down` with the signed body
  `{"after": <highest down seq received>}`. The gateway answers with the
  workflow's newer outbox messages as soon as there are any, or an empty list
  after about 25 s. The answer is signed the same way (`x-signature` over its
  exact body), because it carries the run's `config` and with it the write
  gate (`readOnly`, `identityMode`): the runtime ignores an unsigned or
  mis-signed answer, and any message addressed to another run. Failed polls
  back off from 1 s to 10 s.
- **410** from either means the workflow is gone. The run is over, and the
  runtime treats it as a `cancel`.

The workflow de-duplicates every up-message by `seq`, so a retry after a lost
response is harmless.

**Start-up.** The agent's first up-message is `ready` with
`contractVersion: 2`. The workflow answers with one `config` (system prompt,
model, tools, skills, output schema, limits, `params`, `readOnly`, `outcome`,
`identityMode`, `captureContent`) and then the goal as the first `prompt`. The
runtime waits for both before it calls the handler, and exposes them on the
session; a later `config` is ignored. A cancel before then ends the run
quietly.

**Tools over MCP.** `startToolServer(session)` serves `session.tools` as an
MCP server (Streamable HTTP on `127.0.0.1`, random port) backed by
`session.callTool`, so an MCP-speaking CLI can call the run's tools through
the `tool_call`/`tool_result` pair.

## HTTP callback security

`CallbackSink` is an outbound request from a hardened container, so it is
constrained:

- The URL comes **only from the trusted parent** (`AKTIS_CALLBACK_URL`), never
  from scraped content — a content-derived URL would be an SSRF/exfil vector.
- Only `http`/`https` is allowed, and the host is checked against
  `AKTIS_CALLBACK_ALLOWED_HOSTS`. This allowlist is **deliberately distinct**
  from the SSRF url-guard: a callback legitimately targets a private/cluster
  address owned by the parent.
- With `AKTIS_CALLBACK_SECRET` set, bodies are HMAC-SHA256 signed
  (`X-Signature: sha256=…`) so the parent can verify authenticity.
- Every request carries `Idempotency-Key: <job_id>:<seq>` so at-least-once
  retries are safe to dedupe.
- Delivery retries with exponential backoff up to `AKTIS_CALLBACK_MAX_RETRIES`.

Free-text `message` fields are redacted/clipped ([src/security/redact.ts](../catalog/tools/recipe-scraper/src/security/redact.ts))
since they may echo untrusted extracted content.

## Configuration

| Env var                         | Default                      | Purpose                             |
| ------------------------------- | ---------------------------- | ----------------------------------- |
| `AKTIS_TRANSPORT`               | `stdout`                     | transport selection                 |
| `AKTIS_JOB_ID`                  | random UUID                  | correlation id                      |
| `AKTIS_EVENTS_PATH`             | `/tmp/recipe-events.ndjson`  | `file` transport target             |
| `AKTIS_CALLBACK_URL`            | —                            | `callback` endpoint (required)      |
| `AKTIS_CALLBACK_SECRET`         | —                            | HMAC signing secret (optional)      |
| `AKTIS_CALLBACK_ALLOWED_HOSTS`  | — (empty = no allowlist)     | comma-separated host allowlist      |
| `AKTIS_CALLBACK_MAX_RETRIES`    | `3`                          | delivery attempts per event         |

## Sequence

![The parent launches recipe-scraper; url guard, classify, extract and format each emit events (accepted, progress, warnings, succeeded) to the parent, and a blocked URL, failed extraction or failed formatting ends with failed and exit 3, 4 or 5](diagrams/tool-run-light.svg#gh-light-mode-only)
![The parent launches recipe-scraper; url guard, classify, extract and format each emit events (accepted, progress, warnings, succeeded) to the parent, and a blocked URL, failed extraction or failed formatting ends with failed and exit 3, 4 or 5](diagrams/tool-run-dark.svg#gh-dark-mode-only)

## Roadmap

- **Artifact object store** (MinIO/S3): upload large/binary payloads and emit
  `ArtifactRef { uri, sha256, bytes, content_type }`; prefer parent-minted
  pre-signed PUT URLs (least privilege).
- **Local dev compose** (MinIO) and a parent consumer reference.
