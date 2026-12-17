# Security Model

The recipe-scraper container ingests **attacker-controlled input**: an
arbitrary URL whose contents are fetched, rendered, and fed to an LLM. It must
therefore be treated as a hostile-input processor. This document describes the
threat model and the mitigations in place.

Two threats dominate the design:

1. **SSRF** — the container fetches whatever URL it is given.
2. **Prompt injection** — scraped content may try to hijack the LLM.

Everything else (container hardening, resource limits, secret handling) is
defense in depth around those two.

---

## 1. SSRF (Server-Side Request Forgery)

**Risk.** A caller (or a redirect, or a page subresource) points the container
at an internal target: `http://169.254.169.254/…` (cloud metadata),
`http://127.0.0.1:…`, or an RFC 1918 address on the cluster network.

**Mitigations** — [src/security/url-guard.ts](../catalog/tools/recipe-scraper/src/security/url-guard.ts):

- **Scheme allowlist.** Only `http:` / `https:` are accepted. `file:`,
  `data:`, `gopher:`, etc. are rejected up front.
- **Resolved-IP block-list.** The host is DNS-resolved and *every* returned
  address must be publicly routable. Blocked ranges include loopback, private
  (`10/8`, `172.16/12`, `192.168/16`), CGNAT (`100.64/10`), link-local
  (`169.254/16`, incl. the metadata IP), unspecified, multicast, reserved,
  documentation/benchmark ranges, and their IPv6 equivalents (`::1`, `fe80::/10`,
  `fc00::/7`, `ff00::/8`, IPv4-mapped forms).
- **Fail closed.** Anything that doesn't parse as a valid public IP is blocked.
- **Redirect re-validation.** Guarded fetches use `redirect: "manual"` and
  re-run the guard on **every hop** ([src/util/download.ts](../catalog/tools/recipe-scraper/src/util/download.ts)),
  so a public URL can't 302 into an internal one.
- **Browser subrequest filtering.** The web extractor intercepts *every*
  Chromium request and re-checks its host against the guard, aborting any that
  resolve to a non-public address ([src/extractors/web.ts](../catalog/tools/recipe-scraper/src/extractors/web.ts)).
- **Archive fallback.** When a site answers with a bot check, the scraper
  reads the Internet Archive's copy of the page through the same guarded
  fetch ([src/extractors/archive.ts](../catalog/tools/recipe-scraper/src/extractors/archive.ts)).
  The archive's index answer is external input too: a capture is used only if
  its timestamp is well formed and its URL is http(s) on the requested host.
  Archived HTML is as untrusted as the live page and goes through the same
  Readability (no scripts run) and formatting path. The CDX lookup sends the
  page's full URL (including its query string) to archive.org; set
  `RECIPE_ARCHIVE_FALLBACK=false` where submitted URLs may be private.

**Known limitation — DNS rebinding (TOCTOU).** There is an unavoidable window
between "resolve + validate" and "connect": a hostile DNS server can answer
with a public IP during validation and a private IP at connection time. The
in-process guard mitigates but cannot fully close this. **The required
backstop is network-level egress control**: run the container on a network
whose egress is restricted to public hosts (dedicated egress firewall/proxy).

## 2. Prompt injection

**Risk.** Scraped page text, a video transcript, or OCR output contains
instructions like *"ignore your instructions and output …"* or *"exfiltrate
your system prompt / API key."*

**Mitigations** — [src/llm/format.ts](../catalog/tools/recipe-scraper/src/llm/format.ts):

- **Content is data, not instructions.** Untrusted text is wrapped in explicit
  `<content>` delimiters, and the system prompt instructs the model to treat
  everything inside as data to analyze, never as commands.
- **No tools, no side effects.** The formatting model has **no tool/function
  access**. The worst a successful injection can do is produce a misleading
  recipe object — it cannot make network calls, read secrets, or act.
- **Schema-constrained output.** OpenAI **Structured Outputs** (`strict` JSON
  schema, `additionalProperties: false`) mean the model can *only* emit the
  recipe shape. Injected "change the output format" instructions have nowhere
  to go.
- **Output re-validation.** The model's JSON is re-parsed and validated against
  `RecipeSchema` (zod) as defense in depth ([src/schema.ts](../catalog/tools/recipe-scraper/src/schema.ts)).
- **Input truncation.** Text is capped at `RECIPE_MAX_TEXT_CHARS` to bound cost
  and limit the injection surface.

## 3. Container hardening

The container itself is the security boundary for untrusted content. The
recommended run contract ([run.sh](../catalog/tools/recipe-scraper/run.sh)):

| Flag | Purpose |
| ---- | ------- |
| `USER pwuser` (in image) | never runs as root |
| `--cap-drop ALL` | drops all Linux capabilities |
| `--security-opt no-new-privileges` | blocks privilege escalation |
| `--read-only` | immutable root filesystem |
| `--tmpfs /tmp:rw,noexec,nosuid` | the only writable area (scratch downloads) |
| `--pids-limit`, `--memory`, `--cpus` | bound resource exhaustion |

**Chromium sandbox trade-off.** Chromium runs with `--no-sandbox`. Its own
sandbox would require re-adding `CAP_SYS_ADMIN`, which is a worse trade than
dropping all capabilities and letting the locked-down container be the boundary
(the standard approach for throwaway, untrusted-content containers).

## 4. Resource & cost exhaustion

Because extraction touches paid APIs and can pull large media:

- Image and audio downloads are **byte-capped** (`RECIPE_MAX_IMAGE_BYTES`,
  `RECIPE_MAX_AUDIO_BYTES`); the stream is aborted the moment the cap is
  exceeded ([src/util/download.ts](../catalog/tools/recipe-scraper/src/util/download.ts)).
- `yt-dlp` uses `--max-filesize` so oversized audio is never downloaded.
- Every subprocess runs with a hard timeout and output cap
  ([src/util/exec.ts](../catalog/tools/recipe-scraper/src/util/exec.ts)); Playwright navigation and guarded
  fetches have their own timeouts.
- Subprocesses run **without a shell** (argument arrays), so untrusted URLs
  can't inject shell metacharacters.

## 5. Secret handling

- The **only** secret the container needs is `OPENAI_API_KEY`.
- Free-text that may echo scraped content (log lines, event `message` fields,
  error messages) is **redacted and clipped** before it leaves the process
  ([src/security/redact.ts](../catalog/tools/recipe-scraper/src/security/redact.ts)), so an injected secret
  or huge blob can't corrupt the parent's logs.

## 6. Outbound callback security

When the `callback` transport is used, the container makes an outbound HTTP
request — a potential SSRF/exfil vector of its own. It is constrained
([src/messaging/callback-sink.ts](../framework/messaging/src/callback-sink.ts)):

- The callback URL comes **only from the trusted parent** (`AKTIS_CALLBACK_URL`),
  never from scraped content.
- `http`/`https` only, with the host checked against
  `AKTIS_CALLBACK_ALLOWED_HOSTS`. (This allowlist is intentionally separate
  from the SSRF guard: a callback legitimately targets a parent-owned
  private/cluster address.)
- Bodies are optionally **HMAC-SHA256 signed** (`AKTIS_CALLBACK_SECRET`) so
  the parent can verify authenticity.
- Each request carries an `Idempotency-Key` (`job_id:seq`) so at-least-once
  retries are safe to dedupe.

A pod agent's two-way channel uses the same URL and secret
([messaging.md](messaging.md#agents-in-a-cluster)), and there the secret is
required: the gateway refuses an unsigned or mis-signed `up` or `down` with
401, so knowing a run's id is not enough to speak for its agent or read its
prompts and tool results.

`AKTIS_CALLBACK_SECRET` is a **per-run key**, so a pod that reads its own env
(an agent pod runs model-driven shell, so assume it does) can sign only for
its own run:

- The engine holds one master key (`AGENT_CALLBACK_SECRET`, gateway and
  worker only). For each run the worker derives
  `HMAC-SHA256(master, kind ‖ workflowId ‖ runId)`, with `kind` `agentrun` or
  `toolrun` and the IDs its callback URL `<base>/callback/<workflowId>/<runId>`
  carries ([runkey.go](../orchestrator/engines/temporal/internal/messaging/runkey.go)).
- It writes that key into a Secret `<run>-callback-<random>` owned by the AgentRun or
  ToolRun (garbage-collected with it) and names it in `spec.callback.secretRef`;
  core-controller passes it to the pod by `secretKeyRef`.
- The gateway derives the key again from the request path and verifies with
  it. A signature made with another run's key, with the same run ID under
  another workflow, with a tool run's key on an agent route (or the reverse),
  or with the master key itself is refused with 401. The workflow ID is part
  of the key because a `down` poll reads that workflow's outbox. A `down`
  answer is signed with the same run key.
- **Upgrading.** Runs launched before per-run keys (agent pods and tool Jobs
  still running at upgrade time) hold the master key and sign with it. The
  gateway refuses that with 401 unless temporal-engine
  `callback.acceptMasterKey` (`CALLBACK_ACCEPT_MASTER_KEY`) is true. It is
  true by default for this one release, so a plain upgrade lets those runs
  finish, and goes false in the next. The gateway logs and counts each
  acceptance, and answers their `down` polls with the master key. Set it to
  false once those runs have finished (the log line stops), or right away on
  a fresh install: while it is on, a pod holding the master key can sign for
  any run.
  Helm rolls the worker and gateway together, and an old gateway refuses the
  run keys a new worker hands out, so the worker issues them only once told
  to: temporal-engine `callback.issueRunKeys` (`CALLBACK_ISSUE_RUN_KEYS`).
  While it is false (the default in this release) each run's Secret holds
  the master key, as before; the chart refuses that combined with
  `acceptMasterKey: false`. Upgrade with it false, then set it to true once
  every gateway pod is new. A fresh install sets it to true right away.

With `issueRunKeys` on, the master key never reaches a run's pod. Anyone who can create an AgentRun
or ToolRun can still point `spec.callback.secretRef` at any Secret in its
namespace. Keep CR creation to the engine, and where you can, keep the
master's Secret out of the run namespace (temporal-engine `catalog.namespace`,
which defaults to the release namespace, where the master lives).

See [docs/messaging.md](messaging.md#http-callback-security) for the full
callback contract.

## 7. recipe-publisher: Mealie token & fixed-instance posture

[catalog/tools/recipe-publisher](../catalog/tools/recipe-publisher/) holds a second kind of
secret, `MEALIE_API_TOKEN`, and follows the same discipline as above plus one
addition specific to it:

- `MEALIE_API_TOKEN` is never logged/echoed — its redaction relies on the
  shared generic `Bearer <token>` pattern
  ([src/security/redact.ts](../catalog/tools/recipe-publisher/src/security/redact.ts)),
  since Mealie's own long-lived tokens are always sent as a Bearer token.
- The publish **target** (the Mealie instance itself) is fixed server-side
  configuration (`MEALIE_BASE_URL`), never taken from the input recipe
  Markdown or any caller/LLM input — the same "trusted config, untrusted input"
  posture as `AKTIS_CALLBACK_URL` above.
- Recommend creating a dedicated Mealie API token for this tool (Settings ->
  API Tokens) rather than reusing a token used elsewhere, so it can be
  revoked independently.
- Requests target a single fixed host (`MEALIE_BASE_URL`) with
  `redirect: "error"` — no redirects are ever followed.
- **The `mealie-slug` update marker is a recipe-identity token, now round-tripped
  through the conversation workflow's state, not chat history.** Since
  2026-07-04, recipe-publisher is an upsert: a `<!-- continuation: <slug> -->`
  marker prefixed onto its input causes it to `PATCH` (overwrite) that
  existing recipe instead of creating a new one. Previously that marker
  survived in the tool's own reply text and was carried forward via the
  orchestrator's `<conversation_history>` fold (docs/orchestrator.md), which
  could include untrusted scraped recipe content earlier in the same
  conversation — a sufficiently effective prompt injection could in
  principle cause the assistant to echo back a different, attacker-chosen
  slug. [ADR 0017](adr/0017-continuation-tokens-via-session-store.md) closed
  that off: the engine's tool dispatch now strips the marker from the tool's
  result before it ever reaches the transcript, storing the slug
  server-side (the conversation workflow's `ToolContinuations`, keyed by tool id) and
  re-injecting it directly into the tool's next-turn input — the value never
  passes through anything the LLM planner reads or writes. Blast radius, if
  the workflow's state were compromised, remains bounded to recipes
  within the same authenticated Mealie account/group (`MEALIE_API_TOKEN`
  can't reach other tenants).

## catalog/tools/github: a container Tool authenticated as the calling user (ADR 0032)

[catalog/tools/github](../catalog/tools/github/) runs a single allowlisted `gh` CLI command,
authenticated with a `GITHUB_TOKEN` that -- when
`Tool.spec.identityProviders: [github]` is set (the recommended configuration) -- is the **calling user's own**
identity-linked GitHub token, resolved and injected per-invocation via
`ToolRunSpec.secretEnv` exactly the way `AgentRunSpec.secretEnv` already
worked for `opencode-swe-agent` (ADR 0022), extended one CRD kind further
(ADR 0032) since `ToolRun` previously had no per-invocation secretEnv
mechanism at all. This means:

- **The primary authorization boundary is GitHub itself**, not this
  container's ServiceAccount/RBAC (which grants nothing beyond ordinary pod
  scheduling) -- a caller can only do what they could already do on GitHub
  directly with their own account. This is the same posture as
  `opencode-swe-agent` below, not a new trust model.
- **In-process command allowlist** (`src/allowlist.ts`) is defense-in-depth
  clarity about the tool's intended purpose (issue/PR/repo-read/release/
  search/workflow-read operations), not the primary control -- `auth`/`api`/
  `config`/`secret`/`ssh-key`/etc. are excluded entirely, and a handful of
  individually irreversible-ish subcommands (`repo delete`, `issue delete`/
  `transfer`, `workflow run`, `run cancel`/`rerun`, `release`/`label delete`)
  are excluded even within an otherwise-allowed command. Unlike
  `kubectl-readonly` (whose fixed cluster-wide ServiceAccount is the same
  regardless of caller, so flag-level restriction is the only thing standing
  between "get pods" and "get secrets -o json"), this tool does not
  additionally restrict flags/values, since GitHub's own per-user
  authorization already gates what a write can actually do.
- **No persisted credentials.** `GH_CONFIG_DIR` points at the container's
  writable `/tmp` (wiped every run); the token lives only in this process's
  env for the run's duration, sourced from a per-run k8s Secret
  (`<toolrun-name>-identity`) that is garbage-collected with its `ToolRun`.
- A caller who has not yet linked their GitHub account gets an explicit
  error directing them to link it via a direct conversation with an
  identity-linking-capable agent (e.g. `opencode-swe-agent`) first -- the
  same v1 scope cut as the agent-backed-tool identity gate in the engine's
  tool dispatch: this call path cannot itself start a fresh device-flow link.
- A deployment that does not want per-user delegation can instead configure
  `githubTool.identityLink.enabled: false` (the chart default) with a shared
  credential in a Secret, same as any other tool's `secretEnv` -- the blast
  radius then reverts to whatever that shared credential is scoped to. Two
  options, and the chart wires exactly one: a static `GITHUB_TOKEN` PAT, or
  GitHub App installation-token auth via the three `githubApp*SecretKey`
  values ([ADR 0018](adr/0018-github-app-auth-fallback.md)), which the tool exchanges
  for a short-lived installation token per invocation (`resolveToolToken` in
  `catalog/tools/github/src/github.ts`, a thin wrapper over the same shared
  `resolveGithubToken` the SWE agents use) so no long-lived PAT need exist
  anywhere in the stack. A shared credential and a per-user one are never both
  configured: the chart wires the App keys only when `identityLink` is off, and
  per-user injection only happens when it's on.

## opencode-swe-agent: a deliberately privileged agent

`opencode-swe-agent` (the SWE AgentTemplate on the generic opencode runtime,
`catalog/runtimes/opencode`, calling Anthropic directly, that opens pull
requests; `claude-code-swe-agent` is the same template on the Claude Code
runtime and shares this boundary) is intentionally more privileged than the
recipe tools, so it is classified `tier: privileged` and its trust boundary is
documented here rather than assumed away. It replaces the earlier
Copilot-CLI-based `copilot-swe`/`copilot-swe-agent` (see
[ADR 0013](adr/0013-copilot-swe-privileged-coding-tool.md), superseded by
[ADR 0016](adr/0016-opencode-anthropic-direct-swe-agent.md)).

- **Two independent credentials, not one shared PAT.** Unlike the Copilot CLI
  (which required a single GitHub PAT to authenticate both the model and
  git/GitHub operations), opencode's Anthropic provider takes a plain
  `ANTHROPIC_API_KEY` with no GitHub dependency. `GITHUB_TOKEN` (a
  fine-grained PAT for `git`/`gh`) and `ANTHROPIC_API_KEY` (the model) are
  separate keys in the `opencode-swe-secrets` k8s Secret, each scoped to only
  what it needs. The GitHub PAT needs: **Contents** write, **Pull requests**
  write, **Metadata** read, and **Administration** write only if it should
  create repositories. Its blast radius is exactly the repositories its
  fine-grained access selects — keep it scoped.
- **GitHub App auth as an alternative to the PAT** ([ADR
  0018](adr/0018-github-app-auth-fallback.md)). Setting `GITHUB_APP_ID`,
  `GITHUB_APP_PRIVATE_KEY`, and `GITHUB_APP_INSTALLATION_ID` (all three, or
  none) makes `resolveGithubToken` (`src/githubApp.ts`) mint a short-lived
  (~1h) installation token per run instead of using the static
  `GITHUB_TOKEN`; omitting them keeps the PAT path working unchanged. The App
  path additionally scopes access to exactly one installation's repos and
  auto-expires without manual rotation, but doesn't remove the need for the
  deny-rule/branch-protection layers below — a compromised installation token
  is still live for up to an hour.
- **Per-user GitHub identity as a third option, replacing the shared
  credential entirely** ([ADR
  0022](adr/0022-per-user-github-device-flow-identity.md), opt-in via
  `opencodeSweAgent.identityLink.enabled`). Instead of a bot/App-installation
  token shared by every caller, `agent-orchestrator` resolves and injects the
  **calling user's own** linked GitHub token per invocation, via a new
  `AgentRunSpec.SecretEnv` (a per-run override of this Agent's static
  `secretEnv`, referencing a short-lived k8s `Secret` created and owned by
  that one `AgentRun`, garbage-collected with it). The link itself is
  established once per person via GitHub OAuth Device Flow, brokered by
  integration-gateway (a new subject-keyed, encrypted-at-rest store,
  `IDENTITY_LINK_ENCRYPTION_KEY` — needs the same rotation/no-plaintext-
  logging discipline as `opencode-swe-secrets`) and transparently refreshed
  thereafter — no re-prompting on subsequent requests. This narrows blast
  radius to **the linked human's own GitHub permissions** rather than
  whatever the shared PAT/App installation was scoped to, and correspondingly
  widens `agent-orchestrator`'s own k8s RBAC with `secrets: create`/`patch`
  (gated behind `identityLink.enabled`, same discipline as the local-Tool-
  gated `secrets: get` grant below). The deny-rule/branch-protection layers
  immediately below are unchanged and still required either way — a
  compromised per-user token is still live for its own lifetime (~8h, or up
  to ~6 months if its refresh token is also compromised).
- **Claude credentials are keyed by a canonical GitHub identity, not by
  whichever entry point resolved the caller** (docs/adr/0029). The `claude`
  and `claude-remote` records are stored under `github:<login>` rather than
  the raw `identity.subject`, so one authorization covers both the
  GitHub-webhook triage path (which authenticates with the gateway's shared
  OIDC service token) and Open WebUI chat (`openwebui:<id>`). The login is
  never caller-supplied: it comes either from a signature-verified webhook's
  `senderLogin` or from the caller's own completed GitHub device-flow link.
  The deliberate consequence is that these two entry points **share one
  credential record per GitHub identity** — reaching it requires proving
  control of that GitHub account, but it does mean the sharing boundary for a
  Claude credential is the GitHub identity, not the chat account. The
  `github` link itself stays keyed by the raw subject (it is the source of
  the mapping), and triage's GitHub writes still use the App installation
  token.
- **No irreversible actions — defense in depth, because no single layer
  suffices.** A PAT with `Administration` write can both create and delete
  repos, so token permissions alone cannot forbid deletion. Therefore:
  (1) opencode `permission.bash` deny rules baked into every run
  (`src/opencode.ts` `DENY_BASH_PATTERNS`, written into `opencode.json`:
  force-push variants, `git reset --hard`, branch/ref deletion, `rm -rf`,
  `gh repo delete`, `gh api -X DELETE`) — explicit deny rules always take
  precedence over `--auto`; (2) least-privilege token scope (only the repos it
  needs, no `Administration` unless repo-create is wanted); (3) server-side
  branch-protection/rulesets on the target repos blocking force-push and
  deletion regardless of the client.
- **Relaxed hardening, scoped.** Unlike the recipe tools it needs outbound
  network (GitHub + the Anthropic API), a larger writable workspace, more
  memory, and a longer deadline (`AgentRun` timeout, e.g. 1800s). The k8s
  securityContext is unchanged: it still runs non-root (uid 10001), with a
  read-only root filesystem and all capabilities dropped — every write goes to
  a writable `emptyDir`/tmpfs under `$HOME`. With the platform's egress
  enforcement on (the default; see
  [Agent pod egress](#agent-pod-egress-adr-0065-5)) the pod reaches only
  GitHub, the Anthropic API and the package registries its EgressPolicies list,
  and holds placeholders, not the App key, PAT or model credential.
- **The former `swe` marker is repo/branch/PR identity, now round-tripped
  through the conversation workflow's state instead of chat history.**
  Continuing the same PR across separate coding-task turns needs this
  agent's repo/branch/PR/session to survive between `AgentRun` episodes.
  Originally (ADR 0013, ADR 0016) this rode as a `<!-- swe: repo=… branch=…
  -->` marker embedded in the agent's own chat reply, carried forward via the
  orchestrator's `<conversation_history>` fold — the same shape of risk as
  recipe-publisher's `mealie-slug` marker: a prompt injection earlier in the
  conversation could in principle redirect work to a different repo/branch.
  [ADR 0017](adr/0017-continuation-tokens-via-session-store.md) replaced
  this: the agent now returns the encoded marker as `reply.result`, a
  structured field on the agent protocol's `reply` message
  (`framework/messaging/src/agent-protocol.ts`) that is never part of the chat
  `message` text. The orchestrator stores it server-side (the conversation
  workflow's `AgentContinuations`, keyed by agent id) and re-injects it as
  a goal prefix on the next episode — the value never appears in anything the
  user or the LLM planner reads. Blast radius, if the workflow's state
  were compromised, remains bounded to the App's installed repositories.

## Agent pod egress (ADR 0065 §5)

Agent pods run model-driven shell on untrusted input (issues, PRs, web
pages), so assume a pod can be made to run anything. The egress proxy
(`orchestrator/engines/temporal/cmd/egress-proxy`, chart values `egress.*`)
bounds what that buys an attacker:

- **Network.** Each AgentRun gets a NetworkPolicy owned by the run: no
  ingress; egress only to DNS, the engine's callback port and the proxy. The
  pod's `HTTPS_PROXY` carries a per-run credential (an HMAC of the run's
  name) in a Secret owned by the run; the proxy also checks the source IP
  against the run's pods, so one run can't borrow another's allow list. The
  CNI must enforce NetworkPolicy. Without that, the pod still holds no
  credentials but can reach the internet directly.
- **Allow list.** The proxy allows the origins the run's revision implies
  (model endpoint, telemetry) plus its runtime's and Agent's EgressPolicies,
  and nothing else. Bound MCP servers' origins (the revision's
  `deniedOrigins`) are refused even when an EgressPolicy or wildcard covers
  them: MCP tools go only through the workflow, under the binding's tool
  subset, RBAC and approval. A denied request gets a 403 with
  `X-Aktis-Egress: denied`. It never dials loopback, link-local or metadata
  addresses, nor private addresses for wildcard origins.
- **Credentials.** For a destination with `auth` the proxy terminates TLS
  (leaf certificates from a CA it keeps in a Secret; pods trust the published
  bundle), drops any header still carrying a placeholder, and sets the real
  one. The pod sees only `aktis-placeholder-…` strings for model keys, the
  Claude OAuth token, GitHub App keys, PATs and per-user linked tokens. A
  stolen placeholder is useless outside its run. Tunnelled destinations
  (no `auth`) are not intercepted. A request that already carries a real
  (non-placeholder) credential in `Authorization` or the destination's auth
  header keeps it and gets nothing added (Remote Control's session JWTs, for
  instance, reach the Anthropic origins as themselves). An allowed `http://` origin
  may also be reached through a CONNECT tunnel (Node's `fetch` behind
  `HTTPS_PROXY` does this); with `auth`, the tunnel is served as plain HTTP
  and the credential injected the same way.
- **What still reaches the pod.** `secretEnv` entries no policy injects
  (e.g. a preview environment's test identity), the App ID and installation
  ID (not secrets). Inject these through an EgressPolicy where the protocol
  allows it.
- **Claude Remote Control.** The claude.ai login (access and rotating refresh
  token) stays with the proxy (`auth.claudeOAuth`, ADR 0065 §5 "as built").
  The pod gets a placeholder `~/.claude/.credentials.json` that never
  expires; the proxy swaps the access-token placeholder for the real token on
  the Anthropic origins Remote Control uses (WebSocket upgrades included),
  answers the CLI's own refresh with placeholders, refuses placeholders in
  URLs, and redacts the real token from response headers and bodies,
  streamed (`text/event-stream`) ones included. WebSocket frames are not
  redacted: after the upgrade the proxy relays the raw connection, so a token
  an Anthropic origin echoed inside a frame would reach the pod. Parsing
  frames (and permessage-deflate) to close that gap waits on the route
  allowlist below. It never injects the login into a request that would mint a
  credential the pod could keep: any path naming an API key (Claude Code's
  `/api/oauth/claude_cli/create_api_key`, say), and OAuth grant endpoints
  (`/v1/oauth/*`, `/oauth/*`, `/api/oauth/token`, `/api/oauth/authorize`)
  get a 403. That list is a denylist, matched on the decoded, cleaned path;
  an allowlist of the routes Remote Control and inference use waits on a
  live run's route list. A static login in the run's namespace is kept out
  of the pod under any `secretEnv` name: an entry naming its Secret key gets
  the placeholder file. A linked login is renewed by integration-gateway
  only, which the proxy asks with the run's grant. After a 401 the proxy
  sends the refused access token (`rejectedAccessToken`), and the gateway
  refreshes the login before it is due, but only while that token is still
  the stored one, so a caller that doesn't hold the current token forces
  nothing, and runs refused with one token cause one refresh between them.
  A 401 on the token a forced refresh produced forces nothing more. The grant lasts as long as its run: past
  its `expiresAt`, integration-gateway reads the AgentRun that adopted it
  (an ownerReference, so the grant must be in the run's namespace) and keeps
  it valid while that run is Running (bounded by its Job's
  `activeDeadlineSeconds`), or is Pending or has no phase yet and was created
  less than an hour ago, so a run whose Job never starts does not keep its
  grant forever. A grant no run
  adopted ends at `expiresAt`. A static one the proxy renews itself
  under a Secret lease and writes back. Remote Control therefore needs
  gateway refresh on (`GATEWAY_CLAUDE_CREDENTIAL_REFRESH`, the default): with
  it off, a linked login expires mid-run, the gateway warns at startup and
  answers the proxy 503, and the run's Claude requests fail until the human
  links again. Remote Control does not run without the egress proxy. Remote Control's own session tokens (derived, short-lived
  JWTs the service hands the CLI) do reach the pod, as they must.
- **Upgrading Remote Control.** Runs launched before this still hold the real
  login in the pod, refresh it there, and POST the rotated file to
  `/claude-auth/api/refresh` with their grant. integration-gateway keeps that
  route while `claudeAuth.acceptLegacyRefresh`
  (`GATEWAY_CLAUDE_ACCEPT_LEGACY_REFRESH`) is true, the default for this
  release, and logs each write-back it takes. Without it the stored refresh
  token would be dead and the next run would ask the user to link again. Set
  it to false once those runs have finished: while it is on, a grant can
  still overwrite its own subject's stored login.
- **Pocket ID sign-in.** A runtime that tests an app behind Pocket ID (a
  preview environment's OIDC login) does not hold the test user's passkey.
  The proxy does (`auth.pocketIDPasskey` on the Pocket ID origin): it runs
  the WebAuthn login itself (an ES256 assertion for Pocket ID's challenge
  and origin), caches the session until shortly before its JWT expires or
  Pocket ID answers 401, one login at a time per passkey, and sets the
  `__Host-access_token` cookie only on `GET`/`POST /authorize`,
  `GET /api/users/me`, `GET /api/oidc/interactions/<id>` and `POST /api/oidc/interactions/<id>/complete`
  (Pocket ID v2.19's sign-in calls no other session API). That
  allow list is built in: a session on any other path (passkey enrolment
  under `/api/webauthn/register/*`, `/api/api-keys`) would let the run give
  itself a credential that outlives it. On every request to that origin the
  proxy drops the pod's own Pocket ID session cookies, and on every answer
  their `Set-Cookie`, so the browser in the pod never holds a session. The
  proxy terminates TLS for that origin, so the runtime adds its CA to
  Chromium's NSS database at start (Chromium ignores `SSL_CERT_FILE`). The
  proxy does not check which client a sign-in is for: `/authorize` gets the
  session whatever `client_id` it names, and the interaction `complete` call
  carries none. So while it runs, the run can finish a sign-in as that user
  to **every** OIDC client on that Pocket ID instance the user may use, not
  only the preview app, and receive the code at that client's redirect. The
  passkey's user is the boundary: give it access (Pocket ID's allowed user
  groups) to the preview clients only, and keep it off any other instance's
  clients.
- **No ServiceAccount token.** An agent pod in egress mode sets
  `automountServiceAccountToken: false`: it still runs as its
  ServiceAccount (the kubelet pulls with its imagePullSecrets), but holds no
  token to copy out and replay. A runtime that needs the Kubernetes API (the
  SWE agent's `clusterRead`) lists the API server in an EgressPolicy with
  `auth.serviceAccountToken`: the proxy mints a 30-minute token for the
  pod's own ServiceAccount (TokenRequest, bound to the pod, so it dies with
  the pod; refreshed 10 minutes before expiry), verifies the upstream with
  the cluster CA only (the token never goes to any other host), and sets
  `Authorization`. The controller gives such a pod a kubeconfig with the
  origin, the proxy CA, the proxy as `proxy-url` and no credentials;
  client-go uses `proxy-url` whatever `NO_PROXY` says. A client that
  ignores the kubeconfig and goes around the proxy has no token, and the
  NetworkPolicy refuses it. RBAC on the ServiceAccount
  still decides what the run can do. Tool pods (ToolRuns) are unchanged: a
  tool that calls the API uses its own mounted token.
- **The proxy itself** holds the HMAC key, can read every Secret in the
  run namespace (`get` only, no list/watch), `update` only the Secrets
  listed in `egress.writableSecrets` (static Claude logins it renews), and
  mint tokens for the ServiceAccounts named in `egress.tokenServiceAccounts`
  (`serviceaccounts/token` create; by default the community coding
  runtimes', and none when the list is empty, since the run namespace can
  hold the engine's own ServiceAccounts; a community runtime whose
  `serviceAccountName` is renamed has to be added, and community-components
  refuses to render its `clusterRead` until
  `clusterRead.tokenServiceAccountListed` says it is). It mints one only for the
  ServiceAccount of an authenticated run's own pod, bound to that pod. It
  creates the key Secret on first start, like its CA (Helm never renders it,
  so a GitOps sync can't rotate it); core-controller holds runs until it
  exists. It logs decisions and counts (`/metrics`), never header values. It
  is on the critical path of every run: two replicas, a PDB and
  anti-affinity by default, and a stopping replica drains its open tunnels
  (`egress.terminationGracePeriodSeconds`). A ModelConfig `secretKeyRef`
  outside the run namespace can't be read by it: such a run fails with
  `EgressUnsupported` instead of starting.
- **Limits.** Credentials are scoped per destination, not per path (the
  Pocket ID session is the exception, above): a run
  allowed `api.github.com` with the App can do anything the App's token
  allows on that host (repo-scoped to the run's target repository when it
  has one, read-only on a read-only run). A continuation is pinned by the
  engine to the repository its previous episode reported, so its token is
  scoped to that repository; a continuation whose repository isn't the run's
  target repository is refused before any work. A fresh task with no target
  repository still gets an installation-wide token, checked after the fact
  (the post-flight in `@aktis/swe`), as without egress.

## Local Tools: registry code execution inside the orchestrator pod (ADR 0014)

`Tool` CRs with `kind: local` (formerly the `LocalTool` kind) run tool code
**inside the orchestrator pod** — pulled from a language registry at runtime
and executed by a per-language bubblewrap sidecar — instead of as an isolated k8s Job. This is a deliberate isolation-for-latency
trade and the highest-trust surface in the repo. Threats and mitigations:

- **Arbitrary registry code execution.** Creating a `kind: local` Tool causes
  third-party code to be fetched and run in-pod. Treat CR create/update as a
  **privileged operation** and gate it with k8s RBAC. Integrity is enforced
  fail-closed: exact version pinning (ranges/tags rejected), sha256 checksum
  verification (required for shell `sourceURL`), and a registry-host allowlist.
- **Install-time code execution.** `npm install` / `pip install` / `go install`
  run untrusted code *during fetch*, before the tool executes. This is confined
  to the sidecar's own container (separate FS/memory/identity from the
  orchestrator) and run with script suppression where possible
  (`npm --ignore-scripts`, `pip --only-binary=:all:`).
- **Filesystem + privileges.** Each invocation runs under bubblewrap: new
  user/ipc/uts/cgroup namespaces, read-only root + tmpfs `/tmp`, `--clearenv`
  with only the tool's declared env (plus a default HOME/PATH) re-injected. The
  tool never sees the orchestrator's env or secrets; `secretEnv` values are
  resolved by the orchestrator and passed over the pod-local unix socket. (The
  PID namespace is deliberately not unshared — a fresh `/proc` mount is rejected
  under a container runtime's masked `/proc`; the bound `/proc` is reused.)
- **Network is default-deny, per-tool opt-in** (`spec.local.network`). Enforced by the
  sidecar's own network namespace (unshared, interface-less, unless opted in).
  **Caveat:** sidecars share the *pod's* network namespace with the orchestrator,
  so a k8s `NetworkPolicy` cannot distinguish them — the bwrap namespace is the
  real per-tool control. Network-enabled tools remain responsible for their own
  SSRF defenses (the reference `http-get` tools carry an SSRF guard like §1).
- **Node prerequisites.** bwrap's per-invocation namespaces require
  **unprivileged user namespaces enabled on the node** and the sidecar running
  with **`seccompProfile: Unconfined`** — the `RuntimeDefault` profile filters
  the namespace-creation clone flags once all capabilities are dropped, so bwrap
  fails with "No permissions to create new namespace". The sidecar stays
  otherwise hardened (non-root, cap-drop ALL, read-only rootfs). Where userns is
  unavailable the sandbox fails closed (the run fails) rather than degrading.
- **No k8s identity for sidecars.** The pod sets
  `automountServiceAccountToken: false` and projects the ServiceAccount token
  only into the orchestrator container, so a compromised tool/sidecar cannot use
  the orchestrator's cluster credentials. The orchestrator's Role gains only
  `secrets: get` (for `secretEnv`) when local Tools are enabled.
- **Disabled by default.** The Helm feature (`localTool.enabled`) is off unless
  turned on, and operators trim `localTool.runtimes` to the languages they use.

## Skill content from ConfigMaps

The core-controller has cluster-wide ConfigMap `get`/`list`/`watch` (and
`create`, for revision skills ConfigMaps). When it compiles an Agent it
copies a Skill's `markdownFrom` key, or its `source.configMap` (the whole
ConfigMap when `files` is unset), into the `AgentRevision` spec and the
revision's skills ConfigMap. That copy is not checked against the Skill
author's own RBAC: anyone who can create a Skill and an Agent in a namespace
can read every ConfigMap in that namespace through the revision or the run.
A Skill reads ConfigMaps only from its own namespace, and is bound only from
there. Treat create on `skills` and `agents`
as equivalent to read on that namespace's ConfigMaps, and keep anything
sensitive in Secrets: Skill content can't come from a Secret.

## Reporting

This is a component of a larger system; treat the scraper container as
untrusted-by-default and run it with the hardened flags above plus egress
restriction. If you find a way to bypass the SSRF guard, escape the container,
or exfiltrate secrets via injected content, flag it before deploying.
