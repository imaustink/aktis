# fastmail-send

A self-contained, single-shot tool container that **sends one real email** (or
saves it to Drafts) from the **calling user's own** Fastmail account, over
[JMAP](https://www.fastmail.com/dev/) (RFC 8620 / RFC 8621). It authenticates
with that user's delegated Fastmail OAuth token, not a shared bot credential.
A JSON request goes in and a Markdown confirmation comes out.

## Contract

- **Input** (`argv[2]`): one JSON object. Unknown keys are rejected.

  ```jsonc
  {"action":"draft","to":["Ann Lee <ann@example.com>"],"subject":"Lunch Friday?","body":"Hi Ann,\n\nFree on Friday?"}
  {"to":["bob@example.com"],"cc":["carol@example.com"],"subject":"Re: Q3 plan","body":"Looks good.","inReplyTo":"<plan-123@example.com>"}
  {"to":["team@example.com"],"subject":"Notes","body":"Plain text","html":"<p>Rich <b>text</b></p>","from":"me@mydomain.com"}
  ```

- **Output**: a Markdown summary delivered via the event contract in
  [docs/messaging.md](../../../docs/messaging.md), e.g.

  ```text
  Sent "Re: Q3 plan" to bob@example.com (cc: carol@example.com) from me@fastmail.com.

  - Email id: `M1234`
  - Submission id: `S5678`
  ```

  or `Saved draft "..." to ... from .... It was NOT sent.` plus the email id.

### Fields

| Field | Required | Rules |
| ----- | -------- | ----- |
| `action` | no | `"send"` (default) submits the message; `"draft"` only saves it to the Drafts mailbox |
| `to` | yes | array, at least 1 address |
| `cc`, `bcc` | no | arrays; at most **50 recipients in total** across `to`/`cc`/`bcc` |
| `subject` | yes | 1 to 998 chars, no CR/LF or other control characters (TAB allowed) |
| `body` | yes | plain text, at most 200 KB (UTF-8) |
| `html` | no | HTML alternative, at most 500 KB. When given, the message is `multipart/alternative` (text + HTML) |
| `from` | no | a plain address that must match one of the user's own JMAP Identities (case-insensitive). Default: the identity whose address is the account's username, else the first identity. Wildcard identities (`*@domain`) are never used. |
| `inReplyTo` | no | the Message-ID being replied to, with angle brackets (`<id@host>`). Sets both `In-Reply-To` and `References` |

An address is `addr@example.com` or `Display Name <addr@example.com>` (the
name may be double-quoted). Addresses are a dot-atom local part plus an LDH
domain with a real TLD; quoted local parts and IP-literal domains are
rejected. CR, LF and every other control character are rejected anywhere in a
header value, and display names cannot contain `<`, `>`, `"` or `\`, so a
field cannot inject a header or smuggle in an extra recipient.

### Failure codes

| `failed.code` | Exit | Meaning |
| ------------- | ---- | ------- |
| `usage` | 2 | no input, or `FASTMAIL_TOKEN` unset (the user has not linked Fastmail) |
| `invalid_input` | 3 | schema violation, or `from` is not one of the user's identities |
| `jmap_error` | 4 | Fastmail refused it: a JMAP method error, or a SetError such as `forbiddenFrom`, `invalidRecipients`, `tooLarge` |
| `auth` | 5 | 401/403, or the token lacks the mail/submission scopes. The message tells the user to re-link Fastmail on the Connections page |
| `transient` | 6 | 429, 5xx, `rateLimit`, timeout or network error. A transient failure during the **send** request says the message may already have gone out: check Sent before retrying |
| `general` | 1 | anything unexpected |

## How it talks to Fastmail

1. `GET FASTMAIL_SESSION_URL` (default `https://api.fastmail.com/jmap/session`)
   with `Authorization: Bearer <token>`. The session must grant
   `urn:ietf:params:jmap:mail` and `urn:ietf:params:jmap:submission`. The
   account is `primaryAccounts["urn:ietf:params:jmap:submission"]`, falling
   back to the mail account.
2. One request: `Identity/get` + `Mailbox/get` (finds the `drafts` and `sent`
   roles).
3. One request: `Email/set` creates the message in Drafts (`$draft`, `$seen`).
   For `send`, the same request carries `EmailSubmission/set` referencing
   `#d1`, with `onSuccessUpdateEmail` moving it from Drafts to Sent and
   clearing `$draft`. If the account has no Sent mailbox, only `$draft` is
   cleared and the message stays in Drafts, because an Email must keep at
   least one mailbox. Bcc recipients are part of the envelope; Fastmail strips
   the `Bcc` header on delivery.

Nothing is retried: a submission is not idempotent.

### Required OAuth scopes

The delegated token must carry `urn:ietf:params:jmap:core`,
`urn:ietf:params:jmap:mail` and `urn:ietf:params:jmap:submission`. Configure
those on integration-gateway's `fastmail` identity provider. Without
`submission` both actions fail with `auth`: Identity/get, which picks and
checks `from`, belongs to the submission capability.

## Identity: acts as the calling user, never a shared bot

The Tool CR (`orchestrator/charts/community-components/templates/tool-fastmail-send.yaml`)
always declares `identityProviders: [fastmail]`. agent-orchestrator resolves
the calling user's own linked Fastmail token and injects it per-invocation as
`FASTMAIL_TOKEN` through `ToolRunSpec.secretEnv` (ADR 0032). The
`fastmail` IdentityProvider CR maps the provider to that env var.

Unlike glyph there is **no shared-credential fallback**: one shared mailbox
token would let every caller send mail as one person. If the user hasn't
linked Fastmail, the orchestrator asks them to link it instead of running the
tool.

## Safety model

1. **The user's own mailbox and identities bound everything.** `from` must be
   one of their JMAP Identities. An arbitrary From is never allowed.
2. **Fixed target.** `FASTMAIL_SESSION_URL` is trusted config, never tool
   input. The session's `apiUrl` is followed only when it has the session
   URL's exact origin, or its host is in the operator's
   `FASTMAIL_ALLOWED_API_HOSTS`. It must be https unless the session URL is
   http (local fakes), and it may not embed credentials. Requests refuse
   redirects, time out (`FASTMAIL_FETCH_TIMEOUT_MS`, default 30 s) and cap
   responses at 5 MB.
3. **Strict input.** Unknown keys are rejected, there is no header injection
   (see above), and recipient count and sizes are capped.
4. **Send vs draft is explicit.** The Tool description tells the agent to use
   `send` only when the user explicitly asked to send, and `draft` otherwise.
5. **No persisted credentials.** The token lives only in this process's env,
   the root filesystem is read-only (`run.sh`), and token-shaped strings are
   redacted from every progress/failure message (`src/security/redact.ts`).

## Configuration

| Env | Default | |
| --- | ------- | - |
| `FASTMAIL_TOKEN` | (required) | the caller's delegated token, injected per run |
| `FASTMAIL_SESSION_URL` | `https://api.fastmail.com/jmap/session` | set by the chart (`fastmailSendTool.sessionUrl`) |
| `FASTMAIL_ALLOWED_API_HOSTS` | empty | comma-separated extra `host[:port]`s for `apiUrl` (`fastmailSendTool.allowedApiHosts`) |
| `FASTMAIL_FETCH_TIMEOUT_MS` | `30000` | per-request timeout |
| `RECIPE_*` | | messaging transport, see [docs/messaging.md](../../../docs/messaging.md) |

## Chart

`fastmailSendTool` in `orchestrator/charts/community-components/values.yaml`
(`enabled: false` by default). The template renders the `fastmail-send` Tool and,
unless `installIdentityProvider: false`, the `fastmail` IdentityProvider CR
(`envVar: FASTMAIL_TOKEN`, label `Fastmail`, default `oauth` flow). Turn that
toggle off when another component, such as a Fastmail knowledge-base
connection, already installs a `fastmail` IdentityProvider. That one must use
`envVar: FASTMAIL_TOKEN` too.

## Local development

```sh
npm install                                   # from the repo root
npm run build --workspace=@aktis/messaging
npm run typecheck --workspace=fastmail-send
npm test --workspace=fastmail-send
npm run build --workspace=fastmail-send

# Against your own account (a Fastmail API token with Email + Email submission
# scopes; see .env.example). Prefer "draft" while testing:
FASTMAIL_TOKEN=... npx tsx src/index.ts '{"action":"draft","to":["me@example.com"],"subject":"Test","body":"Hello"}'
```

To build the image into the local ferry cluster (from the repo root):

```sh
./scripts/cluster/build-image.sh -t fastmail-send:latest -f catalog/tools/fastmail-send/Dockerfile .
```

`run.sh` runs the hardened container under Docker for ad-hoc use off-cluster.
