# Generic coding-CLI runtimes

Two runtime images ([ADR 0065 §4](../../docs/adr/0065-agent-runtime-cr-hierarchy.md#4-runtimes)),
each the agent SDK (`@aktis/agent-runtime`) plus one coding CLI. Neither has
agent prompts or per-agent logic: an Agent picks one with `runtimeRef`, and
its AgentTemplate says what the agent does.

| Directory | AgentRuntime `type` | Image |
| --- | --- | --- |
| [`claude-code/`](claude-code/) | `claudeCode` | `ghcr.io/imaustink/agent-controller/runtime-claude-code` |
| [`opencode/`](opencode/) | `opencode` | `ghcr.io/imaustink/agent-controller/runtime-opencode` |

Both images carry the same toolset (git, gh, node, go, python, kubectl, aws,
Chromium with a `screenshot` helper), so a template that relies on it runs on
either. Keep the two Dockerfiles' tool lists in step.

## What each runtime does with the run's `config`

| `config` | Claude Code | opencode |
| --- | --- | --- |
| tools | the SDK's MCP shim, passed as `--mcp-config` (`type: http`, `--strict-mcp-config`); its tools allowed as `mcp__aktis` | the shim as the remote MCP server `aktis` in `opencode.json` |
| `systemPrompt` | `--append-system-prompt` | a file listed in `instructions` |
| `model` | `--model`; `endpoint` as `ANTHROPIC_BASE_URL` | `provider/model`; `endpoint` as the provider's `baseURL` |
| skills | copied into `~/.claude/skills` | copied into `$XDG_CONFIG_HOME/opencode/skills` |
| `maxIterations` | `--max-turns` (not in Remote Control mode) | `agent.build.steps` |
| `outputSchema` | `--json-schema` (`structured_output`) | the reply's fenced JSON |

No model in the config means the CLI's default. Credentials come from the
AgentRuntime's `secretEnv` (`ANTHROPIC_API_KEY`, `CLAUDE_CODE_OAUTH_TOKEN`,
`GITHUB_*`) until the egress proxy holds them (ADR 0065 §5).

## Workflows

`runtimeOptions.workflow` picks a built-in workflow from
[`framework/swe`](../../framework/swe/) (`@aktis/swe`), which drives the CLI
through a `CodingAgent { prepare, runTurn, close }` interface
(`src/agent.ts` here):

- `task` (default): one turn on the goal. The shim also serves `ask_user`,
  answered through the run's human-in-the-loop channel. With an
  `outputSchema`, the result is validated against it.
- `swe`: clone, one coding turn, then the code-owned steps (commit, push,
  open the PR if none, outcome, continuation). Settings come from
  `runtimeOptions` (`github.appSlug`, `github.apiUrl`, `aws.profiles`,
  `aws.region`) over the runtime's env (`GITHUB_APP_SLUG`, `SWE_AWS_*`).
  It is headless: no `ask_user`, and it ignores `outputSchema`.

Both enforce the same deny-listed shell commands (force-push, history
rewrites, and on a read-only run any push or PR write) through the CLI's own
permission config, not the prompt.

The catalog chart's SWE AgentTemplate
(`orchestrator/charts/community-components/templates/agenttemplate-swe.yaml`)
runs on both: `claude-code-swe-agent` and `opencode-swe-agent`.

## Build

From the repo root:

```sh
./scripts/cluster/build-image.sh -t runtime-claude-code:dev -f catalog/runtimes/claude-code/Dockerfile .
./scripts/cluster/build-image.sh -t runtime-opencode:dev -f catalog/runtimes/opencode/Dockerfile .
```

The Claude Code CLI version is pinned in its Dockerfile because its
`stream-json` output is not a stable API; re-run `claude-runner.test.ts`
against a new version before bumping it. opencode is not pinned.
