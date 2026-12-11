/**
 * Claude Code runtime settings fixed by the AgentRuntime's `env`/`secretEnv`:
 * the model credential and the Remote Control mode. Everything about the
 * agent (prompt, model, tools, skills, workflow) arrives in the run's config
 * (runtime contract v2, docs/adr/0065 §3); GitHub settings are @aktis/swe's.
 */
export interface ClaudeRuntimeConfig {
  /** Anthropic API key (ANTHROPIC_API_KEY), used when no OAuth token is present. */
  anthropicApiKey: string;
  /**
   * A long-lived Claude Code OAuth token (CLAUDE_CODE_OAUTH_TOKEN, from
   * `claude setup-token`), static or injected per run by an identity link.
   * Preferred over the API key, as the CLI itself does.
   */
  claudeCodeOAuthToken: string;
  /**
   * Run turns as an interactive `claude --remote-control` session
   * (CLAUDE_REMOTE_CONTROL=true), authenticated from
   * `~/.claude/.credentials.json`, which prepare() writes from
   * loginCredentialsJson. Requires the egress proxy (egressProxy).
   */
  remoteControlEnabled: boolean;
  /** Remote Control bounds (`0` = claude-runner.ts's default); see RemoteControlRunOptions. */
  remoteControlIdleTimeoutMs: number;
  remoteControlIdleStatusGraceMs: number;
  remoteControlWaitingTimeoutMs: number;
  remoteControlMaxWaitMs: number;
  /**
   * The credentials file for Remote Control (CLAUDE_LOGIN_CREDENTIALS_JSON):
   * with the egress proxy, a placeholder copy of the caller's claude.ai login
   * (placeholder tokens, an expiry far in the future), set by core-controller
   * from the runtime's claudeOAuth EgressPolicy auth. The proxy holds and
   * renews the real one (docs/adr/0065 §5).
   */
  loginCredentialsJson: string;
  /** The pod reaches the internet through the aktis egress proxy (AKTIS_EGRESS=proxy). */
  egressProxy: boolean;
}

/** `0` ("not set") for anything absent, non-numeric or non-positive, so a typo falls back to the default. */
function positiveInt(value: string | undefined): number {
  const parsed = Number(value);
  return Number.isFinite(parsed) && parsed > 0 ? Math.floor(parsed) : 0;
}

export function loadClaudeConfig(env: NodeJS.ProcessEnv = process.env): ClaudeRuntimeConfig {
  return {
    anthropicApiKey: env.ANTHROPIC_API_KEY ?? "",
    claudeCodeOAuthToken: env.CLAUDE_CODE_OAUTH_TOKEN ?? "",
    remoteControlEnabled: env.CLAUDE_REMOTE_CONTROL === "true",
    remoteControlIdleTimeoutMs: positiveInt(env.CLAUDE_REMOTE_CONTROL_IDLE_TIMEOUT_MS),
    remoteControlIdleStatusGraceMs: positiveInt(env.CLAUDE_REMOTE_CONTROL_IDLE_STATUS_GRACE_MS),
    remoteControlWaitingTimeoutMs: positiveInt(env.CLAUDE_REMOTE_CONTROL_WAITING_TIMEOUT_MS),
    remoteControlMaxWaitMs: positiveInt(env.CLAUDE_REMOTE_CONTROL_MAX_WAIT_MS),
    loginCredentialsJson: env.CLAUDE_LOGIN_CREDENTIALS_JSON ?? "",
    egressProxy: env.AKTIS_EGRESS === "proxy",
  };
}
