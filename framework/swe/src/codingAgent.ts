/**
 * The CLI-specific half of a coding-CLI runtime (ADR 0065 §4): how to run
 * one turn of the coding agent. Everything else, the workflows that decide
 * what a turn is for and what happens around it, is in this package and
 * shared. The generic Claude Code and opencode runtimes each implement this.
 *
 * A runtime configures its CLI from the session (system prompt, model, MCP
 * tools, skills, turn cap) when it builds its `CodingAgent`; the workflows
 * only hand it prompts.
 */
export interface CodingAgent {
  /** Short machine name, e.g. "claude-code". Used for log prefixes and fallback commit identities. */
  readonly id: string;
  /** Human name, e.g. "Claude Code". Used in progress and error messages. */
  readonly name: string;
  /**
   * Called once before the first turn, after the workflow has created the
   * workspace and HOME. Throw to refuse the run (e.g. no model credential).
   */
  prepare?(ctx: PrepareContext): Promise<void>;
  /**
   * Splits a leading skill invocation (e.g. `/review ...`) off the caller's
   * instruction, for a CLI that expands one only at the very start of a
   * prompt. `prefix` goes in front of the whole prompt the workflow builds.
   * Absent: instructions are used as is.
   */
  splitSkillInvocation?(instruction: string): { prefix: string; instruction: string };
  /** Runs one turn to completion. Must not throw for an ordinary failure: report it in the result. */
  runTurn(prompt: string, opts: TurnOptions): Promise<TurnResult>;
  /** Releases anything the agent started (a server process). Called once, after the last turn. */
  close?(): Promise<void>;
}

export interface PrepareContext {
  homeDir: string;
  workdir: string;
  readOnly: boolean;
}

export interface TurnOptions {
  /** Working directory for the CLI. */
  cwd: string;
  /**
   * Environment for the CLI and everything it runs: HOME, the GitHub
   * credential, PATH with the workflow's commands. The agent adds its own
   * model credential and CLI settings on top.
   */
  env: NodeJS.ProcessEnv;
  /** The run is read-only (ADR 0048): the agent denies writes in its CLI's permission config. */
  readOnly: boolean;
  signal: AbortSignal;
  /**
   * Narration for the user. `stage` is "agent-text" for the model's own
   * words, "agent" for status lines, "remote-control-url" for a live-session
   * link.
   */
  onProgress(message: string, stage: string): void;
  /**
   * A JSON Schema the turn's final answer must satisfy, for a CLI with
   * native structured output (Claude Code `--json-schema`). The workflow
   * validates the result either way.
   */
  outputSchema?: Readonly<Record<string, unknown>>;
}

export interface TurnResult {
  /** The model's final message, if it produced one. */
  finalMessage: string | null;
  /** Structured output from a CLI with native support for it (see TurnOptions.outputSchema). */
  structuredOutput?: unknown;
  failed: boolean;
  /** Why it failed, for the user. Already redacted and clipped by the agent where it carries CLI output. */
  failureDetail: string | null;
  /**
   * A failure code the orchestrator can act on (AgentFailure), e.g.
   * "claude_auth_expired" for a credential it should drop and re-link.
   * Absent: an ordinary failure ("agent_error").
   */
  failureCode?: string;
}
