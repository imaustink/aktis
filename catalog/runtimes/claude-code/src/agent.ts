import { existsSync } from "node:fs";
import { mkdir, readFile, writeFile } from "node:fs/promises";
import { join } from "node:path";
import { installSkills, listInstalledSkills, splitSkillInvocation, type AgentSession } from "@aktis/agent-runtime";
import { clip, type CodingAgent, type TurnResult } from "@aktis/swe";
import { buildClaudeSettings, claudeConfigArgs } from "./claude.js";
import { runClaudeTurn, runClaudeTurnRemoteControlled, type ClaudeRunResult } from "./claude-runner.js";
import type { ClaudeRuntimeConfig } from "./config.js";
import { createCredentialsWritebackWatcher, credentialExpiry } from "./credentialsWriteback.js";
import { claudeCodeTelemetryEnv } from "./telemetry.js";

export type ClaudeSession = Pick<
  AgentSession,
  "runId" | "systemPrompt" | "model" | "skills" | "maxIterations" | "telemetry"
>;

export interface ClaudeAgentOptions {
  /** The run's local MCP shim (startToolServer), when it serves any tools. */
  mcpUrl?: string;
  /** Inject the turn runners (tests). */
  runners?: { oneShot: typeof runClaudeTurn; remoteControlled: typeof runClaudeTurnRemoteControlled };
}

/**
 * The Claude Code CLI as a @aktis/swe `CodingAgent`, configured from the
 * run's config (ADR 0065 §3):
 *
 * - tools: the MCP shim, via `--mcp-config` (streamable HTTP) with its tools
 *   allowed;
 * - system prompt: `--append-system-prompt session.systemPrompt`;
 * - model: `--model session.model.model` (and ANTHROPIC_BASE_URL for an
 *   endpoint); absent means the CLI's default;
 * - skills: copied into `~/.claude/skills`, and a leading `/<skill>` in the
 *   goal is moved to the front of the prompt, the only place the CLI expands it;
 * - maxIterations: `--max-turns`.
 *
 * The model credential comes from the runtime's env (config.ts).
 */
export function createClaudeCodeAgent(session: ClaudeSession, cfg: ClaudeRuntimeConfig, opts: ClaudeAgentOptions = {}): CodingAgent {
  const runners = opts.runners ?? { oneShot: runClaudeTurn, remoteControlled: runClaudeTurnRemoteControlled };
  let homeDir = "";
  let installed: string[] = [];
  const log = (m: string): void => console.error(`[claude-code] ${m}`);

  return {
    id: "claude-code",
    name: "Claude Code",

    async prepare(ctx) {
      // Remote Control authenticates from the seeded full login instead of an
      // env credential, so neither env credential is required there.
      if (!cfg.remoteControlEnabled && !cfg.anthropicApiKey && !cfg.claudeCodeOAuthToken) {
        throw new Error("Either ANTHROPIC_API_KEY or CLAUDE_CODE_OAUTH_TOKEN is required: set it in the AgentRuntime's secretEnv");
      }
      homeDir = ctx.homeDir;
      const skillsDir = join(homeDir, ".claude", "skills");
      await installSkills(session.skills, skillsDir);
      installed = await listInstalledSkills(skillsDir);

      if (cfg.remoteControlEnabled) {
        // The init container seeds the credentials file; its absence is
        // logged, not thrown: `claude --remote-control` is the authority.
        const credentialsPath = join(homeDir, ".claude", ".credentials.json");
        if (!existsSync(credentialsPath)) {
          log(`CLAUDE_REMOTE_CONTROL is enabled but ${credentialsPath} does not exist; the turn will likely fail to authenticate`);
        }
        // Expiry only, never token material.
        if (cfg.loginCredentialsJson) {
          const expiry = credentialExpiry(cfg.loginCredentialsJson);
          const relative = expiry ? `${Math.round((Date.parse(expiry) - Date.now()) / 60_000)} min from now` : "unknown";
          log(`seeded Remote Control credential expires ${expiry ?? "unknown"} (${relative})`);
        }
        // bypassPermissions under --remote-control needs this ON DISK; the
        // --settings flag does not satisfy the check (confirmed empirically).
        const settingsPath = join(homeDir, ".claude", "settings.json");
        await mkdir(join(homeDir, ".claude"), { recursive: true });
        let existing: Record<string, unknown> = {};
        try {
          existing = JSON.parse(await readFile(settingsPath, "utf8")) as Record<string, unknown>;
        } catch {
          // none yet, or not JSON: start fresh
        }
        await writeFile(settingsPath, JSON.stringify({ ...existing, skipDangerousModePermissionPrompt: true }, null, 2));
      }
    },

    splitSkillInvocation(instruction) {
      const { skill, instruction: rest } = splitSkillInvocation(instruction, installed);
      return skill ? { prefix: `/${skill} `, instruction: rest } : { prefix: "", instruction };
    },

    async runTurn(prompt, turn): Promise<TurnResult> {
      const env: NodeJS.ProcessEnv = {
        ...turn.env,
        // The CLI's own spans join the turn's trace (docs/adr/0050 §3c).
        ...claudeCodeTelemetryEnv(session.telemetry),
      };
      if (session.model?.endpoint) env.ANTHROPIC_BASE_URL = session.model.endpoint;
      // Remote Control refuses to register when authenticated by an env
      // credential, and an env credential beats the on-disk login, so it gets
      // NEITHER. Otherwise the OAuth token wins and the API key is dropped,
      // so which credential is in effect is never ambiguous.
      if (cfg.remoteControlEnabled) {
        delete env.CLAUDE_CODE_OAUTH_TOKEN;
        delete env.ANTHROPIC_API_KEY;
      } else if (cfg.claudeCodeOAuthToken) {
        env.CLAUDE_CODE_OAUTH_TOKEN = cfg.claudeCodeOAuthToken;
        delete env.ANTHROPIC_API_KEY;
      } else {
        env.ANTHROPIC_API_KEY = cfg.anthropicApiKey;
      }

      const configArgs = {
        ...(opts.mcpUrl ? { mcpUrl: opts.mcpUrl } : {}),
        ...(session.systemPrompt ? { systemPrompt: session.systemPrompt } : {}),
        ...(session.maxIterations ? { maxTurns: session.maxIterations } : {}),
        ...(turn.outputSchema ? { outputSchema: turn.outputSchema } : {}),
      };
      const runOpts = {
        cwd: turn.cwd,
        env,
        settings: buildClaudeSettings(turn.readOnly, { mcp: Boolean(opts.mcpUrl) }),
        ...(session.model?.model ? { model: session.model.model } : {}),
        signal: turn.signal,
        onProgress: (message: string, stage: string) => turn.onProgress(message, stage),
      };

      // Persist a credential refresh DURING the turn: the refresh rotates
      // the stored refresh token, so one this pod fails to report kills the
      // link (credentialsWriteback.ts).
      const watcher = createCredentialsWritebackWatcher({
        homeDir,
        url: cfg.credentialsWritebackUrl,
        token: cfg.credentialsWritebackToken,
        seeded: cfg.loginCredentialsJson,
      });
      watcher.start();
      let result: ClaudeRunResult;
      try {
        result = cfg.remoteControlEnabled
          ? await runners.remoteControlled(prompt, {
              ...runOpts,
              extraArgs: claudeConfigArgs(configArgs, { oneShot: false }),
              runId: session.runId,
              ...(cfg.remoteControlIdleTimeoutMs ? { idleTimeoutMs: cfg.remoteControlIdleTimeoutMs } : {}),
              ...(cfg.remoteControlIdleStatusGraceMs ? { idleStatusGraceMs: cfg.remoteControlIdleStatusGraceMs } : {}),
              ...(cfg.remoteControlWaitingTimeoutMs ? { waitingTimeoutMs: cfg.remoteControlWaitingTimeoutMs } : {}),
              ...(cfg.remoteControlMaxWaitMs ? { maxWaitMs: cfg.remoteControlMaxWaitMs } : {}),
            })
          : await runners.oneShot(prompt, { ...runOpts, extraArgs: claudeConfigArgs(configArgs, { oneShot: true }) });
      } finally {
        // On every outcome: the CLI may have refreshed before failing.
        const writeback = await watcher.stop();
        if (writeback !== "disabled" && writeback !== "unchanged") log(`credential write-back: ${writeback}`);
      }

      if (!result.failed) {
        return {
          finalMessage: result.finalMessage,
          failed: false,
          failureDetail: null,
          ...(result.structuredOutput !== undefined ? { structuredOutput: result.structuredOutput } : {}),
        };
      }
      const detail = result.failureDetail ?? "Claude Code reported an error";
      if (result.authError) {
        // The one failure the orchestrator can recover from (docs/adr/0027):
        // the code names WHICH stored credential to drop, since Remote
        // Control authenticates from the `claude-remote` login blob and every
        // other mode from the `claude` setup-token.
        return {
          finalMessage: result.finalMessage,
          failed: true,
          failureDetail: `Claude Code's credentials look expired or invalid: ${clip(detail, 800)}`,
          failureCode: cfg.remoteControlEnabled ? "claude_remote_auth_expired" : "claude_auth_expired",
        };
      }
      return { finalMessage: result.finalMessage, failed: true, failureDetail: detail };
    },
  };
}
