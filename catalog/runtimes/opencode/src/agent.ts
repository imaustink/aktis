import { mkdir, writeFile } from "node:fs/promises";
import { join } from "node:path";
import { installSkills, type AgentSession } from "@aktis/agent-runtime";
import { clip, type CodingAgent, type TurnResult } from "@aktis/swe";
import { startHeartbeat } from "./heartbeat.js";
import { buildOpencodeConfig, opencodeModelId } from "./opencode.js";
import {
  createSession,
  narrateOpencodeEvent,
  sendMessage,
  startOpencodeServer,
  subscribeEvents,
  type OpencodeServerHandle,
} from "./opencode-server.js";

export type OpencodeSession = Pick<AgentSession, "systemPrompt" | "model" | "skills" | "maxIterations" | "telemetry">;

export interface OpencodeAgentOptions {
  /** The run's local MCP shim (startToolServer), when it serves any tools. */
  mcpUrl?: string;
  /** Port for the loopback `opencode serve` (default 4096). */
  port?: number;
  /** Inject the server driver (tests). */
  server?: {
    start: typeof startOpencodeServer;
    createSession: typeof createSession;
    sendMessage: typeof sendMessage;
    subscribeEvents: typeof subscribeEvents;
  };
}

/** The env var holding the API key for each provider this runtime checks for up front. */
const PROVIDER_KEY_ENV: Record<string, string> = {
  anthropic: "ANTHROPIC_API_KEY",
  openai: "OPENAI_API_KEY",
};

/**
 * opencode as a @aktis/swe `CodingAgent`, driving a loopback-only
 * `opencode serve` (ADR 0026) started on the first turn, configured from
 * the run's config (ADR 0065 §3) through its opencode.json:
 *
 * - tools: the MCP shim as the `aktis` remote MCP server;
 * - system prompt: `session.systemPrompt` written to a file and listed in
 *   `instructions`, added to opencode's own prompt;
 * - model: `session.model` as `provider/model` (with the provider's baseURL
 *   for an endpoint); absent means opencode's default;
 * - skills: copied into `$XDG_CONFIG_HOME/opencode/skills`, where opencode
 *   discovers them;
 * - maxIterations: `agent.build.steps`.
 *
 * The model credential comes from the runtime's env (e.g. ANTHROPIC_API_KEY).
 */
export function createOpencodeAgent(session: OpencodeSession, opts: OpencodeAgentOptions = {}): CodingAgent {
  const driver = opts.server ?? { start: startOpencodeServer, createSession, sendMessage, subscribeEvents };
  let homeDir = "";
  let server: OpencodeServerHandle | undefined;
  const model = opencodeModelId(session.model);
  const provider = model?.split("/")[0];

  return {
    id: "opencode",
    name: "opencode",

    async prepare(ctx) {
      const keyEnv = provider ? PROVIDER_KEY_ENV[provider] : undefined;
      if (keyEnv && !process.env[keyEnv]) {
        throw new Error(`${keyEnv} is required for model ${model}: set it in the AgentRuntime's secretEnv`);
      }
      homeDir = ctx.homeDir;
      await installSkills(session.skills, join(homeDir, ".config", "opencode", "skills"));
    },

    async runTurn(prompt, turn): Promise<TurnResult> {
      const xdgConfigHome = join(homeDir || turn.env.HOME || "/tmp/home", ".config");
      const configDir = join(xdgConfigHome, "opencode");
      await mkdir(configDir, { recursive: true });
      const instructions: string[] = [];
      if (session.systemPrompt) {
        const file = join(configDir, "aktis-system-prompt.md");
        await writeFile(file, session.systemPrompt);
        instructions.push(file);
      }
      await writeFile(
        join(configDir, "opencode.json"),
        JSON.stringify(
          buildOpencodeConfig({
            ...(model ? { model } : {}),
            ...(provider && session.model?.endpoint ? { providerEndpoint: { provider, baseURL: session.model.endpoint } } : {}),
            readOnly: turn.readOnly,
            ...(opts.mcpUrl ? { mcpUrl: opts.mcpUrl } : {}),
            instructions,
            ...(session.maxIterations ? { steps: session.maxIterations } : {}),
            aiSdkSpans: session.telemetry?.captureContent === true,
          }),
          null,
          2,
        ),
      );

      // opencode's bash tool inherits the server's env, so the workflow's
      // credential and PATH (outcome commands, gh shim) go to the server.
      const env: NodeJS.ProcessEnv = {
        ...turn.env,
        XDG_CONFIG_HOME: xdgConfigHome,
        XDG_DATA_HOME: join(xdgConfigHome, "..", ".local", "share"),
      };
      turn.onProgress("Starting opencode…", "agent");
      server = driver.start({ port: opts.port ?? 4096, cwd: turn.cwd, env });
      const events = new AbortController();
      const stop = (): void => events.abort();
      turn.signal.addEventListener("abort", stop, { once: true });
      // Only some opencode events are narrated; without this a long quiet
      // tool call would trip the workflow's silence timeout mid-work.
      const heartbeat = startHeartbeat((message) => turn.onProgress(message, "agent"));
      try {
        await server.waitForHealth();
        const oc = await driver.createSession(server.baseUrl, server.auth);
        void driver.subscribeEvents(
          server.baseUrl,
          server.auth,
          (event) => {
            const narrated = narrateOpencodeEvent(event);
            if (!narrated) return;
            heartbeat.touch();
            turn.onProgress(clip(narrated.message, 500), narrated.stage);
          },
          events.signal,
        );
        const result = await driver.sendMessage(server.baseUrl, oc.id, prompt, server.auth, turn.signal);
        return result.failed
          ? { finalMessage: result.finalMessage, failed: true, failureDetail: result.failureDetail }
          : { finalMessage: result.finalMessage, failed: false, failureDetail: null };
      } catch (err) {
        return { finalMessage: null, failed: true, failureDetail: clip(err instanceof Error ? err.message : String(err), 800) };
      } finally {
        heartbeat.stop();
        turn.signal.removeEventListener("abort", stop);
        events.abort();
      }
    },

    async close() {
      server?.kill();
      server = undefined;
    },
  };
}
