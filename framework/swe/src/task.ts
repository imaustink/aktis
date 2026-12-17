import { Ajv } from "ajv";
import { Ajv2019 } from "ajv/dist/2019.js";
import { Ajv2020 } from "ajv/dist/2020.js";
import { AgentFailure, type AgentReply, type AgentSession } from "@aktis/agent-runtime";
import type { CodingAgent } from "./codingAgent.js";
import { trustEgressCAForChromium } from "./browserTrust.js";
import { ensureDir } from "./git.js";
import { isReadOnly } from "./guardrails.js";
import { clip } from "./security/redact.js";

export interface TaskWorkflowOptions {
  /** Writable HOME (default SWE_HOME, else /tmp/home). */
  homeDir?: string;
  /** Working directory (default SWE_WORKDIR, else /tmp/work). */
  workdir?: string;
}

/**
 * The generic task workflow (`runtimeOptions.workflow` absent or "task"):
 * the goal goes to the coding agent as one turn, its narration streams as
 * progress, and its final text is the reply. Human-in-the-loop questions go
 * through the run's `ask_user` MCP tool, which the runtime serves next to the
 * run's tools (see the runtimes' index.ts); the CLI blocks on the tool call
 * until the answer arrives as the next prompt.
 *
 * With an `outputSchema`, the reply's `result` is the JSON the agent ends
 * with, validated here against the schema; a missing or invalid result fails
 * the run (`invalid_result`) rather than reaching the caller unchecked.
 */
export async function runTaskWorkflow(
  session: AgentSession,
  agent: CodingAgent,
  opts: TaskWorkflowOptions = {},
): Promise<AgentReply> {
  const homeDir = opts.homeDir ?? process.env.SWE_HOME ?? "/tmp/home";
  const workdir = opts.workdir ?? process.env.SWE_WORKDIR ?? "/tmp/work";
  await ensureDir(homeDir);
  await ensureDir(workdir);
  await trustEgressCAForChromium({ homeDir });
  const readOnly = isReadOnly(session);
  await agent.prepare?.({ homeDir, workdir, readOnly });

  const split = agent.splitSkillInvocation?.(session.goal) ?? { prefix: "", instruction: session.goal };
  if (!split.instruction.trim() && !split.prefix) throw new Error("Goal must not be empty");
  const prompt = split.prefix + buildTaskPrompt(split.instruction, session.outputSchema);

  await session.progress(`Running ${agent.name}…`, { stage: "agent" });
  let result;
  try {
    result = await agent.runTurn(prompt, {
      cwd: workdir,
      env: { ...process.env, HOME: homeDir, GIT_TERMINAL_PROMPT: "0" },
      readOnly,
      signal: session.signal,
      onProgress: (message, stage) => void session.progress(clip(message, 500), { stage }),
      ...(session.outputSchema ? { outputSchema: session.outputSchema } : {}),
    });
  } finally {
    await agent.close?.();
  }

  if (result.failed) {
    const detail = result.failureDetail ?? `${agent.name} reported an error`;
    if (result.failureCode) throw new AgentFailure(result.failureCode, clip(detail, 800));
    throw new Error(`The coding agent reported an error: ${clip(detail, 800)}`);
  }
  const message = result.finalMessage ?? `${agent.name} finished without a reply.`;
  if (!session.outputSchema) return { message };

  const value = result.structuredOutput !== undefined ? result.structuredOutput : extractJsonResult(message);
  if (value === undefined) {
    throw new AgentFailure("invalid_result", "The agent's reply carries no JSON result, but this agent has an output schema.");
  }
  const errors = validateResult(session.outputSchema, value);
  if (errors) throw new AgentFailure("invalid_result", `The agent's result does not match its output schema: ${clip(errors, 800)}`);
  return { message, result: value };
}

/** The task prompt: the goal, plus how to hand back a structured result when the agent has an output schema. */
export function buildTaskPrompt(goal: string, outputSchema?: Readonly<Record<string, unknown>>): string {
  if (!outputSchema) return goal;
  return [
    goal.trim(),
    ``,
    `## Result`,
    `End your reply with the result as one JSON value in a \`\`\`json fenced code block. It must satisfy this JSON Schema:`,
    "```json",
    JSON.stringify(outputSchema, null, 2),
    "```",
  ].join("\n");
}

/** The last ```json fenced block in `text`, parsed; else `text` itself if it is JSON; else undefined. */
export function extractJsonResult(text: string): unknown {
  const fences = [...text.matchAll(/```(?:json)?\s*\n([\s\S]*?)```/g)];
  const candidates = [...fences.map((m) => m[1] ?? "").reverse(), text];
  for (const candidate of candidates) {
    try {
      return JSON.parse(candidate.trim());
    } catch {
      // not JSON; try the next one
    }
  }
  return undefined;
}

/**
 * Null when `value` satisfies `schema`, else the validation errors as text.
 * The JSON Schema draft follows the schema's `$schema`: 2020-12 and 2019-09
 * get Ajv's validators for those drafts, anything else (or none) draft-07.
 */
export function validateResult(schema: Readonly<Record<string, unknown>>, value: unknown): string | null {
  const ajv = ajvFor(schema.$schema);
  let validate;
  try {
    validate = ajv.compile(schema as Record<string, unknown>);
  } catch (err) {
    return `the output schema itself is invalid: ${err instanceof Error ? err.message : String(err)}`;
  }
  return validate(value) ? null : ajv.errorsText(validate.errors);
}

function ajvFor(draft: unknown): Ajv | Ajv2019 | Ajv2020 {
  const opts = { allErrors: true, strict: false };
  if (typeof draft === "string" && draft.includes("/2020-12/")) return new Ajv2020(opts);
  if (typeof draft === "string" && draft.includes("/2019-09/")) return new Ajv2019(opts);
  return new Ajv(opts);
}
