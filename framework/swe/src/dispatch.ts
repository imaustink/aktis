import { AgentFailure, type AgentReply, type AgentSession } from "@aktis/agent-runtime";
import type { CodingAgent } from "./codingAgent.js";
import { runTaskWorkflow } from "./task.js";
import { runSweWorkflow } from "./workflow.js";

/** The built-in workflows a coding-CLI runtime offers, selected by `runtimeOptions.workflow`. */
export const WORKFLOWS = ["task", "swe"] as const;
export type Workflow = (typeof WORKFLOWS)[number];

/**
 * The workflow the template selected (`session.runtimeOptions.workflow`):
 * "task" when absent. Throws a `config_error` AgentFailure for any other
 * value, so a typo fails the run instead of silently running the wrong one.
 */
export function workflowOf(session: Pick<AgentSession, "runtimeOptions">): Workflow {
  const raw = session.runtimeOptions.workflow;
  if (raw === undefined || raw === null || raw === "") return "task";
  if (typeof raw === "string" && (WORKFLOWS as readonly string[]).includes(raw)) return raw as Workflow;
  throw new AgentFailure(
    "config_error",
    `runtimeOptions.workflow ${JSON.stringify(raw)} is not one of ${WORKFLOWS.map((w) => `"${w}"`).join(", ")}`,
  );
}

/**
 * Runs the selected built-in workflow with `agent` doing the turns. Logs the
 * resolved workflow and where it came from, so a template whose
 * `runtimeOptions` was dropped on the way (an old CRD prunes it, an old
 * engine doesn't pass it) shows up as an unexpected `task` in the pod log.
 */
export async function runWorkflow(
  session: AgentSession,
  agent: CodingAgent,
  log: (line: string) => void = (line) => console.error(line),
): Promise<AgentReply> {
  const workflow = workflowOf(session);
  const source = session.runtimeOptions.workflow ? "runtimeOptions.workflow" : "default; runtimeOptions.workflow not set";
  log(`[workflow] ${workflow} (${source})`);
  return workflow === "swe" ? runSweWorkflow(session, agent) : runTaskWorkflow(session, agent);
}
