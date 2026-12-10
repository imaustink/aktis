import { runAgent, startToolServer, type AgentReply, type AgentSession, type ToolServer } from "@aktis/agent-runtime";
import { runWorkflow, workflowOf } from "@aktis/swe";
import { createOpencodeAgent } from "./agent.js";

/**
 * The generic opencode runtime (docs/adr/0065 §4): the agent SDK plus the
 * opencode CLI, with no prompts or workflow of its own. The run's config
 * says what the agent is; `runtimeOptions.workflow` picks the built-in
 * workflow from @aktis/swe ("task" by default, or "swe").
 *
 * The run's tools reach opencode through the SDK's local MCP shim. A task
 * run also gets the shim's `ask_user` tool, its human-in-the-loop channel;
 * an SWE run is headless by design and gets none.
 */
async function handler(session: AgentSession): Promise<AgentReply> {
  const workflow = workflowOf(session);
  const ask = workflow === "task";
  let tools: ToolServer | undefined;
  if (session.tools.length > 0 || ask) tools = await startToolServer(session, { ask });
  try {
    return await runWorkflow(session, createOpencodeAgent(session, tools ? { mcpUrl: tools.url } : {}));
  } finally {
    await tools?.close();
  }
}

void runAgent(handler);
