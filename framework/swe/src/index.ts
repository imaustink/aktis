// @aktis/swe: the built-in workflows of the generic coding-CLI runtimes
// (docs/adr/0065 §4) and the deterministic SWE code they share. A runtime
// implements `CodingAgent` (how to run one turn of its CLI) and calls
// `runWorkflow`, which picks the workflow from `session.runtimeOptions`.
export type { CodingAgent, PrepareContext, TurnOptions, TurnResult } from "./codingAgent.js";
export { runWorkflow, workflowOf, WORKFLOWS, type Workflow } from "./dispatch.js";
export { runSweWorkflow, type SweWorkflowOptions } from "./workflow.js";
export { runTaskWorkflow, buildTaskPrompt, extractJsonResult, validateResult, type TaskWorkflowOptions } from "./task.js";
export { buildSweTurnPrompt, type SweTurnPromptInput } from "./prompt.js";
export {
  DENY_COMMAND_PREFIXES,
  READ_ONLY_DENY_COMMAND_PREFIXES,
  deniedCommandPrefixes,
  isReadOnly,
} from "./guardrails.js";
export { loadSweSettings, type SweSettings } from "./settings.js";
export { redact, clip } from "./security/redact.js";
export { runCommand, type CommandResult } from "./git.js";
export { decodeSweContinuation, encodeSweContinuation, type SweMarker } from "./marker.js";
export { extractContinuationToken } from "./continuation.js";
export { reportedOutcome, type ReportedOutcome, type SweOutcome } from "./outcome.js";
