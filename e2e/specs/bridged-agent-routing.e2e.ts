import { describe, expect, it } from "vitest";
import { requireLocalClusterContext } from "../support/guard.js";
import { kubectlJson } from "../support/k8s.js";

requireLocalClusterContext();

/**
 * The Temporal engine picks the workflow that drives an Agent from its
 * runtime's type (docs/adr/0065 §4): a pod runtime (`claudeCode`, `opencode`,
 * `byo`) means `BridgedAgentWorkflow` (an unmodified upstream pod/CLI agent,
 * speaking the agent protocol over HTTP to the engine gateway,
 * docs/adr/0064); `builtin` means the declarative `AgentWorkflow`, an LLM
 * planner that only ever calls the tools in the agent's revision.
 *
 * Before v1alpha2 the choice was a `durable-agents.dev/bridged` annotation,
 * and a chart that forgot it silently sent `claude-code-swe-agent` to the
 * declarative loop with an EMPTY tool list -- the planner tried to call "gh"
 * as a Tool and was refused. That is the incident this guards against: the
 * live, cluster-deployed Agents must point at a pod runtime, and that runtime
 * must carry a workload.
 *
 * `opencode-swe-agent` is excluded: it is disabled in this suite's deployed
 * values (no built image to enable it with). `stub-agent` is included because
 * it stands in for claude-code-swe-agent in happy-path.e2e.ts and must route
 * identically to stay a faithful stand-in.
 */
describe("pod-based agents run on a pod runtime (BridgedAgentWorkflow routing)", () => {
  const POD_AGENTS = ["claude-code-swe-agent", "stub-agent", "stub-swe-agent"];
  const POD_TYPES = ["claudeCode", "opencode", "byo"];

  it.each(POD_AGENTS)("Agent %s names a pod AgentRuntime", async (agentName) => {
    const agent = await kubectlJson<{ spec?: { runtimeRef?: { name?: string } } }>(["get", "agent", agentName]);
    const runtimeName = agent.spec?.runtimeRef?.name;
    expect(runtimeName, `${agentName} has a runtimeRef`).toBeTruthy();
    const runtime = await kubectlJson<{ spec?: { type?: string; workload?: { image?: string } } }>([
      "get",
      "agentruntime",
      runtimeName as string,
    ]);
    expect(POD_TYPES).toContain(runtime.spec?.type);
    expect(runtime.spec?.workload?.image).toBeTruthy();
  });

  it.each(POD_AGENTS)("Agent %s is serving a revision", async (agentName) => {
    const agent = await kubectlJson<{ status?: { servingRevision?: string } }>(["get", "agent", agentName]);
    expect(agent.status?.servingRevision, `${agentName} status.servingRevision`).toBeTruthy();
  });
});
