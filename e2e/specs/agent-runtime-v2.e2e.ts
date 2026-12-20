import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { requireLocalClusterContext } from "../support/guard.js";
import { waitForAgentInCatalog } from "../support/qdrant.js";
import { seedAllClaudeCredentials } from "../support/credential-store.js";
import { claimRuns, cleanupAgentRunsSince, kubectl, kubectlApplyStdin, kubectlJson, runsMark, waitFor } from "../support/k8s.js";
import {
  applyEventTrigger,
  deleteEventFixtures,
  invokeEventOnceMatched,
  runSuffix,
  waitForInvocation,
  waitForReady,
  webhookEnvelope,
  type Condition,
} from "../support/events.js";
import { invokeTurn } from "../support/invoke.js";

requireLocalClusterContext();

/**
 * The v1alpha2 object model and runtime contract v2 end to end (docs/adr/0065),
 * on the real deployed stack with `stub-agent` as the `byo` runtime:
 *
 *   - an Agent (AgentRuntime + inline AgentTemplate) compiles to an immutable
 *     AgentRevision whose tool manifest carries MCP tools as `<server>__<tool>`
 *     with their effective approval, and the Agent serves it;
 *   - a binding to an MCP tool outside the server's `spec.tools[]` allowlist
 *     (default-deny) leaves the Agent `ResolvedRefs=False` with no revision;
 *   - a bridged run receives the `config` down-message before the goal (the
 *     stub reports what config carried);
 *   - a `tool_call` through the MCP shim: the stub's MCP client calls the
 *     local server `startToolServer` serves, which sends `tool_call`; the
 *     workflow dispatches it through the mcp-broker to the fake MCP server and
 *     the result comes back as `tool_result`, then as the MCP result;
 *   - per-tool approval on a bridged `tool_call`: the turn pauses with the
 *     approval question, "approve" runs the tool, "deny" answers it not-OK
 *     and the tool never runs.
 *
 * Runs are started through a per-test EventTrigger (forced agentRef) on the
 * `generic-hmac` source via `/invoke {event}`, so no planner decision is
 * involved; the approval answer is a plain `/invoke` turn on the same session.
 * Directives in the turn tell the stub what to do (catalog/agents/stub-agent/src/directives.ts).
 */

const FIXTURE = "agent-runtime-v2";
/**
 * The identity a sender-less source (generic-hmac here) runs as. The stub-agent
 * runtime declares the claude and claude-remote identity providers, so a run
 * launches only once that subject holds both; seeding them here keeps this
 * file from depending on another file having seeded them first.
 */
const SHARED_SUBJECT = "client-integration-gateway";
const ID = runSuffix();
const SERVER = `e2e-v2-mcp-${ID}`;
const RUNTIME = "stub-agent"; // the chart's byo AgentRuntime for the stub
const AGENT = `e2e-v2-agent-${ID}`;
const DENY_AGENT = `e2e-v2-deny-${ID}`;
const SYSTEM_PROMPT_MARKER = `e2e-v2 system prompt ${ID}`;
const FAKE_URL = "http://fake-mcp-server.controller-agent.svc.cluster.local:8080/mcp";
const ECHO = `${SERVER}__echo`;
const WHOAMI = `${SERVER}__whoami`;

const label = { e2e: "true", "e2e.aktis.ai/event-fixture": FIXTURE };

const mcpServer = {
  apiVersion: "core.aktis.ai/v1alpha2",
  kind: "MCPServer",
  metadata: { name: SERVER, labels: label },
  spec: {
    transport: "streamable-http",
    url: FAKE_URL,
    access: { allowedRoles: ["reader", "writer"] },
    // Default-deny: boom is advertised by the server but not listed.
    tools: [{ name: "echo" }, { name: "whoami" }],
  },
};

const agent = (name: string, tools: string[], requireApproval: string[] = []) => ({
  apiVersion: "core.aktis.ai/v1alpha2",
  kind: "Agent",
  metadata: { name, labels: label },
  spec: {
    runtimeRef: { name: RUNTIME },
    access: { allowedRoles: ["reader", "writer"], tier: "standard" },
    template: {
      inline: {
        description: "E2E agent-runtime-v2 test double. Never delegate to it.",
        orchestratorPrompt: "Do not delegate to this agent; it is an e2e test double.",
        systemPrompt: `${SYSTEM_PROMPT_MARKER}\nUnused: the stub makes no model call.`,
        tools: [
          {
            toolRef: { kind: "MCPServer", name: SERVER },
            tools,
            ...(requireApproval.length ? { requireApproval } : {}),
          },
        ],
      },
    },
  },
});

interface AgentStatus {
  metadata: { generation: number };
  status?: { latestRevision?: string; servingRevision?: string; observedGeneration?: number; conditions?: Condition[] };
}

interface RevisionTool {
  name: string;
  kind: string;
  remoteName?: string;
  approval: string;
}

interface Revision {
  metadata: { name: string; ownerReferences?: { kind: string; name: string }[] };
  spec: { agent: { name: string }; runtime: { type: string }; systemPrompt?: string; tools?: RevisionTool[] };
  status?: { conditions?: Condition[] };
}

const condition = (cs: Condition[] | undefined, type: string) => cs?.find((c) => c.type === type);

let inCatalog: Promise<void> | undefined;

/** Starts a run of AGENT through a forced trigger; returns its session id and invocation id. */
async function startRun(kase: string, directive: string): Promise<{ sessionId: string; invocationId: string }> {
  // Served is not yet resolvable: the turn reads the agent from the engine's
  // catalog, which catalog-sync fills on its own schedule. Once per file.
  await (inCatalog ??= waitForAgentInCatalog(AGENT));
  const r = await invokeEventOnceMatched(() =>
    webhookEnvelope("generic-hmac", { e2eRuntimeV2: ID, case: kase, directive }),
  );
  expect(r.status, JSON.stringify(r.body)).toBe(202);
  expect(r.body.id).toBeTruthy();
  return { sessionId: r.body.trigger?.sessionId ?? "", invocationId: r.body.id as string };
}

const resultText = (record: { result?: unknown; error?: string }) =>
  typeof record.result === "string" ? record.result : JSON.stringify(record.result ?? record.error ?? "");

describe("ADR 0065: Agent -> AgentRevision -> a bridged byo run with tools over MCP", () => {
  let startedAt: Date;

  beforeAll(async () => {
    await seedAllClaudeCredentials(SHARED_SUBJECT);
    startedAt = await runsMark();
    // Every run this file starts restates the ID in its goal.
    claimRuns({ kind: "goal", includes: ID });
    await kubectlApplyStdin(JSON.stringify(mcpServer));
    await kubectlApplyStdin(JSON.stringify(agent(AGENT, ["echo", "whoami"], ["whoami"])));
    await kubectlApplyStdin(JSON.stringify(agent(DENY_AGENT, ["echo", "boom"])));
    await applyEventTrigger(
      `e2e-v2-${ID}`,
      {
        sourceRef: "generic-hmac",
        match: { cel: `has(body.e2eRuntimeV2) && body.e2eRuntimeV2 == "${ID}"` },
        params: { kase: "body.case", directive: "body.directive" },
        sessionKey: `e2e-v2:${ID}:{{kase}}`,
        target: {
          agentRef: AGENT,
          promptTemplate: `e2e agent-runtime-v2 ${ID} case {{kase}}`,
        },
      },
      FIXTURE,
    );
    await waitForReady("eventtrigger", `e2e-v2-${ID}`, "True", "Resolved");
  });

  afterAll(async () => {
    await deleteEventFixtures(FIXTURE);
    for (const [kind, name] of [
      ["agent", AGENT],
      ["agent", DENY_AGENT],
      ["mcpserver", SERVER],
    ] as const) {
      await kubectl(["delete", kind, name, "--ignore-not-found", "--wait=false"]).catch(() => "");
    }
    await cleanupAgentRunsSince(startedAt);
  });

  it("compiles the Agent into an immutable AgentRevision and serves it", async () => {
    const status = await waitFor(
      `Agent ${AGENT} to serve a revision`,
      async () => {
        const a = await kubectlJson<AgentStatus>(["get", "agent", AGENT]);
        return condition(a.status?.conditions, "Ready")?.status === "True" && a.status?.servingRevision ? a : undefined;
      },
      { timeoutMs: 120_000 },
    );
    expect(status.status?.observedGeneration).toBe(status.metadata.generation);
    expect(status.status?.latestRevision).toBe(status.status?.servingRevision);
    for (const t of ["Accepted", "ResolvedRefs", "Compatible"]) {
      expect(condition(status.status?.conditions, t)?.status, `Agent condition ${t}`).toBe("True");
    }

    const rev = await kubectlJson<Revision>(["get", "agentrevision", status.status!.servingRevision!]);
    expect(rev.spec.agent.name).toBe(AGENT);
    expect(rev.spec.runtime.type).toBe("byo");
    expect(rev.spec.systemPrompt).toContain(SYSTEM_PROMPT_MARKER);
    expect(condition(rev.status?.conditions, "Ready")?.status).toBe("True");
    const tools = Object.fromEntries((rev.spec.tools ?? []).map((t) => [t.name, t]));
    expect(Object.keys(tools).sort()).toEqual([ECHO, WHOAMI].sort());
    expect(tools[ECHO]).toMatchObject({ kind: "MCPServer", remoteName: "echo", approval: "never" });
    expect(tools[WHOAMI]).toMatchObject({ kind: "MCPServer", remoteName: "whoami", approval: "always" });

    // Immutable at admission (CEL): a revision is never edited in place.
    const patched = await kubectl([
      "patch",
      "agentrevision",
      rev.metadata.name,
      "--type=merge",
      "-p",
      JSON.stringify({ spec: { systemPrompt: "tampered" } }),
    ]).then(
      () => "accepted",
      (err: Error) => err.message,
    );
    expect(patched, "an AgentRevision spec edit must be rejected").not.toBe("accepted");
  });

  it("default-deny: binding an MCP tool the server does not expose resolves no revision", async () => {
    const cond = await waitFor(
      `Agent ${DENY_AGENT} to report ResolvedRefs=False`,
      async () => {
        const a = await kubectlJson<AgentStatus>(["get", "agent", DENY_AGENT]);
        const c = condition(a.status?.conditions, "ResolvedRefs");
        return c?.status === "False" ? { c, a } : undefined;
      },
      { timeoutMs: 120_000 },
    );
    expect(`${cond.c.reason} ${cond.c.message}`).toMatch(/boom|NotExposed/i);
    expect(cond.a.status?.servingRevision ?? "", "no revision serves an unresolved Agent").toBe("");
  });

  it("a bridged run gets config before the goal, and a tool_call through the MCP shim returns its result", async () => {
    const text = `hello-${ID}`;
    const { invocationId } = await startRun("echo", `[stub-tool-call ${ECHO} ${JSON.stringify({ text })}]`);
    const record = await waitForInvocation(invocationId);
    const reply = resultText(record);
    expect(record.status, reply).toBe("succeeded");
    expect(reply).toContain("stub-agent-reply");
    // config arrived (agent-runtime starts the handler only after config, then the goal).
    expect(reply).toContain(`config: tools=${[ECHO, `${WHOAMI}!`].sort().join(",")} systemPrompt=${SYSTEM_PROMPT_MARKER}`);
    expect(reply).toContain(`goal: e2e agent-runtime-v2 ${ID} case echo`);
    // The shim served the revision's tools to an MCP client...
    expect(reply).toContain(`mcp tools: ${[ECHO, WHOAMI].sort().join(",")}`);
    // ...and the call went tool_call -> workflow -> mcp-broker -> fake server -> tool_result.
    expect(reply).toMatch(new RegExp(`tool ${ECHO}: ok .*${text}`));
  });

  it("a tool marked requireApproval pauses the run; approve runs it", async () => {
    const { sessionId, invocationId } = await startRun("approve", `[stub-tool-call ${WHOAMI} {}]`);
    const paused = await waitForInvocation(invocationId);
    expect(resultText(paused)).toContain(`Approval required: run tool "${WHOAMI}"?`);
    expect(sessionId).toBeTruthy();

    const resumed = await invokeTurn("approve", { sessionId, timeoutMs: 240_000 });
    const reply = resultText(resumed);
    expect(resumed.status, reply).toBe("succeeded");
    expect(reply).toContain(`goal: e2e agent-runtime-v2 ${ID} case approve`);
    expect(reply).toMatch(new RegExp(`tool ${WHOAMI}: ok `));
  });

  it("deny answers the tool_call not-OK and the tool never runs", async () => {
    const { sessionId, invocationId } = await startRun("deny", `[stub-tool-call ${WHOAMI} {}]`);
    const paused = await waitForInvocation(invocationId);
    expect(resultText(paused)).toContain(`Approval required: run tool "${WHOAMI}"?`);

    const resumed = await invokeTurn("deny", { sessionId, timeoutMs: 240_000 });
    const reply = resultText(resumed);
    expect(resumed.status, reply).toBe("succeeded");
    expect(reply).toContain(`goal: e2e agent-runtime-v2 ${ID} case deny`);
    expect(reply).toMatch(new RegExp(`tool ${WHOAMI}: error .*approval_denied`));
  });
});
