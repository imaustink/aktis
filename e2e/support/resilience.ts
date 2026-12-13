import { kubectl, NAMESPACE } from "./k8s.js";

/**
 * Helpers for the resilience spec: pacing the stub agent's turn, disrupting
 * infrastructure mid-turn, and reading what the orchestrator said about it.
 *
 * Kept out of k8s.ts because these DISRUPT the cluster (rolling the engine,
 * the orchestrator or the gateway) rather than only observing it. Anything importing
 * this is asserting on recovery, and should say so.
 */

/** Pacing knobs on the stub Agent CR — see catalog/agents/stub-agent/src/pacing.ts. */
export interface StubPacing {
  narrateForMs?: number;
  narrateEveryMs?: number;
  silentForMs?: number;
  /**
   * How often the runtime RE-OFFERS a concluding reply it could not deliver
   * (`AGENT_REPLY_ACK_RETRY_MS`, framework/agent-runtime). Production default is
   * 10s, which is a sensible cadence for a real run and too slow for a spec that
   * has to observe a recovery inside the gateway's poll budget.
   *
   * Since docs/adr/0064 a reply counts as delivered once the engine gateway
   * answers its `POST /up` with 202, so a re-offer only happens when that POST
   * failed -- e.g. it met a gateway pod mid-rollout. Only worth setting on the
   * rollout specs: if the re-offer lands late, the integration gateway gives up
   * on its own poll first and posts a failure instead of the reply. Turning this
   * down makes the recovery prompt rather than making the test wait longer --
   * which it cannot do, since waiting past the gateway's budget means the answer
   * never arrives at all.
   */
  replyAckRetryMs?: number;
}

/**
 * Rewrites the stub's AgentRuntime `workload.env` so the NEXT run paces
 * itself.
 *
 * Patches the CR rather than the Job: the change recompiles the stub-agent's
 * AgentRevision (docs/adr/0065 §2), and the next AgentRun's Job is built from
 * that revision, so this takes effect on the next launch with no redeploy.
 * The AgentRuntime has the same name as the Agent (community-components). A JSON merge patch replaces the whole `env` array, which is what we
 * want — leftover pacing from a previous test is exactly the cross-test
 * contamination that would make these specs lie.
 */
export async function paceStubAgent(pacing: StubPacing): Promise<void> {
  const env = [
    { name: "STUB_NARRATE_FOR_MS", value: String(pacing.narrateForMs ?? 0) },
    { name: "STUB_NARRATE_EVERY_MS", value: String(pacing.narrateEveryMs ?? 2000) },
    { name: "STUB_SILENT_FOR_MS", value: String(pacing.silentForMs ?? 0) },
    // Omitted unless asked for, so every other spec keeps the production cadence
    // and this stays a deliberate, local choice rather than a suite-wide default.
    ...(pacing.replyAckRetryMs === undefined
      ? []
      : [{ name: "AGENT_REPLY_ACK_RETRY_MS", value: String(pacing.replyAckRetryMs) }]),
  ];
  await kubectl([
    "patch",
    "agentruntime",
    "stub-agent",
    "--type",
    "merge",
    "-p",
    JSON.stringify({ spec: { workload: { env } } }),
  ]);
}

/**
 * A pacing directive to put in a turn's text (an issue body, a chat request):
 * the stub paces THAT run, and only that run (catalog/agents/stub-agent
 * src/pacing.ts). Prefer it to {@link paceStubAgent}, which patches the shared
 * stub-agent AgentRuntime and so paces every stub run any concurrent spec file launches
 * meanwhile -- only the exclusive phase (vitest.config.ts) may do that.
 *
 * `replyAckRetryMs` is a runtime knob, not the stub's, so it has no directive
 * form; it still needs the CR.
 */
export function pacingDirective(pacing: Omit<StubPacing, "replyAckRetryMs">): string {
  const knobs = Object.entries(pacing)
    .filter(([, v]) => v !== undefined)
    .map(([k, v]) => `${k}=${v}`);
  return `[stub-pacing ${knobs.join(" ")}]`;
}

/** Restores the stub to replying immediately, so later specs are unaffected. */
export async function resetStubPacing(): Promise<void> {
  await paceStubAgent({});
}

/**
 * Rolls both Temporal engine Deployments -- the gateway (whose callback
 * listener is the agent channel's `/up` and `/down`, docs/adr/0064) and the
 * worker (which runs the agent's `BridgedAgentWorkflow`) -- and waits for both
 * rollouts to complete.
 *
 * This is the outage an agent pod has to ride out since the channel moved onto
 * HTTP: its long poll is cut, its next POST may meet a terminating pod, and
 * for a moment no worker answers the `agent-down` query. Both are restarted
 * before either is awaited, so the two outages overlap the way a release
 * rolling the whole engine would make them.
 */
export async function rollEngine(): Promise<{ elapsedMs: number }> {
  const startedAt = Date.now();
  const deployments = ["deploy/agent-controller-temporal-engine-gateway", "deploy/agent-controller-temporal-engine-worker"];
  for (const d of deployments) await kubectl(["rollout", "restart", d]);
  for (const d of deployments) await kubectl(["rollout", "status", d, "--timeout=300s"]);
  return { elapsedMs: Date.now() - startedAt };
}

/** Rolls the orchestrator Deployment and waits for the rollout to complete. */
export async function rollOrchestrator(): Promise<void> {
  await kubectl(["rollout", "restart", "deploy/agent-orchestrator"]);
  // `rollout status` blocks until the new ReplicaSet is available; the old pod
  // receives SIGTERM as soon as the restart is recorded, which is the moment
  // that matters for an in-flight turn.
  await kubectl(["rollout", "status", "deploy/agent-orchestrator", "--timeout=300s"]);
}

/**
 * Rolls the integration-gateway Deployment and waits for the rollout to
 * complete.
 *
 * This is the disruption the DURABLE label self-heal has to survive: the
 * gateway holds its label-removal `finally` in-process for the whole turn, so a
 * pod rolled (or OOM-killed) mid-turn loses it and strands the trigger label.
 * Since ADR 0057 the label removal is a step of the run's Temporal
 * workflow (eventRun), so a replacement pod's worker finishes it.
 */
export async function rollGateway(): Promise<void> {
  await kubectl(["rollout", "restart", "deploy/agent-controller-integration-gateway"]);
  await kubectl(["rollout", "status", "deploy/agent-controller-integration-gateway", "--timeout=300s"]);
}

/**
 * NOTE: there is deliberately no `orchestratorLogs()` helper here.
 *
 * A turn's error text is never logged -- `state.error` is returned over HTTP
 * (agent-orchestrator/src/server.ts) and the gateway renders it into the issue
 * comment. So a spec asserting on orchestrator logs for it can only ever pass
 * vacuously in the negative and fail in the positive, which is exactly what an
 * earlier version of resilience.e2e.ts did. Assert on the comment body.
 */

export { NAMESPACE };
