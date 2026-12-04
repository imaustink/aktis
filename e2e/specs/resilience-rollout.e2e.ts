import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { requireLocalClusterContext } from "../support/guard.js";
import { agentRunsSince, cleanupAgentRunsSince, waitFor } from "../support/k8s.js";
import { fakeGithubRequests, resetFakeGithub, webhookSecret } from "../support/fixtures.js";
import { seedAllClaudeCredentials } from "../support/credential-store.js";
import { paceStubAgent, resetStubPacing, rollEngine, rollOrchestrator } from "../support/resilience.js";
import { GATEWAY_POLL_BUDGET_MS, OWNER, REPO, STUB_REPLY_MARKER, triageTurns } from "../support/triage-turns.js";
import { EXCLUSIVE_LOCK, holdLock } from "../support/locks.js";

requireLocalClusterContext();

// Runs in the suite's exclusive phase (vitest.config.ts): this file rolls the
// orchestrator and the Temporal engine, which every concurrently running spec
// file depends on -- and so it may also pace the shared stub-agent CR, which the
// resumability spec needs for a runtime knob a directive cannot carry.
holdLock(EXCLUSIVE_LOCK);

const GATEWAY_PORT = 18091;
// Shared with resilience.e2e.ts; a disjoint issue range keeps their sessions apart.
const SENDER = "e2e-resilience-user";
const ISSUE_BASE = 60_000 + (Date.now() % 30_000);

/**
 * What survives infrastructure moving underneath an in-flight agent turn.
 *
 * These exist because of a real incident that no unit test could have caught
 * and no existing e2e spec covers: AgentRun 0f97aa3d ran for 3m54s and
 * SUCCEEDED, while the chat reported
 * `produced no reply within 3660000ms`. Three things combined --
 *
 *   1. the wait's bound was a nats.js FIRST-MESSAGE timeout, cancelled by the
 *      agent's first progress message, so it never actually bounded anything;
 *   2. `shutdown()` drained NATS in the same `Promise.all` as the HTTP close,
 *      destroying the subscription an in-flight turn was parked on;
 *   3. every failure was relabelled as that timeout, quoting a configured
 *      number that was never elapsed time.
 *
 * -- and all three are only observable with a real agent pod, a real
 * orchestrator process receiving a real SIGTERM, and a turn genuinely in
 * flight. Hence: here, not in `apps/*`. NATS has since gone (docs/adr/0064):
 * an agent now talks to its workflow over HTTP on the engine gateway, so the
 * transport this file disrupts is that gateway and the worker behind it.
 *
 * Every spec paces the stub agent so the turn is still running when the
 * disruption lands. Without that the turn completes in milliseconds and the
 * whole scenario is untestable -- which is why catalog/agents/stub-agent gained
 * pacing.ts.
 */
describe("resilience: infrastructure moving under an in-flight agent turn", () => {
  let secret: string;
  let suiteStartedAt: Date;
  const turns = triageTurns({ sender: SENDER, gatewayPort: GATEWAY_PORT, secret: () => secret, issueBase: ISSUE_BASE });

  beforeAll(async () => {
    suiteStartedAt = new Date();
    secret = await webhookSecret();
    await resetFakeGithub();
    // The stub declares the real agent's identityProviders, so without a
    // seeded credential the gate PARKS and no AgentRun is ever created.
    await seedAllClaudeCredentials(`github:${SENDER}`);
    await paceStubAgent({});
    await turns.warmUp();
  });

  afterAll(async () => {
    // Leaving pacing on the CR would make every later spec's turn slow, and
    // (with a silent phase) fail outright.
    await resetStubPacing();
    await cleanupAgentRunsSince(suiteStartedAt);
  });

  /**
   * The agent channel's own hop, moved out from under a running agent.
   *
   * This was a skipped NATS-bounce spec: destroying the NATS pod mid-turn failed
   * the AgentRun, and the cause was never pinned down. NATS is gone
   * (docs/adr/0064), and what replaced it makes a claim this tests directly: the
   * workflow owns both sides of the channel (signals up, an outbox query down),
   * so ANY gateway replica can answer an agent and there is nothing to
   * re-attach after a rollout. Rolling the gateway cuts the agent's long poll
   * and may refuse a POST; rolling the worker leaves the `agent-down` query with
   * no one to answer it for a moment. The agent retries both, and the reply
   * still has to arrive.
   */
  it("survives the engine's gateway and worker rolling mid-turn and still delivers the reply", async () => {
    // The turn must still be running when both rollouts complete, yet finish
    // inside the gateway's poll budget (pollTimeoutMs, 240s in values-e2e) for
    // the reply assertion to mean anything. 60s of narration covers two
    // overlapping rollouts with margin at both ends. `replyAckRetryMs` makes a
    // reply whose POST met a terminating pod go out again promptly.
    await paceStubAgent({ narrateForMs: 60_000, narrateEveryMs: 5000, replyAckRetryMs: 2000 });

    const { issueNumber, startedAt } = await turns.trigger();
    const created = await turns.runCreated(startedAt);
    console.log(`  [resilience] rolling the engine while ${created.name} is in flight`);

    const { elapsedMs } = await rollEngine();
    console.log(`  [resilience] engine gateway and worker rolled in ${elapsedMs}ms`);

    const run = await turns.runTerminal(startedAt);
    expect(run.name).toBe(created.name);
    expect(run.phase).toBe("Succeeded");

    const comment = await turns.commentOn(issueNumber);
    // The stub's reply, relayed. An error comment here would carry
    // "Something went wrong processing this: ..." instead, so asserting the
    // marker also rules out a lost poll being reported as the agent going
    // quiet -- different failures with different fixes.
    expect(comment?.body).toContain(STUB_REPLY_MARKER);
    expect(comment?.body).not.toMatch(/went silent for/);
  });

  it("an orchestrator rollout mid-turn does not fabricate a timeout, and the run still succeeds", async () => {
    // The incident itself: a rollout landing on a turn that is still running.
    // Paced long enough to still be in flight when SIGTERM arrives (pod start
    // eats a few seconds before `runCreated` returns), and short enough to have
    // a fair chance of finishing inside the shutdown drain window
    // (AGENT_SHUTDOWN_DRAIN_MS, 25s).
    await paceStubAgent({ narrateForMs: 20_000, narrateEveryMs: 2000 });

    const { issueNumber, startedAt } = await turns.trigger();
    const created = await turns.runCreated(startedAt);
    console.log(`  [resilience] rolling the orchestrator while ${created.name} is in flight`);

    await rollOrchestrator();

    // Wait past the gateway's own give-up: this turn is abandoned (never
    // re-triggered), so the gateway only comments once its poll budget
    // (pollTimeoutMs, raised to 240s in values-e2e for slower boxes) elapses.
    // The wait must exceed that budget or it times out before the comment lands.
    const comment = await turns.commentOn(issueNumber, GATEWAY_POLL_BUDGET_MS + 60_000);
    console.log(`  [resilience] post-rollout comment: ${comment?.body?.slice(0, 160)}`);

    // THE regression guard. The old code turned the drained subscription into
    // exactly this string -- quoting a 61-minute bound that had not elapsed --
    // and the gateway rendered it into this comment. Whatever else a rollout
    // costs, that sentence must never appear again.
    expect(comment?.body).not.toMatch(/produced no reply within/);
    // Nor may transport loss be relabelled as the agent going quiet.
    expect(comment?.body).not.toMatch(/went silent for/);

    // Deliberately NOT asserted here: that THIS comment carries
    // STUB_REPLY_MARKER. Whether the interrupted turn itself still relays the
    // reply depends on the facade's in-flight request, which the rollout cut.
    // What is guaranteed to recover it is the NEXT turn on the same session --
    // see the resumability spec below, which asserts exactly that.
    expect(comment).toBeDefined();

    // The run SURVIVED the roll: same run, not Failed. That is what makes the old
    // error message a lie rather than a report -- the thing it claimed had timed
    // out was in fact alive and holding an answer.
    //
    // It is deliberately NOT asserted to be `Succeeded` here: this test never
    // re-triggers, and whether the run has concluded by now depends on pacing
    // and on how long the rollout took, not on what is under test. The very
    // next spec re-triggers the same issue and asserts `Succeeded`.
    const [survivor] = await agentRunsSince(startedAt);
    expect(survivor?.name).toBe(created.name);
    expect(survivor?.phase).not.toBe("Failed");
  });

  /**
   * The other half: a rollout costs the interrupted turn, but not the ANSWER.
   *
   * The agent's run belongs to the conversation workflow, not to the
   * orchestrator process that started the turn, so a second trigger on the same
   * issue reaches the SAME conversation and collects the reply of the SAME run.
   *
   * This is the assertion the spec above deliberately withholds. It only means
   * anything end-to-end: the reply comes from the agent's pod, the session
   * state lives in the conversation workflow (docs/adr/0064), the orchestrator
   * is the process that was rolled, and the session identity is the gateway's
   * issue-derived `session_id`.
   */
  it("recovers the reply on a follow-up turn after a rollout, without launching a second run", async () => {
    // `replyAckRetryMs` is turned down from the production 10s because this
    // spec's assertion depends on WHEN an undelivered reply is re-offered. The
    // recovery has to complete inside the gateway's own poll budget, and if a
    // re-offer lands after the gateway gives up, the gateway posts a failure and
    // the answer never arrives -- so waiting longer here cannot help.
    //
    // It passed at 10s when this file ran alone and failed inside the full suite,
    // which is the signature of a budget with no headroom rather than of a broken
    // recovery. Making the re-offer prompt buys that headroom without touching the
    // gateway's budget, which is deliberately short so abandoned turns release the
    // relay quickly (see values-e2e.yaml).
    await paceStubAgent({ narrateForMs: 20_000, narrateEveryMs: 2000, replyAckRetryMs: 2000 });

    const { issueNumber, startedAt } = await turns.trigger();
    const created = await turns.runCreated(startedAt);
    console.log(`  [resilience] rolling the orchestrator while ${created.name} is in flight`);
    await rollOrchestrator();

    // Second trigger on the SAME issue -> same session_id -> the same
    // conversation workflow, which already has the run, instead of a new one.
    await turns.trigger({ onIssue: issueNumber });

    const comment = await waitFor(
      `the recovered reply on issue #${issueNumber}`,
      async () => {
        const posted = (await fakeGithubRequests()).filter(
          (r) =>
            r.method === "POST" &&
            r.path === `/repos/${OWNER}/${REPO}/issues/${issueNumber}/comments` &&
            typeof r.body === "string" &&
            r.body.includes(STUB_REPLY_MARKER),
        );
        return posted.length > 0 ? posted[posted.length - 1] : undefined;
      },
      { timeoutMs: GATEWAY_POLL_BUDGET_MS },
    );
    expect(comment).toBeDefined();

    // The point of reusing the run rather than re-delegating: the original run
    // produced the answer, so a second AgentRun would mean the work was done
    // twice (and on a real coding agent, a second branch and a second PR).
    const runs = await agentRunsSince(startedAt);
    expect(runs).toHaveLength(1);
    expect(runs[0]?.name).toBe(created.name);

    // The run reaching `Succeeded` is evidence its reply was delivered rather
    // than its hold having simply timed out.
    const run = await turns.runTerminal(startedAt);
    expect(run.phase).toBe("Succeeded");
  });
});
