import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { requireLocalClusterContext } from "../support/guard.js";
import { waitForAgentInCatalog } from "../support/qdrant.js";
import { claudeCredentialSubjects, seedClaudeCredential, seedClaudeLogin } from "../support/credential-store.js";
import { cleanupAgentRunsSince, claimRuns, kubectl, kubectlApplyStdin, kubectlJson, runsMark, waitFor } from "../support/k8s.js";
import {
  STUB_REPLY_MARKER,
  agentRunDetailsSince,
  applyEventTrigger,
  applyManifest,
  deleteEventFixtures,
  githubWebhookSecret,
  issueActivity,
  runSuffix,
  waitForReady,
  withGateway,
  type Condition,
} from "../support/events.js";
import { issueLabeledPayload, postGithubDelivery } from "../support/webhook.js";

requireLocalClusterContext();

/**
 * A Remote Control login that dies, on the label-triggered path (prod,
 * 2026-12-19). The `ai-review` run's linked login had expired and its refresh
 * token was refused. The egress proxy answered with a 502, the CLI retried it
 * as an outage, and the run "succeeded" with the error text as its review.
 * Nobody was asked to link again (docs/adr/0027, amendment 2026-12-19).
 *
 * The whole chain is real except the model: a labeled issue, the trigger, the
 * pre-flight, the AgentRun, the egress proxy holding the login, the gateway's
 * renewal, the orchestrator's recovery and the gateway's resubmission.
 * stub-agent's `[stub-claude <url>]` does what the CLI does with its login: it
 * sends the access token from its placeholder login file through the proxy, and
 * on a 401 fails the run with `claude_remote_auth_expired`.
 *
 *   1. github:<sender> holds an EXPIRED claude-remote login with no refresh
 *      token, so the gateway can't renew it (and never calls Anthropic).
 *   2. The label launches the run. The proxy answers its request with a 401,
 *      not a 502, and the run fails with claude_remote_auth_expired.
 *   3. The orchestrator drops the dead login and parks the turn link-required.
 *      The gateway posts the link prompt on the issue.
 *   4. A fresh login lands (seeded here: no hermetic test can do the PTY
 *      `claude login`). The gateway re-submits the event with no second label,
 *      and the resumed run's request reaches the upstream with the fresh token.
 *
 * The upstream is fake-https-echo :8443, which echoes the Authorization it got.
 * The proxy's claudeOAuth injection doesn't care which origin it fronts.
 */

const FIXTURE = "claude-relink";
const ID = runSuffix();
// This file's own sender (values-e2e.yaml githubIdentities, the allowlist a
// webhook sender must be on), so github:<sender> is no other spec's subject.
const SENDER = "e2e-relink-user";
const SUBJECT = `github:${SENDER}`;
const OWNER = "e2e-org";
const REPO = "e2e-repo";
const LABEL = `e2e-relink-${ID}`;
// One issue per attempt: a retry must not count the first attempt's comments.
let attempt = 0;
const nextIssue = () => 91_000 + (Date.now() % 8_000) + 997 * attempt++;
const AGENT = `e2e-relink-${ID}`;
const POLICY = `e2e-relink-${ID}`;
const HOST = "fake-https-echo.controller-agent.svc.cluster.local";
const ORIGIN = `https://${HOST}:8443`;
const URL_ = `${ORIGIN}/v1/messages`;
const DEAD_TOKEN = `sk-ant-oat01-e2e-dead-${ID}`;
const FRESH_TOKEN = `sk-ant-oat01-e2e-fresh-${ID}`;
// What the pod holds in place of the login (egressproxy's placeholder for a
// claudeOAuth credential with identityProvider claude-remote).
const PLACEHOLDER = "aktis-placeholder-claudeoauth-idp-claude-remote";

const label = { e2e: "true", "e2e.aktis.ai/event-fixture": FIXTURE };
// chat.ts's ANY_LINK_PROMPT takes a one-word provider; this one is "Claude
// Remote Control".
const LINK_PROMPT = /link your [^\]]*?account/i;

describe("an expired Claude login on a label-triggered run asks for a link and resumes", () => {
  let startedAt: Date;
  let secret: string;

  beforeAll(async () => {
    startedAt = await runsMark();
    claimRuns({ kind: "goal", includes: ID });
    secret = await githubWebhookSecret();

    await applyManifest("fake-https-echo.yaml");
    await kubectl(["rollout", "status", "deploy/fake-https-echo", "--timeout=180s"]);
    await kubectlApplyStdin(
      JSON.stringify({
        apiVersion: "core.aktis.ai/v1alpha2",
        kind: "EgressPolicy",
        metadata: { name: POLICY, labels: label },
        spec: {
          destinations: [
            {
              origin: ORIGIN,
              auth: { header: "Authorization", scheme: "bearer", claudeOAuth: { identityProvider: "claude-remote" } },
            },
          ],
        },
      }),
    );
    await kubectlApplyStdin(
      JSON.stringify({
        apiVersion: "core.aktis.ai/v1alpha2",
        kind: "Agent",
        metadata: { name: AGENT, labels: label },
        spec: {
          runtimeRef: { name: "stub-agent" },
          access: { allowedRoles: ["reader", "writer"], tier: "standard" },
          egressPolicyRefs: [{ name: POLICY }],
          template: {
            inline: {
              description: "E2E relink test double. Never delegate to it.",
              orchestratorPrompt: "Do not delegate to this agent; it is an e2e test double.",
              systemPrompt: "Unused: the stub makes no model call.",
            },
          },
        },
      }),
    );
    await waitFor(
      `Agent ${AGENT} to serve a revision`,
      async () => {
        const a = await kubectlJson<{ status?: { servingRevision?: string; conditions?: Condition[] } }>(["get", "agent", AGENT]);
        return a.status?.conditions?.find((c) => c.type === "Ready")?.status === "True" && a.status.servingRevision ? true : undefined;
      },
      { timeoutMs: 120_000 },
    );
    // Served is not yet resolvable: the turn reads the agent from the
    // engine's catalog, which catalog-sync fills on its own schedule.
    await waitForAgentInCatalog(AGENT);
    await applyEventTrigger(
      AGENT,
      {
        sourceRef: "github",
        match: {
          cel: `headers["x-github-event"] == "issues" && body.action == "labeled" && body.label.name == "${LABEL}"`,
        },
        params: {
          repository: "body.repository.full_name",
          number: "body.issue.number",
          description: "body.issue.body",
          label: "body.label.name",
        },
        sessionKey: "github:{{repository}}#{{number}}",
        target: { agentRef: AGENT, promptTemplate: `e2e relink ${ID} {{repository}}#{{number}}` },
        reply: { github: { repository: "{{repository}}", issueNumber: "{{number}}", result: true, removeLabel: "{{label}}" } },
      },
      FIXTURE,
    );
    await waitForReady("eventtrigger", AGENT, "True", "Resolved");
  });

  afterAll(async () => {
    await deleteEventFixtures(FIXTURE);
    await kubectl(["delete", "agent", AGENT, "--ignore-not-found", "--wait=false"]).catch(() => "");
    await kubectl(["delete", "egresspolicy", POLICY, "--ignore-not-found", "--wait=false"]).catch(() => "");
    await cleanupAgentRunsSince(startedAt);
  });

  it("prompts on the issue, drops the dead login, and re-runs once a fresh one lands", async () => {
    const ISSUE = nextIssue();
    // stub-agent's runtime declares claude and claude-remote: the setup-token
    // is fine, only the Remote Control login is dead. Seeded per attempt: a
    // retry follows one that replaced it with a fresh login.
    await seedClaudeCredential(SUBJECT, "setup-token");
    await seedClaudeLogin(SUBJECT, { accessToken: DEAD_TOKEN, expired: true });
    const { status } = await withGateway((forward) =>
      postGithubDelivery(
        forward,
        "issues",
        issueLabeledPayload({
          owner: OWNER,
          repo: REPO,
          issueNumber: ISSUE,
          label: LABEL,
          senderLogin: SENDER,
          title: "e2e: relink",
          body: `[stub-claude ${URL_}]`,
        }),
        secret,
      ),
    );
    expect(status).toBe(202);

    // 2-3: the run's request is refused as logged out, the run fails with the
    // auth code, and the turn parks on a link prompt on the issue.
    const prompt = await waitFor(
      `the link prompt on issue #${ISSUE}`,
      async () => (await issueActivity(OWNER, REPO, ISSUE)).comments.find((c) => LINK_PROMPT.test(c.text)),
      // A Claude link waits on a PTY flow bounded at 30s, behind whatever else
      // the cluster is doing.
      { timeoutMs: 240_000, intervalMs: 1_000 },
    );
    // Seeded straight away: the gateway waits only values-e2e.yaml's
    // resumeWaitMs for the link before calling it abandoned.
    await seedClaudeLogin(SUBJECT, { accessToken: FRESH_TOKEN });
    expect(prompt.text).toMatch(/Claude Remote Control/);

    const first = (await agentRunDetailsSince(startedAt)).filter((r) => r.agentRef === AGENT);
    expect(first.length, "the label launched the run that hit the dead login").toBeGreaterThanOrEqual(1);

    // 4: the gateway re-submits the event once the link lands, with no second
    // label, and the resumed run's request reaches the upstream with the
    // fresh login. The echo can't show that token: the proxy redacts the
    // login out of every response body, so the pod reads the placeholder
    // back. Two things prove it anyway: the proxy never forwards a
    // placeholder (it drops the header), so an echoed placeholder means a
    // real token went upstream; and on the dead login the proxy answers 401
    // without forwarding, so the 200 means that token was the fresh one.
    const result = await waitFor(
      `the resumed run's result on issue #${ISSUE}`,
      async () => (await issueActivity(OWNER, REPO, ISSUE)).comments.find((c) => c.text.includes(STUB_REPLY_MARKER)),
      { timeoutMs: 300_000 },
    );
    const line = result.text.split("\n").find((l) => l.startsWith(`claude ${URL_}: `));
    expect(line, `the reply has no line for ${URL_}:\n${result.text}`).toBeDefined();
    expect(line).toMatch(/: 200 /);
    expect(line, "the proxy injected the login and redacted it from the echo").toContain(
      `"authorization":"Bearer ${PLACEHOLDER}"`,
    );
    for (const token of [FRESH_TOKEN, DEAD_TOKEN]) {
      expect(result.text, "the pod never sees a login token").not.toContain(token);
    }

    const runs = (await agentRunDetailsSince(startedAt)).filter((r) => r.agentRef === AGENT);
    expect(runs.length, "one run on the dead login, one after the link").toBeGreaterThanOrEqual(2);

    // Nothing ever reported the error as finished work.
    const comments = (await issueActivity(OWNER, REPO, ISSUE)).comments;
    expect(comments.filter((c) => c.text.includes(STUB_REPLY_MARKER))).toHaveLength(1);
    expect(comments.some((c) => /API Error: 50\d/.test(c.text))).toBe(false);
    expect(comments.filter((c) => LINK_PROMPT.test(c.text)), "one prompt, then the resumed result").toHaveLength(1);
    expect(await claudeCredentialSubjects("login")).toContain(SUBJECT);
  });
});
