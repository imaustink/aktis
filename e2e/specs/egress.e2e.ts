import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { requireLocalClusterContext } from "../support/guard.js";
import { claimRuns, cleanupAgentRunsSince, kubectl, kubectlApplyStdin, kubectlJson, runsMark, waitFor } from "../support/k8s.js";
import {
  agentRunDetailsSince,
  applyEventTrigger,
  applyManifest,
  deleteEventFixtures,
  deleteSecret,
  invokeEventOnceMatched,
  runSuffix,
  upsertSecret,
  waitForInvocation,
  waitForReady,
  webhookEnvelope,
  type Condition,
} from "../support/events.js";

requireLocalClusterContext();

/**
 * Agent pod egress through the aktis egress proxy (docs/adr/0065 §5), with
 * egress on as the chart ships it (values-e2e.yaml) and `stub-agent` making
 * the requests ([stub-fetch] directives, catalog/agents/stub-agent/src/probes.ts).
 * The upstream is fake-https-echo (e2e/manifests/fake-https-echo.yaml), which
 * answers with the Authorization header it received:
 *
 *   :8443  in the Agent's EgressPolicy WITH auth (secretKeyRef). The proxy
 *          terminates TLS, so the pod sees a certificate from the aktis CA,
 *          and the upstream sees the Secret's token, not the pod's placeholder.
 *   :9443  in the policy without auth: tunnelled. The pod sees the upstream's
 *          own certificate, and its own (absent) Authorization.
 *   :10443 in no policy: the proxy refuses the CONNECT (403).
 *   direct to :9443, bypassing the proxy: the run's default-deny
 *          NetworkPolicy must stop it. That half needs a node that enforces
 *          NetworkPolicy. ferry enforces it in per-pod VMs (ferry-netpol), but
 *          its shared machine nodes (label ferry.dev/mode=shared: stock
 *          containerd, plain CNI plugins, only kube-proxy and CoreDNS as
 *          DaemonSets) enforce none, so there the test is skipped, saying why.
 */

const FIXTURE = "egress";
const ID = runSuffix();
const AGENT = `e2e-egress-${ID}`;
const POLICY = `e2e-egress-${ID}`;
const SECRET = `e2e-egress-token-${ID}`;
const TOKEN = `e2e-egress-token-value-${ID}`;
const HOST = "fake-https-echo.controller-agent.svc.cluster.local";
const AUTH_ORIGIN = `https://${HOST}:8443`;
const TUNNEL_ORIGIN = `https://${HOST}:9443`;
const DENIED_ORIGIN = `https://${HOST}:10443`;

const label = { e2e: "true", "e2e.aktis.ai/event-fixture": FIXTURE };

const resultText = (record: { result?: unknown; error?: string }) =>
  typeof record.result === "string" ? record.result : JSON.stringify(record.result ?? record.error ?? "");

/** The reply line the stub writes for one fetch. */
function fetchLine(reply: string, url: string, direct = false): string {
  const prefix = `fetch ${url}${direct ? " direct" : ""}: `;
  const line = reply.split("\n").find((l) => l.startsWith(prefix));
  expect(line, `the reply has no line for ${url}${direct ? " (direct)" : ""}:\n${reply}`).toBeDefined();
  return (line as string).slice(prefix.length);
}

describe("ADR 0065 §5: agent pod egress through the proxy", () => {
  let startedAt: Date;
  let reply = "";

  beforeAll(async () => {
    startedAt = await runsMark();
    claimRuns({ kind: "goal", includes: ID });

    const cm = await kubectlJson<{ data?: Record<string, string> }>(["get", "configmap", "agent-controller-egress"]).catch(
      () => ({ data: {} as Record<string, string> }),
    );
    expect(cm.data?.EGRESS_ENABLED, "values-e2e.yaml must turn egress on (agent-controller-egress ConfigMap)").toBe("true");

    await applyManifest("fake-https-echo.yaml");
    await kubectl(["rollout", "status", "deploy/fake-https-echo", "--timeout=180s"]);
    await upsertSecret(SECRET, "token", TOKEN, label);

    await kubectlApplyStdin(
      JSON.stringify({
        apiVersion: "core.aktis.ai/v1alpha2",
        kind: "EgressPolicy",
        metadata: { name: POLICY, labels: label },
        spec: {
          destinations: [
            {
              origin: AUTH_ORIGIN,
              auth: { header: "Authorization", scheme: "bearer", secretKeyRef: { name: SECRET, key: "token" } },
            },
            { origin: TUNNEL_ORIGIN },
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
              description: "E2E egress test double. Never delegate to it.",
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
    await applyEventTrigger(
      `e2e-egress-${ID}`,
      {
        sourceRef: "generic-hmac",
        match: { cel: `has(body.e2eEgress) && body.e2eEgress == "${ID}"` },
        params: { directive: "body.directive" },
        target: { agentRef: AGENT, promptTemplate: `e2e egress ${ID}` },
      },
      FIXTURE,
    );
    await waitForReady("eventtrigger", `e2e-egress-${ID}`, "True", "Resolved");

    const directive = [
      `[stub-fetch ${AUTH_ORIGIN}/auth auth]`,
      `[stub-fetch ${TUNNEL_ORIGIN}/tunnel]`,
      `[stub-fetch ${DENIED_ORIGIN}/denied]`,
      `[stub-fetch ${TUNNEL_ORIGIN}/direct direct]`,
    ].join(" ");
    const r = await invokeEventOnceMatched(() => webhookEnvelope("generic-hmac", { e2eEgress: ID, directive }));
    expect(r.status, JSON.stringify(r.body)).toBe(202);
    const record = await waitForInvocation(r.body.id as string);
    reply = resultText(record);
    expect(record.status, reply).toBe("succeeded");
  });

  afterAll(async () => {
    await deleteEventFixtures(FIXTURE);
    await kubectl(["delete", "agent", AGENT, "--ignore-not-found", "--wait=false"]).catch(() => "");
    await kubectl(["delete", "egresspolicy", POLICY, "--ignore-not-found", "--wait=false"]).catch(() => "");
    await deleteSecret(SECRET);
    await cleanupAgentRunsSince(startedAt);
  });

  it("the run's pod is wired to the proxy and isolated by its own NetworkPolicy", async () => {
    const run = (await agentRunDetailsSince(startedAt)).find((r) => r.agentRef === AGENT);
    expect(run, "the egress run's AgentRun").toBeDefined();
    const job = await kubectlJson<{
      spec: { template: { spec: { containers: { env?: { name: string; value?: string }[] }[] } } };
    }>(["get", "job", run!.jobName as string]);
    const env = new Map((job.spec.template.spec.containers[0]?.env ?? []).map((e) => [e.name, e.value]));
    expect(env.has("HTTPS_PROXY")).toBe(true);
    expect(env.get("AKTIS_EGRESS")).toBe("proxy");
    expect(env.get("NODE_EXTRA_CA_CERTS")).toBeTruthy();
    // The policy itself (default-deny egress, owned by the run).
    const policies = await kubectlJson<{ items: { metadata: { name: string; ownerReferences?: { name: string }[] }; spec: { policyTypes?: string[] } }[] }>([
      "get",
      "networkpolicy",
    ]);
    const mine = policies.items.find((p) => p.metadata.ownerReferences?.some((o) => o.name === run!.name));
    expect(mine, `a NetworkPolicy owned by AgentRun ${run!.name}`).toBeDefined();
    expect(mine!.spec.policyTypes).toContain("Egress");
  });

  /** Why the run's NetworkPolicy can't be enforced where its pod ran, or "" if it can. */
  async function netpolUnenforcedReason(): Promise<string> {
    const run = (await agentRunDetailsSince(startedAt)).find((r) => r.agentRef === AGENT);
    if (!run?.jobName) return "";
    const pods = await kubectlJson<{ items: { spec: { nodeName?: string } }[] }>([
      "get",
      "pods",
      "-l",
      `job-name=${run!.jobName as string}`,
    ]);
    const nodeName = pods.items[0]?.spec.nodeName;
    if (!nodeName) return "";
    const node = await kubectlJson<{ metadata: { labels?: Record<string, string> } }>(["get", "node", nodeName]);
    return node.metadata.labels?.["ferry.dev/mode"] === "shared"
      ? `the run's pod ran on ${nodeName}, a ferry shared machine node, which does not enforce NetworkPolicy`
      : "";
  }

  it("an allowed origin with auth: TLS intercepted by the aktis CA, the real credential injected", () => {
    const line = fetchLine(reply, `${AUTH_ORIGIN}/auth`);
    expect(line).toMatch(/^200 issuer=aktis egress proxy CA /);
    expect(line).toContain(`"authorization":"Bearer ${TOKEN}"`);
    expect(line, "the pod's placeholder must not reach the upstream").not.toContain("aktis-placeholder");
  });

  it("an allowed origin without auth is tunnelled untouched", () => {
    const line = fetchLine(reply, `${TUNNEL_ORIGIN}/tunnel`);
    expect(line).toMatch(/^200 issuer=aktis e2e upstream CA /);
    expect(line).toContain('"authorization":null');
  });

  it("an origin in no policy is refused by the proxy", () => {
    expect(fetchLine(reply, `${DENIED_ORIGIN}/denied`)).toMatch(/^error proxy refused CONNECT with 403/);
  });

  it("going around the proxy is blocked by the NetworkPolicy", async (ctx) => {
    const noNetpolReason = await netpolUnenforcedReason();
    if (noNetpolReason) {
      console.warn(`skipping the bypass check: ${noNetpolReason}`);
      ctx.skip(noNetpolReason);
    }
    expect(fetchLine(reply, `${TUNNEL_ORIGIN}/direct`, true)).toMatch(/^error /);
  });
});
