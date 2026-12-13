import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { requireLocalClusterContext } from "../support/guard.js";
import {
  kubectl,
  kubectlJson,
  kubectlApplyStdin,
  waitFor,
  withPortForward,
  fetchThrough,
} from "../support/k8s.js";

/**
 * MCP support against the REAL deployed stack (ADR 0045): the mcp-broker
 * discovering a real in-cluster MCP server into its status, enforcing the
 * server's per-tool policy (`spec.tools[]`, default-deny), and proxying a real
 * tools/call under a per-user token. There is no MCPTool kind any more
 * (docs/adr/0065): agents bind a server's tools directly.
 *
 * The contract between the engine client, the broker and the Go activity is
 * covered hermetically by `mcp-broker-contract.e2e.ts`. This covers the hops
 * that one cannot see, each of which has a scalp in this repo's history:
 *
 *   - whether the chart's hand-copied Role grants each process the mcpservers
 *     it watches. core-controller's ClusterRole shipped missing a kind twice, the
 *     broker's Role once, the orchestrator's once — every one crashloops rather
 *     than degrading, several screens into a log about something else.
 *   - whether the broker's REAL informer picks up an MCPServer and writes its
 *     discoveredTools and Ready condition, which a fake k8s client cannot
 *     prove it would.
 *   - whether the delegated token actually survives the whole path — engine →
 *     broker → the upstream server — and arrives as the CALLER, which the fake
 *     server's `whoami` reflects back so the test can see it.
 *
 * The only stub is the MCP server itself (orchestrator/apps/fake-mcp-server), deployed by the
 * community-components e2e overlay. Everything else runs for real. Objects are
 * namespaced and deleted in afterAll.
 */

requireLocalClusterContext();

const SERVER = "e2e-fake-mcp";
const BROKER_SERVICE = "agent-controller-mcp-broker";
// Must equal e2e/scripts/bootstrap-secrets.sh's MCP_BROKER_TOKEN.
const BROKER_TOKEN = "e2e-mcp-broker-token";
const FAKE_URL = "http://fake-mcp-server.controller-agent.svc.cluster.local:8080/mcp";

const serverManifest = (tools: string) => `
apiVersion: core.aktis.ai/v1alpha2
kind: MCPServer
metadata:
  name: ${SERVER}
  labels: { e2e: "true" }
spec:
  transport: streamable-http
  url: ${FAKE_URL}
  displayName: "Fake MCP"
  # Declaring an identity provider makes invocation run AS THE USER: the broker
  # requires a delegated token and never falls back to a shared credential.
  identity:
    identityProviders:
      - github
  access:
    allowedRoles: [engineering]
  # Default-deny: only the tools listed here are exposed.
  tools:
${tools}
`;

const expose = (remote: string, extra = "") => `    - name: ${remote}\n${extra}`;

interface MCPServerStatus {
  status?: {
    discoveredTools?: { name: string; description?: string; inputSchema?: unknown }[];
    conditions?: { type: string; status: string }[];
  };
}

async function deleteIfPresent(kind: string, name: string) {
  await kubectl(["delete", kind, name, "--ignore-not-found", "--wait=false"]).catch(() => "");
}

beforeAll(async () => {
  await deleteIfPresent("mcpserver", SERVER);
});

afterAll(async () => {
  await deleteIfPresent("mcpserver", SERVER);
});

describe("the CRDs this branch generates are the ones installed", () => {
  it("has the mcpservers CRD, serving v1alpha2", async () => {
    const names = await kubectl(["get", "crd", "-o", "name"]);
    expect(names).toContain("mcpservers.core.aktis.ai");
    const served = await kubectl([
      "get",
      "crd",
      "mcpservers.core.aktis.ai",
      "-o",
      "jsonpath={.spec.versions[?(@.served==true)].name}",
    ]);
    expect(served.trim()).toBe("v1alpha2");
  });

  it("serves the MCPServer.spec fields the broker reads", async () => {
    const props = await kubectl([
      "get",
      "crd",
      "mcpservers.core.aktis.ai",
      "-o",
      'jsonpath={.spec.versions[?(@.name=="v1alpha2")].schema.openAPIV3Schema.properties.spec.properties}',
    ]);
    for (const field of ["transport", "url", "tools", "exposeUnlistedTools", "identity", "access", "secretEnv"]) {
      expect(props, `MCPServer.spec is missing ${field}`).toContain(field);
    }
  });
});

/**
 * The namespaced Role bound to a Deployment's ServiceAccount, found by a label
 * selector rather than named — the chart's fullname depends on the release name,
 * so a hardcoded Role name reads a different install as "RBAC is broken".
 */
async function roleForSelector(selector: string): Promise<{
  rules: { apiGroups: string[]; resources: string[]; verbs: string[] }[];
}> {
  const serviceAccount = (
    await kubectl(["get", "deploy", "-l", selector, "-o", "jsonpath={.items[0].spec.template.spec.serviceAccountName}"])
  ).trim();
  expect(serviceAccount, `no Deployment matched ${selector}`).not.toBe("");

  const bindings = await kubectlJson<{
    items: { roleRef: { name: string }; subjects?: { kind: string; name: string }[] }[];
  }>(["get", "rolebinding", "-o", "json"]);
  const binding = bindings.items.find((b) =>
    (b.subjects ?? []).some((s) => s.kind === "ServiceAccount" && s.name === serviceAccount),
  );
  expect(binding, `nothing binds a Role to ${serviceAccount}`).toBeDefined();

  return kubectlJson(["get", "role", binding!.roleRef.name, "-o", "json"]);
}

const grantedKinds = (role: { rules: { apiGroups: string[]; resources: string[] }[] }) =>
  new Set(
    role.rules
      .filter((rule) => rule.apiGroups.includes("core.aktis.ai"))
      .flatMap((rule) => rule.resources),
  );

describe("the chart grants every process the MCP kinds it watches", () => {
  it("lets the mcp-broker read MCPServers and write their status", async () => {
    // The broker's watch 403s at startup and crashloops without these; it
    // writes discoveredTools and Ready/Degraded to the status subresource.
    const granted = grantedKinds(await roleForSelector("app.kubernetes.io/name=mcp-broker"));
    for (const kind of ["mcpservers", "mcpservers/status"]) {
      expect([...granted], `the mcp-broker Role is missing ${kind}`).toContain(kind);
    }
    // MCPTool is gone (docs/adr/0065); nothing should still ask for it.
    expect([...granted]).not.toContain("mcptools");
  });

  it("lets the mcp-broker read the discovery Secrets a server names", async () => {
    const role = await roleForSelector("app.kubernetes.io/name=mcp-broker");
    const secretVerbs = role.rules
      .filter((r) => r.apiGroups.includes("") && r.resources.includes("secrets"))
      .flatMap((r) => r.verbs);
    expect(secretVerbs).toContain("get");
  });

  it("lets catalog-sync read MCPServers, so the planner can see their tools", async () => {
    // MCP tools reach the catalog from each server's discoveredTools and
    // spec.tools[] policy. Without this the informer's initial LIST 403s and
    // catalog-sync crashloops; missing-but-quiet, every MCP tool is absent.
    const granted = grantedKinds(await roleForSelector("app.kubernetes.io/component=catalog-sync"));
    expect([...granted]).toContain("mcpservers");
    expect([...granted]).not.toContain("mcptools");
  });
});

describe("the broker discovers the fake server into its status", () => {
  beforeAll(async () => {
    await kubectlApplyStdin(serverManifest(`${expose("echo")}${expose("whoami")}`));
  });

  it("reports the server's full inventory on status, with schemas", async () => {
    const status = await waitFor(
      "the MCPServer status carries the discovered tools",
      async () => {
        const server = await kubectlJson<MCPServerStatus>(["get", "mcpserver", SERVER, "-o", "json"]);
        return server.status?.discoveredTools?.length ? server.status : undefined;
      },
      { timeoutMs: 90_000 },
    );

    // discoveredTools is a report, not a grant: the fake server advertises all
    // three, so the status lists all three, boom included, though only echo and
    // whoami are in spec.tools[].
    const names = (status.discoveredTools ?? []).map((t) => t.name);
    for (const t of ["echo", "whoami", "boom"]) {
      expect(names, `status is missing ${t}`).toContain(t);
    }
    const echo = status.discoveredTools?.find((t) => t.name === "echo");
    expect(echo?.inputSchema, "echo's inputSchema is copied verbatim").toBeDefined();
    expect(status.conditions?.find((c) => c.type === "Ready")?.status).toBe("True");
  });

  it("stops proxying a tool once the operator disables it", async () => {
    // Re-apply the server with whoami withdrawn (disabled keeps the policy on
    // record). The broker must refuse it, rather than keep a stale grant.
    await kubectlApplyStdin(serverManifest(`${expose("echo")}${expose("whoami", "      disabled: true\n")}`));

    await waitFor(
      "the broker refuses the disabled whoami",
      async () => ((await callStatus("whoami", 18084)) === 404 ? true : undefined),
      { timeoutMs: 90_000 },
    );
    // The still-listed tool keeps working.
    expect(await callStatus("echo", 18084)).toBe(200);

    // Restore both for the invocation block below.
    await kubectlApplyStdin(serverManifest(`${expose("echo")}${expose("whoami")}`));
    await waitFor(
      "whoami is proxied again",
      async () => ((await callStatus("whoami", 18084)) === 200 ? true : undefined),
      { timeoutMs: 90_000 },
    );
  });
});

/**
 * Who the engine says is calling (the broker checks it against the server's
 * and the tool's access, and fails closed without it). Holds the test
 * server's allowedRoles.
 */
const CALLER = { roles: ["engineering"], principals: [] as string[] };

/** POSTs a call to `tool` through the broker with a delegated token; returns the HTTP status. */
async function callStatus(tool: string, localPort: number): Promise<number> {
  return withPortForward(BROKER_SERVICE, 8080, localPort, async (_url, forward) => {
    const res = await fetchThrough(forward, `/servers/${SERVER}/tools/${tool}/call`, {
      method: "POST",
      headers: {
        "content-type": "application/json",
        authorization: `Bearer ${BROKER_TOKEN}`,
        "x-delegated-token": "t",
      },
      body: JSON.stringify({ arguments: { text: "probe" }, caller: CALLER }),
    });
    return res.status;
  });
}

describe("the broker proxies a real call as the caller", () => {
  const callPath = (tool: string) => `/servers/${SERVER}/tools/${tool}/call`;

  it("forwards the caller's delegated token all the way to the server", async () => {
    // whoami reflects the Bearer it received. A shared-credential fallback would
    // reflect something else; the delegated token arriving is the whole point of
    // ADR 0045 §5, end to end.
    const DELEGATED = "alice-e2e-delegated-token";
    const result = await withPortForward(BROKER_SERVICE, 8080, 18085, async (_url, forward) => {
      const res = await fetchThrough(forward, callPath("whoami"), {
        method: "POST",
        headers: {
          "content-type": "application/json",
          authorization: `Bearer ${BROKER_TOKEN}`,
          "x-delegated-token": DELEGATED,
        },
        body: JSON.stringify({ arguments: {}, caller: CALLER }),
      });
      expect(res.status).toBe(200);
      return (await res.json()) as { result: string; isError: boolean };
    });

    expect(result.isError).toBe(false);
    expect(result.result, "the delegated token must arrive at the server as the caller").toContain(DELEGATED);
  });

  it("echoes arguments through the real MCP round trip", async () => {
    const result = await withPortForward(BROKER_SERVICE, 8080, 18086, async (_url, forward) => {
      const res = await fetchThrough(forward, callPath("echo"), {
        method: "POST",
        headers: {
          "content-type": "application/json",
          authorization: `Bearer ${BROKER_TOKEN}`,
          "x-delegated-token": "t",
        },
        body: JSON.stringify({ arguments: { text: "e2e-hello" }, caller: CALLER }),
      });
      expect(res.status).toBe(200);
      return (await res.json()) as { result: string };
    });
    expect(result.result).toContain("e2e-hello");
  });

  it("fails closed when the caller presents no delegated token", async () => {
    // The server declares identityProviders, so a call with no x-delegated-token
    // is refused 403 — never run on the discovery credential.
    const status = await withPortForward(BROKER_SERVICE, 8080, 18087, async (_url, forward) => {
      const res = await fetchThrough(forward, callPath("whoami"), {
        method: "POST",
        headers: { "content-type": "application/json", authorization: `Bearer ${BROKER_TOKEN}` },
        body: JSON.stringify({ arguments: {}, caller: CALLER }),
      });
      return res.status;
    });
    expect(status).toBe(403);
  });

  it("rejects a bad broker token with 401", async () => {
    const status = await withPortForward(BROKER_SERVICE, 8080, 18088, async (_url, forward) => {
      const res = await fetchThrough(forward, callPath("whoami"), {
        method: "POST",
        headers: {
          "content-type": "application/json",
          authorization: "Bearer not-the-token",
          "x-delegated-token": "t",
        },
        body: JSON.stringify({ arguments: {}, caller: CALLER }),
      });
      return res.status;
    });
    expect(status).toBe(401);
  });

  it("refuses an unlisted tool with 404", async () => {
    // boom is advertised by the server but not in spec.tools[] and the server
    // does not set exposeUnlistedTools, so the broker refuses to proxy it even
    // though it exists (default-deny; the operator is truth for permission).
    const status = await withPortForward(BROKER_SERVICE, 8080, 18089, async (_url, forward) => {
      const res = await fetchThrough(forward, callPath("boom"), {
        method: "POST",
        headers: {
          "content-type": "application/json",
          authorization: `Bearer ${BROKER_TOKEN}`,
          "x-delegated-token": "t",
        },
        body: JSON.stringify({ arguments: {}, caller: CALLER }),
      });
      return res.status;
    });
    expect(status).toBe(404);
  });
});
