import { execFile } from "node:child_process";
import { connect } from "node:net";
import { fetchThrough, kubectlArgs, localPortFor, openPortForward, waitFor, withPortForward, type PortForward } from "./k8s.js";

/**
 * Reads the orchestrator's REAL Qdrant, so a spec can assert on which
 * collection a turn wrote to.
 *
 * This exists because caller-supplied tools (docs/adr/0035) make a claim that
 * is invisible to every unit test: a consumer's ephemeral function definitions
 * are indexed into their OWN collection and the tool/skill/agent catalogs are
 * never touched. Unit tests mock or skip the Qdrant client
 * outright, so they can only prove which method the code MEANT to call — not
 * which collection ended up with points in it, and not that Qdrant accepted the
 * filter DSL at all. Both are exactly the kind of cross-component wiring this
 * suite exists for.
 *
 * Read-only on purpose. Nothing here creates or deletes a collection: the
 * collections under observation are the deployment's own, and a helper that
 * could drop one would eventually drop the catalog.
 */

/** Bundled qdrant subchart's Service (see agent-orchestrator's `qdrantUrl` helper). */
const QDRANT_SERVICE = "agent-controller-qdrant";
const QDRANT_PORT = 6333;
const LOCAL_PORT = 18063;

/**
 * The collections under observation, matching values-e2e.yaml.
 *
 * The catalog (tools, skills, agents) is indexed by the Temporal engine's
 * catalog-sync, under its `collectionPrefix: te-`. The unprefixed `tools` /
 * `skills` / `agents` were the removed in-process engine's index (docs/adr/0053)
 * and nothing writes them any more; a long-lived cluster may still carry them,
 * stale. `caller_tools` is agent-orchestrator's own caller-tool index (ADR 0035),
 * which the facade still owns.
 */
export const COLLECTIONS = {
  tools: "te-tools",
  skills: "te-skills",
  agents: "te-agents",
  callerTools: "caller_tools",
} as const;

/** Runs `body` against a port-forwarded Qdrant HTTP API. */
export async function withQdrant<T>(body: (baseUrl: string) => Promise<T>): Promise<T> {
  return withPortForward(QDRANT_SERVICE, QDRANT_PORT, LOCAL_PORT, body);
}

/**
 * A Qdrant forward the CALLER closes — for a spec that talks to Qdrant across
 * several tests and shouldn't re-spawn kubectl for each one.
 *
 * Uses a different local port than {@link withQdrant} on purpose: a spec holding
 * this open while some helper reaches for `withQdrant` would otherwise collide on
 * the same port and fail to bind, which surfaces as an unrelated connection error.
 */
export async function openQdrant(): Promise<PortForward> {
  return openPortForward(QDRANT_SERVICE, QDRANT_PORT, LOCAL_PORT + 1);
}

/** Qdrant's gRPC port, which the Go stores (agent-orchestrator, the engine) speak. */
const QDRANT_GRPC_PORT = 6334;

/**
 * A port-forward to Qdrant's gRPC port, for Go tests that drive the real
 * store (docs/adr/0056). Readiness is a TCP connect, not an HTTP request:
 * the gRPC listener does not answer HTTP/1.1.
 */
export async function openQdrantGrpc(): Promise<{ address: string; close: () => void }> {
  const localPort = localPortFor(LOCAL_PORT + 2);
  const child = execFile("kubectl", kubectlArgs(["port-forward", `svc/${QDRANT_SERVICE}`, `${localPort}:${QDRANT_GRPC_PORT}`]));
  let exited = false;
  child.on("exit", () => {
    exited = true;
  });
  try {
    await waitFor(
      `port-forward to ${QDRANT_SERVICE}:${QDRANT_GRPC_PORT} to accept connections`,
      async () => {
        if (exited) throw new Error(`kubectl port-forward svc/${QDRANT_SERVICE} exited`);
        return new Promise<true | undefined>((resolve) => {
          const socket = connect(localPort, "127.0.0.1");
          socket.once("connect", () => {
            socket.destroy();
            resolve(true);
          });
          socket.once("error", () => resolve(undefined));
        });
      },
      { timeoutMs: 30_000, intervalMs: 250 },
    );
  } catch (error) {
    child.kill();
    throw error;
  }
  return { address: `127.0.0.1:${localPort}`, close: () => child.kill() };
}

async function qdrantGet<T>(baseUrl: string, path: string): Promise<T> {
  const res = await fetchThrough({ baseUrl }, path);
  if (!res.ok) throw new Error(`e2e: qdrant GET ${path} failed: ${res.status} ${await res.text()}`);
  return (await res.json()) as T;
}

/** Names of every collection that currently exists. */
export async function listCollections(baseUrl: string): Promise<string[]> {
  const body = await qdrantGet<{ result: { collections: { name: string }[] } }>(baseUrl, "/collections");
  return body.result.collections.map((c) => c.name);
}

/**
 * Point count for one collection, or `undefined` when the collection does not
 * exist.
 *
 * `undefined` rather than a throw so a spec can distinguish "the collection was
 * never created" from "it exists and is empty" — those mean opposite things
 * about whether the feature is wired up.
 */
export async function pointCount(baseUrl: string, collection: string): Promise<number | undefined> {
  const res = await fetchThrough({ baseUrl }, `/collections/${collection}`);
  if (res.status === 404) return undefined;
  if (!res.ok) throw new Error(`e2e: qdrant collection ${collection} lookup failed: ${res.status} ${await res.text()}`);
  const body = (await res.json()) as { result: { points_count?: number } };
  return body.result.points_count ?? 0;
}

/** Point counts for every collection the orchestrator uses, in one port-forward. */
export async function allPointCounts(): Promise<Record<keyof typeof COLLECTIONS, number | undefined>> {
  return withQdrant(async (baseUrl) => ({
    tools: await pointCount(baseUrl, COLLECTIONS.tools),
    skills: await pointCount(baseUrl, COLLECTIONS.skills),
    agents: await pointCount(baseUrl, COLLECTIONS.agents),
    callerTools: await pointCount(baseUrl, COLLECTIONS.callerTools),
  }));
}

/**
 * Points in the engine's CATALOG collections (tools, skills, agents) whose
 * payload mentions `needle` anywhere, as `<collection>:<name>`.
 *
 * The way to ask "did anything of MINE land in the catalog" when other spec
 * files run concurrently: they legitimately add catalog entries (an MCP tool,
 * a Skill), so a point COUNT that held still in a serial suite no longer
 * does. Give what you send a token no one else uses and look for it.
 */
export async function catalogPointsMentioning(needle: string): Promise<string[]> {
  return withQdrant(async (baseUrl) => {
    const found: string[] = [];
    for (const key of ["tools", "skills", "agents"] as const) {
      const collection = COLLECTIONS[key];
      const res = await fetchThrough({ baseUrl }, `/collections/${collection}/points/scroll`, {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({ limit: 10_000, with_payload: true, with_vector: false }),
      });
      if (res.status === 404) continue;
      if (!res.ok) throw new Error(`e2e: qdrant scroll ${collection} failed: ${res.status} ${await res.text()}`);
      const body = (await res.json()) as { result: { points: { payload?: Record<string, unknown> }[] } };
      for (const p of body.result.points) {
        if (JSON.stringify(p.payload ?? {}).includes(needle)) {
          found.push(`${key}:${String(p.payload?.name ?? p.payload?.id ?? "?")}`);
        }
      }
    }
    return found;
  });
}

/**
 * The `name` payload field of every point in a collection.
 *
 * Payload only, never vectors: a spec asserts on WHICH definitions are indexed,
 * and pulling 1536-dimension vectors across a port-forward to answer that is
 * pure cost.
 */
export async function payloadNames(baseUrl: string, collection: string, limit = 200): Promise<string[]> {
  const res = await fetchThrough({ baseUrl }, `/collections/${collection}/points/scroll`, {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({ limit, with_payload: true, with_vector: false }),
  });
  if (!res.ok) throw new Error(`e2e: qdrant scroll ${collection} failed: ${res.status} ${await res.text()}`);
  // `name` on caller_tools points; the engine's catalog points carry the CR
  // name as `id` instead.
  const body = (await res.json()) as { result: { points: { payload?: { name?: string; id?: string } }[] } };
  return body.result.points.map((p) => p.payload?.name ?? p.payload?.id ?? "").filter((n) => n !== "");
}

/**
 * Waits until the engine's catalog holds an Agent: the point the workflow
 * reads when a forced agentRef turn resolves it (RetrievalActivities.
 * ResolveAgent). The Agent's Ready condition and servingRevision say the
 * controller compiled it, not that catalog-sync has embedded and indexed it,
 * which it does asynchronously from a watch. A turn dispatched in between
 * fails with "forced agent <id> does not exist or is not visible to this
 * caller" (egress.e2e.ts on main, 2026-12-19, CI under load).
 */
export async function waitForAgentInCatalog(agentId: string, timeoutMs = 120_000): Promise<void> {
  await waitFor(
    `Agent ${agentId} in the engine's catalog (${COLLECTIONS.agents})`,
    () =>
      withQdrant(async (baseUrl) => {
        const res = await fetchThrough({ baseUrl }, `/collections/${COLLECTIONS.agents}/points/scroll`, {
          method: "POST",
          headers: { "content-type": "application/json" },
          body: JSON.stringify({
            limit: 1,
            with_payload: false,
            with_vector: false,
            filter: { must: [{ key: "id", match: { value: agentId } }] },
          }),
        });
        if (res.status === 404) return undefined; // the collection is not there yet
        if (!res.ok) throw new Error(`e2e: qdrant scroll ${COLLECTIONS.agents} failed: ${res.status} ${await res.text()}`);
        const body = (await res.json()) as { result: { points: unknown[] } };
        return body.result.points.length > 0 ? true : undefined;
      }),
    { timeoutMs },
  );
}
