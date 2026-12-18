import { execFile } from "node:child_process";
import { promisify } from "node:util";
import { requireLocalClusterContext } from "./guard.js";
import { nextChange, startChangeFeed } from "./changes.js";
import { shouldRetainArtifacts } from "./retain-on-failure.js";

const exec = promisify(execFile);

export const NAMESPACE = "controller-agent";

/**
 * The leading arguments for EVERY kubectl spawn in this suite: the verified
 * context, pinned, and the namespace. Runs the guard rather than trusting that
 * the module-scope one ran, so a spec that forgot to import it still cannot
 * reach a cluster through this.
 *
 * `--context` is the part that matters: without it kubectl follows the
 * machine-wide current-context, which can change mid-run (see guard.ts).
 */
export function kubectlArgs(args: string[]): string[] {
  const pinned = ["--context", requireLocalClusterContext(), "-n", NAMESPACE, ...args];
  // The guard has passed: this process talks to the local cluster, so start
  // the change feed waitFor wakes on (support/changes.ts). Once per process.
  startChangeFeed((rest) => ["--context", requireLocalClusterContext(), "-n", NAMESPACE, ...rest], NAMESPACE);
  return pinned;
}

/** Runs kubectl (pinned by `kubectlArgs`) and returns stdout. */
export async function kubectl(args: string[]): Promise<string> {
  const { stdout } = await exec("kubectl", kubectlArgs(args), { maxBuffer: 32 * 1024 * 1024 });
  return stdout;
}

export async function kubectlJson<T = unknown>(args: string[]): Promise<T> {
  return JSON.parse(await kubectl([...args, "-o", "json"])) as T;
}

/**
 * `kubectl apply -f -` with `manifest` on stdin.
 *
 * Needed because the e2e manifests are templated before they are applied (see
 * ensureFakeGithub's checksum substitution) and writing the rendered YAML to a
 * temp file just to hand kubectl a path adds a cleanup path that can fail.
 */
export async function kubectlApplyStdin(manifest: string): Promise<string> {
  return new Promise((resolve, reject) => {
    const child = execFile(
      "kubectl",
      kubectlArgs(["apply", "-f", "-"]),
      { maxBuffer: 32 * 1024 * 1024 },
      (err, stdout, stderr) => (err ? reject(new Error(`kubectl apply -f - failed: ${stderr || err.message}`)) : resolve(stdout)),
    );
    child.stdin?.end(manifest);
  });
}

/**
 * Upper bound on a SINGLE probe attempt. Generous — a `kubectl get` on a loaded
 * minikube can take seconds — but finite, for the reason in {@link waitFor}.
 */
const PROBE_TIMEOUT_MS = 30_000;

/** The least time between two attempts of one waitFor, however often the cluster changes. */
const MIN_GAP_MS = 250;

/**
 * Races `promise` against `ms`, resolving to `TIMED_OUT` rather than throwing.
 *
 * A distinct sentinel instead of a rejection so {@link waitFor} can tell "this
 * attempt hung" apart from "this attempt failed", and report the difference.
 */
const TIMED_OUT = Symbol("probe-timed-out");
async function withDeadline<T>(promise: Promise<T>, ms: number): Promise<T | typeof TIMED_OUT> {
  let timer: ReturnType<typeof setTimeout> | undefined;
  try {
    return await Promise.race([
      promise,
      new Promise<typeof TIMED_OUT>((resolve) => {
        timer = setTimeout(() => resolve(TIMED_OUT), ms);
      }),
    ]);
  } finally {
    if (timer) clearTimeout(timer);
  }
}

/**
 * Polls `probe` until it returns a non-null/undefined value, or the timeout
 * elapses. Returns what the probe returned so callers can assert on it.
 *
 * Everything asynchronous in this system is eventually-consistent across at
 * least two processes (a webhook lands, the gateway relays, the orchestrator
 * runs a graph, a controller reconciles a CR, a Job schedules), so a bare
 * assertion after a fixed sleep is either flaky or slow. `describe` is
 * included in the timeout message because a bare "timed out" tells you
 * nothing about which of those hops stalled.
 *
 * **Every probe attempt is bounded** (`PROBE_TIMEOUT_MS`), and that is not
 * belt-and-braces. This used to `await probe()` unbounded, which meant a probe
 * that never settled made `timeoutMs` UNREACHABLE — the loop simply stopped,
 * forever, without ever re-checking the deadline. It is reachable: several probes
 * `fetch` through a `kubectl port-forward`, and a forward dropped by a busy
 * apiserver leaves a socket that never answers and a fetch with nothing to time
 * it out. Observed directly: a resilience run sat at 0% CPU for eight minutes,
 * no kubectl processes, no output, until vitest's own per-test timeout killed it
 * — reported as "the test timed out" with nothing about which hop stalled, which
 * is exactly the diagnosis this function exists to provide.
 *
 * A hung attempt is counted and reported rather than swallowed, because "12
 * attempts, all hung" and "12 attempts, condition never true" call for
 * completely different fixes.
 */
export async function waitFor<T>(
  describe: string,
  probe: () => Promise<T | undefined | null>,
  {
    timeoutMs = 120_000,
    intervalMs = 2_000,
    probeTimeoutMs = PROBE_TIMEOUT_MS,
  }: { timeoutMs?: number; intervalMs?: number; probeTimeoutMs?: number } = {},
): Promise<T> {
  const deadline = Date.now() + timeoutMs;
  let lastError: unknown;
  let hungAttempts = 0;
  let attempts = 0;
  while (Date.now() < deadline) {
    attempts++;
    try {
      // Bounded by whichever is sooner: the per-probe ceiling or what remains of
      // the overall budget -- so a hung probe can never overrun `timeoutMs` by
      // more than the rounding.
      const remaining = Math.max(0, deadline - Date.now());
      const value = await withDeadline(probe(), Math.min(probeTimeoutMs, remaining));
      if (value === TIMED_OUT) {
        hungAttempts++;
      } else if (value !== undefined && value !== null) {
        return value;
      }
    } catch (err) {
      // Probes routinely throw early on (a CR that doesn't exist yet makes
      // kubectl exit non-zero). Hold the last one to report if we time out --
      // a persistent error is far more useful than "condition never met".
      lastError = err;
    }
    // Until the next change in the cluster or a fake (support/changes.ts), or
    // `intervalMs`, whichever is first -- and never sooner than MIN_GAP_MS
    // after this attempt started, so a burst of events cannot spin probes.
    const started = Date.now();
    await nextChange(Math.max(0, Math.min(intervalMs, deadline - Date.now())));
    const gap = Math.min(MIN_GAP_MS, intervalMs) - (Date.now() - started);
    if (gap > 0) await new Promise((r) => setTimeout(r, gap));
  }
  throw new Error(
    `e2e: timed out after ${timeoutMs}ms waiting for ${describe} (${attempts} attempts` +
      (hungAttempts > 0 ? `, ${hungAttempts} of them hung and were abandoned` : "") +
      ")" +
      (lastError ? `; last probe error: ${lastError instanceof Error ? lastError.message : String(lastError)}` : ""),
  );
}

/**
 * Kubernetes stamps `metadata.creationTimestamp` in RFC3339 with **second**
 * precision -- `2026-07-31T14:07:05Z`, no milliseconds -- and truncates rather
 * than rounds.
 *
 * `since` is a host-side `new Date()` with millisecond precision. Comparing the
 * two directly loses a race that is invisible and total: a run created at
 * 14:07:05.800 is stamped `14:07:05Z`, which parses back as 14:07:05.000, so a
 * `since` of 14:07:05.200 excludes it -- permanently. The trigger appears to have
 * launched nothing, however long you poll.
 *
 * That is not a hypothetical. It made `resilience.e2e.ts` fail intermittently, on
 * a different test each run, with `timed out after 420000ms waiting for an
 * AgentRun to be created (204 attempts)` -- while the very turn in question had
 * *succeeded*: the agent replied and the gateway posted the reply to the issue,
 * mid-timeout. Whether a given turn hit it came down to where in the wall-clock
 * second its trigger happened to land, which is exactly the profile of a flake
 * that reads as a product bug.
 */
const K8S_TIMESTAMP_GRANULARITY_MS = 1_000;

/**
 * Extra slack for host-vs-node clock skew.
 *
 * minikube's VM clock drifts against the host (and jumps after the host sleeps),
 * and `creationTimestamp` comes from the apiserver on the node while `since` comes
 * from this process. Skew in the node-behind direction hides runs exactly like the
 * truncation above.
 *
 * This widening alone does NOT keep a PREVIOUS test's run out: tests are not
 * reliably seconds apart (one may end the moment its launch appears). Mark a
 * test's start with `runsMark()`, not `new Date()`, so runs that already
 * existed are excluded by name -- see RunsMark.
 */
const CLOCK_SKEW_TOLERANCE_MS = 2_000;

/**
 * AgentRuns created since `since`, newest first -- the handle for "did this
 * trigger actually launch an agent".
 *
 * The cutoff is `since` widened by the timestamp granularity and a skew
 * allowance; see those constants for why comparing directly is a silent trap.
 *
 * Each entry also says where the run came from -- agent, creation time, and
 * the head of its goal (a webhook's goal names the issue, a chat turn's is
 * the request) -- so an absence assertion that catches a run it did not
 * expect names that run in its diff instead of an anonymous `{ …(2) }`.
 */
export async function agentRunsSince(since: Date): Promise<AgentRunSummary[]> {
  return (await agentRunItemsSince(since)).map((i) => ({
    name: i.metadata.name,
    phase: i.status?.phase,
    agentRef: i.spec?.agentRef,
    created: i.metadata.creationTimestamp,
    goal: (i.spec?.goal ?? "").replace(/\s+/g, " ").slice(0, 100),
  }));
}

/** The slice of an AgentRun CR the run helpers read. */
export interface AgentRunItem {
  metadata: { name: string; creationTimestamp: string; annotations?: Record<string, string> };
  spec?: {
    agentRef?: string;
    goal?: string;
    readOnly?: boolean;
    params?: Record<string, string>;
    secretEnv?: { name: string }[];
    /** Who launched it, from where (the engine's launch record). */
    launch?: { entryPoint?: string; launchedBy?: string };
  };
  status?: { phase?: string; jobName?: string };
}

/**
 * The AgentRuns created since `since` THAT THIS SPEC FILE LAUNCHED, newest first.
 * The one listing every run helper builds on; see {@link claimRuns} for "this
 * spec file launched".
 */
export async function agentRunItemsSince(since: Date): Promise<AgentRunItem[]> {
  const cutoffMs = since.getTime() - K8S_TIMESTAMP_GRANULARITY_MS - CLOCK_SKEW_TOLERANCE_MS;
  const existed = since instanceof RunsMark ? since.existing : undefined;
  const list = await kubectlJson<{ items: AgentRunItem[] }>(["get", "agentruns"]);
  return list.items
    .filter((i) => new Date(i.metadata.creationTimestamp).getTime() >= cutoffMs)
    .filter((i) => !existed?.has(i.metadata.name))
    .filter(isOwnedRun)
    .sort((a, b) => b.metadata.creationTimestamp.localeCompare(a.metadata.creationTimestamp));
}

/**
 * Something a spec file did that can launch an AgentRun, by which the run can
 * be recognized as that file's.
 *
 * - `issue`: a GitHub delivery for `repository#number`. The run's
 *   `spec.params` carry both (the shipped GitHub triggers' params).
 * - `chat`: a chat turn whose caller the engine resolved to `launchedBy`
 *   (`spec.launch.launchedBy`, `openwebui:<id>` for a forwarded JWT).
 * - `anonymous-chat`: a chat turn sent WITHOUT a user JWT, which runs as the
 *   deployment's shared subject. The engine files that under entry point
 *   `api` (audit.EntryPoint: not per-user, no trigger) -- not `chat`, and not
 *   `webhook`, which shares the same subject. Only identity-continuity sends
 *   these. Entry point `api` alone is not this file's, though: it is ANY
 *   direct `/invoke` caller with no trigger, which other concurrently running
 *   files are too (caller-tools, relayed session-page follow-ups). So the run's
 *   goal must also contain `goalIncludes`, a tag only this file puts in the
 *   requests it sends (a delegated run's goal is the caller's message).
 * - `goal`: any non-webhook run whose goal contains `includes` -- for a turn
 *   with nothing else to tell it apart, like a session-page follow-up, which
 *   also runs as the shared subject. Name something only this file's turn
 *   could put in a goal (an issue number).
 */
export type RunClaim =
  | { kind: "issue"; repository: string; number: number }
  | { kind: "chat"; launchedBy: string }
  | { kind: "anonymous-chat"; goalIncludes: string }
  | { kind: "goal"; includes: string };

/**
 * Every claim this spec file has made. Module state, and that is the point:
 * vitest gives each spec file its own module graph (`isolate`, the default),
 * so this set is per FILE even though files share one worker process pool.
 */
const claims: RunClaim[] = [];

/**
 * Records that this spec file did something that may launch a run. Called by
 * the helpers that send turns (`chatTurn`, the GitHub payload builders), so a
 * spec never has to.
 *
 * Why it exists: spec files run CONCURRENTLY against one cluster
 * (vitest.config.ts). A time window alone ("runs created since this test
 * started") then also contains every other file's runs, so "the newest run" is
 * a coin toss, "nothing launched" fails on a neighbour's launch, and teardown
 * deletes a neighbour's run mid-test. Once a file has claimed anything, the run
 * helpers see only the runs one of its claims matches.
 */
export function claimRuns(claim: RunClaim): void {
  claims.push(claim);
}

function claimMatches(claim: RunClaim, run: AgentRunItem): boolean {
  const launch = run.spec?.launch;
  switch (claim.kind) {
    case "issue":
      return run.spec?.params?.repository === claim.repository && run.spec?.params?.number === String(claim.number);
    case "chat":
      return launch?.entryPoint === "chat" && launch.launchedBy === claim.launchedBy;
    case "anonymous-chat":
      return (
        launch?.entryPoint === "api" &&
        !launch.launchedBy?.startsWith("openwebui:") &&
        (run.spec?.goal ?? "").includes(claim.goalIncludes)
      );
    case "goal":
      return launch?.entryPoint !== "webhook" && (run.spec?.goal ?? "").includes(claim.includes);
  }
}

/**
 * True when one of this file's claims matches `run` -- or when this file has
 * claimed nothing at all. A file that never sends a turn through a claiming
 * helper (an event-trigger spec driving the `/invoke` API, say, or the
 * cluster-free checks in waitfor-guard) keeps the unfiltered view it always
 * had, and matches its runs by params itself.
 */
function isOwnedRun(run: AgentRunItem): boolean {
  return claims.length === 0 || claims.some((c) => claimMatches(c, run));
}

/**
 * A test's start: the time, AND the AgentRuns that already existed then.
 *
 * `agentRunsSince` widens its cutoff by a few seconds (timestamps are
 * second-granular, and clocks skew), and that window is ambiguous on its
 * own: a run the PREVIOUS test launched in its last seconds falls inside it.
 * Its doc once leaned on tests being ~20s apart; once the suite stopped
 * sleeping between them, a test that ends the moment its launch appears put
 * that launch inside the next test's window, and the next test's "launched
 * nothing" failed on it. A run that existed when this test started cannot be
 * this test's, so `agentRunsSince(mark)` excludes those by name and keeps the
 * widened window only for runs created after the mark.
 *
 * It IS a Date, so every helper that takes `since: Date` accepts it unchanged.
 */
export class RunsMark extends Date {
  constructor(readonly existing: ReadonlySet<string>) {
    super();
  }
}

/** Marks a test's start; use in place of `new Date()` for anything compared against AgentRuns. */
export async function runsMark(): Promise<RunsMark> {
  const list = await kubectlJson<{ items: { metadata: { name: string } }[] }>(["get", "agentruns"]);
  return new RunsMark(new Set(list.items.map((i) => i.metadata.name)));
}

export interface AgentRunSummary {
  name: string;
  phase?: string;
  agentRef?: string;
  created: string;
  /** The first 100 characters of the run's goal, whitespace collapsed. */
  goal: string;
}

/**
 * Env var NAMES on a launched AgentRun's Job, in order.
 *
 * Names only, never values: these are live credentials, and a test that
 * printed one on failure would leak it into CI logs. Order is returned
 * because duplicate env names are legal in Kubernetes and the LAST one wins --
 * a static `secretEnv` shadowing a per-run identity override is a real
 * failure mode this is meant to catch.
 */
export async function jobEnvNames(agentRunName: string): Promise<string[]> {
  const job = await kubectlJson<{
    spec: { template: { spec: { containers: { env?: { name: string }[] }[] } } };
  }>(["get", "job", agentRunName]);
  return (job.spec.template.spec.containers[0]?.env ?? []).map((e) => e.name);
}

/**
 * How far apart concurrent spec files' local ports sit -- more than the span of
 * every fixed port this suite uses (18063..18113), so two workers' ranges can
 * never overlap.
 */
const PORT_STRIDE_PER_WORKER = 200;

/**
 * The local port THIS worker uses for a fixed base port.
 *
 * Spec files run concurrently (vitest.config.ts), each in its own worker
 * process, and every helper here forwards to a fixed local port. Two files
 * forwarding the same service at once would fight over one port: the loser's
 * `kubectl port-forward` exits on "address already in use", or -- worse -- its
 * readiness poll is answered by the OTHER file's forward. Offsetting by the
 * worker's pool id gives each concurrent file its own range, and a file still
 * runs its own tests serially, so within a worker the fixed ports stay exclusive.
 */
export function localPortFor(basePort: number): number {
  const worker = Number(process.env.VITEST_POOL_ID ?? "1");
  return basePort + PORT_STRIDE_PER_WORKER * (Number.isFinite(worker) && worker > 0 ? worker - 1 : 0);
}

/**
 * Port-forwards a Service and returns the base URL plus its teardown.
 *
 * The caller owns the lifetime, which {@link withPortForward} does not allow.
 * Needed by a spec that makes many small round trips to one service across
 * several tests: each `withPortForward` spawns a kubectl process and re-pays the
 * readiness poll, so per-call forwarding turns a handful of HTTP requests into
 * seconds of process churn.
 *
 * Prefer `withPortForward` whenever the scope really is one function — a returned
 * `close` is a leak waiting to happen, and a leaked forward holds a local port
 * that the next spec's forward then fails to bind.
 */
export async function openPortForward(
  service: string,
  remotePort: number,
  basePort: number,
): Promise<PortForward> {
  const localPort = localPortFor(basePort);
  const child = execFile("kubectl", kubectlArgs(["port-forward", `svc/${service}`, `${localPort}:${remotePort}`]));
  // A forward that dies takes its listener with it, and a `fetch` already issued
  // against it can then wait forever on a socket nobody will answer -- the exact
  // shape that hung a resilience run for eight silent minutes. Recording the exit
  // lets `fetchThrough` below turn that into an immediate, named failure.
  let exited: string | undefined;
  child.on("exit", (code, signal) => {
    exited = `kubectl port-forward svc/${service} exited (code ${code ?? "null"}, signal ${signal ?? "null"})`;
  });
  try {
    // kubectl prints "Forwarding from ..." once the listener is up; poll the
    // socket instead of trusting a fixed sleep, which is the usual source of
    // "connection refused" flakes on a loaded machine.
    await waitFor(
      `port-forward to ${service}:${remotePort} to accept connections`,
      async () => {
        try {
          await fetch(`http://127.0.0.1:${localPort}/`, { signal: AbortSignal.timeout(1_000) });
          return true;
        } catch {
          return undefined;
        }
      },
      { timeoutMs: 30_000, intervalMs: 500 },
    );
  } catch (err) {
    // Never leave the child running when we never became ready -- otherwise a
    // failed setup silently holds the local port for the rest of the run.
    child.kill();
    throw new Error(
      `e2e: port-forward to ${service}:${remotePort} never became ready` +
        (exited ? ` (${exited})` : "") +
        `: ${err instanceof Error ? err.message : String(err)}`,
    );
  }
  return {
    baseUrl: `http://127.0.0.1:${localPort}`,
    close: () => child.kill(),
    hasExited: () => exited,
  };
}

/** An open port-forward, plus the means to notice it died. */
export interface PortForward {
  baseUrl: string;
  close: () => void;
  /** A description of the forward's exit, or `undefined` while it is still up. */
  hasExited: () => string | undefined;
}

/** Default ceiling for a single HTTP request made through a port-forward. */
const FETCH_TIMEOUT_MS = 20_000;

/**
 * `fetch` through a port-forward, bounded and with a diagnosable failure.
 *
 * Every HTTP call this suite makes to an in-cluster service should go through
 * here rather than calling `fetch` directly. Two reasons, both learned from a run
 * that hung for eight minutes with no output, no CPU and no processes:
 *
 * - **A bare `fetch` has no timeout.** Node's fetch waits indefinitely, so a
 *   dropped forward is indistinguishable from a slow service and never fails.
 * - **The interesting fact is why.** "The forward died" and "the service is not
 *   answering" have different fixes, so the error says which, using the exit the
 *   forward recorded.
 */
export async function fetchThrough(
  forward: PortForward | { baseUrl: string },
  path: string,
  init: RequestInit & { timeoutMs?: number } = {},
): Promise<Response> {
  const { timeoutMs = FETCH_TIMEOUT_MS, ...rest } = init;
  const hasExited = "hasExited" in forward ? forward.hasExited : () => undefined;
  const exitedBefore = hasExited();
  if (exitedBefore) {
    throw new Error(`e2e: refusing to request ${path} -- the port-forward is already gone (${exitedBefore})`);
  }
  try {
    return await fetch(`${forward.baseUrl}${path}`, { ...rest, signal: AbortSignal.timeout(timeoutMs) });
  } catch (err) {
    const exitedDuring = hasExited();
    throw new Error(
      `e2e: request to ${path} failed after up to ${timeoutMs}ms` +
        (exitedDuring ? ` -- the port-forward died mid-request (${exitedDuring})` : "") +
        `: ${err instanceof Error ? err.message : String(err)}`,
    );
  }
}

/**
 * Port-forwards a Service for the duration of `body`, then tears it down.
 *
 * `body` gets the base URL *and* the forward itself. The second argument is what
 * lets a caller use {@link fetchThrough} and so find out that a request failed
 * because the forward died rather than because the service misbehaved — pass it
 * along rather than closing over `baseUrl` alone.
 */
export async function withPortForward<T>(
  service: string,
  remotePort: number,
  localPort: number,
  body: (baseUrl: string, forward: PortForward) => Promise<T>,
): Promise<T> {
  const forward = await openPortForward(service, remotePort, localPort);
  try {
    return await body(forward.baseUrl, forward);
  } finally {
    forward.close();
  }
}

/** An AgentRun as {@link runLaunchedDuring} first saw it. */
export interface LaunchedRun {
  name: string;
  agentRef?: string;
  /** `spec.secretEnv` entry NAMES, as {@link agentRunSecretEnvNames} reads them. */
  secretEnvNames: string[];
}

/**
 * The first AgentRun this file launched since `since`, watched for WHILE
 * `turn` runs and, failing that, for up to `timeoutMs` after it.
 *
 * Why not `chatTurn` and then `waitFor(agentRunsSince)`: a chat turn returns
 * when the agent's turn ends, and a run the engine gave up on is gone by then.
 * The Temporal engine deletes the AgentRun of an agent that went silent past
 * its idle window (StopAgentRun), and a real `claude-code-swe-agent` holding
 * the suite's placeholder credential sometimes does: it waits on
 * api.anthropic.com instead of failing on the 401 at once. Looking only after
 * the turn then misses a run that launched exactly as the spec asserts, for
 * its whole budget. So the run is recorded as first seen -- its agent and
 * secret env names with it, which a deleted CR can no longer answer.
 */
export async function runLaunchedDuring<T>(
  since: Date,
  what: string,
  turn: () => Promise<T>,
  { timeoutMs = 420_000 }: { timeoutMs?: number } = {},
): Promise<{ run: LaunchedRun; result: T }> {
  let seen: LaunchedRun | undefined;
  const probe = async (): Promise<LaunchedRun | undefined> => {
    if (!seen) {
      const item = (await agentRunItemsSince(since))[0];
      if (item) {
        seen = {
          name: item.metadata.name,
          agentRef: item.spec?.agentRef,
          secretEnvNames: (item.spec?.secretEnv ?? []).map((e) => e.name),
        };
      }
    }
    return seen;
  };
  let turnOver = false;
  const watching = (async () => {
    while (!seen && !turnOver) {
      await withDeadline(probe(), PROBE_TIMEOUT_MS).catch(() => undefined);
      if (!seen && !turnOver) await new Promise((r) => setTimeout(r, 1_000));
    }
  })();
  let result: T;
  try {
    result = await turn();
  } finally {
    turnOver = true;
    await watching;
  }
  // A turn may also end before its launch shows (a parked turn resumed later).
  const run = await waitFor(what, probe, { timeoutMs });
  return { run, result };
}

/**
 * The Agent a launched AgentRun is for (`spec.agentRef`).
 *
 * Needed by any spec whose turn reaches an agent through the PLANNER rather
 * than an EventTrigger's forced `agentRef`: a wrong selection otherwise fails as a bare
 * assertion about missing env vars, or as a wait that times out, with nothing
 * saying which agent actually ran.
 */
export async function agentRunAgentRef(agentRunName: string): Promise<string | undefined> {
  const cr = await kubectlJson<{ spec?: { agentRef?: string } }>(["get", "agentrun", agentRunName]);
  return cr.spec?.agentRef;
}

/**
 * `spec.secretEnv` entry NAMES on an AgentRun CR.
 *
 * The CR is agent-orchestrator's OUTPUT -- what the authorization pre-flight
 * decided to inject. Asserting here rather than on the rendered Job keeps this
 * scoped to the component under test: turning `spec.secretEnv` into container
 * env is core-controller's job, with its own tests, and conflating the two
 * makes an orchestrator spec fail for a controller reason.
 *
 * Names only, never values -- same discipline as {@link jobEnvNames}.
 */
export async function agentRunSecretEnvNames(agentRunName: string): Promise<string[]> {
  const cr = await kubectlJson<{ spec?: { secretEnv?: { name: string }[] } }>(["get", "agentrun", agentRunName]);
  return (cr.spec?.secretEnv ?? []).map((e) => e.name);
}

/**
 * Deletes AgentRun CRs created at or after `since`, plus the Kubernetes
 * Secrets each one owns.
 *
 * Little else deletes them (the engine deletes only a run it gave up on, see
 * {@link runLaunchedDuring}). The controller sets a TTL on the Job it creates,
 * so Jobs disappear -- but the AgentRun CR and its `<run>-identity` Secret
 * persist indefinitely. A suite that triggers a handful of runs per execution
 * therefore leaves permanent residue: 50 CRs and 26 Secrets had accumulated
 * here before this existed.
 *
 * That residue is not merely untidy. Cross-run state is what made these specs
 * flaky in the first place (a reused issue number inherits its predecessor's
 * session), and `agentRunsSince` has to list and filter every CR ever created,
 * which grows without bound.
 *
 * Deleting the CR should cascade to the Secret via its ownerReference; the
 * explicit sweep is a backstop for any Secret whose owner was already gone.
 */
export async function cleanupAgentRunsSince(since: Date): Promise<number> {
  // Deletes only runs this file can PROVE are its own. A file that claimed
  // nothing sees every run (see isOwnedRun), and with files running
  // concurrently that includes a neighbour's run still in flight; deleting it
  // would fail that neighbour for a reason that looks like a product bug. Its
  // runs are left to the controller's retention instead.
  if (claims.length === 0) return 0;
  const runs = await agentRunsSince(since);
  // A failed test's artifacts are the evidence for the failure, and this is
  // what used to delete them before anyone could look (see
  // support/retain-on-failure.ts). The controller reclaims them on its own
  // schedule either way, so this defers cleanup rather than skipping it.
  if (runs.length > 0 && shouldRetainArtifacts()) {
    console.log(
      `  [teardown] keeping ${runs.length} AgentRun(s) for inspection after a failure:\n` +
        runs.map((r) => `    kubectl -n controller-agent describe agentrun ${r.name}`).join("\n") +
        "\n    (set E2E_KEEP_AGENT_RUNS=1 to keep them on a green run too)",
    );
    return 0;
  }
  for (const run of runs) {
    // --wait=false: teardown must not block the suite on finalizers, and a
    // failure here should never fail a test that already passed.
    await kubectl(["delete", "agentrun", run.name, "--wait=false", "--ignore-not-found"]).catch(() => undefined);
    await kubectl(["delete", "secret", `${run.name}-identity`, "--wait=false", "--ignore-not-found"]).catch(
      () => undefined,
    );
  }
  return runs.length;
}
