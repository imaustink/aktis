import { spawn, type ChildProcess } from "node:child_process";

/**
 * "Something in the cluster changed": one signal per test process, so
 * {@link waitFor} re-probes the moment its condition may have become true
 * instead of on the next tick of a fixed interval.
 *
 * Fed by:
 *   - a `kubectl get --watch-only` per kind the specs wait on (one line per
 *     add/update/delete), and
 *   - a long-poll on each fake's `/_e2e/changes` (fake-github, fake-sink,
 *     fake-openai), through the API server's service proxy, so no port-forward
 *     has to stay alive for it.
 *
 * It only ever makes waits SOONER: waitFor still re-probes on its interval
 * when nothing fires, so a dropped watch costs speed, never correctness. Things
 * with no event source here (Temporal workflow state, a pod's logs) are caught
 * by that interval as before.
 *
 * Started by the first cluster call a spec makes (k8s.ts kubectl()), which has
 * already passed the context guard, and never by a spec that needs no cluster.
 * E2E_CHANGE_FEED=0 turns it off, to compare against plain polling.
 */

const KINDS = [
  "agentruns.core.aktis.ai",
  "toolruns.core.aktis.ai",
  "eventtriggers.core.aktis.ai",
  "eventsources.core.aktis.ai",
  "jobs",
  "cronjobs",
  "pods",
  "deployments",
  "secrets",
];

const FAKES = ["fake-github", "fake-sink", "fake-openai"];

/** Changes closer together than this wake waiters once. */
const DEBOUNCE_MS = 50;
/** How long one long-poll is held open (below the API server's proxy timeout). */
const LONG_POLL_MS = 25_000;

type Wake = () => void;
const waiting = new Set<Wake>();
let pending: ReturnType<typeof setTimeout> | undefined;
let changes = 0;
let started = false;
let stopping = false;
/** Bumped by every stop, so a watch from an earlier feed never reopens. */
let generation = 0;
const children = new Set<ChildProcess>();

function changed(): void {
  changes++;
  if (pending) return;
  pending = setTimeout(() => {
    pending = undefined;
    for (const wake of [...waiting]) wake();
  }, DEBOUNCE_MS);
  pending.unref?.();
}

/** How many changes the feed has seen; 0 while it is not running. */
export function changeCount(): number {
  return changes;
}

/**
 * Resolves at the next change, or after `ms` -- whichever is first. With no
 * feed running it is a plain sleep, which is exactly the old behaviour.
 */
export function nextChange(ms: number): Promise<void> {
  return new Promise((resolve) => {
    const wake = () => {
      clearTimeout(timer);
      waiting.delete(wake);
      resolve();
    };
    const timer = setTimeout(wake, ms);
    if (started) waiting.add(wake);
  });
}

/**
 * Starts the feed, once per process. `args` builds a kubectl argument list
 * pinned to the guarded local context and namespace (k8s.ts kubectlArgs).
 */
export function startChangeFeed(args: (rest: string[]) => string[], namespace: string): void {
  if (started || process.env.E2E_CHANGE_FEED === "0") return;
  started = true;
  for (const kind of KINDS) watch(args(["get", kind, "--watch-only", "-o", "name"]));
  for (const fake of FAKES) void longPoll(args, `/api/v1/namespaces/${namespace}/services/${fake}:80/proxy/_e2e/changes`);
  process.once("exit", stop);
}

/**
 * Stops the feed (support/retain-on-failure.ts calls it after each file). The
 * next cluster call starts a fresh one.
 */
export function stopChangeFeed(): void {
  if (!started) return;
  stopping = true;
  generation++;
  for (const child of children) child.kill();
  children.clear();
  for (const wake of [...waiting]) wake();
  started = false;
  stopping = false;
}

function stop(): void {
  stopChangeFeed();
}

function watch(argv: string[], gen = generation): void {
  if (stopping || gen !== generation) return;
  const child = spawn("kubectl", argv, { stdio: ["ignore", "pipe", "ignore"] });
  children.add(child);
  child.stdout?.on("data", changed);
  unrefAll(child);
  child.on("exit", () => {
    children.delete(child);
    // The API server closes watches on its own schedule; reopen. Slowly when
    // it fails at once (a kind that does not exist yet), to stay quiet.
    if (gen === generation) setTimeout(() => watch(argv, gen), 2_000).unref?.();
  });
}

async function longPoll(args: (rest: string[]) => string[], path: string): Promise<void> {
  const gen = generation;
  let seq = -1;
  while (gen === generation) {
    const body = await kubectlRaw(args, `${path}?after=${Math.max(seq, 0)}&wait=${seq < 0 ? 0 : LONG_POLL_MS}`);
    const next = body ? Number((JSON.parse(body) as { seq?: number }).seq) : NaN;
    if (Number.isFinite(next)) {
      if (seq >= 0 && next !== seq) changed();
      seq = next;
    } else {
      // Not deployed yet, or restarting: try again later, without signalling.
      await new Promise((r) => setTimeout(r, 5_000).unref?.());
    }
  }
}

function kubectlRaw(args: (rest: string[]) => string[], path: string): Promise<string | undefined> {
  return new Promise((resolve) => {
    const child = spawn("kubectl", args(["get", "--raw", path, "--request-timeout", `${LONG_POLL_MS + 10_000}ms`]), {
      stdio: ["ignore", "pipe", "ignore"],
    });
    children.add(child);
    let out = "";
    child.stdout?.on("data", (d) => (out += d));
    unrefAll(child);
    child.on("exit", (code) => {
      children.delete(child);
      resolve(code === 0 ? out : undefined);
    });
  });
}

/** Neither the process nor its pipe may keep a finished test worker alive. */
function unrefAll(child: ChildProcess): void {
  child.unref();
  (child.stdout as unknown as { unref?: () => void } | null)?.unref?.();
}
