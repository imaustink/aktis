import { mkdtempSync, readFileSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { dirname, join } from "node:path";
import { fileURLToPath } from "node:url";
import { spawn, type ChildProcess } from "node:child_process";
import { createServer, type AddressInfo } from "node:net";

/**
 * Runs a fake provider's server OUT OF THE MANIFEST THE CLUSTER DEPLOYS.
 *
 * The extraction is the point. Every cluster spec that indexes a corpus rests
 * on these fakes answering what the real drivers ask, and a fake that has
 * drifted makes those specs pass against a fiction — reporting a working
 * pipeline while the real one is broken. Running a COPY would reproduce that
 * same drift one level up, so the fidelity specs run the exact script the
 * ConfigMap mounts.
 *
 * Needs no cluster: it is a node process and a port.
 */

const MANIFESTS = join(dirname(fileURLToPath(import.meta.url)), "..", "manifests");

export interface FakeProvider {
  origin: string;
  stop: () => void;
  /** Whatever the fake records about the requests it received. */
  introspect: <T>(path: string) => Promise<T>;
}

/** The `server.js` value out of a ConfigMap, without parsing the whole YAML. */
function extractServer(manifest: string): string {
  const yaml = readFileSync(join(MANIFESTS, manifest), "utf8");
  const start = yaml.indexOf("  server.js: |");
  if (start < 0) throw new Error(`${manifest} has no server.js key`);

  const body: string[] = [];
  for (const line of yaml.slice(start).split("\n").slice(1)) {
    // The block ends at the first non-blank line indented less than the
    // scalar's own indentation — the document separator, in practice.
    if (line.trim() !== "" && !line.startsWith("    ")) break;
    body.push(line.slice(4));
  }
  return body.join("\n");
}

/**
 * A port nothing on this host is listening on. A fixed one collides with
 * whatever the developer happens to run: a port-forward on 8080 answered the
 * confluence fake's health check with a 404 until the spec gave up.
 */
async function freePort(): Promise<number> {
  const probe = createServer();
  await new Promise<void>((resolve, reject) => probe.once("error", reject).listen(0, "127.0.0.1", () => resolve()));
  const { port } = probe.address() as AddressInfo;
  await new Promise<void>((resolve) => probe.close(() => resolve()));
  return port;
}

/**
 * Starts the fake and waits for it to listen. With no port, on a free one.
 *
 * Waits on the health endpoint rather than sleeping a guessed interval: a
 * fixed sleep is either slower than it needs to be or flaky, and usually both
 * on a loaded machine.
 */
export async function startFake(manifest: string, requestedPort?: number): Promise<FakeProvider> {
  const dir = mkdtempSync(join(tmpdir(), "fake-provider-"));
  const script = join(dir, "server.js");
  writeFileSync(script, extractServer(manifest));
  return startScript(script, manifest, requestedPort);
}

/** The fakes with an image of their own (e2e/fakes/<name>), run from their source. */
export const FAKES = join(dirname(fileURLToPath(import.meta.url)), "..", "fakes");

/**
 * Starts a fake built as an image (e2e/fakes/<name>/server.mjs) from the same
 * files the image copies. Its dependencies must be installed in that folder
 * (`npm ci --no-workspaces --prefix e2e/fakes/<name>`).
 */
export async function startFakeImage(name: string, env: Record<string, string> = {}): Promise<FakeProvider> {
  return startScript(join(FAKES, name, "server.mjs"), `e2e/fakes/${name}`, undefined, env, 60_000);
}

async function startScript(
  script: string,
  label: string,
  requestedPort?: number,
  env: Record<string, string> = {},
  startupMs = 15_000,
): Promise<FakeProvider> {
  const port = requestedPort ?? (await freePort());
  const child: ChildProcess = spawn(process.execPath, [script], {
    stdio: ["ignore", "pipe", "pipe"],
    env: { ...process.env, ...env, PORT: String(port) },
  });
  let output = "";
  child.stdout?.on("data", (d) => (output += d));
  child.stderr?.on("data", (d) => (output += d));

  const origin = `http://127.0.0.1:${port}`;
  const deadline = Date.now() + startupMs;
  for (;;) {
    try {
      if ((await fetch(`${origin}/healthz`)).ok) break;
    } catch {
      /* not listening yet */
    }
    if (Date.now() > deadline || child.exitCode !== null) {
      child.kill();
      throw new Error(`${label} did not start on ${port}:\n${output.slice(-2000)}`);
    }
    await new Promise((r) => setTimeout(r, 100));
  }

  return {
    origin,
    stop: () => child.kill(),
    introspect: async <T>(path: string): Promise<T> =>
      (await fetch(`${origin}${path}`)).json() as Promise<T>,
  };
}
