import { execFile } from "node:child_process";
import { connect } from "node:net";
import { promisify } from "node:util";
import { kubectlArgs, localPortFor, waitFor } from "./k8s.js";

const execFileAsync = promisify(execFile);

/**
 * Reads and resets workflow state in the suite's Temporal server
 * (e2e/manifests/temporal-dev-server.yaml) through the `temporal` CLI, which
 * must be on PATH.
 *
 * Since docs/adr/0064 the conversation workflow is the only session state there
 * is: the sticky read-only flag, parked turns, continuation tokens and the event
 * log all live in `ConversationWorkflow`, and nothing else holds a copy. A spec
 * that needs a session to start clean ends that session's workflow.
 */

/** Offset per worker like every other local port here (k8s.ts localPortFor). */
export const TEMPORAL_PORT = localPortFor(17234);

/**
 * `support/k8s.ts`'s own `withPortForward` gates readiness on a plain HTTP
 * `fetch()`, which is the right probe for every OTHER service this suite
 * forwards to but wrong for `temporal-dev-server:7233` -- Temporal's frontend
 * speaks raw gRPC/HTTP2, which never answers an HTTP/1.1 GET, so that probe
 * timed out on every attempt for the full 30s window regardless of whether
 * the forward was actually up (confirmed: the identical forward worked fine
 * against the `temporal` CLI the whole time this was "failing"). A bare TCP
 * connect is the correct readiness signal for a gRPC port.
 */
export async function withTemporalPortForward<T>(localPort: number, body: () => Promise<T>): Promise<T> {
  const child = execFile("kubectl", kubectlArgs(["port-forward", "svc/temporal-dev-server", `${localPort}:7233`]));
  let exited: string | undefined;
  child.on("exit", (code, signal) => {
    exited = `kubectl port-forward svc/temporal-dev-server exited (code ${code ?? "null"}, signal ${signal ?? "null"})`;
  });
  try {
    await waitFor(
      "port-forward to temporal-dev-server:7233 to accept connections",
      () =>
        new Promise<true | undefined>((resolve) => {
          const socket = connect({ host: "127.0.0.1", port: localPort, timeout: 1_000 });
          socket.once("connect", () => {
            socket.destroy();
            resolve(true);
          });
          socket.once("error", () => resolve(undefined));
          socket.once("timeout", () => {
            socket.destroy();
            resolve(undefined);
          });
        }),
      { timeoutMs: 30_000, intervalMs: 500 },
    );
    return await body();
  } finally {
    if (!exited) child.kill();
  }
}

/** Runs the `temporal` CLI against the forwarded server and returns stdout. */
export async function temporalCli(localPort: number, args: string[]): Promise<string> {
  const { stdout } = await execFileAsync("temporal", [
    ...args,
    "--address",
    `localhost:${localPort}`,
    "--namespace",
    "default",
  ]);
  return stdout;
}

/**
 * The conversation workflow id for a session id, mirroring the engine gateway's
 * `"conversation-" + sanitizeID(sessionID)`
 * (orchestrator/engines/temporal/internal/gateway/server.go).
 *
 * Duplicated rather than imported for the reason credential-store.ts gives for
 * its `nameFor`: a black-box suite computes the name independently.
 */
export function conversationWorkflowId(sessionId: string): string {
  return `conversation-${sessionId.replace(/[^a-zA-Z0-9_-]/g, "-")}`;
}

/**
 * Terminates the conversation workflow of each session id given, so the next
 * turn on that session starts a fresh conversation. A session with no running
 * workflow is already clean and is skipped.
 *
 * Takes exact session ids, never a pattern: spec files run CONCURRENTLY
 * (vitest.config.ts), and each may end only the sessions it created itself.
 */
export async function terminateConversations(...sessionIds: string[]): Promise<number> {
  if (sessionIds.length === 0) return 0;
  let terminated = 0;
  await withTemporalPortForward(TEMPORAL_PORT, async () => {
    for (const sessionId of sessionIds) {
      if (!sessionId.trim()) throw new Error("e2e: terminateConversations was given an empty session id");
      try {
        await temporalCli(TEMPORAL_PORT, [
          "workflow",
          "terminate",
          "--workflow-id",
          conversationWorkflowId(sessionId),
          "--reason",
          "e2e: reset the spec's own session",
        ]);
        terminated++;
      } catch (err) {
        const stderr = String((err as { stderr?: unknown }).stderr ?? (err as Error).message);
        // Never started, or already completed/terminated: nothing to reset.
        if (/not found|already completed|already finished/i.test(stderr)) continue;
        throw err;
      }
    }
  });
  return terminated;
}
