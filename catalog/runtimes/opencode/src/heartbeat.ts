/**
 * Keeps a run alive while opencode is quiet. Any up-message resets
 * BridgedAgentWorkflow's silence timer (BridgedIdleTimeout, 10 min by
 * default), but only some opencode events are narrated, so one long tool
 * call (a test suite, a build) can send nothing for longer than that and
 * get the run failed as silent. Mirrors the Claude Code runtime's heartbeat.
 */
export const HEARTBEAT_INTERVAL_MS = 60_000;

export interface Heartbeat {
  /** Records that something was just sent up, deferring the next beat. */
  touch(): void;
  /** Stops beating. Idempotent. */
  stop(): void;
}

/**
 * Calls `beat` with a "still working… (<n>s)" line whenever nothing has been
 * sent for at least `intervalMs` (checked every `intervalMs`, so the longest
 * gap is under two intervals). `n` counts from the start of the heartbeat.
 */
export function startHeartbeat(beat: (message: string) => void, intervalMs: number = HEARTBEAT_INTERVAL_MS): Heartbeat {
  const startedAt = Date.now();
  let lastSentAt = startedAt;
  const timer = setInterval(() => {
    const now = Date.now();
    if (now - lastSentAt < intervalMs) return;
    lastSentAt = now;
    beat(`still working… (${Math.round((now - startedAt) / 1000)}s)`);
  }, intervalMs);
  timer.unref?.();
  return {
    touch: () => {
      lastSentAt = Date.now();
    },
    stop: () => clearInterval(timer),
  };
}
