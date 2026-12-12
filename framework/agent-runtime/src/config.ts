/**
 * Bootstrap configuration for a sub-agent process, read from the environment
 * the orchestrator sets on the pod. Runtime contract v2 (docs/adr/0065 §3)
 * keeps the env to bootstrap values only: where the channel is, how to sign
 * on it, which run this is, and telemetry. Everything else the run needs
 * (goal, params, read-only flag, model, tools, skills, ...) arrives over the
 * channel as the `config` down-message and the first `prompt`.
 */
export interface AgentRuntimeConfig {
  /**
   * The run's callback URL (AKTIS_CALLBACK_URL,
   * `<base>/callback/<workflowId>/<runId>`), which is also its channel to the
   * engine gateway (docs/adr/0064 §3). Only `HttpChannel` uses it:
   * `loadConfig` requires it, since a launched agent always talks to the
   * gateway, but an agent run on an injected channel (e.g. in-process) needs
   * none.
   */
  callbackUrl?: string;
  /** HMAC secret signing every channel request (AKTIS_CALLBACK_SECRET). Required with `callbackUrl`. */
  callbackSecret?: string;
  /** This run's id = the AgentRun name (AKTIS_RUN_ID). */
  runId: string;
  /**
   * How long to keep re-offering a concluding message that has not been acked
   * (AGENT_REPLY_ACK_TIMEOUT_MS), and how often (AGENT_REPLY_ACK_RETRY_MS) —
   * see `runtime.ts`'s `publishHeld`.
   *
   * Operationally relevant because holding is what keeps the answer collectable
   * across an orchestrator rollout, and it does so by keeping the Job's pod
   * alive that much longer when nobody collects. `0` disables holding entirely,
   * restoring the pre-`reply_ack` publish-and-exit behaviour — the escape hatch
   * if an orchestrator that never acks is ever deployed against a newer agent
   * image.
   */
  replyAckTimeoutMs?: number;
  replyAckRetryMs?: number;
  /**
   * Where this run's telemetry goes (docs/adr/0050 §3c), from the
   * OTEL_EXPORTER_OTLP_ENDPOINT / TRACEPARENT env. Absent when the run exports
   * nothing. Whether content may be recorded comes from the run's `config`.
   */
  telemetry?: AgentTelemetryTarget;
}

/** The env half of a run's telemetry: where to export, and the parent trace. */
export interface AgentTelemetryTarget {
  /** The in-cluster collector's OTLP/HTTP base URL. */
  otlpEndpoint: string;
  /** The launching turn's W3C trace context, to parent the run's spans. */
  traceparent?: string;
}

/**
 * A run's OpenTelemetry target, as the session exposes it. Deliberately just
 * configuration: the runtime pulls in no OpenTelemetry SDK (agent pods are
 * memory-tight, and the CLIs the SWE agents drive export on their own). An
 * agent hands these to whatever it runs.
 */
export interface AgentTelemetry extends AgentTelemetryTarget {
  /** Whether the run may record prompt/output TEXT (`config.captureContent`, ADR 0050 §5). */
  captureContent: boolean;
}

export class AgentConfigError extends Error {}

/**
 * Loads the bootstrap config from env. Throws {@link AgentConfigError} if a
 * required value is missing so the pod fails fast with a clear message rather
 * than connecting to a bogus server.
 */
export function loadConfig(env: NodeJS.ProcessEnv = process.env): AgentRuntimeConfig {
  const callbackUrl = env.AKTIS_CALLBACK_URL;
  const callbackSecret = env.AKTIS_CALLBACK_SECRET;
  const runId = env.AKTIS_RUN_ID;

  const missing: string[] = [];
  if (!callbackUrl) missing.push("AKTIS_CALLBACK_URL");
  if (!callbackSecret) missing.push("AKTIS_CALLBACK_SECRET");
  if (!runId) missing.push("AKTIS_RUN_ID");
  if (missing.length > 0) {
    throw new AgentConfigError(`missing required agent runtime config: ${missing.join(", ")}`);
  }

  return {
    callbackUrl: callbackUrl!,
    callbackSecret: callbackSecret!,
    runId: runId!,
    ...numeric("replyAckTimeoutMs", env.AGENT_REPLY_ACK_TIMEOUT_MS),
    ...numeric("replyAckRetryMs", env.AGENT_REPLY_ACK_RETRY_MS),
    ...telemetryFrom(env),
  };
}

function telemetryFrom(env: NodeJS.ProcessEnv): { telemetry?: AgentTelemetryTarget } {
  const otlpEndpoint = env.OTEL_EXPORTER_OTLP_ENDPOINT?.trim();
  if (!otlpEndpoint) return {};
  return {
    telemetry: {
      otlpEndpoint: otlpEndpoint.replace(/\/+$/, ""),
      ...(env.TRACEPARENT ? { traceparent: env.TRACEPARENT } : {}),
    },
  };
}

/**
 * Parses an optional numeric env override, omitting the key entirely when unset
 * so the runtime's own default applies. A non-numeric value is a
 * misconfiguration worth failing on rather than silently ignoring: a typo'd
 * timeout that reads as "use the default" is the kind of thing that is only
 * discovered during the incident it was meant to prevent.
 */
function numeric(key: string, raw: string | undefined): Record<string, number> {
  if (raw === undefined || raw === "") return {};
  const value = Number(raw);
  if (!Number.isFinite(value) || value < 0) {
    throw new AgentConfigError(`invalid ${key} (${raw}): expected a non-negative number of milliseconds`);
  }
  return { [key]: value };
}
