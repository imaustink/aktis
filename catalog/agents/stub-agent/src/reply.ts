/**
 * The canned reply, kept out of index.ts so it is unit-testable without an
 * agent channel.
 */

/**
 * Marker every stub reply carries.
 *
 * The happy-path spec matches on this rather than on prose: it has to
 * distinguish "the stub replied and the gateway relayed it" from "some comment
 * appeared", and asserting on a sentence invites a spec that breaks when the
 * wording is reworded.
 */
export const STUB_REPLY_MARKER = "stub-agent-reply";

/**
 * Env vars the authorization pre-flight injects as `secretEnv`, in the order
 * reported. Deliberately a fixed list rather than "every var that looks like a
 * credential": a prefix heuristic over `process.env` would report whatever the
 * base image happens to set, and could match a real secret the list never meant
 * to name.
 *
 * Kept in sync by hand with `ProviderEnvVar` and `ActorLoginEnv` in
 * orchestrator/engines/temporal/internal/authz/authz.go. A name that drifts shows up as a
 * missing entry in the reply, not as a silent pass.
 */
export const CREDENTIAL_ENV_NAMES = [
  "AGENT_ACTOR_LOGIN",
  "CLAUDE_CODE_OAUTH_TOKEN",
  "CLAUDE_LOGIN_CREDENTIALS_JSON",
  "GITHUB_TOKEN",
] as const;

/**
 * NAMES of the credential env vars that are present and non-empty. Never
 * values: the caller publishes this to a GitHub issue comment.
 */
export function observedCredentialEnv(env: NodeJS.ProcessEnv): string[] {
  return CREDENTIAL_ENV_NAMES.filter((name) => (env[name] ?? "") !== "");
}

/**
 * The run's structured inputs (ADR 0048): `AgentRun.spec.readOnly` /
 * `spec.params`, surfaced by agent-runtime as `session.readOnly` /
 * `session.params`.
 */
export interface RunFlags {
  readOnly: boolean;
  params: Readonly<Record<string, string>>;
}

/**
 * The single reply line that proves {@link RunFlags} reached the container.
 * E2E specs assert on it, so the format is a contract:
 *
 *     readOnly=<true|false> params=<JSON object>
 *
 * on a line of its own, e.g. `readOnly=true params={"repo":"acme/widgets"}`.
 * `params` is compact `JSON.stringify` output with keys sorted, so the line is
 * deterministic for a given map; no params is `params={}`.
 */
export function runFlagsLine(run: RunFlags): string {
  const sorted = Object.fromEntries(Object.entries(run.params).sort(([a], [b]) => (a < b ? -1 : a > b ? 1 : 0)));
  return `readOnly=${run.readOnly === true} params=${JSON.stringify(sorted)}`;
}

/**
 * The reply the orchestrator relays to the user (a GitHub issue comment, in the
 * triage flow).
 *
 * Echoes the goal so the spec can prove the goal survived the whole webhook ->
 * route -> orchestrator -> AgentRun -> Job -> agent channel path intact, rather than
 * only that *something* replied. Truncated because a goal can carry an entire
 * issue body and a comment is not the place to mirror it back in full. The last
 * line is {@link runFlagsLine}.
 */
export function buildReply(goal: string, observedEnv: string[], run: RunFlags, extra: readonly string[] = []): string {
  const truncated = goal.length > 200 ? `${goal.slice(0, 200)}...` : goal;
  return [
    `${STUB_REPLY_MARKER}: no model was called.`,
    "",
    `goal: ${truncated}`,
    `credential env present: ${observedEnv.join(", ") || "(none)"}`,
    ...extra,
    runFlagsLine(run),
  ].join("\n");
}

/** What the run's `config` down-message (contract v2) carried, as far as a spec needs to see it. */
export interface ConfigSummary {
  tools: readonly { name: string; requireApproval?: boolean }[];
  systemPrompt?: string;
  model?: { model?: string };
}

/**
 * The line that proves the `config` down-message reached the runtime before
 * the goal did (agent-runtime starts the handler only once both arrived, in
 * that order):
 *
 *     config: tools=<name[!]>,... systemPrompt=<first line, <=80 chars>
 *
 * Tool names sorted; `!` marks a tool the revision requires approval for.
 */
export function configLine(c: ConfigSummary): string {
  const tools = [...c.tools].map((t) => `${t.name}${t.requireApproval ? "!" : ""}`).sort();
  const firstLine = (c.systemPrompt ?? "").split("\n").find((l) => l.trim() !== "")?.trim() ?? "";
  const prompt = firstLine.length > 80 ? `${firstLine.slice(0, 80)}...` : firstLine;
  return `config: tools=${tools.join(",") || "(none)"} systemPrompt=${prompt || "(none)"}`;
}
