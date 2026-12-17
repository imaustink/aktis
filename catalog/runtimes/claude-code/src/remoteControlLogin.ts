import { chmod, mkdir, writeFile } from "node:fs/promises";
import { join } from "node:path";

/** What every egress placeholder starts with (core-controller api/v1alpha2 egress_placeholders.go). */
const PLACEHOLDER_PREFIX = "aktis-placeholder-";

/**
 * Writes Remote Control's `~/.claude/.credentials.json` from the run's
 * CLAUDE_LOGIN_CREDENTIALS_JSON, which must be the egress proxy's placeholder
 * copy of the caller's claude.ai login (docs/adr/0065 §5): placeholder access
 * and refresh tokens, an expiry far in the future so the CLI never refreshes.
 * The proxy holds the real login, swaps the placeholder for it on the way out
 * and renews it itself.
 *
 * Refuses anything else, so a misconfiguration fails the run with a clear
 * reason instead of putting a real, rotating login in the pod: Remote Control
 * runs only behind the egress proxy.
 */
export async function writeRemoteControlLogin(homeDir: string, credentialsJson: string, egressProxy: boolean): Promise<string> {
  if (!egressProxy) {
    throw new Error(
      "CLAUDE_REMOTE_CONTROL needs the aktis egress proxy, which holds the claude.ai login so the pod never does: " +
        "turn on egress (the aktis chart's egress.enabled) and give the AgentRuntime a claudeOAuth EgressPolicy auth",
    );
  }
  const oauth = parseOauth(credentialsJson);
  if (!oauth) {
    throw new Error(
      "CLAUDE_REMOTE_CONTROL is on but CLAUDE_LOGIN_CREDENTIALS_JSON holds no credentials file: give the AgentRuntime a claudeOAuth " +
        "EgressPolicy auth (and the Agent the claude-remote identity provider, or a static secretKeyRef)",
    );
  }
  for (const field of ["accessToken", "refreshToken"] as const) {
    const v = oauth[field];
    if (typeof v !== "string" || !v.startsWith(PLACEHOLDER_PREFIX)) {
      throw new Error(
        `CLAUDE_LOGIN_CREDENTIALS_JSON's ${field} is not an egress placeholder: refusing to write a real claude.ai login into the pod ` +
          "(the egress proxy must hold it: a claudeOAuth EgressPolicy auth)",
      );
    }
  }
  const dir = join(homeDir, ".claude");
  await mkdir(dir, { recursive: true });
  const path = join(dir, ".credentials.json");
  await writeFile(path, credentialsJson, { mode: 0o600 });
  await chmod(path, 0o600);
  return path;
}

function parseOauth(json: string): Record<string, unknown> | null {
  try {
    const parsed = JSON.parse(json) as unknown;
    if (typeof parsed !== "object" || parsed === null) return null;
    const inner = (parsed as Record<string, unknown>).claudeAiOauth;
    return typeof inner === "object" && inner !== null ? (inner as Record<string, unknown>) : null;
  } catch {
    return null;
  }
}
