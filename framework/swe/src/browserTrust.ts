import { access, mkdir } from "node:fs/promises";
import { join } from "node:path";
import { runCommand, type CommandResult } from "./git.js";

/** The nickname the egress CA gets in the NSS database. */
export const EGRESS_CA_NICKNAME = "aktis-egress-proxy";

type Run = (cmd: string, args: string[]) => Promise<CommandResult>;

/**
 * In egress mode (`AKTIS_EGRESS=proxy`) the proxy terminates TLS for every
 * origin with injected auth (a Pocket ID passkey login, for one) and presents
 * a leaf from its own CA. Node, curl, git and Python trust that CA through
 * the env the controller sets (NODE_EXTRA_CA_CERTS, SSL_CERT_FILE...), but
 * Chromium on Linux trusts only its NSS database, `$HOME/.pki/nssdb`. This
 * adds the CA there, so the agent's browser reaches those origins without
 * `--ignore-certificate-errors`.
 *
 * Returns what it did. Never throws: a missing `certutil` (libnss3-tools)
 * or CA file is logged, and the run goes on (only browsers are affected).
 */
export async function trustEgressCAForChromium(opts: {
  homeDir: string;
  env?: NodeJS.ProcessEnv;
  log?: (line: string) => void;
  run?: Run;
}): Promise<"installed" | "skipped" | "failed"> {
  const env = opts.env ?? process.env;
  const log = opts.log ?? ((line: string) => console.error(line));
  const run: Run =
    opts.run ??
    ((cmd, args) =>
      runCommand(cmd, args, { env: { ...env, HOME: opts.homeDir } }).catch(
        (err: Error): CommandResult => ({ code: 127, stdout: "", stderr: err.message }),
      ));
  if (env.AKTIS_EGRESS !== "proxy") return "skipped";
  const ca = env.NODE_EXTRA_CA_CERTS;
  if (!ca) {
    log("[egress] NODE_EXTRA_CA_CERTS is not set: Chromium will not trust the egress proxy");
    return "failed";
  }
  try {
    await access(ca);
  } catch {
    log(`[egress] the egress CA ${ca} is not readable: Chromium will not trust the egress proxy`);
    return "failed";
  }
  if ((await run("sh", ["-c", "command -v certutil"])).code !== 0) {
    log("[egress] certutil (libnss3-tools) is not installed: Chromium will not trust the egress proxy");
    return "failed";
  }
  const dir = join(opts.homeDir, ".pki", "nssdb");
  const db = `sql:${dir}`;
  try {
    await mkdir(dir, { recursive: true, mode: 0o700 });
  } catch (err) {
    log(`[egress] could not create ${dir}: ${(err as Error).message}`);
    return "failed";
  }
  // -N only when there is no database yet: it refuses to overwrite one.
  if ((await run("certutil", ["-L", "-d", db])).code !== 0) {
    const created = await run("certutil", ["-N", "-d", db, "--empty-password"]);
    if (created.code !== 0) {
      log(`[egress] could not create ${dir}: ${created.stderr.trim()}`);
      return "failed";
    }
  }
  // Trusted to issue server certificates only ("C,,"), not mail or code.
  const added = await run("certutil", ["-A", "-d", db, "-n", EGRESS_CA_NICKNAME, "-t", "C,,", "-i", ca]);
  if (added.code !== 0) {
    log(`[egress] could not add the egress CA to ${dir}: ${added.stderr.trim()}`);
    return "failed";
  }
  log(`[egress] Chromium trusts the egress proxy's CA (${dir})`);
  return "installed";
}
