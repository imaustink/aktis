import { mkdtemp, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { describe, expect, it } from "vitest";
import { EGRESS_CA_NICKNAME, trustEgressCAForChromium } from "./browserTrust.js";
import type { CommandResult } from "./git.js";

const ok: CommandResult = { code: 0, stdout: "", stderr: "" };

async function setup(): Promise<{ homeDir: string; ca: string }> {
  const homeDir = await mkdtemp(join(tmpdir(), "browser-trust-"));
  const ca = join(homeDir, "ca.crt");
  await writeFile(ca, "-----BEGIN CERTIFICATE-----\n");
  return { homeDir, ca };
}

function recorder(answers: Record<string, CommandResult> = {}) {
  const calls: string[][] = [];
  const run = async (cmd: string, args: string[]): Promise<CommandResult> => {
    calls.push([cmd, ...args]);
    return answers[`${cmd} ${args[0]}`] ?? ok;
  };
  return { calls, run };
}

describe("trustEgressCAForChromium", () => {
  it("does nothing outside egress mode", async () => {
    const { homeDir, ca } = await setup();
    const { calls, run } = recorder();
    const got = await trustEgressCAForChromium({ homeDir, env: { NODE_EXTRA_CA_CERTS: ca }, run, log: () => {} });
    expect(got).toBe("skipped");
    expect(calls).toEqual([]);
  });

  it("creates the NSS database when there is none and adds the CA for TLS servers only", async () => {
    const { homeDir, ca } = await setup();
    const { calls, run } = recorder({ "certutil -L": { code: 255, stdout: "", stderr: "no db" } });
    const got = await trustEgressCAForChromium({ homeDir, env: { AKTIS_EGRESS: "proxy", NODE_EXTRA_CA_CERTS: ca }, run, log: () => {} });
    expect(got).toBe("installed");
    const db = `sql:${join(homeDir, ".pki", "nssdb")}`;
    expect(calls).toContainEqual(["certutil", "-N", "-d", db, "--empty-password"]);
    expect(calls).toContainEqual(["certutil", "-A", "-d", db, "-n", EGRESS_CA_NICKNAME, "-t", "C,,", "-i", ca]);
  });

  it("keeps an existing database", async () => {
    const { homeDir, ca } = await setup();
    const { calls, run } = recorder();
    await trustEgressCAForChromium({ homeDir, env: { AKTIS_EGRESS: "proxy", NODE_EXTRA_CA_CERTS: ca }, run, log: () => {} });
    expect(calls.some((c) => c[1] === "-N")).toBe(false);
    expect(calls.some((c) => c[1] === "-A")).toBe(true);
  });

  it("logs and goes on when certutil is missing or the CA is unreadable", async () => {
    const { homeDir, ca } = await setup();
    const lines: string[] = [];
    const noCertutil = recorder({ "sh -c": { code: 1, stdout: "", stderr: "" } });
    expect(
      await trustEgressCAForChromium({ homeDir, env: { AKTIS_EGRESS: "proxy", NODE_EXTRA_CA_CERTS: ca }, run: noCertutil.run, log: (l) => lines.push(l) }),
    ).toBe("failed");
    expect(noCertutil.calls.some((c) => c[0] === "certutil")).toBe(false);
    expect(
      await trustEgressCAForChromium({ homeDir, env: { AKTIS_EGRESS: "proxy", NODE_EXTRA_CA_CERTS: join(homeDir, "missing.crt") }, run: recorder().run, log: (l) => lines.push(l) }),
    ).toBe("failed");
    expect(lines.join("\n")).toMatch(/libnss3-tools/);
    expect(lines.join("\n")).toMatch(/not readable/);
  });
});
