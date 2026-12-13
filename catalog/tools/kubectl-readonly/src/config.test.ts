import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";

/**
 * `config.ts` reads `process.env` at import time, so each case sets the env
 * and then re-imports the module fresh. The messaging vars are the `AKTIS_*`
 * names core-controller injects into every ToolRun Job (run_job.go,
 * docs/messaging.md); under any other name the result falls back to stdout
 * and never reaches the orchestrator.
 */
const ENV_KEYS = [
  "AKTIS_TRANSPORT",
  "AKTIS_JOB_ID",
  "AKTIS_EVENTS_PATH",
  "AKTIS_CALLBACK_URL",
  "AKTIS_CALLBACK_SECRET",
  "AKTIS_CALLBACK_ALLOWED_HOSTS",
  "AKTIS_CALLBACK_MAX_RETRIES",
  "KUBECTL_TRANSPORT",
  "KUBECTL_CALLBACK_URL",
];

let saved: Record<string, string | undefined>;

async function loadConfig() {
  vi.resetModules();
  return (await import("./config.js")).config;
}

beforeEach(() => {
  saved = {};
  for (const k of ENV_KEYS) {
    saved[k] = process.env[k];
    delete process.env[k];
  }
});

afterEach(() => {
  for (const k of ENV_KEYS) {
    if (saved[k] === undefined) delete process.env[k];
    else process.env[k] = saved[k];
  }
});

describe("config messaging env", () => {
  it("defaults to the stdout transport", async () => {
    expect((await loadConfig()).transport).toBe("stdout");
  });

  it("reads the AKTIS_* names core-controller injects", async () => {
    process.env.AKTIS_TRANSPORT = "callback";
    process.env.AKTIS_JOB_ID = "job-1";
    process.env.AKTIS_CALLBACK_URL = "http://orchestrator.example/callback";
    process.env.AKTIS_CALLBACK_SECRET = "s3cret";
    process.env.AKTIS_CALLBACK_ALLOWED_HOSTS = "Orchestrator.example, other.example";
    process.env.AKTIS_CALLBACK_MAX_RETRIES = "5";
    const config = await loadConfig();
    expect(config.transport).toBe("callback");
    expect(config.jobId).toBe("job-1");
    expect(config.callbackUrl).toBe("http://orchestrator.example/callback");
    expect(config.callbackSecret).toBe("s3cret");
    expect(config.callbackAllowedHosts).toEqual(["orchestrator.example", "other.example"]);
    expect(config.callbackMaxRetries).toBe(5);
  });

  it("ignores the old KUBECTL_* messaging names", async () => {
    process.env.KUBECTL_TRANSPORT = "callback";
    process.env.KUBECTL_CALLBACK_URL = "http://orchestrator.example/callback";
    const config = await loadConfig();
    expect(config.transport).toBe("stdout");
    expect(config.callbackUrl).toBeUndefined();
  });
});
