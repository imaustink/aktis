import { describe, expect, it } from "vitest";
import { AgentConfigError, loadConfig } from "./config.js";

const base = { AKTIS_CALLBACK_URL: "http://gw/callback/wf/run-1", AKTIS_CALLBACK_SECRET: "s", AKTIS_RUN_ID: "run-1" };

describe("loadConfig bootstrap env (ADR 0065 §3)", () => {
  it("reads the callback URL, secret and run id", () => {
    expect(loadConfig(base)).toEqual({ callbackUrl: base.AKTIS_CALLBACK_URL, callbackSecret: "s", runId: "run-1" });
  });

  it("names every missing bootstrap variable", () => {
    expect(() => loadConfig({})).toThrow(/AKTIS_CALLBACK_URL, AKTIS_CALLBACK_SECRET, AKTIS_RUN_ID/);
  });

  it("ignores the retired RECIPE_* / AGENT_* names", () => {
    expect(() =>
      loadConfig({ RECIPE_CALLBACK_URL: "http://gw/x", RECIPE_CALLBACK_SECRET: "s", AGENT_RUN_ID: "r", AGENT_GOAL: "g" }),
    ).toThrow(AgentConfigError);
  });
});

describe("loadConfig reply-ack overrides", () => {
  it("omits the overrides entirely when unset, so the runtime default applies", () => {
    const cfg = loadConfig(base);
    expect(cfg.replyAckTimeoutMs).toBeUndefined();
    expect(cfg.replyAckRetryMs).toBeUndefined();
  });

  it("reads both overrides", () => {
    const cfg = loadConfig({ ...base, AGENT_REPLY_ACK_TIMEOUT_MS: "5000", AGENT_REPLY_ACK_RETRY_MS: "250" });
    expect(cfg.replyAckTimeoutMs).toBe(5000);
    expect(cfg.replyAckRetryMs).toBe(250);
  });

  it("accepts 0 as an explicit 'do not hold'", () => {
    expect(loadConfig({ ...base, AGENT_REPLY_ACK_TIMEOUT_MS: "0" }).replyAckTimeoutMs).toBe(0);
  });

  /**
   * A typo'd timeout that silently reads as "use the default" would only be
   * discovered during the incident the setting was meant to prevent.
   */
  it("fails fast on a non-numeric or negative value", () => {
    expect(() => loadConfig({ ...base, AGENT_REPLY_ACK_TIMEOUT_MS: "10s" })).toThrow(AgentConfigError);
    expect(() => loadConfig({ ...base, AGENT_REPLY_ACK_RETRY_MS: "-1" })).toThrow(AgentConfigError);
  });
});

// docs/adr/0050 §3c: the telemetry target comes from env; the content opt-in from config.
describe("loadConfig telemetry", () => {
  it("is absent without an endpoint", () => {
    expect(loadConfig(base).telemetry).toBeUndefined();
  });
  it("carries endpoint and traceparent", () => {
    const tp = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01";
    expect(loadConfig({ ...base, OTEL_EXPORTER_OTLP_ENDPOINT: "http://c:4318/", TRACEPARENT: tp }).telemetry).toEqual({
      otlpEndpoint: "http://c:4318",
      traceparent: tp,
    });
  });
});
