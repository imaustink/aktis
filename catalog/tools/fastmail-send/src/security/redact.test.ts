import { describe, expect, it } from "vitest";
import { clip, redact } from "./redact.js";

describe("redact", () => {
  it("strips Bearer tokens", () => {
    expect(redact("Authorization: Bearer abcdef0123456789ABCDEF")).toContain("[REDACTED]");
  });

  it("strips Fastmail API-token-shaped strings", () => {
    expect(redact("bad fmu1-abcdef12-0123456789abcdef0123")).toBe("bad [REDACTED]");
  });

  it("leaves ordinary text untouched", () => {
    expect(redact('Sent "Hello" to a@example.com')).toBe('Sent "Hello" to a@example.com');
  });
});

describe("clip", () => {
  it("truncates and appends an ellipsis when over the limit", () => {
    expect(clip("x".repeat(50), 10)).toBe(`${"x".repeat(10)}…`);
  });
});
