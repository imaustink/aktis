import { describe, expect, it } from "vitest";
import { InputError, parseInput } from "./input.js";
import { isEmailAddress, parseAddress } from "./schema.js";

const base = { to: ["a@example.com"], subject: "Hi", body: "Hello" };
const parse = (o: unknown) => parseInput(JSON.stringify(o));

describe("parseAddress", () => {
  it("accepts a bare address", () => {
    expect(parseAddress("a.b+tag@mail.example.com")).toEqual({ name: null, email: "a.b+tag@mail.example.com" });
  });

  it("accepts Name <addr> and quoted names", () => {
    expect(parseAddress("Ann Lee <ann@example.com>")).toEqual({ name: "Ann Lee", email: "ann@example.com" });
    expect(parseAddress('"Lee, Ann" <ann@example.com>')).toEqual({ name: "Lee, Ann", email: "ann@example.com" });
  });

  it("rejects CR/LF and other controls anywhere", () => {
    expect(parseAddress("a@example.com\r\nBcc: evil@example.com")).toBeNull();
    expect(parseAddress("Ann\n <ann@example.com>")).toBeNull();
    expect(parseAddress("a@exa\u0000mple.com")).toBeNull();
  });

  it("rejects names that could smuggle a second address", () => {
    expect(parseAddress('x <y@example.com>" <ann@example.com>')).toBeNull();
    expect(parseAddress("Ann <ann@example.com>, b@example.com")).toBeNull();
  });

  it("rejects malformed addresses", () => {
    for (const bad of ["", "a", "a@", "@example.com", "a@b", "a..b@example.com", "a@-x.com", "a@example.com>", "a b@example.com", "a@[127.0.0.1]"]) {
      expect(isEmailAddress(bad), bad).toBe(false);
    }
  });
});

describe("parseInput", () => {
  it("defaults action to send and parses recipients", () => {
    const v = parse({ ...base, cc: ["Bo <bo@example.com>"] });
    expect(v.action).toBe("send");
    expect(v.to).toEqual([{ name: null, email: "a@example.com" }]);
    expect(v.cc).toEqual([{ name: "Bo", email: "bo@example.com" }]);
  });

  it("accepts draft with html, from and inReplyTo", () => {
    const v = parse({ ...base, action: "draft", html: "<p>Hello</p>", from: "me@example.com", inReplyTo: "<x1@example.com>" });
    expect(v.action).toBe("draft");
    expect(v.inReplyTo).toBe("<x1@example.com>");
  });

  it("rejects unknown keys", () => {
    expect(() => parse({ ...base, headers: { "X-Evil": "1" } })).toThrow(/Unrecognized key/);
    expect(() => parse({ ...base, replyTo: "x@example.com" })).toThrow(InputError);
  });

  it("rejects CRLF header injection in subject and recipients", () => {
    expect(() => parse({ ...base, subject: "Hi\r\nBcc: evil@example.com" })).toThrow(/subject/);
    expect(() => parse({ ...base, to: ["a@example.com\nBcc: evil@example.com"] })).toThrow(/to\.0/);
  });

  it("allows a multi-line body", () => {
    expect(parse({ ...base, body: "line1\r\nline2\n" }).body).toBe("line1\r\nline2\n");
  });

  it("requires at least one to and caps total recipients at 50", () => {
    expect(() => parse({ ...base, to: [] })).toThrow(/at least one/);
    const many = (n: number, p: string) => Array.from({ length: n }, (_, i) => `${p}${i}@example.com`);
    expect(() => parse({ ...base, to: many(20, "t"), cc: many(20, "c"), bcc: many(11, "b") })).toThrow(/at most 50/);
    expect(parse({ ...base, to: many(20, "t"), cc: many(20, "c"), bcc: many(10, "b") }).bcc).toHaveLength(10);
  });

  it("rejects a malformed from and inReplyTo", () => {
    expect(() => parse({ ...base, from: "Me <me@example.com>" })).toThrow(/from/);
    expect(() => parse({ ...base, inReplyTo: "x1@example.com" })).toThrow(/inReplyTo/);
    expect(() => parse({ ...base, inReplyTo: "<x1@example.com>\r\nBcc: e@x.com" })).toThrow(/inReplyTo/);
  });

  it("enforces subject and body size caps", () => {
    expect(() => parse({ ...base, subject: "x".repeat(999) })).toThrow(/subject/);
    expect(() => parse({ ...base, body: "x".repeat(200 * 1024 + 1) })).toThrow(/body/);
  });

  it("rejects non-JSON and non-object input", () => {
    expect(() => parseInput("not json")).toThrow(InputError);
    expect(() => parseInput("[1]")).toThrow(/JSON object/);
  });
});
