import { describe, expect, it } from "vitest";
import { loginAccessToken, oneLine, parseClaudeCalls, parseFetches, parseToolCalls } from "./directives.js";
import { configLine } from "./reply.js";

describe("parseToolCalls", () => {
  it("reads a tool name and JSON arguments", () => {
    expect(parseToolCalls('please [stub-tool-call srv__echo {"text":"hi"}] now')).toEqual([
      { tool: "srv__echo", args: { text: "hi" } },
    ]);
  });

  it("skips arguments that are not a JSON object", () => {
    expect(parseToolCalls("[stub-tool-call a {nope}] [stub-tool-call b [1]]")).toEqual([]);
  });

  it("returns every directive in order", () => {
    expect(parseToolCalls('[stub-tool-call a {}] [stub-tool-call b {"x":1}]').map((c) => c.tool)).toEqual(["a", "b"]);
  });
});

describe("parseFetches", () => {
  it("reads the url and flags", () => {
    expect(parseFetches("[stub-fetch https://h:8443/x auth] [stub-fetch https://h:9443/ direct]")).toEqual([
      { url: "https://h:8443/x", direct: false, auth: true },
      { url: "https://h:9443/", direct: true, auth: false },
    ]);
  });

  it("ignores plain http", () => {
    expect(parseFetches("[stub-fetch http://h/]")).toEqual([]);
  });
});

describe("parseClaudeCalls", () => {
  it("reads the url", () => {
    expect(parseClaudeCalls("go [stub-claude https://h:8443/v1/messages] now")).toEqual([{ url: "https://h:8443/v1/messages" }]);
  });

  it("ignores plain http", () => {
    expect(parseClaudeCalls("[stub-claude http://h/]")).toEqual([]);
  });
});

describe("loginAccessToken", () => {
  it("reads the access token from a CLI login file", () => {
    expect(loginAccessToken('{"claudeAiOauth":{"accessToken":"aktis-placeholder-x","expiresAt":1}}')).toBe("aktis-placeholder-x");
  });

  it("is empty for anything else", () => {
    expect(loginAccessToken(undefined)).toBe("");
    expect(loginAccessToken("not json")).toBe("");
    expect(loginAccessToken('{"e2e":true}')).toBe("");
  });
});

describe("configLine", () => {
  it("lists tools sorted, marks approval, and shows the prompt's first line", () => {
    expect(
      configLine({ tools: [{ name: "b" }, { name: "a", requireApproval: true }], systemPrompt: "\nFirst line\nsecond" }),
    ).toBe("config: tools=a!,b systemPrompt=First line");
  });

  it("says (none) for an empty config", () => {
    expect(configLine({ tools: [] })).toBe("config: tools=(none) systemPrompt=(none)");
  });
});

describe("oneLine", () => {
  it("flattens whitespace and truncates", () => {
    expect(oneLine("a\n  b", 10)).toBe("a b");
    expect(oneLine("x".repeat(12), 10)).toBe(`${"x".repeat(10)}...`);
  });
});
