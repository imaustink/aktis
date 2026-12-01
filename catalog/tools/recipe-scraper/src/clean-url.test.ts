import { describe, expect, it } from "vitest";
import { cleanUrl } from "./clean-url.js";

describe("cleanUrl", () => {
  it("drops a Cloudflare challenge token copied from the address bar", () => {
    expect(
      cleanUrl(
        "https://www.nestle.com/stories/toll-house?__cf_chl_tk=A3ZL9Zr8-1796104608-1.0.1.1-rkVUL4S2G6xC5",
      ),
    ).toBe("https://www.nestle.com/stories/toll-house");
  });

  it("drops every challenge parameter and keeps the rest", () => {
    expect(
      cleanUrl("https://example.com/r?id=7&__cf_chl_rt_tk=a&__cf_chl_f_tk=b&lang=en#steps"),
    ).toBe("https://example.com/r?id=7&lang=en#steps");
  });

  it("returns a URL without challenge parameters unchanged", () => {
    const url = "https://example.com/r?a=1&b=%20x";
    expect(cleanUrl(url)).toBe(url);
  });

  it("returns unparseable input unchanged for the URL guard to reject", () => {
    expect(cleanUrl("not a url")).toBe("not a url");
  });
});
