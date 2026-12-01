import { describe, expect, it } from "vitest";
import { assertPageUsable, detectBotCheck, PageUnavailableError, SiteBlockedError, type LoadedPage } from "./page-status.js";

// What www.nestle.com served the recipe-scraper's kind of client (checked
// 2026-12-01): 403, `cf-mitigated: challenge`, "Verifying your browser…".
const nestleChallenge: LoadedPage = {
  status: 403,
  headers: { "cf-mitigated": "challenge", server: "cloudflare" },
  title: "Verifying your browser…",
  html: '<html><head><title>Verifying your browser…</title></head><body><script src="/cdn-cgi/challenge-platform/h/g/orchestrate/chl_page/v1"></script></body></html>',
};

const recipePage: LoadedPage = {
  status: 200,
  headers: { server: "cloudflare" },
  title: "Toll House Chocolate Chip Cookies",
  html: "<html><body><h1>Toll House Chocolate Chip Cookies</h1><p>Served through Cloudflare.</p></body></html>",
};

describe("detectBotCheck", () => {
  it("recognizes Cloudflare's challenge by its header", () => {
    expect(detectBotCheck(nestleChallenge)).toBe("Cloudflare bot check, HTTP 403");
  });

  it("recognizes a challenge page by its markers on a challenge status", () => {
    expect(detectBotCheck({ ...nestleChallenge, headers: {} })).toBe("Cloudflare bot check, HTTP 403");
    expect(
      detectBotCheck({ status: 403, headers: {}, title: "", html: '<script src="https://ct.captcha-delivery.com/c.js"></script>' }),
    ).toBe("DataDome bot check, HTTP 403");
  });

  it("recognizes a generic interstitial by its title on a challenge status", () => {
    expect(detectBotCheck({ status: 503, headers: {}, title: "Just a moment...", html: "<p>Checking</p>" })).toBe(
      "bot check, HTTP 503",
    );
  });

  it("never flags a page that loaded, whatever it mentions", () => {
    expect(detectBotCheck(recipePage)).toBeNull();
    expect(detectBotCheck({ ...recipePage, title: "Just a moment: a recipe for busy nights" })).toBeNull();
    expect(detectBotCheck({ ...recipePage, html: "<p>We use /cdn-cgi/challenge-platform/ on our login page</p>" })).toBeNull();
  });

  it("doesn't call a plain error page a bot check", () => {
    expect(detectBotCheck({ status: 403, headers: {}, title: "Forbidden", html: "<h1>Forbidden</h1>" })).toBeNull();
    expect(detectBotCheck({ status: null, headers: {}, title: "Just a moment...", html: "" })).toBeNull();
  });
});

describe("assertPageUsable", () => {
  it("throws SiteBlockedError for a bot check", () => {
    expect(() => assertPageUsable("www.nestle.com", nestleChallenge)).toThrow(SiteBlockedError);
    try {
      assertPageUsable("www.nestle.com", nestleChallenge);
    } catch (err) {
      expect((err as SiteBlockedError).host).toBe("www.nestle.com");
      expect((err as SiteBlockedError).detail).toBe("Cloudflare bot check, HTTP 403");
    }
  });

  it("throws PageUnavailableError for any other HTTP error", () => {
    expect(() => assertPageUsable("example.com", { status: 404, headers: {}, title: "Not found", html: "" })).toThrow(
      PageUnavailableError,
    );
  });

  it("accepts a page that loaded, and one with no reported status", () => {
    expect(() => assertPageUsable("example.com", recipePage)).not.toThrow();
    expect(() => assertPageUsable("example.com", { ...recipePage, status: null })).not.toThrow();
  });
});
