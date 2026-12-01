import { describe, expect, it } from "vitest";
import { cdxQueryUrl, parseCdx, snapshotDate, snapshotUrl } from "./archive.js";

const page = new URL("https://www.nestle.com/stories/toll-house-cookie-recipe");

describe("cdxQueryUrl", () => {
  it("asks for the most recent 200 HTML capture of the exact URL", () => {
    const q = new URL(cdxQueryUrl(page));
    expect(q.origin + q.pathname).toBe("https://web.archive.org/cdx/search/cdx");
    expect(q.searchParams.get("url")).toBe(page.toString());
    expect(q.searchParams.get("limit")).toBe("-1");
    expect(q.searchParams.getAll("filter")).toEqual(["statuscode:200", "mimetype:text/html"]);
  });
});

describe("parseCdx", () => {
  const header = ["timestamp", "original"];

  it("takes the last row's capture", () => {
    expect(parseCdx([header, ["20251204180318", page.toString()]], page)).toEqual({
      timestamp: "20251204180318",
      original: page.toString(),
    });
  });

  it("accepts a capture with or without www", () => {
    const bare = "https://nestle.com/stories/toll-house-cookie-recipe";
    expect(parseCdx([header, ["20251204180318", bare]], page)?.original).toBe(bare);
  });

  it("finds nothing in an empty answer", () => {
    expect(parseCdx([], page)).toBeNull();
    expect(parseCdx([header], page)).toBeNull();
  });

  it("rejects malformed or foreign captures", () => {
    expect(parseCdx({ rows: [] }, page)).toBeNull();
    expect(parseCdx([header, ["2025", page.toString()]], page)).toBeNull();
    expect(parseCdx([header, ["20251204180318", "not a url"]], page)).toBeNull();
    expect(parseCdx([header, ["20251204180318", "javascript:alert(1)"]], page)).toBeNull();
    expect(parseCdx([header, ["20251204180318", "https://evil.example/x"]], page)).toBeNull();
  });
});

describe("snapshotUrl / snapshotDate", () => {
  it("asks for the raw capture and dates it", () => {
    const snap = { timestamp: "20251204180318", original: page.toString() };
    expect(snapshotUrl(snap)).toBe(
      "https://web.archive.org/web/20251204180318id_/https://www.nestle.com/stories/toll-house-cookie-recipe",
    );
    expect(snapshotDate(snap.timestamp)).toBe("2025-12-04");
  });
});
