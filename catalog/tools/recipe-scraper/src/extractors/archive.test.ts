import { afterEach, describe, expect, it, vi } from "vitest";

vi.mock("../util/download.js", () => ({ guardedFetch: vi.fn(), downloadBytes: vi.fn() }));

const { cdxQueryUrl, extractArchived, parseCdx, snapshotDate, snapshotUrl } = await import("./archive.js");
const { downloadBytes, guardedFetch } = await import("../util/download.js");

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

describe("extractArchived", () => {
  const cdxAnswer = [
    ["timestamp", "original"],
    ["20251204180318", page.toString()],
  ];
  const html =
    "<html><head><title>Toll House Cookies</title></head><body><article><h1>Toll House Cookies</h1>" +
    "<p>Ingredients: 2 1/4 cups flour, 1 cup butter, 2 cups chocolate chips. ".repeat(5) +
    "Bake at 375°F for 9 to 11 minutes.</p></article></body></html>";

  afterEach(() => {
    vi.resetAllMocks();
  });

  it("reads the most recent capture and says it is an archived copy", async () => {
    vi.mocked(guardedFetch).mockResolvedValue(Response.json(cdxAnswer));
    vi.mocked(downloadBytes).mockResolvedValue({ bytes: Buffer.from(html), contentType: "text/html" });

    const result = await extractArchived(page, "Cloudflare bot check");
    expect(result?.text).toContain("375°F");
    expect(result?.provenance).toMatchObject({
      extractor: "wayback+readability",
      archiveUrl: snapshotUrl({ timestamp: "20251204180318", original: page.toString() }),
      archivedAt: "2025-12-04",
      liveSiteBlocked: "Cloudflare bot check",
    });
    expect(result?.warnings[0]).toContain("Internet Archive's copy of the page from 2025-12-04");
  });

  it("finds nothing when the index answers with an error", async () => {
    vi.mocked(guardedFetch).mockResolvedValue(new Response("busy", { status: 503 }));
    await expect(extractArchived(page, "x")).resolves.toBeNull();
    expect(downloadBytes).not.toHaveBeenCalled();
  });

  it("finds nothing when the capture isn't HTML", async () => {
    vi.mocked(guardedFetch).mockResolvedValue(Response.json(cdxAnswer));
    vi.mocked(downloadBytes).mockResolvedValue({ bytes: Buffer.from("%PDF"), contentType: "application/pdf" });
    await expect(extractArchived(page, "x")).resolves.toBeNull();
  });

  it("finds nothing when the capture has no text", async () => {
    vi.mocked(guardedFetch).mockResolvedValue(Response.json(cdxAnswer));
    vi.mocked(downloadBytes).mockResolvedValue({ bytes: Buffer.from("<html><body></body></html>"), contentType: "text/html" });
    await expect(extractArchived(page, "x")).resolves.toBeNull();
  });

  it("finds nothing when the archive can't be reached", async () => {
    vi.mocked(guardedFetch).mockRejectedValue(new Error("ECONNRESET"));
    await expect(extractArchived(page, "x")).resolves.toBeNull();
  });

  it("gives up at the deadline when a body stalls, and cancels the read", async () => {
    let signal: AbortSignal | undefined;
    vi.mocked(guardedFetch).mockResolvedValue(Response.json(cdxAnswer));
    vi.mocked(downloadBytes).mockImplementation((_url, _max, options) => {
      signal = options?.signal;
      // A body that never finishes unless the caller aborts it.
      return new Promise((_resolve, reject) => {
        signal?.addEventListener("abort", () => reject(signal?.reason));
      });
    });

    await expect(extractArchived(page, "x", { timeoutMs: 20 })).resolves.toBeNull();
    expect(signal?.aborted).toBe(true);
  });
});
