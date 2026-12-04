import { afterEach, describe, expect, it, vi } from "vitest";

vi.mock("../util/download.js", () => ({ guardedFetch: vi.fn(), downloadBytes: vi.fn() }));

const { availabilityQueryUrl, cdxQueryUrl, extractArchived, parseAvailability, parseCdx, snapshotDate, snapshotUrl } =
  await import("./archive.js");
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

describe("availabilityQueryUrl / parseAvailability", () => {
  const answer = (closest: Record<string, unknown>) => ({ url: page.toString(), archived_snapshots: { closest } });
  const good = {
    status: "200",
    available: true,
    url: `http://web.archive.org/web/20251204180318/${page.toString()}`,
    timestamp: "20251204180318",
  };

  it("asks archive.org for the closest capture of the exact URL", () => {
    const q = new URL(availabilityQueryUrl(page));
    expect(q.origin + q.pathname).toBe("https://archive.org/wayback/available");
    expect(q.searchParams.get("url")).toBe(page.toString());
  });

  it("takes a good closest capture", () => {
    expect(parseAvailability(answer(good), page)).toEqual({
      timestamp: "20251204180318",
      original: page.toString(),
    });
  });

  it("finds nothing when there is no good capture", () => {
    expect(parseAvailability({ archived_snapshots: {} }, page)).toBeNull();
    expect(parseAvailability(null, page)).toBeNull();
    expect(parseAvailability(answer({ ...good, status: "403" }), page)).toBeNull();
    expect(parseAvailability(answer({ ...good, available: false }), page)).toBeNull();
  });

  it("rejects malformed or foreign captures", () => {
    expect(parseAvailability(answer({ ...good, timestamp: "2025" }), page)).toBeNull();
    expect(parseAvailability(answer({ ...good, url: "http://web.archive.org/x" }), page)).toBeNull();
    expect(
      parseAvailability(answer({ ...good, url: "http://web.archive.org/web/20251204180318/https://evil.example/x" }), page),
    ).toBeNull();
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
  const availabilityAnswer = {
    archived_snapshots: {
      closest: {
        status: "200",
        available: true,
        url: `http://web.archive.org/web/20251110000000/${page.toString()}`,
        timestamp: "20251110000000",
      },
    },
  };
  const html =
    "<html><head><title>Toll House Cookies</title></head><body><article><h1>Toll House Cookies</h1>" +
    "<p>Ingredients: 2 1/4 cups flour, 1 cup butter, 2 cups chocolate chips. ".repeat(5) +
    "Bake at 375°F for 9 to 11 minutes.</p></article></body></html>";
  const page200 = { bytes: Buffer.from(html), contentType: "text/html" };

  /** Answers archive lookups by endpoint: the CDX index or the availability API. */
  function archiveAnswers(cdx: () => Response | Promise<Response>, availability: () => Response | Promise<Response>) {
    vi.mocked(guardedFetch).mockImplementation(async (url) =>
      url.startsWith("https://web.archive.org/cdx/") ? cdx() : availability(),
    );
  }

  afterEach(() => {
    vi.resetAllMocks();
  });

  it("reads the most recent capture and says it is an archived copy", async () => {
    archiveAnswers(() => Response.json(cdxAnswer), () => Response.json({}));
    vi.mocked(downloadBytes).mockResolvedValue(page200);

    const result = await extractArchived(page, "Cloudflare bot check");
    if (!("extraction" in result)) throw new Error(result.reason);
    expect(result.extraction.text).toContain("375°F");
    expect(result.extraction.provenance).toMatchObject({
      extractor: "wayback+readability",
      archiveUrl: snapshotUrl({ timestamp: "20251204180318", original: page.toString() }),
      archivedAt: "2025-12-04",
      liveSiteBlocked: "Cloudflare bot check",
    });
    expect(result.extraction.warnings[0]).toContain("Internet Archive's copy of the page from 2025-12-04");
    expect(guardedFetch).toHaveBeenCalledOnce();
  });

  it("retries the index once, then asks the availability API, when the index is down", async () => {
    archiveAnswers(() => new Response("busy", { status: 503 }), () => Response.json(availabilityAnswer));
    vi.mocked(downloadBytes).mockResolvedValue(page200);

    const result = await extractArchived(page, "x");
    if (!("extraction" in result)) throw new Error(result.reason);
    expect(result.extraction.provenance).toMatchObject({ archivedAt: "2025-11-10" });
    expect(vi.mocked(guardedFetch).mock.calls.map(([url]) => new URL(url).host)).toEqual([
      "web.archive.org",
      "web.archive.org",
      "archive.org",
    ]);
  });

  it("asks the availability API when the index has no capture", async () => {
    archiveAnswers(() => Response.json([]), () => Response.json(availabilityAnswer));
    vi.mocked(downloadBytes).mockResolvedValue(page200);

    const result = await extractArchived(page, "x");
    expect("extraction" in result).toBe(true);
  });

  it("says why when neither lookup finds a capture", async () => {
    archiveAnswers(() => new Response("nope", { status: 403 }), () => Response.json({ archived_snapshots: {} }));

    await expect(extractArchived(page, "x")).resolves.toEqual({
      reason: "archive index: HTTP 403; availability API: no successful capture of this page",
    });
    // A 403 is not worth a retry.
    expect(guardedFetch).toHaveBeenCalledTimes(2);
    expect(downloadBytes).not.toHaveBeenCalled();
  });

  it("says why when the archive can't be reached", async () => {
    vi.mocked(guardedFetch).mockRejectedValue(new Error("ECONNRESET"));

    await expect(extractArchived(page, "x")).resolves.toEqual({
      reason: "archive index: unreachable (ECONNRESET); availability API: unreachable (ECONNRESET)",
    });
    expect(guardedFetch).toHaveBeenCalledTimes(4);
  });

  it("retries a failed snapshot download once", async () => {
    archiveAnswers(() => Response.json(cdxAnswer), () => Response.json({}));
    vi.mocked(downloadBytes).mockRejectedValueOnce(new Error("Download failed with HTTP 503")).mockResolvedValue(page200);

    const result = await extractArchived(page, "x");
    expect("extraction" in result).toBe(true);
    expect(downloadBytes).toHaveBeenCalledTimes(2);
  });

  it("says why when the capture isn't HTML", async () => {
    archiveAnswers(() => Response.json(cdxAnswer), () => Response.json({}));
    vi.mocked(downloadBytes).mockResolvedValue({ bytes: Buffer.from("%PDF"), contentType: "application/pdf" });
    await expect(extractArchived(page, "x")).resolves.toEqual({
      reason: "archived copy is application/pdf, not a web page",
    });
  });

  it("says why when the capture has no text", async () => {
    archiveAnswers(() => Response.json(cdxAnswer), () => Response.json({}));
    vi.mocked(downloadBytes).mockResolvedValue({ bytes: Buffer.from("<html><body></body></html>"), contentType: "text/html" });
    await expect(extractArchived(page, "x")).resolves.toEqual({ reason: "archived copy has no readable text" });
  });

  it("gives up at the deadline when a body stalls, and cancels the read", async () => {
    let signal: AbortSignal | undefined;
    archiveAnswers(() => Response.json(cdxAnswer), () => Response.json({}));
    vi.mocked(downloadBytes).mockImplementation((_url, _max, options) => {
      signal = options?.signal;
      // A body that never finishes unless the caller aborts it.
      return new Promise((_resolve, reject) => {
        signal?.addEventListener("abort", () => reject(signal?.reason));
      });
    });

    await expect(extractArchived(page, "x", { timeoutMs: 20 })).resolves.toEqual({
      reason: "archived copy from 2025-12-04: timed out after 0s",
    });
    expect(signal?.aborted).toBe(true);
    expect(downloadBytes).toHaveBeenCalledOnce();
  });

  it("gives up at the deadline when a lookup stalls", async () => {
    vi.mocked(guardedFetch).mockImplementation(
      (_url, options) =>
        new Promise((_resolve, reject) => {
          options?.signal?.addEventListener("abort", () => reject(options.signal?.reason));
        }),
    );

    await expect(extractArchived(page, "x", { timeoutMs: 20 })).resolves.toEqual({ reason: "timed out after 0s" });
    expect(guardedFetch).toHaveBeenCalledOnce();
  });
});
