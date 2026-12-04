import { beforeEach, describe, expect, it, vi } from "vitest";
import { PageUnavailableError, SiteBlockedError } from "./extractors/page-status.js";
import type { SafeUrl } from "./security/url-guard.js";
import type { Extraction } from "./types.js";

vi.mock("./extractors/web.js", () => ({ extractWeb: vi.fn() }));
vi.mock("./extractors/archive.js", () => ({ extractArchived: vi.fn() }));
vi.mock("./extractors/video.js", () => ({ extractVideo: vi.fn() }));
vi.mock("./extractors/image.js", () => ({ extractImage: vi.fn() }));
vi.mock("./extractors/tiktok-photo.js", () => ({ extractTikTokPhoto: vi.fn() }));

const { extract } = await import("./extract.js");
const { extractWeb } = await import("./extractors/web.js");
const { extractArchived } = await import("./extractors/archive.js");
const { extractVideo } = await import("./extractors/video.js");
const { PipelineError, toPipelineError } = await import("./pipeline-error.js");

const safe = { url: new URL("https://www.nestle.com/stories/cookies") } as SafeUrl;
const blocked = new SiteBlockedError("www.nestle.com", "Cloudflare bot check");
const archived: Extraction = {
  text: "Cookies: flour, butter. Bake.",
  title: "Cookies",
  sourceType: "web",
  provenance: { extractor: "wayback+readability" },
  warnings: ["read from the Internet Archive"],
};

beforeEach(() => {
  vi.resetAllMocks();
});

describe("extract (web)", () => {
  it("reads the archived copy when the site answers with a bot check", async () => {
    vi.mocked(extractWeb).mockRejectedValue(blocked);
    vi.mocked(extractArchived).mockResolvedValue({ extraction: archived });
    const onArchiveFallback = vi.fn(async () => {});

    await expect(extract("web", safe, { archiveFallback: true, onArchiveFallback })).resolves.toBe(archived);
    expect(extractArchived).toHaveBeenCalledWith(safe.url, "Cloudflare bot check");
    expect(onArchiveFallback).toHaveBeenCalledOnce();
  });

  it("reports the bot check, and why the archive didn't help, when it has no usable copy", async () => {
    vi.mocked(extractWeb).mockRejectedValue(blocked);
    vi.mocked(extractArchived).mockResolvedValue({ reason: "archive index: HTTP 429" });
    const stderr = vi.spyOn(process.stderr, "write").mockReturnValue(true);

    const err = await extract("web", safe, { archiveFallback: true }).catch((e: unknown) => e);
    expect(err).toBeInstanceOf(SiteBlockedError);
    expect(err).toMatchObject({ host: "www.nestle.com" });
    const { code, message } = toPipelineError(err);
    expect(code).toBe("site_blocked");
    expect(message).toContain("Cloudflare bot check; no archived copy could be read: archive index: HTTP 429");
    expect(message).toContain("paste the recipe text");
    expect(stderr).toHaveBeenCalledWith("archive fallback failed: archive index: HTTP 429\n");
    stderr.mockRestore();
  });

  it("doesn't ask the archive when the fallback is turned off", async () => {
    vi.mocked(extractWeb).mockRejectedValue(blocked);

    await expect(extract("web", safe, { archiveFallback: false })).rejects.toBe(blocked);
    expect(extractArchived).not.toHaveBeenCalled();
  });

  it("doesn't ask the archive for an HTTP error page", async () => {
    const unavailable = new PageUnavailableError("www.nestle.com", 404);
    vi.mocked(extractWeb).mockRejectedValue(unavailable);

    await expect(extract("web", safe, { archiveFallback: true })).rejects.toBe(unavailable);
    expect(extractArchived).not.toHaveBeenCalled();
  });
});

describe("extract error classification", () => {
  it("passes a bot check through as site_blocked / exit 6", async () => {
    vi.mocked(extractWeb).mockRejectedValue(blocked);
    const err = await extract("web", safe, { archiveFallback: false }).catch((e: unknown) => e);
    expect(toPipelineError(err)).toMatchObject({ code: "site_blocked", exitCode: 6 });
    expect(toPipelineError(err).message).toContain("paste the recipe text");
  });

  it("passes an HTTP error page through with its status", async () => {
    vi.mocked(extractWeb).mockRejectedValue(new PageUnavailableError("www.nestle.com", 503));
    const err = await extract("web", safe).catch((e: unknown) => e);
    expect(toPipelineError(err)).toMatchObject({ code: "extraction", exitCode: 4 });
    expect(toPipelineError(err).message).toContain("HTTP 503");
  });

  it("wraps any other extractor failure as a generic extraction failure", async () => {
    vi.mocked(extractVideo).mockRejectedValue(new Error("yt-dlp exited 1"));
    const err = await extract("video", safe).catch((e: unknown) => e);
    expect(err).toBeInstanceOf(PipelineError);
    expect(toPipelineError(err)).toEqual({
      code: "extraction",
      exitCode: 4,
      message: "Extraction failed: yt-dlp exited 1",
    });
  });
});
