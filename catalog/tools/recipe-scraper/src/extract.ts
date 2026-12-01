import { config } from "./config.js";
import { extractArchived } from "./extractors/archive.js";
import { extractImage } from "./extractors/image.js";
import { PageUnavailableError, SiteBlockedError } from "./extractors/page-status.js";
import { extractTikTokPhoto } from "./extractors/tiktok-photo.js";
import { extractVideo } from "./extractors/video.js";
import { extractWeb } from "./extractors/web.js";
import { EXIT, fail } from "./pipeline-error.js";
import type { SourceType } from "./schema.js";
import type { SafeUrl } from "./security/url-guard.js";
import type { Extraction } from "./types.js";

export interface ExtractOptions {
  /** Read the Internet Archive's copy when the site answers with a bot check. */
  archiveFallback?: boolean;
  /** Called just before the archive fallback starts (a progress event). */
  onArchiveFallback?: () => Promise<void>;
}

/**
 * Runs the extractor for `sourceType`. A bot check or HTTP error page is
 * rethrown as-is (SiteBlockedError / PageUnavailableError), so toPipelineError
 * gives it its own code and wording; any other failure becomes a generic
 * `extraction` PipelineError.
 */
export async function extract(
  sourceType: SourceType,
  safe: SafeUrl,
  options: ExtractOptions = {},
): Promise<Extraction> {
  const archiveFallback = options.archiveFallback ?? config.archiveFallback;
  try {
    switch (sourceType) {
      case "video":
        return await extractVideo(safe.url.toString());
      case "image":
        return await extractImage(safe.url.toString());
      case "web":
        try {
          return await extractWeb(safe);
        } catch (err) {
          if (!(err instanceof SiteBlockedError) || !archiveFallback) throw err;
          // The site refused us; its archived copy is the next best thing.
          // No copy (or no archive) leaves the original site_blocked report.
          await options.onArchiveFallback?.();
          const archived = await extractArchived(safe.url, err.detail);
          if (!archived) throw err;
          return archived;
        }
      case "tiktok_photo":
        return await extractTikTokPhoto(safe);
    }
  } catch (err) {
    // A bot check or HTTP error page has its own code and wording, which
    // toPipelineError gives it; don't flatten it into a generic failure.
    if (err instanceof SiteBlockedError || err instanceof PageUnavailableError) throw err;
    fail("extraction", EXIT.extraction, `Extraction failed: ${(err as Error).message}`);
  }
}
