import { Readability } from "@mozilla/readability";
import { JSDOM } from "jsdom";

export interface ReadableText {
  text: string;
  title: string | null;
  /** False when Readability found no article and the raw body text was used. */
  readabilityUsed: boolean;
}

/**
 * The main article text of an HTML page, via Readability, falling back to the
 * raw body text. JSDOM runs no scripts by default, so the (untrusted) page's
 * JavaScript never executes here.
 */
export function readableText(html: string, url: string): ReadableText {
  const dom = new JSDOM(html, { url });
  const article = new Readability(dom.window.document).parse();
  const text = article?.textContent?.trim() ?? "";
  if (text) {
    return { text, title: article?.title?.trim() || null, readabilityUsed: true };
  }
  return {
    text: dom.window.document.body?.textContent?.trim() ?? "",
    title: article?.title?.trim() || dom.window.document.title.trim() || null,
    readabilityUsed: false,
  };
}
