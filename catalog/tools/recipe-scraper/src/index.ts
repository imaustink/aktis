import { classify } from "./classify.js";
import { cleanUrl } from "./clean-url.js";
import { config } from "./config.js";
import { extract } from "./extract.js";
import { hasRecipeContent } from "./has-recipe-content.js";
import { formatRecipe } from "./llm/format.js";
import { renderMarkdown } from "./markdown.js";
import { createSink, JobEmitter } from "./messaging/index.js";
import { EXIT, fail, toPipelineError } from "./pipeline-error.js";
import { sanitizeTitle } from "./sanitize-title.js";
import { EnvelopeSchema } from "./schema.js";
import { assertUrlAllowed } from "./security/url-guard.js";

async function run(emitter: JobEmitter, url: string): Promise<void> {
  const safe = await assertUrlAllowed(url);

  await emitter.progress("classify");
  const sourceType = await classify(safe);

  await emitter.progress("extract", { message: sourceType });
  const extraction = await extract(sourceType, safe, {
    onArchiveFallback: () => emitter.progress("extract", { message: "archive" }),
  });

  const warnings = [...extraction.warnings];
  if (!extraction.text.trim()) {
    // Nothing was scraped from the source at all -- there's no content to
    // hand the formatting LLM, and letting it run on empty input risks it
    // filling the gap with a plausible-looking but fabricated recipe. Fail
    // the job outright so the orchestrator surfaces this as a hard error
    // (never routed through an LLM turn -- see docs/adr/0015) instead of a
    // "succeeded" result containing an empty or invented recipe.
    fail("extraction", EXIT.extraction, "No text content was extracted from the source");
  }
  for (const warning of warnings) {
    await emitter.warning(warning);
  }

  let recipe;
  await emitter.progress("format");
  try {
    recipe = await formatRecipe(extraction.text);
  } catch (err) {
    fail("formatting", EXIT.formatting, `Recipe formatting failed: ${(err as Error).message}`);
  }

  if (!recipe.isRecipe) {
    // The formatting LLM itself judged (llm/format.ts's SYSTEM_PROMPT) that
    // this content isn't a real recipe -- e.g. an unrelated article, an
    // error/blocked page, or a dish mentioned without concrete ingredients or
    // steps. Trust that explicit call rather than the LLM's raw JSON shape:
    // Structured Outputs guarantees a schema-shaped object either way, so
    // relying on "did it happen to leave the arrays empty" would let a model
    // that hallucinates a plausible-looking recipe slip through undetected.
    fail("formatting", EXIT.formatting, "The extracted content does not contain a recognizable recipe");
  }
  if (!hasRecipeContent(recipe)) {
    // Defense-in-depth: even when the model says isRecipe: true, a schema-shaped
    // object with no actual ingredients or directions is not something to hand
    // back as a "succeeded" recipe.
    fail(
      "formatting",
      EXIT.formatting,
      "No recognizable recipe (ingredients and directions) was found in the extracted content",
    );
  }

  const envelope = EnvelopeSchema.parse({
    source_type: sourceType,
    url,
    title: recipe.name ?? sanitizeTitle(extraction.title),
    recipe,
    provenance: { ...extraction.provenance, sourceType },
    warnings,
  });

  // The result is rendered Markdown (not the raw envelope JSON) -- easier for
  // a user to read, and easier for the orchestrator's skill to make targeted
  // edits to in a later turn. `envelope` itself is still validated above
  // (defense-in-depth over the LLM's structured output) even though only its
  // rendering is sent onward.
  await emitter.succeeded(renderMarkdown(envelope));
}

async function main(): Promise<void> {
  const sink = createSink(config);
  const emitter = new JobEmitter(config.jobId, sink);
  const rawUrl = process.argv[2];

  try {
    if (!rawUrl) {
      fail("usage", EXIT.usage, "Usage: recipe-scraper <url>");
    }
    const url = cleanUrl(rawUrl);
    await emitter.accepted(url);
    await run(emitter, url);
    await emitter.close();
  } catch (err) {
    const { code, exitCode, message } = toPipelineError(err);
    process.stderr.write(`${message}\n`);
    try {
      await emitter.failed(code, message);
      await emitter.close();
    } catch {
      // The event stream is best-effort on the failure path; the exit code
      // remains the authoritative backstop.
    }
    process.exit(exitCode);
  }
}

void main();
