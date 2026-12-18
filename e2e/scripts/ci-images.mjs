// Every image the e2e stack runs, as a CI build matrix.
//
// Usage:  node e2e/scripts/ci-images.mjs            -> JSON array for a matrix
//         node e2e/scripts/ci-images.mjs --artifacts TAG  -> skaffold build-artifacts JSON
//
// Read from skaffold.yaml's `e2e` profile -- the same list `up.sh` builds
// locally -- plus the two images up.sh builds outside skaffold (web-fetch and
// fake-openai). Deriving it rather than listing it in the workflow means a
// new artifact is built in CI the day it is added to the profile, instead of
// the cluster job failing on an image nobody loaded.

import { readFileSync } from "node:fs";
import { dirname, join, normalize } from "node:path";
import { fileURLToPath } from "node:url";
import { parseAllDocuments } from "yaml";

const ROOT = join(dirname(fileURLToPath(import.meta.url)), "..", "..");

/** Images up.sh builds itself, outside the skaffold profile. */
const EXTRA = [
  { image: "web-fetch", tag: "web-fetch:latest", context: ".", file: "catalog/tools/web-fetch/Dockerfile", buildArgs: [] },
  { image: "fake-openai", tag: "fake-openai:e2e", context: "e2e/fakes/openai", file: "e2e/fakes/openai/Dockerfile", buildArgs: [] },
];

/**
 * Images built (so their Dockerfiles are still checked) but not shipped to the
 * shards, because the e2e values switch off everything that would run them:
 * each is ~800 MB a shard would download and load into kind for nothing.
 * Read from values-e2e.yaml, so enabling the agent again ships its image.
 */
function unused() {
  const values = parseAllDocuments(readFileSync(join(ROOT, "orchestrator/charts/community-components/values-e2e.yaml"), "utf8"))[0].toJS();
  return new Set(values?.opencodeSweAgent?.enabled === false ? ["runtime-opencode"] : []);
}

export function e2eImages() {
  const docs = parseAllDocuments(readFileSync(join(ROOT, "skaffold.yaml"), "utf8")).map((d) => d.toJS());
  const profile = docs.flatMap((d) => d?.profiles ?? []).find((p) => p.name === "e2e");
  if (!profile) throw new Error("skaffold.yaml has no e2e profile");

  const images = profile.build.artifacts.map((a) => {
    const context = a.context ?? ".";
    const words = String(a.custom?.buildCommand ?? "").split(/\s+/);
    const at = words.indexOf("-f");
    if (at < 0) throw new Error(`${a.image}: no -f in its buildCommand`);
    const buildArgs = [];
    words.forEach((w, i) => w === "--build-arg" && buildArgs.push(words[i + 1]));
    return { image: a.image, tag: `${a.image}:e2e-ci`, context, file: normalize(join(context, words[at + 1])), buildArgs };
  });
  const skip = unused();
  return [...images, ...EXTRA].map((i) => ({ ...i, load: !skip.has(i.image) }));
}

if (import.meta.url === `file://${process.argv[1]}`) {
  const images = e2eImages();
  if (process.argv[2] === "--artifacts") {
    // Only the skaffold-built ones: skaffold deploy substitutes these tags.
    const own = new Set(EXTRA.map((e) => e.image));
    console.log(JSON.stringify({ builds: images.filter((i) => !own.has(i.image)).map((i) => ({ imageName: i.image, tag: i.tag })) }));
  } else {
    console.log(JSON.stringify(images.map((i) => ({ ...i, buildArgs: i.buildArgs.join("\n") }))));
  }
}
