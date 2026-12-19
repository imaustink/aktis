// Real embeddings, from a small local model, for any text.
//
// Why a model rather than recorded vectors or a hash: retrieval specs assert
// on WHICH passage comes back, so the vectors need real semantics; and the
// texts embedded change whenever a corpus fixture, a chunker or a catalog
// description does, so a lookup of recorded vectors would miss on half the
// PRs that touch any of them. Mixing recorded vectors with a fallback is
// worse than either: two vector spaces in one index rank nonsense.
//
// all-MiniLM-L6-v2 (384 dims) is baked into the image at build time
// (bake-model.mjs); nothing is downloaded at runtime. Its vectors are
// zero-padded to the width the engine's collections are created with
// (1536, text-embedding-3-small's), which leaves cosine similarity exactly
// as the model computed it.

export const MODEL_ID = process.env.EMBED_MODEL_ID ?? "Xenova/all-MiniLM-L6-v2";
export const MODEL_DIR = process.env.EMBED_MODEL_DIR ?? new URL("./models/", import.meta.url).pathname;

let extractor;

export async function loadModel({ allowDownload = false } = {}) {
  if (extractor) return extractor;
  const { env, pipeline } = await import("@huggingface/transformers");
  env.cacheDir = MODEL_DIR;
  env.localModelPath = MODEL_DIR;
  env.allowRemoteModels = allowDownload;
  extractor = await pipeline("feature-extraction", MODEL_ID, { dtype: "q8" });
  return extractor;
}

/** One unit vector per input, padded with zeros to `dims`. */
export async function embed(inputs, dims) {
  const model = await loadModel();
  const out = await model(inputs, { pooling: "mean", normalize: true });
  const width = out.dims.at(-1);
  const data = out.data;
  return inputs.map((_, i) => {
    const v = new Array(Math.max(dims, width)).fill(0);
    for (let j = 0; j < width; j++) v[j] = data[i * width + j];
    return dims < width ? v.slice(0, dims) : v;
  });
}
