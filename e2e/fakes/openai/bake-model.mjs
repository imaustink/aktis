// Downloads the embedding model into ./models at image build time, and proves
// it loads, so the running fake never reaches the network.
import { embed, loadModel, MODEL_ID } from "./embed.mjs";

await loadModel({ allowDownload: true });
const [v] = await embed(["warm-up"], 1536);
if (v.length !== 1536) throw new Error(`expected 1536 dims, got ${v.length}`);
console.log(`baked ${MODEL_ID}`);
