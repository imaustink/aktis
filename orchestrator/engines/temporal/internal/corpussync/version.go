package corpussync

// Index versions (docs/adr/0063 §3): what turns "the indexer changed" into a
// re-index without anyone deleting a collection.
//
// Point ids are content hashes, so changed TEXT re-embeds on its own. A change
// that keeps the text identical -- a new embedding model, a chunker tweak that
// happens to cut the same text, a new payload field -- would not. So every
// point records the version it was indexed under, Reconcile re-embeds a point
// whose version differs from the current chunk's, and the Corpus's
// status.indexVersion records the version its last full pass ran under, so a
// rollout that changes it re-indexes the Corpus promptly instead of at the
// next interval.

// IndexerVersion covers everything this worker does to a document's text
// between the broker and Qdrant: the chunker (chunk.go), the embedding input,
// and the point payload layout (writer.go's descriptor, vectorstore's payload
// fields).
//
// BUMP IT ("indexer/2", ...) whenever a change there should replace what is
// already indexed: chunk boundaries or sizes, the text that is embedded, a
// payload field the retrieval side needs on every point. Bumping it is the
// whole procedure; every synced Corpus re-indexes on rollout (one embedding
// call per chunk). Do NOT bump it for a change that leaves existing points
// correct.
//
// The embedding model is not part of the constant: it is configuration
// (EMBEDDING_MODEL), and IndexVersion folds it in, so changing it re-embeds
// too. The broker's extractors carry their own versions (internal/broker/
// extract, returned as Document.Extraction), which ChunkIndexVersion adds per
// document.
const IndexerVersion = "indexer/1"

// IndexVersion is the version this worker indexes under: IndexerVersion and
// the embedding model, as "indexer/1@text-embedding-3-small". It is what a
// Corpus's status.indexVersion records after a full pass.
func IndexVersion(embeddingModel string) string {
	return IndexerVersion + "@" + embeddingModel
}

// ChunkIndexVersion is one chunk's version: the worker's IndexVersion plus,
// when the broker extracted the text from a binary format, that extractor's
// version ("indexer/1@text-embedding-3-small+pdftotext/1"). Versions are only
// ever compared for equality, never parsed. An empty index (a caller that
// does not version, such as a test) versions nothing.
func ChunkIndexVersion(index, extraction string) string {
	if index == "" || extraction == "" {
		return index
	}
	return index + "+" + extraction
}
