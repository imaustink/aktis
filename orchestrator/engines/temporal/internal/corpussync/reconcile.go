package corpussync

// IndexedChunk is one chunk already in the corpus, as the store reports it.
type IndexedChunk struct {
	ContentHash string
	SourceID    string
	// IndexVersion is the version the point was indexed under; empty for a
	// point written before versions existed.
	IndexVersion string
}

// Scope is which resources a pass actually looked at, and so where deletion
// is safe. Getting it wrong empties a corpus: a full reconcile walked
// everything, so anything indexed and absent is gone; a webhook pass looked
// at a handful, and everything else is indexed-and-absent too.
type Scope struct {
	// Full: every resource was examined.
	Full bool
	// SourceIDs a partial pass fetched; only their chunks may be deleted.
	SourceIDs []string
}

// Plan is what a pass writes.
type Plan struct {
	// Upsert holds new or changed chunks, the only ones that cost an
	// embedding. A chunk whose text is indexed under another version counts
	// as changed: it is re-embedded and overwrites its point (same id).
	Upsert []Chunk
	// Remove holds content hashes to delete.
	Remove []string
	// Unchanged counts chunks already present, identical and indexed under
	// the current version.
	Unchanged int
}

// Reconcile works out a pass's writes. Point ids are content hashes
// (docs/adr/0039 §7), so "has this chunk changed?" is a set difference and
// needs no stored state beyond the ids already indexed -- and the version
// each was indexed under, because identical text indexed by an older chunker,
// extractor or embedding model is stale too (docs/adr/0063 §3). A point with
// no version predates them and is re-indexed once.
func Reconcile(current []Chunk, indexed []IndexedChunk, scope Scope) Plan {
	indexedVersions := make(map[string]string, len(indexed))
	for _, c := range indexed {
		indexedVersions[c.ContentHash] = c.IndexVersion
	}

	var plan Plan
	seen := map[string]bool{}
	for _, c := range current {
		// The same passage twice in one document is one point.
		if seen[c.ContentHash] {
			continue
		}
		seen[c.ContentHash] = true
		if version, ok := indexedVersions[c.ContentHash]; ok && version == c.IndexVersion {
			plan.Unchanged++
		} else {
			plan.Upsert = append(plan.Upsert, c)
		}
	}

	touched := map[string]bool{}
	for _, id := range scope.SourceIDs {
		touched[id] = true
	}
	for _, c := range indexed {
		if (scope.Full || touched[c.SourceID]) && !seen[c.ContentHash] {
			plan.Remove = append(plan.Remove, c.ContentHash)
		}
	}
	return plan
}
