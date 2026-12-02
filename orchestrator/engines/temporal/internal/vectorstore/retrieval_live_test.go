package vectorstore_test

import (
	"context"
	"encoding/json"
	"net/url"
	"strconv"
	"strings"
	"testing"

	"github.com/qdrant/go-client/qdrant"

	"github.com/aktisai/orchestrator/engines/temporal/internal/access"
	"github.com/aktisai/orchestrator/engines/temporal/internal/broker/livetest"
	"github.com/aktisai/orchestrator/engines/temporal/internal/llm"
	"github.com/aktisai/orchestrator/engines/temporal/internal/vectorstore"
)

// TestLiveCorpusRetrieval asks an indexed Corpus collection real questions
// through the engine's retrieval path — real embeddings, Qdrant.Query with
// its RBAC filter — and checks the best match for each is not noise (the port
// of the TypeScript broker's scripts/verify-retrieval.mjs, which queried
// Qdrant's REST API directly and unfiltered).
//
// Everything else verifies PLUMBING: chunks written, hashes stable,
// boundaries held. None of it says whether what an agent retrieves is what it
// should have — a corpus can be perfectly synced and useless.
//
// Needs BROKER_LIVE=1, OPENAI_API_KEY and RETRIEVAL_COLLECTION (the Corpus's
// status.collection), and a reachable Qdrant. Optional:
//
//	QDRANT_URL           REST-style URL, dialled over gRPC as corpus-sync does
//	                     (default http://localhost:6333; QDRANT_GRPC_PORT, 6334)
//	QDRANT_API_KEY       when the Qdrant needs one
//	RETRIEVAL_ROLES      comma-separated viewer roles (default "reader"); must
//	                     intersect the Corpus's allowedRoles or nothing returns
//	RETRIEVAL_QUESTIONS  "|"-separated questions (defaults below)
//	EMBEDDING_MODEL      must be the model the corpus was indexed with
//	OPENAI_BASE_URL      default https://api.openai.com/v1
func TestLiveCorpusRetrieval(t *testing.T) {
	env := livetest.Load(t)
	env.Require(t, "OPENAI_API_KEY", "RETRIEVAL_COLLECTION")
	ctx := context.Background()
	collection := env.Get("RETRIEVAL_COLLECTION")

	questions := splitNonEmpty(env.Get("RETRIEVAL_QUESTIONS"), "|")
	if len(questions) == 0 {
		// Phrased as a person would ask, not as keywords: the point of a
		// vector index is that those differ.
		questions = []string{
			"what went wrong on this project and what would we do differently",
			"who was on the team and what were their roles",
			"how do we track time and bill the client",
		}
	}
	roles := splitNonEmpty(env.GetDefault("RETRIEVAL_ROLES", "reader"), ",")

	rawURL := env.GetDefault("QDRANT_URL", "http://localhost:6333")
	u, err := url.Parse(rawURL)
	if err != nil || u.Hostname() == "" {
		t.Fatalf("invalid QDRANT_URL %q", rawURL)
	}
	port, err := strconv.Atoi(env.GetDefault("QDRANT_GRPC_PORT", "6334"))
	if err != nil {
		t.Fatalf("invalid QDRANT_GRPC_PORT: %v", err)
	}
	client, err := qdrant.NewClient(&qdrant.Config{
		Host:   u.Hostname(),
		Port:   port,
		APIKey: env.Get("QDRANT_API_KEY"),
		UseTLS: u.Scheme == "https",
	})
	if err != nil {
		t.Fatalf("qdrant: %v", err)
	}
	t.Cleanup(func() { _ = client.Close() })

	// The model corpus-sync indexes with (docs/adr/0059): a query embedded
	// with anything else scores against nothing meaningful.
	embedder := llm.NewEmbedder(
		env.GetDefault("OPENAI_BASE_URL", "https://api.openai.com/v1"),
		env.Get("OPENAI_API_KEY"),
		env.Get("EMBEDDING_MODEL"), // "" means llm.DefaultEmbedModel
	)
	store := vectorstore.NewQdrant(client, collection, embedder, llm.DefaultEmbedDims)
	// Checked rather than letting a read create it (Corpora.For would): a
	// missing collection is the answer here, not something to paper over.
	exists, err := store.Exists(ctx)
	if err != nil {
		t.Fatalf("qdrant: %v", err)
	}
	if !exists {
		t.Fatalf("no such collection: %s", collection)
	}
	info, err := client.GetCollectionInfo(ctx, collection)
	if err != nil {
		t.Fatalf("collection info: %v", err)
	}
	t.Logf("retrieval over %s — %d point(s), as roles %v", collection, info.GetPointsCount(), roles)

	viewer := access.Viewer{Roles: roles}
	weakest := float32(1)
	for _, question := range questions {
		hits, err := store.Query(ctx, question, viewer, 3)
		if err != nil {
			t.Fatalf("query %q: %v", question, err)
		}
		t.Logf("? %s", question)
		if len(hits) == 0 {
			t.Log("  (nothing returned — empty collection, or RETRIEVAL_ROLES does not intersect the Corpus's allowedRoles)")
			weakest = 0
			continue
		}
		for _, hit := range hits {
			var d struct {
				Title string `json:"title"`
				Text  string `json:"text"`
			}
			_ = json.Unmarshal(hit.Descriptor, &d)
			text := strings.Join(strings.Fields(d.Text), " ")
			if r := []rune(text); len(r) > 150 {
				text = string(r[:150])
			}
			t.Logf("  %.3f  %s\n         %s", hit.Score, d.Title, text)
		}
		weakest = min(weakest, hits[0].Score)
	}

	// A similarity floor, not a correctness proof. Cosine over
	// text-embedding-3-small puts a genuinely relevant passage well above
	// this; near-zero scores mean the index answers with noise, which is what
	// a broken embedding or a mis-stored vector looks like.
	t.Logf("weakest top hit: %.3f", weakest)
	if weakest < 0.2 {
		t.Fatal("the best match for at least one question is near-noise")
	}
}

func splitNonEmpty(s, sep string) []string {
	var out []string
	for _, part := range strings.Split(s, sep) {
		if part = strings.TrimSpace(part); part != "" {
			out = append(out, part)
		}
	}
	return out
}
