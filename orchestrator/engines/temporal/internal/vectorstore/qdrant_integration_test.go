package vectorstore_test

import (
	"context"
	"encoding/json"
	"hash/fnv"
	"os"
	"strconv"
	"strings"
	"testing"

	"github.com/qdrant/go-client/qdrant"
	"github.com/stretchr/testify/require"

	"github.com/aktisai/orchestrator/engines/temporal/internal/access"
	"github.com/aktisai/orchestrator/engines/temporal/internal/vectorstore"
)

// fakeEmbedder is deterministic: same text, same vector. Good enough to
// exercise upsert/query/filter mechanics against a real Qdrant.
type fakeEmbedder struct{}

func (fakeEmbedder) Embed(_ context.Context, inputs []string) ([][]float32, error) {
	out := make([][]float32, len(inputs))
	for i, text := range inputs {
		vec := make([]float32, 8)
		for _, word := range strings.Fields(strings.ToLower(text)) {
			h := fnv.New32a()
			_, _ = h.Write([]byte(word))
			vec[h.Sum32()%8] += 1
		}
		out[i] = vec
	}
	return out, nil
}

// Requires a live Qdrant, e.g.:
//
//	docker run -d --rm -p 6334:6334 qdrant/qdrant
//	QDRANT_TEST_ADDR=127.0.0.1:6334 go test ./internal/vectorstore/
func TestQdrantStoreIntegration(t *testing.T) {
	addr := os.Getenv("QDRANT_TEST_ADDR")
	if addr == "" {
		t.Skip("QDRANT_TEST_ADDR not set; skipping Qdrant integration test")
	}
	host, portStr, ok := strings.Cut(addr, ":")
	require.True(t, ok, "QDRANT_TEST_ADDR must be host:port")
	port, err := strconv.Atoi(portStr)
	require.NoError(t, err)

	client, err := qdrant.NewClient(&qdrant.Config{Host: host, Port: port})
	require.NoError(t, err)
	t.Cleanup(func() { _ = client.Close() })

	ctx := context.Background()
	collection := "durable-agents-test"
	_ = client.DeleteCollection(ctx, collection)
	store := vectorstore.NewQdrant(client, collection, fakeEmbedder{}, 8)
	require.NoError(t, store.EnsureCollection(ctx))
	require.NoError(t, store.EnsureCollection(ctx), "ensure must be idempotent")

	descriptor := func(id string) json.RawMessage {
		return json.RawMessage(`{"id":"` + id + `"}`)
	}
	require.NoError(t, store.Upsert(ctx, []vectorstore.Record{
		{ID: "scraper", Text: "scrape recipes from urls", Roles: []string{"cook", "admin"}, Descriptor: descriptor("scraper")},
		{ID: "deployer", Text: "deploy services to kubernetes", Roles: []string{"admin"}, Descriptor: descriptor("deployer")},
		{ID: "chitchat", Text: "general conversation", Unrestricted: true, Descriptor: descriptor("chitchat")},
		{ID: "alice-notes", Text: "scrape recipes into my notes", Roles: []string{"cook"},
			Private: true, Principals: []string{"openwebui:alice"}, Descriptor: descriptor("alice-notes")},
		{ID: "nobody", Text: "scrape recipes for nobody", Roles: []string{"cook"},
			Private: true, Descriptor: descriptor("nobody")},
	}))

	alice := access.Viewer{Roles: []string{"cook"}, Principals: []string{"openwebui:alice"}}
	bob := access.Viewer{Roles: []string{"cook"}, Principals: []string{"openwebui:bob"}}

	t.Run("private records are visible only to a listed principal (ADR 0060)", func(t *testing.T) {
		hits, err := store.Query(ctx, "scrape recipes", alice, 10)
		require.NoError(t, err)
		require.Contains(t, hitIDs(hits), "alice-notes")
		require.NotContains(t, hitIDs(hits), "nobody")

		for _, viewer := range []access.Viewer{bob, roles("cook")} {
			hits, err = store.Query(ctx, "scrape recipes", viewer, 10)
			require.NoError(t, err)
			require.NotContains(t, hitIDs(hits), "alice-notes")
			require.Contains(t, hitIDs(hits), "scraper", "public records stay visible")
		}
	})

	t.Run("a listed principal without the role still sees nothing private", func(t *testing.T) {
		hits, err := store.Query(ctx, "scrape recipes", access.Viewer{Roles: []string{"admin"}, Principals: alice.Principals}, 10)
		require.NoError(t, err)
		require.NotContains(t, hitIDs(hits), "alice-notes")
	})

	t.Run("get by ids re-checks principals", func(t *testing.T) {
		hits, err := store.GetByIDs(ctx, []string{"alice-notes", "nobody"}, bob)
		require.NoError(t, err)
		require.Empty(t, hits)
		hits, err = store.GetByIDs(ctx, []string{"alice-notes", "nobody"}, alice)
		require.NoError(t, err)
		require.Equal(t, []string{"alice-notes"}, hitIDs(hits))
	})

	t.Run("query filters by role", func(t *testing.T) {
		hits, err := store.Query(ctx, "scrape a recipe", roles("cook"), 10)
		require.NoError(t, err)
		ids := hitIDs(hits)
		require.Contains(t, ids, "scraper")
		require.Contains(t, ids, "chitchat") // unrestricted always visible
		require.NotContains(t, ids, "deployer")
	})

	t.Run("no roles fails closed to unrestricted only", func(t *testing.T) {
		hits, err := store.Query(ctx, "deploy something", access.Viewer{}, 10)
		require.NoError(t, err)
		require.Equal(t, []string{"chitchat"}, hitIDs(hits))
	})

	t.Run("get by ids re-checks roles", func(t *testing.T) {
		hits, err := store.GetByIDs(ctx, []string{"scraper", "deployer", "chitchat", "missing"}, roles("cook"))
		require.NoError(t, err)
		ids := hitIDs(hits)
		require.ElementsMatch(t, []string{"scraper", "chitchat"}, ids)
	})

	t.Run("descriptor round-trips", func(t *testing.T) {
		hits, err := store.GetByIDs(ctx, []string{"scraper"}, roles("cook"))
		require.NoError(t, err)
		require.Len(t, hits, 1)
		require.JSONEq(t, `{"id":"scraper"}`, string(hits[0].Descriptor))
	})

	t.Run("scroll reads back the index version (ADR 0063 §3)", func(t *testing.T) {
		require.NoError(t, store.Upsert(ctx, []vectorstore.Record{
			{ID: "versioned", Text: "a versioned chunk", Roles: []string{"cook"}, Descriptor: descriptor("versioned"), IndexVersion: "indexer/1@m+pdftotext/1"},
		}))
		got := map[string]vectorstore.PointRef{}
		require.NoError(t, store.Scroll(ctx, 2, func(refs []vectorstore.PointRef) error {
			for _, ref := range refs {
				got[ref.ID] = ref
			}
			return nil
		}))
		require.Equal(t, "indexer/1@m+pdftotext/1", got["versioned"].IndexVersion)
		require.JSONEq(t, `{"id":"versioned"}`, got["versioned"].Descriptor)
		require.Empty(t, got["deployer"].IndexVersion, "a record written without a version reads back none")

		hits, err := store.GetByIDs(ctx, []string{"versioned"}, roles("cook"))
		require.NoError(t, err)
		require.Equal(t, []string{"versioned"}, hitIDs(hits), "retrieval ignores the field")
	})

	t.Run("delete removes the record", func(t *testing.T) {
		require.NoError(t, store.Delete(ctx, []string{"scraper"}))
		hits, err := store.GetByIDs(ctx, []string{"scraper"}, roles("cook", "admin"))
		require.NoError(t, err)
		require.Empty(t, hits)
	})
}

func roles(r ...string) access.Viewer { return access.Viewer{Roles: r} }

func hitIDs(hits []vectorstore.Hit) []string {
	ids := make([]string, len(hits))
	for i, h := range hits {
		ids[i] = h.ID
	}
	return ids
}
