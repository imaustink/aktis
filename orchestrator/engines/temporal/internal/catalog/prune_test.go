package catalog_test

import (
	"context"
	"sort"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/aktisai/orchestrator/engines/temporal/internal/catalog"
	"github.com/aktisai/orchestrator/engines/temporal/internal/vectorstore"
)

// scrollingStore is a recordingStore that can list its ids, as Qdrant can.
type scrollingStore struct{ *recordingStore }

func (s scrollingStore) Scroll(_ context.Context, _ uint32, page func([]vectorstore.PointRef) error) error {
	ids := s.ids()
	sort.Strings(ids)
	refs := make([]vectorstore.PointRef, 0, len(ids))
	for _, id := range ids {
		refs = append(refs, vectorstore.PointRef{ID: id})
	}
	return page(refs)
}

func seed(t *testing.T, s *recordingStore, ids ...string) {
	t.Helper()
	for _, id := range ids {
		require.NoError(t, s.Upsert(context.Background(), []vectorstore.Record{{ID: id}}))
	}
}

// Records left in the persistent store with no live source, such as a
// v1alpha1 MCPTool descriptor or a tool withdrawn while catalog-sync was
// down, are deleted; everything a live source produced survives.
func TestPruneRemovesRecordsWithNoLiveSource(t *testing.T) {
	ctx := context.Background()
	tools, agents, skills := newRecordingStore(), newRecordingStore(), newRecordingStore()
	seed(t, tools, "mcp-github-search", "github__create_issue", "old-tool")
	seed(t, agents, "gone-agent")
	seed(t, skills, "gone-skill")

	ix := catalog.NewIndexer(vectorstore.Collections{
		Tools: scrollingStore{tools}, Agents: scrollingStore{agents}, Skills: scrollingStore{skills},
	})
	require.NoError(t, ix.UpsertTool(ctx, catalog.ToolDescriptor{ID: "recipe-scraper"}))
	require.NoError(t, ix.UpsertTool(ctx, catalog.ToolDescriptor{ID: catalog.MCPToolName("github", "search")}))
	require.NoError(t, ix.UpsertAgent(ctx, catalog.AgentDescriptor{ID: "swe"}))
	require.NoError(t, ix.UpsertSkill(ctx, catalog.SkillDescriptor{ID: "triage"}))

	require.NoError(t, ix.Prune(ctx))

	got := tools.ids()
	sort.Strings(got)
	require.Equal(t, []string{catalog.MCPToolName("github", "search"), "recipe-scraper"}, got)
	require.Equal(t, []string{"swe"}, agents.ids())
	require.Equal(t, []string{"triage"}, skills.ids())
}

// A store that cannot list its contents is left alone.
func TestPruneSkipsAStoreThatCannotScroll(t *testing.T) {
	h := newIndexerHarness()
	seed(t, h.tools, "mcp-github-search")
	require.NoError(t, h.ix.Prune(context.Background()))
	require.Equal(t, []string{"mcp-github-search"}, h.tools.ids())
}
