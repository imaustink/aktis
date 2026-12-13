package catalog

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
)

type fakeAgentSink struct {
	agents map[string]AgentDescriptor
}

func (f *fakeAgentSink) UpsertAgent(_ context.Context, a AgentDescriptor) error {
	f.agents[a.ID] = a
	return nil
}

func (f *fakeAgentSink) DeleteAgent(_ context.Context, id string) error {
	delete(f.agents, id)
	return nil
}

func testAgent(serving string) *unstructured.Unstructured {
	return &unstructured.Unstructured{Object: map[string]any{
		"metadata": map[string]any{"name": "a", "uid": "u"},
		"status":   map[string]any{"servingRevision": serving},
	}}
}

func testRevision(name string, ready bool) *unstructured.Unstructured {
	status := "False"
	if ready {
		status = "True"
	}
	return &unstructured.Unstructured{Object: map[string]any{
		"metadata": map[string]any{"name": name},
		"spec": map[string]any{
			"agent":   map[string]any{"name": "a", "uid": "u"},
			"runtime": map[string]any{"type": "builtin"},
			"catalog": map[string]any{"description": "d"},
		},
		"status": map[string]any{"conditions": []any{map[string]any{
			"type": "Ready", "status": status, "reason": "R", "lastTransitionTime": "2026-12-10T00:00:00Z",
		}}},
	}}
}

// An Agent is offered only while its serving revision exists and is Ready,
// whichever order the two objects arrive in, and follows the serving
// revision as it moves.
func TestAgentAssemblerOffersOnlyAReadyServingRevision(t *testing.T) {
	ctx := context.Background()
	sink := &fakeAgentSink{agents: map[string]AgentDescriptor{}}
	a := newAgentAssembler(sink)

	require.NoError(t, a.upsertAgent(ctx, testAgent("a-1")))
	require.Empty(t, sink.agents, "no revision yet")

	require.NoError(t, a.upsertRevision(ctx, testRevision("a-1", true)))
	require.Equal(t, "a-1", sink.agents["a"].Revision)

	// A newer revision that is not the serving one changes nothing.
	require.NoError(t, a.upsertRevision(ctx, testRevision("a-2", false)))
	require.Equal(t, "a-1", sink.agents["a"].Revision)

	// Serving a revision that is not Ready withdraws the agent.
	require.Error(t, a.upsertAgent(ctx, testAgent("a-2")))
	require.Empty(t, sink.agents)

	require.NoError(t, a.upsertRevision(ctx, testRevision("a-2", true)))
	require.Equal(t, "a-2", sink.agents["a"].Revision)

	require.NoError(t, a.deleteRevision(ctx, "a-2"))
	require.Empty(t, sink.agents, "the serving revision is gone")
}

// A record from an earlier process is withdrawn even though this one never
// indexed it.
func TestAgentAssemblerWithdrawsAStaleRecord(t *testing.T) {
	ctx := context.Background()
	sink := &fakeAgentSink{agents: map[string]AgentDescriptor{"a": {ID: "a"}}}
	a := newAgentAssembler(sink)
	require.NoError(t, a.upsertAgent(ctx, testAgent("")))
	require.Empty(t, sink.agents)
}
