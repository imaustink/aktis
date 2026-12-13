package workflows

import (
	"testing"

	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	"github.com/aktisai/orchestrator/engines/temporal/internal/catalog"
)

// TestAgentWorkflowNameFor pins dispatch by runtime type (docs/adr/0065 §1):
// builtin runs in-engine, every pod runtime is bridged. A pod agent misrouted
// into the builtin loop once tried to call its CLI's own commands ("gh") as
// catalog tools and was refused -- the incident the first version of this test
// was added for, when the choice was an annotation.
func TestAgentWorkflowNameFor(t *testing.T) {
	for runtime, want := range map[string]string{
		catalog.RuntimeBuiltin:    AgentWorkflowName,
		catalog.RuntimeClaudeCode: BridgedAgentWorkflowName,
		catalog.RuntimeOpencode:   BridgedAgentWorkflowName,
		catalog.RuntimeBYO:        BridgedAgentWorkflowName,
	} {
		t.Run(runtime, func(t *testing.T) {
			require.Equal(t, want, agentWorkflowNameFor(catalog.AgentDescriptor{ID: "x", Runtime: runtime}))
		})
	}

	// A descriptor recorded in history before v1alpha2 has no runtime: replay
	// must start the child type that turn started, from the retired fields.
	t.Run("pre-v1alpha2 history replays as recorded", func(t *testing.T) {
		require.Equal(t, BridgedAgentWorkflowName, agentWorkflowNameFor(catalog.AgentDescriptor{ID: "x", LegacyBridged: true}))
		require.Equal(t, legacyPodAgentWorkflowName, agentWorkflowNameFor(catalog.AgentDescriptor{ID: "x", LegacyStepToolRef: "t", LegacyBridged: true}))
		require.Equal(t, AgentWorkflowName, agentWorkflowNameFor(catalog.AgentDescriptor{ID: "x"}))
	})

	// The runtime wins over a stale legacy field.
	t.Run("runtime wins", func(t *testing.T) {
		require.Equal(t, AgentWorkflowName, agentWorkflowNameFor(catalog.AgentDescriptor{ID: "x", Runtime: catalog.RuntimeBuiltin, LegacyBridged: true}))
	})
}

// TestPodAgentsRouteBridged decodes an Agent and its serving AgentRevision as
// core-controller writes them for the community SWE agents (runtime
// claudeCode / opencode) and checks they reach BridgedAgentWorkflow.
func TestPodAgentsRouteBridged(t *testing.T) {
	for agentID, runtime := range map[string]string{
		"claude-code-swe-agent": catalog.RuntimeClaudeCode,
		"opencode-swe-agent":    catalog.RuntimeOpencode,
	} {
		t.Run(agentID, func(t *testing.T) {
			agent := &unstructured.Unstructured{Object: map[string]any{
				"apiVersion": "core.aktis.ai/v1alpha2", "kind": "Agent",
				"metadata": map[string]any{"name": agentID, "uid": "u1"},
				"status":   map[string]any{"servingRevision": agentID + "-0123456789"},
			}}
			rev := &unstructured.Unstructured{Object: map[string]any{
				"apiVersion": "core.aktis.ai/v1alpha2", "kind": "AgentRevision",
				"metadata": map[string]any{"name": agentID + "-0123456789"},
				"spec": map[string]any{
					"agent":   map[string]any{"name": agentID, "uid": "u1", "generation": int64(1)},
					"runtime": map[string]any{"name": runtime, "type": runtime},
					"catalog": map[string]any{"description": "Performs software-engineering work on GitHub end-to-end."},
					"access":  map[string]any{"allowedRoles": []any{"writer"}},
				},
				"status": map[string]any{"conditions": []any{map[string]any{
					"type": "Ready", "status": "True", "reason": "Ready", "lastTransitionTime": "2026-12-10T00:00:00Z",
				}}},
			}}
			descriptor, err := catalog.DecodeAgentRevision(agent, rev)
			require.NoError(t, err)
			require.Equal(t, runtime, descriptor.Runtime)
			require.Equal(t, agentID+"-0123456789", descriptor.Revision)
			require.Equal(t, BridgedAgentWorkflowName, agentWorkflowNameFor(descriptor))
		})
	}
}
