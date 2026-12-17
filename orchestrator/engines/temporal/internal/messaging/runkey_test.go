package messaging_test

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/aktisai/orchestrator/engines/temporal/internal/messaging"
)

// The derivation is a wire contract between the launcher (which writes the
// key into the run's Secret) and the gateway (which re-derives it), so pin it
// to a vector computed outside Go:
//
//	printf 'aktis.callback-key.v1\000agentrun\0003:wf1\000run-a' | openssl dgst -sha256 -hmac master
func TestDeriveRunKeyVector(t *testing.T) {
	require.Equal(t,
		"6bc81a1688a99811adfccea52abc7aeddd28b3c219a9fbec8425cd298f6e8d89",
		messaging.DeriveRunKey("master", messaging.AgentRunKey, "wf1", "run-a"))
}

func TestDeriveRunKeyIsolatesRuns(t *testing.T) {
	const master = "master-key"
	body := []byte(`{"after":0}`)
	keyA := messaging.DeriveRunKey(master, messaging.AgentRunKey, "wf1", "run-a")
	sigA := messaging.Sign(keyA, body)

	t.Run("own run verifies", func(t *testing.T) {
		require.NoError(t, messaging.Verify(keyA, body, sigA))
	})

	t.Run("another run's key is rejected", func(t *testing.T) {
		keyB := messaging.DeriveRunKey(master, messaging.AgentRunKey, "wf1", "run-b")
		require.NotEqual(t, keyA, keyB)
		require.Error(t, messaging.Verify(keyB, body, sigA))
	})

	t.Run("same run ID in another workflow is rejected", func(t *testing.T) {
		other := messaging.DeriveRunKey(master, messaging.AgentRunKey, "wf2", "run-a")
		require.Error(t, messaging.Verify(other, body, sigA))
	})

	t.Run("tool and agent keys differ for the same IDs", func(t *testing.T) {
		tool := messaging.DeriveRunKey(master, messaging.ToolRunKey, "wf1", "run-a")
		require.Error(t, messaging.Verify(tool, body, sigA))
	})

	t.Run("master-key signature is rejected", func(t *testing.T) {
		require.Error(t, messaging.Verify(keyA, body, messaging.Sign(master, body)))
	})

	t.Run("ID boundaries are unambiguous", func(t *testing.T) {
		require.NotEqual(t,
			messaging.DeriveRunKey(master, messaging.ToolRunKey, "a", "b:c"),
			messaging.DeriveRunKey(master, messaging.ToolRunKey, "a:b", "c"))
		require.NotEqual(t,
			messaging.DeriveRunKey(master, messaging.ToolRunKey, "a\x00b", "c"),
			messaging.DeriveRunKey(master, messaging.ToolRunKey, "a", "b\x00c"))
	})

	t.Run("missing inputs fail closed", func(t *testing.T) {
		require.Empty(t, messaging.DeriveRunKey("", messaging.AgentRunKey, "wf1", "run-a"))
		require.Empty(t, messaging.DeriveRunKey(master, messaging.AgentRunKey, "", "run-a"))
		require.Empty(t, messaging.DeriveRunKey(master, messaging.AgentRunKey, "wf1", ""))
		require.Error(t, messaging.Verify(messaging.DeriveRunKey(master, messaging.AgentRunKey, "", "run-a"), body, sigA))
	})
}

func TestIssueRunKey(t *testing.T) {
	require.Equal(t,
		messaging.DeriveRunKey("master", messaging.AgentRunKey, "wf1", "run-a"),
		messaging.IssueRunKey("master", false, messaging.AgentRunKey, "wf1", "run-a"))
	require.Equal(t, "master", messaging.IssueRunKey("master", true, messaging.AgentRunKey, "wf1", "run-a"))
	require.Empty(t, messaging.IssueRunKey("master", true, messaging.AgentRunKey, "", "run-a"))
	require.Empty(t, messaging.IssueRunKey("", true, messaging.AgentRunKey, "wf1", "run-a"))
}
