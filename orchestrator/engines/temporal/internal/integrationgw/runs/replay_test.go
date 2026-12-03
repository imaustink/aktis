package runs

import (
	"encoding/json"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
	"go.temporal.io/sdk/worker"
)

// Replays the committed histories against the workflows as they are now. A
// failure means a change altered the commands a running execution issues:
// a held event can wait for weeks and a new pod replays it, so the change
// must keep the old path behind workflow.GetVersion. Fix the change; don't
// re-capture the histories (devserver_test.go).
func TestReplaysCommittedHistories(t *testing.T) {
	files, err := filepath.Glob(filepath.Join("testdata", "histories", "*.json"))
	require.NoError(t, err)
	require.NotEmpty(t, files, "no committed histories to replay")
	for _, file := range files {
		t.Run(filepath.Base(file), func(t *testing.T) {
			replayer := worker.NewWorkflowReplayer()
			RegisterWorkflows(replayer)
			require.NoError(t, replayer.ReplayWorkflowHistoryFromJSONFile(quietLogger, file))
		})
	}
}

// Every workflow type has a history to be held to.
func TestCommittedHistoriesCoverEveryWorkflowType(t *testing.T) {
	files, err := filepath.Glob(filepath.Join("testdata", "histories", "*.json"))
	require.NoError(t, err)
	seen := map[string]bool{}
	for _, file := range files {
		raw, err := os.ReadFile(file)
		require.NoError(t, err)
		var h struct {
			Events []struct {
				Attrs *struct {
					WorkflowType struct {
						Name string `json:"name"`
					} `json:"workflowType"`
				} `json:"workflowExecutionStartedEventAttributes"`
			} `json:"events"`
		}
		require.NoError(t, json.Unmarshal(raw, &h))
		require.NotEmpty(t, h.Events)
		require.NotNil(t, h.Events[0].Attrs, file)
		seen[h.Events[0].Attrs.WorkflowType.Name] = true
	}
	for _, name := range []string{EventRunWorkflow, HeldRunEventWorkflow, RunQueueWorkflow, ConflictSweepWorkflow, ClaudeCredentialRefreshWorkflow, ClaudeCredentialSweepWorkflow} {
		require.True(t, seen[name], "no history for %s", name)
	}
}
