package syncs

import (
	"context"
	"encoding/json"
	"errors"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/temporal"

	"github.com/aktisai/orchestrator/engines/temporal/internal/corpussync"
)

type signalCall struct {
	workflowID, signal string
	arg                any
	opts               client.StartWorkflowOptions
	workflow           any
	args               []any
}

type startCall struct {
	opts     client.StartWorkflowOptions
	workflow any
	args     []any
}

type fakeClient struct {
	signals []signalCall
	starts  []startCall
	updates []client.UpdateWorkflowOptions
	result  corpussync.PassResult
	// updateErr fails UpdateWorkflow itself; getErr fails the handle's Get.
	updateErr, getErr error
}

func (f *fakeClient) SignalWithStartWorkflow(_ context.Context, workflowID, signalName string, signalArg any,
	options client.StartWorkflowOptions, workflow any, workflowArgs ...any) (client.WorkflowRun, error) {
	f.signals = append(f.signals, signalCall{workflowID, signalName, signalArg, options, workflow, workflowArgs})
	return nil, nil
}

func (f *fakeClient) ExecuteWorkflow(_ context.Context, options client.StartWorkflowOptions, workflow any, args ...any) (client.WorkflowRun, error) {
	f.starts = append(f.starts, startCall{options, workflow, args})
	return nil, nil
}

func (f *fakeClient) UpdateWorkflow(_ context.Context, options client.UpdateWorkflowOptions) (client.WorkflowUpdateHandle, error) {
	f.updates = append(f.updates, options)
	if f.updateErr != nil {
		return nil, f.updateErr
	}
	return &fakeHandle{f: f}, nil
}

type fakeHandle struct {
	client.WorkflowUpdateHandle
	f *fakeClient
}

func (h *fakeHandle) Get(_ context.Context, valuePtr any) error {
	if h.f.getErr != nil {
		return h.f.getErr
	}
	raw, _ := json.Marshal(h.f.result)
	return json.Unmarshal(raw, valuePtr)
}

func TestNotify(t *testing.T) {
	// The broker's side of docs/adr/0059: a webhook goes to the corpus's loop
	// with signal-with-start, on corpus-sync's queue and id.
	f := &fakeClient{}
	require.NoError(t, (&CorpusSyncs{Client: f, TaskQueue: "corpus-sync"}).Notify(context.Background(), "eng", []string{"p1"}))
	require.Len(t, f.signals, 1)
	s := f.signals[0]
	assert.Equal(t, "corpus-sync/corpus-sync:eng", s.workflowID)
	assert.Equal(t, "sourcesChanged", s.signal)
	assert.Equal(t, []string{"p1"}, s.arg)
	assert.Equal(t, client.StartWorkflowOptions{ID: "corpus-sync/corpus-sync:eng", TaskQueue: "corpus-sync"}, s.opts)
	assert.Equal(t, "CorpusSync", s.workflow)
	assert.Equal(t, []any{corpussync.Input{Corpus: "eng"}}, s.args)

	// The input's wire form is exactly what the TypeScript broker sent.
	raw, _ := json.Marshal(s.args[0])
	assert.JSONEq(t, `{"corpus":"eng"}`, string(raw))

	// An empty delivery is an empty list (a full pass), never null.
	require.NoError(t, (&CorpusSyncs{Client: f, TaskQueue: "q"}).Notify(context.Background(), "eng", nil))
	assert.Equal(t, []string{}, f.signals[1].arg)
}

func TestRunNow(t *testing.T) {
	ctx := context.Background()

	t.Run("answers with the update's pass, starting the loop if it is not running", func(t *testing.T) {
		f := &fakeClient{result: corpussync.PassResult{Indexed: 1, Unchanged: 2, Failed: []string{}, Full: true}}
		result, err := (&CorpusSyncs{Client: f, TaskQueue: "q"}).RunNow(ctx, "eng")
		require.NoError(t, err)
		require.NotNil(t, result)
		assert.Equal(t, 1, result.Indexed)
		assert.True(t, result.Full)

		require.Len(t, f.starts, 1)
		assert.Equal(t, "q/corpus-sync:eng", f.starts[0].opts.ID)
		assert.Equal(t, "q", f.starts[0].opts.TaskQueue)
		assert.Equal(t, enumspb.WORKFLOW_ID_CONFLICT_POLICY_USE_EXISTING, f.starts[0].opts.WorkflowIDConflictPolicy)
		assert.Equal(t, "CorpusSync", f.starts[0].workflow)
		assert.Equal(t, []client.UpdateWorkflowOptions{{
			WorkflowID: "q/corpus-sync:eng", UpdateName: "syncNow", WaitForStage: client.WorkflowUpdateStageCompleted,
		}}, f.updates)
	})

	t.Run("answers nil when the corpus stopped being synced while the run-now waited", func(t *testing.T) {
		f := &fakeClient{getErr: temporal.NewNonRetryableApplicationError("gone", "CorpusNotSynced", nil)}
		result, err := (&CorpusSyncs{Client: f, TaskQueue: "q"}).RunNow(ctx, "eng")
		require.NoError(t, err)
		assert.Nil(t, result)
	})

	t.Run("answers nil when the loop is already gone", func(t *testing.T) {
		f := &fakeClient{updateErr: serviceerror.NewNotFound("workflow not found")}
		result, err := (&CorpusSyncs{Client: f, TaskQueue: "q"}).RunNow(ctx, "eng")
		require.NoError(t, err)
		assert.Nil(t, result)
	})

	t.Run("reports a pass that failed after its retries as a PassError carrying the cause", func(t *testing.T) {
		f := &fakeClient{getErr: temporal.NewNonRetryableApplicationError("confluence is down", "SyncFailed", nil)}
		_, err := (&CorpusSyncs{Client: f, TaskQueue: "q"}).RunNow(ctx, "eng")
		var pe *PassError
		require.ErrorAs(t, err, &pe)
		assert.Equal(t, "confluence is down", pe.Message)
	})

	t.Run("passes an unreachable Temporal through as itself", func(t *testing.T) {
		unreachable := errors.New("connection refused")
		f := &fakeClient{updateErr: unreachable}
		_, err := (&CorpusSyncs{Client: f, TaskQueue: "q"}).RunNow(ctx, "eng")
		assert.ErrorIs(t, err, unreachable)
	})
}
