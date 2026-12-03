// Package syncs hands webhooks and run-nows to each Corpus's sync workflow,
// which corpus-sync runs (docs/adr/0059). corpus-sync also keeps every synced
// Corpus's loop running; the starts here only make sure a delivery or a
// run-now never waits for that. The broker runs none of these workflows.
//
// The names and payloads are corpus-sync's own (internal/corpussync/
// contract.go), imported rather than mirrored now that both sides are Go.
//
// Ported from 9eebd6a3:orchestrator/apps/connection-broker/src/sync/corpus-syncs.ts.
package syncs

import (
	"context"
	"errors"

	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/temporal"

	"github.com/aktisai/orchestrator/engines/temporal/internal/corpussync"
)

// WorkflowClient is the slice of client.Client this package uses.
type WorkflowClient interface {
	SignalWithStartWorkflow(ctx context.Context, workflowID, signalName string, signalArg any,
		options client.StartWorkflowOptions, workflow any, workflowArgs ...any) (client.WorkflowRun, error)
	ExecuteWorkflow(ctx context.Context, options client.StartWorkflowOptions, workflow any, args ...any) (client.WorkflowRun, error)
	UpdateWorkflow(ctx context.Context, options client.UpdateWorkflowOptions) (client.WorkflowUpdateHandle, error)
}

// PassError is a run-now whose pass failed after its retries.
type PassError struct{ Message string }

func (e *PassError) Error() string { return e.Message }

// CorpusSyncs signals and updates corpus-sync's workflows.
type CorpusSyncs struct {
	Client    WorkflowClient
	TaskQueue string
}

// WorkflowID is one Corpus's loop.
func (s *CorpusSyncs) WorkflowID(corpus string) string {
	return corpussync.WorkflowID(s.TaskQueue, corpus)
}

func (s *CorpusSyncs) startOptions(corpus string) client.StartWorkflowOptions {
	return client.StartWorkflowOptions{ID: s.WorkflowID(corpus), TaskQueue: s.TaskQueue}
}

// Notify hands a webhook's resource ids to the corpus's loop (empty:
// something changed, we do not know what — a full pass). Starts the loop if it
// is not running, so a delivery is never dropped for want of one.
func (s *CorpusSyncs) Notify(ctx context.Context, corpus string, sourceIDs []string) error {
	if sourceIDs == nil {
		sourceIDs = []string{}
	}
	_, err := s.Client.SignalWithStartWorkflow(ctx, s.WorkflowID(corpus), corpussync.SourcesChangedSignal, sourceIDs,
		s.startOptions(corpus), corpussync.WorkflowName, corpussync.Input{Corpus: corpus})
	return err
}

// RunNow runs a full pass that starts after this call and returns its
// result. A pass already running is not joined: it may have listed the source
// before whatever prompted this request. nil when the Corpus is no longer
// synced -- it went while the request waited, or its loop closed first. A
// pass that failed is a *PassError; anything else is Temporal being
// unreachable.
func (s *CorpusSyncs) RunNow(ctx context.Context, corpus string) (*corpussync.PassResult, error) {
	opts := s.startOptions(corpus)
	opts.WorkflowIDConflictPolicy = enumspb.WORKFLOW_ID_CONFLICT_POLICY_USE_EXISTING
	if _, err := s.Client.ExecuteWorkflow(ctx, opts, corpussync.WorkflowName, corpussync.Input{Corpus: corpus}); err != nil {
		return nil, err
	}

	handle, err := s.Client.UpdateWorkflow(ctx, client.UpdateWorkflowOptions{
		WorkflowID:   s.WorkflowID(corpus),
		UpdateName:   corpussync.SyncNowUpdate,
		WaitForStage: client.WorkflowUpdateStageCompleted,
	})
	if err != nil {
		return classify(err)
	}
	var result corpussync.PassResult
	if err := handle.Get(ctx, &result); err != nil {
		return classify(err)
	}
	return &result, nil
}

func classify(err error) (*corpussync.PassResult, error) {
	var notFound *serviceerror.NotFound
	if errors.As(err, &notFound) {
		return nil, nil
	}
	var app *temporal.ApplicationError
	if errors.As(err, &app) {
		if app.Type() == corpussync.ErrTypeCorpusNotSynced {
			return nil, nil
		}
		return nil, &PassError{Message: app.Message()}
	}
	return nil, err
}
