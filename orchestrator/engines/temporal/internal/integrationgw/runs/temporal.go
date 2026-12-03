package runs

import (
	"context"
	"errors"
	"fmt"
	"log"
	"time"

	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/converter"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/worker"
)

// The gateway's side of Temporal (docs/adr/0057): starting runs, the queue
// signals, and the worker that runs the workflows and their activities.

// DefaultStartAttempts is how often TemporalRuns tries to start a run before
// giving up on it (Temporal briefly unreachable).
const DefaultStartAttempts = 5

// TemporalRuns starts and signals the event-run workflows. It implements
// RunStarter (for RunEffects) and QueueSignaler (for Activities).
type TemporalRuns struct {
	Client    client.Client
	TaskQueue string
	Settings  RunSettings
	Logf      func(format string, args ...any)
	// StartAttempts defaults to DefaultStartAttempts.
	StartAttempts int
	// Sleep is injectable for tests.
	Sleep func(ctx context.Context, d time.Duration) error
}

var (
	_ RunStarter    = (*TemporalRuns)(nil)
	_ QueueSignaler = (*TemporalRuns)(nil)
)

func (t *TemporalRuns) logf(format string, args ...any) {
	if t.Logf != nil {
		t.Logf(format, args...)
		return
	}
	log.Printf(format, args...)
}

func (t *TemporalRuns) sleep(ctx context.Context, d time.Duration) error {
	if t.Sleep != nil {
		return t.Sleep(ctx, d)
	}
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-timer.C:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func isAlreadyStarted(err error) bool {
	var started *serviceerror.WorkflowExecutionAlreadyStarted
	return errors.As(err, &started) || temporal.IsWorkflowExecutionAlreadyStartedError(err)
}

func isNotFound(err error) bool {
	var notFound *serviceerror.NotFound
	return errors.As(err, &notFound)
}

// StartEventRun starts one accepted event's run, with this starter's
// Settings. The workflow id is the invocation's, so starting it again
// while it runs (a retried publish) is a no-op. As in the TypeScript gateway
// the id reuse policy is the default, so a run that has already closed
// could be started again; an invocation is only ever accepted once. Retried briefly: the orchestrator already
// accepted the event, so a run that never starts is a run nobody reports on.
func (t *TemporalRuns) StartEventRun(ctx context.Context, in EventRunInput) error {
	in.Settings = t.Settings
	attempts := t.StartAttempts
	if attempts <= 0 {
		attempts = DefaultStartAttempts
	}
	for attempt := 1; ; attempt++ {
		_, err := t.Client.ExecuteWorkflow(ctx, client.StartWorkflowOptions{
			ID:        EventRunID(t.TaskQueue, in.InvocationID),
			TaskQueue: t.TaskQueue,
			// Started twice, the second start must fail rather than attach,
			// so a retry is told it is done.
			WorkflowExecutionErrorWhenAlreadyStarted: true,
		}, EventRunWorkflow, in)
		if err == nil || isAlreadyStarted(err) {
			return nil
		}
		if attempt >= attempts {
			return err
		}
		t.logf("event run %s: could not start its workflow (attempt %d): %v", in.InvocationID, attempt, err)
		if err := t.sleep(ctx, min(10*time.Second, 500*time.Millisecond<<(attempt-1))); err != nil {
			return err
		}
	}
}

// StartHeld starts a held completion's workflow directly (tests, and an
// operator re-holding a completion by hand). Settings are this starter's.
func (t *TemporalRuns) StartHeld(ctx context.Context, id string, in HeldRunEventInput) error {
	in.Settings = t.Settings
	_, err := t.Client.ExecuteWorkflow(ctx, client.StartWorkflowOptions{
		ID:                                       HeldRunEventID(t.TaskQueue, id),
		TaskQueue:                                t.TaskQueue,
		Memo:                                     memoOf(in.HoldPlan),
		WorkflowExecutionErrorWhenAlreadyStarted: true,
	}, HeldRunEventWorkflow, in)
	if err != nil && !isAlreadyStarted(err) {
		return err
	}
	return nil
}

// ListHeld is the memo of every running held event (docs/adr/0055 §2's cycle
// guard).
func (t *TemporalRuns) ListHeld(ctx context.Context) ([]HeldMemo, error) {
	query := fmt.Sprintf("WorkflowType = '%s' AND ExecutionStatus = 'Running' AND TaskQueue = '%s'", HeldRunEventWorkflow, t.TaskQueue)
	out := []HeldMemo{}
	var token []byte
	for {
		res, err := t.Client.ListWorkflow(ctx, &workflowservice.ListWorkflowExecutionsRequest{Query: query, NextPageToken: token})
		if err != nil {
			return nil, err
		}
		for _, w := range res.Executions {
			var memo HeldMemo
			if fields := w.GetMemo().GetFields(); fields != nil {
				if p, ok := fields["parkedOn"]; ok {
					_ = converter.GetDefaultDataConverter().FromPayload(p, &memo.ParkedOn)
				}
				if p, ok := fields["waitFor"]; ok {
					_ = converter.GetDefaultDataConverter().FromPayload(p, &memo.WaitFor)
				}
			}
			out = append(out, memo)
		}
		token = res.NextPageToken
		if len(token) == 0 {
			return out, nil
		}
	}
}

// Enqueue joins a serialize queue, starting its workflow if nobody is
// queued.
func (t *TemporalRuns) Enqueue(ctx context.Context, hold QueueHold) error {
	_, err := t.Client.SignalWithStartWorkflow(ctx, RunQueueID(t.TaskQueue, hold.Queue), EnqueueSignal, hold.Holder,
		client.StartWorkflowOptions{ID: RunQueueID(t.TaskQueue, hold.Queue), TaskQueue: t.TaskQueue},
		RunQueueWorkflow, RunQueueInput{
			Queue:         hold.Queue,
			HoldTimeoutMs: QueueHoldTimeout(t.Settings).Milliseconds(),
			ClaimGraceMs:  t.Settings.QueueClaimGraceMs,
		})
	return err
}

// ReleaseQueue releases a queue turn. A queue that has already closed has
// nothing to release.
func (t *TemporalRuns) ReleaseQueue(ctx context.Context, hold QueueHold) error {
	err := t.Client.SignalWorkflow(ctx, RunQueueID(t.TaskQueue, hold.Queue), "", ReleaseSignal, hold.Holder)
	if err != nil && !isNotFound(err) {
		return err
	}
	return nil
}

// EnsureConflictSweeps makes sure one sweep workflow runs per `conflicts`
// source (docs/adr/0055 §1); one already running is left alone. The
// TypeScript version's pre-0057 Redis mark seeding went with the legacy
// drain (docs/adr/0063 §1).
func (t *TemporalRuns) EnsureConflictSweeps(ctx context.Context, sources []string) {
	for _, source := range sources {
		_, err := t.Client.ExecuteWorkflow(ctx, client.StartWorkflowOptions{
			ID:                       ConflictSweepID(t.TaskQueue, source),
			TaskQueue:                t.TaskQueue,
			WorkflowIDConflictPolicy: enumspb.WORKFLOW_ID_CONFLICT_POLICY_USE_EXISTING,
		}, ConflictSweepWorkflow, ConflictSweepInput{Source: source})
		if err != nil && !isAlreadyStarted(err) {
			t.logf("conflicts %s: could not start its sweep: %v", source, err)
		}
	}
}

// NewWorker is the worker running this gateway's workflows and activities on
// taskQueue. Activity slots are mostly a turn being polled -- an HTTP wait,
// for up to the poll budget -- so there are many of them: one slot per live
// run. claude may be a zero ClaudeActivities (Claude auth not configured).
func NewWorker(c client.Client, taskQueue string, acts *Activities, claude *ClaudeActivities) worker.Worker {
	w := worker.New(c, taskQueue, worker.Options{
		MaxConcurrentActivityExecutionSize: 1000,
		WorkerStopTimeout:                  10 * time.Second,
	})
	Register(w, acts, claude)
	return w
}

// Register registers the workflows and both activity sets on r.
func Register(r worker.Registry, acts *Activities, claude *ClaudeActivities) {
	RegisterWorkflows(r)
	acts.Register(r)
	if claude == nil {
		claude = &ClaudeActivities{}
	}
	claude.Register(r)
}
