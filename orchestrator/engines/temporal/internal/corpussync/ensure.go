package corpussync

import (
	"context"
	"errors"
	"fmt"
	"log"
	"sync"
	"time"

	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/sdk/client"
)

// Ensurer keeps one loop running per synced Corpus. Every replica calls it
// every minute; the workflow id makes that one loop however many ask. A loop
// whose Corpus stopped being synced ends on its own, and a new Corpus gets
// its loop within a minute.
//
// It also notices a Corpus last fully indexed under another index version
// than IndexVersion -- a rollout changed the indexer or the embedding model
// (docs/adr/0063 §3) -- and asks its loop to re-read it (RecheckSignal),
// which re-indexes it. An extractor version is not part of IndexVersion: a
// broker extractor bump re-embeds the affected documents at the Corpus's
// next scheduled full pass, not promptly. The loop, not the Ensurer, decides
// whether a pass is due: only it knows whether one is already running, and it
// forces one full pass per version however many replicas ask.
type Ensurer struct {
	Client    client.Client
	TaskQueue string
	// LegacyTaskQueue is where a docs/adr/0058 broker ran these loops in
	// TypeScript. Nothing polls it any more, so a loop left there would
	// hang forever -- or, during the rollout, still be run by an old broker
	// pod alongside the new loop. Each tick terminates them. Empty: off.
	// Remove one release after docs/adr/0059 ships.
	LegacyTaskQueue string
	// Synced lists the Corpora to keep loops for.
	Synced func(ctx context.Context) ([]*Synced, error)
	// IndexVersion is what this worker indexes under. Empty: never asks
	// for a re-index.
	IndexVersion string
	// All lists every Corpus name, synced or not, for the legacy drain.
	All  func(ctx context.Context) ([]string, error)
	Logf func(format string, args ...any)

	mu sync.Mutex
	// rechecked is the IndexVersion each stale Corpus's loop was already
	// asked to re-read under. Once per process is enough: the loop forces at
	// most one full pass per version, so asking every minute while that pass
	// runs (or after it failed) would only grow its history. Keyed by
	// recheckKey: a Corpus deleted and created again under its name is a new
	// Corpus, with no full pass under any version, and is asked afresh.
	rechecked map[string]string
}

// recheckKey identifies one Corpus, not one name, in Ensurer.rechecked.
func recheckKey(s *Synced) string {
	return s.Name + "\x00" + s.UID
}

func (e *Ensurer) logf(format string, args ...any) {
	if e.Logf != nil {
		e.Logf(format, args...)
		return
	}
	log.Printf(format, args...)
}

// Run ticks every interval until ctx ends, starting with one at once.
func (e *Ensurer) Run(ctx context.Context, interval time.Duration) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		e.Tick(ctx)
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

// Tick drains legacy loops, then starts any loop that is not running.
// Failures are logged per Corpus: one bad Corpus must not stop the rest.
func (e *Ensurer) Tick(ctx context.Context) {
	if e.LegacyTaskQueue != "" && e.LegacyTaskQueue != e.TaskQueue && e.All != nil {
		names, err := e.All(ctx)
		if err != nil {
			e.logf("corpus-sync: could not list corpora for the legacy drain: %v", err)
		}
		for _, name := range names {
			e.terminateLegacy(ctx, name)
		}
	}

	synced, err := e.Synced(ctx)
	if err != nil {
		e.logf("corpus-sync: could not list corpora: %v", err)
		return
	}
	for _, s := range synced {
		if err := e.Start(ctx, s.Name); err != nil {
			e.logf("sync %s: could not start its workflow: %v", s.Name, err)
			continue
		}
		e.recheckIfStale(ctx, s)
	}
	e.forgetGone(synced)
}

// forgetGone drops what rechecked remembers about Corpora no longer synced
// (deleted, or no longer syncing), so it holds only what is listed.
func (e *Ensurer) forgetGone(synced []*Synced) {
	listed := make(map[string]bool, len(synced))
	for _, s := range synced {
		listed[recheckKey(s)] = true
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	for key := range e.rechecked {
		if !listed[key] {
			delete(e.rechecked, key)
		}
	}
}

// recheckIfStale signals the Corpus's loop to re-read it when its status
// records a full pass under another index version than this worker's.
func (e *Ensurer) recheckIfStale(ctx context.Context, s *Synced) {
	if e.IndexVersion == "" {
		return
	}
	e.mu.Lock()
	if e.rechecked == nil {
		e.rechecked = map[string]string{}
	}
	if s.IndexVersion == e.IndexVersion {
		delete(e.rechecked, recheckKey(s))
		e.mu.Unlock()
		return
	}
	asked := e.rechecked[recheckKey(s)] == e.IndexVersion
	e.rechecked[recheckKey(s)] = e.IndexVersion
	e.mu.Unlock()
	if asked {
		return
	}
	if err := e.Client.SignalWorkflow(ctx, WorkflowID(e.TaskQueue, s.Name), "", RecheckSignal, nil); err != nil {
		e.mu.Lock()
		delete(e.rechecked, recheckKey(s))
		e.mu.Unlock()
		e.logf("sync %s: could not ask its loop to re-index: %v", s.Name, err)
		return
	}
	// No recorded version is not proof of an older index: a new Corpus has
	// had no full pass yet, and a Corpus with a resource that always fails
	// never completes a clean one (status.indexVersion is written only when
	// every resource was read, since a failed one keeps its old chunks).
	if s.IndexVersion == "" {
		e.logf("sync %s: no clean full pass recorded under %q yet: asked its loop for one", s.Name, e.IndexVersion)
		return
	}
	e.logf("sync %s: indexed under %q, this worker indexes under %q: asked its loop to re-index", s.Name, s.IndexVersion, e.IndexVersion)
}

// Start makes sure the Corpus's loop is running; one already running is left
// alone, unless it is a docs/adr/0058 TypeScript loop at the same id.
func (e *Ensurer) Start(ctx context.Context, corpus string) error {
	id := WorkflowID(e.TaskQueue, corpus)
	if err := e.terminateForeign(ctx, corpus, id); err != nil {
		return err
	}
	_, err := e.Client.ExecuteWorkflow(ctx, client.StartWorkflowOptions{
		ID:                       id,
		TaskQueue:                e.TaskQueue,
		WorkflowIDConflictPolicy: enumspb.WORKFLOW_ID_CONFLICT_POLICY_USE_EXISTING,
	}, WorkflowName, Input{Corpus: corpus})
	return err
}

func (e *Ensurer) terminateLegacy(ctx context.Context, corpus string) {
	id := WorkflowID(e.LegacyTaskQueue, corpus)
	err := e.Client.TerminateWorkflow(ctx, id, "", "corpus sync moved to the corpus-sync worker (docs/adr/0059)")
	var notFound *serviceerror.NotFound
	switch {
	case err == nil:
		e.logf("sync %s: terminated its loop on the legacy task queue %s", corpus, e.LegacyTaskQueue)
	case errors.As(err, &notFound):
		// Never existed, or already closed: nothing to drain.
	default:
		e.logf("sync %s: could not terminate legacy loop %s: %v", corpus, id, err)
	}
}

// terminateForeign ends a running loop at id whose workflow type is not
// WorkflowName. A release that overrode its task queue under docs/adr/0058
// ran its TypeScript loops ("corpusSync") at the very id this worker now
// uses, on the queue it now polls, so the LegacyTaskQueue drain cannot tell
// them apart and USE_EXISTING would keep the old run, which no worker can
// execute any more. Remove with LegacyTaskQueue.
func (e *Ensurer) terminateForeign(ctx context.Context, corpus, id string) error {
	desc, err := e.Client.DescribeWorkflowExecution(ctx, id, "")
	var notFound *serviceerror.NotFound
	switch {
	case errors.As(err, &notFound):
		return nil
	case err != nil:
		return fmt.Errorf("describe %s: %w", id, err)
	}
	info := desc.GetWorkflowExecutionInfo()
	if info.GetStatus() != enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING || info.GetType().GetName() == WorkflowName {
		return nil
	}
	runID := info.GetExecution().GetRunId()
	err = e.Client.TerminateWorkflow(ctx, id, runID, "corpus sync moved to the corpus-sync worker (docs/adr/0059)")
	switch {
	case err == nil:
		e.logf("sync %s: terminated its %s loop at %s", corpus, info.GetType().GetName(), id)
		return nil
	case errors.As(err, &notFound):
		return nil // closed meanwhile
	default:
		return fmt.Errorf("terminate %s loop %s: %w", info.GetType().GetName(), id, err)
	}
}
