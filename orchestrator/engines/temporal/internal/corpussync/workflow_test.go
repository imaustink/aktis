package corpussync

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/converter"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/workflow"
)

var wfStart = time.Date(2026, 11, 26, 0, 0, 0, 0, time.UTC)

// scriptedSync stands in for the activities: the Corpus's settings come from
// `info`, and each pass is recorded with the workflow-clock time it ran at.
type scriptedSync struct {
	mu     sync.Mutex
	env    *testsuite.TestWorkflowEnvironment
	info   func(now time.Time) *TargetInfo
	pass   func(in RunPassInput, n int) (*PassResult, error)
	passes []passRecord
	reads  int
}

type passRecord struct {
	at  time.Duration
	in  RunPassInput
	err bool
}

func (s *scriptedSync) syncTarget(_ context.Context, _ string) (*TargetInfo, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.reads++
	return s.info(s.env.Now()), nil
}

func (s *scriptedSync) runPass(_ context.Context, in RunPassInput) (*PassResult, error) {
	s.mu.Lock()
	n := len(s.passes) + 1
	s.mu.Unlock()
	res, err := &PassResult{Indexed: n, Failed: []string{}, Full: in.Full}, error(nil)
	if s.pass != nil {
		res, err = s.pass(in, n)
	}
	s.mu.Lock()
	s.passes = append(s.passes, passRecord{at: s.env.Now().Sub(wfStart), in: in, err: err != nil})
	s.mu.Unlock()
	return res, err
}

func newSyncEnv(t *testing.T, s *scriptedSync) *testsuite.TestWorkflowEnvironment {
	t.Helper()
	suite := &testsuite.WorkflowTestSuite{}
	env := suite.NewTestWorkflowEnvironment()
	env.SetStartTime(wfStart)
	env.RegisterWorkflowWithOptions(CorpusSyncWorkflow, workflow.RegisterOptions{Name: WorkflowName})
	env.RegisterActivityWithOptions(s.syncTarget, activity.RegisterOptions{Name: SyncTargetActivityName})
	env.RegisterActivityWithOptions(s.runPass, activity.RegisterOptions{Name: RunPassActivityName})
	s.env = env
	return env
}

// syncedUntil keeps the Corpus synced with `interval` until `end`.
func syncedUntil(interval, end time.Duration) func(time.Time) *TargetInfo {
	return func(now time.Time) *TargetInfo {
		if now.Sub(wfStart) >= end {
			return nil
		}
		return &TargetInfo{IntervalMs: interval.Milliseconds()}
	}
}

func (s *scriptedSync) times() []time.Duration {
	var out []time.Duration
	for _, p := range s.passes {
		out = append(out, p.at)
	}
	return out
}

func TestCorpusSyncPassesAtOnceThenOnTheInterval(t *testing.T) {
	s := &scriptedSync{info: syncedUntil(time.Hour, 150*time.Minute)}
	env := newSyncEnv(t, s)
	env.ExecuteWorkflow(WorkflowName, Input{Corpus: "eng"})
	require.True(t, env.IsWorkflowCompleted())
	require.NoError(t, env.GetWorkflowError())
	require.Equal(t, []time.Duration{0, time.Hour, 2 * time.Hour}, s.times())
	for _, p := range s.passes {
		require.True(t, p.in.Full)
	}
}

func TestCorpusSyncRereadsAnEditedInterval(t *testing.T) {
	s := &scriptedSync{info: func(now time.Time) *TargetInfo {
		elapsed := now.Sub(wfStart)
		switch {
		case elapsed >= 95*time.Minute: // read at the 95-minute recheck
			return nil
		case elapsed >= 10*time.Minute:
			// Shortened while the loop waited out the first hour: seen at the
			// next five-minute recheck, not after the old interval.
			return &TargetInfo{IntervalMs: (20 * time.Minute).Milliseconds()}
		default:
			return &TargetInfo{IntervalMs: time.Hour.Milliseconds()}
		}
	}}
	env := newSyncEnv(t, s)
	env.ExecuteWorkflow(WorkflowName, Input{Corpus: "eng"})
	require.NoError(t, env.GetWorkflowError())
	require.Equal(t, []time.Duration{0, 20 * time.Minute, 40 * time.Minute, 60 * time.Minute, 80 * time.Minute}, s.times())
}

func TestCorpusSyncKeepsAWebhookThatArrivesMidPassForAPartialPass(t *testing.T) {
	s := &scriptedSync{info: syncedUntil(time.Hour, 50*time.Minute)}
	env := newSyncEnv(t, s)
	s.pass = func(in RunPassInput, n int) (*PassResult, error) {
		if n == 1 {
			// Delivered while the first (full) pass runs.
			env.SignalWorkflow(SourcesChangedSignal, []string{"p2", "p1", "p2"})
		}
		return &PassResult{Failed: []string{}, Full: in.Full}, nil
	}
	env.ExecuteWorkflow(WorkflowName, Input{Corpus: "eng"})
	require.NoError(t, env.GetWorkflowError())
	require.Len(t, s.passes, 2)
	require.True(t, s.passes[0].in.Full)
	require.Equal(t, RunPassInput{Corpus: "eng", SourceIDs: []string{"p2", "p1"}}, s.passes[1].in)
	require.Equal(t, WebhookSettle, s.passes[1].at, "a burst is gathered first")
}

func TestCorpusSyncEscalatesAnEmptyWebhookToAFullPass(t *testing.T) {
	s := &scriptedSync{info: syncedUntil(time.Hour, 50*time.Minute)}
	env := newSyncEnv(t, s)
	env.RegisterDelayedCallback(func() { env.SignalWorkflow(SourcesChangedSignal, []string{"p1"}) }, 10*time.Minute)
	env.RegisterDelayedCallback(func() { env.SignalWorkflow(SourcesChangedSignal, []string{}) }, 10*time.Minute+time.Second)
	env.ExecuteWorkflow(WorkflowName, Input{Corpus: "eng"})
	require.NoError(t, env.GetWorkflowError())
	require.Len(t, s.passes, 2)
	require.Equal(t, RunPassInput{Corpus: "eng", Full: true}, s.passes[1].in, "the named id is covered by the full pass")
}

func TestCorpusSyncAnswersARunNowWithAPassThatStartedAfterIt(t *testing.T) {
	s := &scriptedSync{info: syncedUntil(time.Hour, 50*time.Minute)}
	env := newSyncEnv(t, s)
	var answered PassResult
	var updateErr error
	env.RegisterDelayedCallback(func() {
		env.UpdateWorkflow(SyncNowUpdate, "run-now", &testsuite.TestUpdateCallback{
			OnReject:   func(err error) { updateErr = err },
			OnAccept:   func() {},
			OnComplete: func(res interface{}, err error) { answered, updateErr = res.(PassResult), err },
		})
	}, 10*time.Minute)
	env.ExecuteWorkflow(WorkflowName, Input{Corpus: "eng"})
	require.NoError(t, env.GetWorkflowError())
	require.NoError(t, updateErr)
	require.Equal(t, []time.Duration{0, 10 * time.Minute}, s.times())
	require.Equal(t, 2, answered.Indexed, "the second pass's result, not the first's")
	require.True(t, answered.Full)
}

func TestCorpusSyncReportsAFailedPassToTheRunNowAndKeepsLooping(t *testing.T) {
	s := &scriptedSync{info: syncedUntil(time.Hour, 60*time.Minute)}
	env := newSyncEnv(t, s)
	s.pass = func(in RunPassInput, n int) (*PassResult, error) {
		if n == 2 {
			return nil, temporal.NewNonRetryableApplicationError("confluence is down", "Boom", nil)
		}
		return &PassResult{Failed: []string{}, Full: in.Full}, nil
	}
	var updateErr error
	env.RegisterDelayedCallback(func() {
		env.UpdateWorkflow(SyncNowUpdate, "run-now", &testsuite.TestUpdateCallback{
			OnReject:   func(err error) { updateErr = err },
			OnAccept:   func() {},
			OnComplete: func(_ interface{}, err error) { updateErr = err },
		})
	}, 10*time.Minute)
	env.ExecuteWorkflow(WorkflowName, Input{Corpus: "eng"})
	require.NoError(t, env.GetWorkflowError())
	var app *temporal.ApplicationError
	require.True(t, errors.As(updateErr, &app), "%v", updateErr)
	require.Equal(t, ErrTypeSyncFailed, app.Type())
	require.Contains(t, app.Message(), "confluence is down")
	// The failed full pass waits out its interval like a successful one
	// (the Corpus goes at 60 minutes, before it is due again).
	require.Equal(t, []time.Duration{0, 10 * time.Minute}, s.times())
	require.True(t, s.passes[1].err)
}

func TestCorpusSyncEndsWhenItsCorpusGoesAndAnswersAWaitingRunNow(t *testing.T) {
	s := &scriptedSync{}
	s.info = func(now time.Time) *TargetInfo {
		if s.reads > 1 {
			return nil
		}
		return &TargetInfo{IntervalMs: time.Hour.Milliseconds()}
	}
	env := newSyncEnv(t, s)
	s.pass = func(_ RunPassInput, _ int) (*PassResult, error) { return nil, nil } // gone mid-pass
	var updateErr error
	env.RegisterDelayedCallback(func() {
		env.UpdateWorkflow(SyncNowUpdate, "run-now", &testsuite.TestUpdateCallback{
			OnReject:   func(err error) { updateErr = err },
			OnAccept:   func() {},
			OnComplete: func(_ interface{}, err error) { updateErr = err },
		})
	}, 0)
	env.ExecuteWorkflow(WorkflowName, Input{Corpus: "eng"})
	require.True(t, env.IsWorkflowCompleted())
	require.NoError(t, env.GetWorkflowError())
	var app *temporal.ApplicationError
	require.True(t, errors.As(updateErr, &app), "%v", updateErr)
	require.Equal(t, ErrTypeCorpusNotSynced, app.Type())
}

func TestCorpusSyncFreshLoopSchedulesFromTheLastRecordedFullPass(t *testing.T) {
	last := wfStart.Add(-40 * time.Minute).UnixMilli()
	s := &scriptedSync{}
	s.info = func(now time.Time) *TargetInfo {
		if now.Sub(wfStart) >= 30*time.Minute {
			return nil
		}
		return &TargetInfo{IntervalMs: time.Hour.Milliseconds(), LastReconcileAt: last}
	}
	env := newSyncEnv(t, s)
	env.ExecuteWorkflow(WorkflowName, Input{Corpus: "eng"})
	require.NoError(t, env.GetWorkflowError())
	require.Equal(t, []time.Duration{20 * time.Minute}, s.times(), "due an interval after the status's last full pass")
}

func TestCorpusSyncContinuesAsNewCarryingItsState(t *testing.T) {
	s := &scriptedSync{info: syncedUntil(time.Minute, 1000*time.Hour)}
	env := newSyncEnv(t, s)
	env.ExecuteWorkflow(WorkflowName, Input{Corpus: "eng", PendingSourceIDs: []string{"kept"}})
	err := env.GetWorkflowError()
	var can *workflow.ContinueAsNewError
	require.True(t, errors.As(err, &can), "%v", err)
	require.Equal(t, WorkflowName, can.WorkflowType.Name)
	require.Len(t, s.passes, cyclesPerRun/2, "every other turn is a wait")

	var next Input
	require.NoError(t, converterDecode(can, &next))
	require.Equal(t, "eng", next.Corpus)
	require.NotZero(t, next.LastFullPassAt)
}

// versionedCorpus is a Corpus last fully indexed 10 minutes before the
// workflow starts (so not due again until 50 minutes in), whose status
// records `indexed` and whose worker indexes under `current`, until `end`.
type versionedCorpus struct {
	mu      sync.Mutex
	current string
	indexed string
}

func (v *versionedCorpus) info(end time.Duration) func(time.Time) *TargetInfo {
	return func(now time.Time) *TargetInfo {
		if now.Sub(wfStart) >= end {
			return nil
		}
		v.mu.Lock()
		defer v.mu.Unlock()
		return &TargetInfo{
			IntervalMs:      time.Hour.Milliseconds(),
			LastReconcileAt: wfStart.Add(-10 * time.Minute).UnixMilli(),
			IndexVersion:    v.current,
			IndexedVersion:  v.indexed,
		}
	}
}

// recordFull is RunPass recording its version on the status, as a full pass does.
func (v *versionedCorpus) recordFull(in RunPassInput, _ int) (*PassResult, error) {
	if in.Full {
		v.mu.Lock()
		v.indexed = v.current
		v.mu.Unlock()
	}
	return &PassResult{Failed: []string{}, Full: in.Full}, nil
}

func TestCorpusSyncReindexesAStaleCorpusAtOnceAndOnlyOnce(t *testing.T) {
	v := &versionedCorpus{current: "indexer/2@m", indexed: "indexer/1@m"}
	s := &scriptedSync{info: v.info(45 * time.Minute), pass: v.recordFull}
	env := newSyncEnv(t, s)
	env.ExecuteWorkflow(WorkflowName, Input{Corpus: "eng"})
	require.NoError(t, env.GetWorkflowError())
	// Not due for 50 minutes, but indexed under another version: a full
	// pass at once, and none after it recorded the current one.
	require.Len(t, s.passes, 1)
	require.Equal(t, time.Duration(0), s.passes[0].at)
	require.True(t, s.passes[0].in.Full)
}

func TestCorpusSyncForcesOneReindexPerVersionEvenIfItFails(t *testing.T) {
	v := &versionedCorpus{current: "indexer/2@m"} // never recorded one
	s := &scriptedSync{info: v.info(45 * time.Minute)}
	s.pass = func(RunPassInput, int) (*PassResult, error) {
		return nil, temporal.NewNonRetryableApplicationError("confluence is down", "Boom", nil)
	}
	env := newSyncEnv(t, s)
	env.ExecuteWorkflow(WorkflowName, Input{Corpus: "eng"})
	require.NoError(t, env.GetWorkflowError())
	// The status stays stale, but a source that is down is not hammered:
	// the interval's next full pass retries.
	require.Equal(t, []time.Duration{0}, s.times())
}

func TestCorpusSyncDoesNotReindexForAWorkerThatPredatesVersions(t *testing.T) {
	v := &versionedCorpus{indexed: "indexer/1@m"} // the answering worker has none
	s := &scriptedSync{info: v.info(45 * time.Minute)}
	env := newSyncEnv(t, s)
	env.ExecuteWorkflow(WorkflowName, Input{Corpus: "eng"})
	require.NoError(t, env.GetWorkflowError())
	require.Empty(t, s.passes)
}

func TestCorpusSyncRechecksWhenAskedAndReindexesARolledOutVersion(t *testing.T) {
	v := &versionedCorpus{indexed: "indexer/1@m"}
	s := &scriptedSync{info: v.info(45 * time.Minute), pass: v.recordFull}
	env := newSyncEnv(t, s)
	// The rollout: workers now index under a new version...
	env.RegisterDelayedCallback(func() {
		v.mu.Lock()
		v.current = "indexer/2@m"
		v.mu.Unlock()
	}, 11*time.Minute)
	// ...and the ensure loop asks the loop to look, well before its next
	// five-minute recheck (at 15 minutes).
	env.RegisterDelayedCallback(func() { env.SignalWorkflow(RecheckSignal, nil) }, 12*time.Minute)
	// Asking again once it is current changes nothing.
	env.RegisterDelayedCallback(func() { env.SignalWorkflow(RecheckSignal, nil) }, 30*time.Minute)
	env.ExecuteWorkflow(WorkflowName, Input{Corpus: "eng"})
	require.NoError(t, env.GetWorkflowError())
	require.Equal(t, []time.Duration{12 * time.Minute}, s.times())
	require.True(t, s.passes[0].in.Full)
}

func TestCorpusSyncCarriesTheRequestedReindexAcrossContinueAsNew(t *testing.T) {
	v := &versionedCorpus{current: "indexer/2@m"}
	s := &scriptedSync{info: func(time.Time) *TargetInfo {
		return &TargetInfo{IntervalMs: time.Minute.Milliseconds(), IndexVersion: v.current}
	}}
	env := newSyncEnv(t, s)
	env.ExecuteWorkflow(WorkflowName, Input{Corpus: "eng"})
	var can *workflow.ContinueAsNewError
	require.True(t, errors.As(env.GetWorkflowError(), &can))
	var next Input
	require.NoError(t, converterDecode(can, &next))
	require.Equal(t, "indexer/2@m", next.ReindexRequestedFor)

	// The next run, still stale, does not force another.
	s2 := &scriptedSync{info: v.info(45 * time.Minute)}
	env2 := newSyncEnv(t, s2)
	env2.ExecuteWorkflow(WorkflowName, Input{Corpus: "eng", ReindexRequestedFor: next.ReindexRequestedFor})
	require.NoError(t, env2.GetWorkflowError())
	require.Empty(t, s2.passes)
}

func converterDecode(can *workflow.ContinueAsNewError, out any) error {
	return converter.GetDefaultDataConverter().FromPayloads(can.Input, out)
}

// recreatedCorpus is a Corpus, fully indexed under "v" once its first pass
// ran, deleted and created again under the same name at `recreatedAt` (a new
// uid, no status yet), and gone at `end`.
func recreatedCorpus(s *scriptedSync, recreatedAt, end time.Duration) func(time.Time) *TargetInfo {
	return func(now time.Time) *TargetInfo {
		at := now.Sub(wfStart)
		switch {
		case at >= end:
			return nil
		case at >= recreatedAt:
			return &TargetInfo{IntervalMs: time.Hour.Milliseconds(), IndexVersion: "v", UID: "b"}
		}
		// syncTarget holds s.mu while calling this.
		info := &TargetInfo{IntervalMs: time.Hour.Milliseconds(), IndexVersion: "v", UID: "a"}
		if len(s.passes) > 0 {
			info.IndexedVersion = "v"
			info.LastReconcileAt = wfStart.Add(s.passes[0].at).UnixMilli()
		}
		return info
	}
}

// A Corpus deleted and created again under its name while its loop waits
// keeps the loop (same workflow id), but is a new Corpus: its first full pass
// must not wait out the old one's interval, nor be refused as a re-index the
// old one already had.
func TestCorpusSyncStartsOverForACorpusCreatedAgain(t *testing.T) {
	t.Run("asked to recheck", func(t *testing.T) {
		s := &scriptedSync{}
		// Between the loop's own rechecks (every five minutes).
		s.info = recreatedCorpus(s, 6*time.Minute, 30*time.Minute)
		env := newSyncEnv(t, s)
		env.RegisterDelayedCallback(func() { env.SignalWorkflow(RecheckSignal, nil) }, 7*time.Minute)
		env.ExecuteWorkflow(WorkflowName, Input{Corpus: "eng"})
		require.NoError(t, env.GetWorkflowError())
		require.Equal(t, []time.Duration{0, 7 * time.Minute}, s.times())
		require.True(t, s.passes[1].in.Full)
	})
	t.Run("on its own recheck", func(t *testing.T) {
		s := &scriptedSync{}
		s.info = recreatedCorpus(s, 3*time.Minute, 30*time.Minute)
		env := newSyncEnv(t, s)
		env.ExecuteWorkflow(WorkflowName, Input{Corpus: "eng"})
		require.NoError(t, env.GetWorkflowError())
		require.Equal(t, []time.Duration{0, RecheckInterval}, s.times())
	})
	t.Run("the same Corpus is not passed again early", func(t *testing.T) {
		s := &scriptedSync{}
		s.info = recreatedCorpus(s, 1000*time.Hour, 30*time.Minute)
		env := newSyncEnv(t, s)
		env.RegisterDelayedCallback(func() { env.SignalWorkflow(RecheckSignal, nil) }, 12*time.Minute)
		env.ExecuteWorkflow(WorkflowName, Input{Corpus: "eng"})
		require.NoError(t, env.GetWorkflowError())
		require.Equal(t, []time.Duration{0}, s.times())
	})
}

func TestCorpusSyncCarriesTheCorpusUIDAcrossContinueAsNew(t *testing.T) {
	s := &scriptedSync{info: func(time.Time) *TargetInfo {
		return &TargetInfo{IntervalMs: time.Minute.Milliseconds(), UID: "a"}
	}}
	env := newSyncEnv(t, s)
	env.ExecuteWorkflow(WorkflowName, Input{Corpus: "eng"})
	var can *workflow.ContinueAsNewError
	require.True(t, errors.As(env.GetWorkflowError(), &can))
	var next Input
	require.NoError(t, converterDecode(can, &next))
	require.Equal(t, "a", next.CorpusUID)
}
