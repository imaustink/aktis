package runs

import (
	"context"
	"log"
	"sync/atomic"
	"time"

	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/worker"

	"github.com/aktisai/orchestrator/engines/temporal/internal/integrationgw/github"
	"github.com/aktisai/orchestrator/engines/temporal/internal/integrationgw/orchestrator"
)

// heartbeatEvery is how often a long activity tells Temporal it is alive;
// well inside the workflows' 1-minute heartbeat timeout.
const heartbeatEvery = 10 * time.Second

// QueueSignaler joins and releases serialize queues (*TemporalRuns).
type QueueSignaler interface {
	Enqueue(ctx context.Context, hold QueueHold) error
	ReleaseQueue(ctx context.Context, hold QueueHold) error
}

// Activities are the event-run workflows' activities (docs/adr/0057), over
// the gateway's RunEffects.
type Activities struct {
	Effects *RunEffects
	Queues  QueueSignaler
	Logf    func(line string)
}

// Register registers every activity under its name.
func (a *Activities) Register(r worker.ActivityRegistry) {
	for name, fn := range map[string]any{
		LogActivity:                 a.Log,
		AcknowledgeActivity:         a.Acknowledge,
		TrackTurnActivity:           a.TrackTurn,
		CompleteTurnActivity:        a.CompleteTurn,
		AwaitTurnActivity:           a.AwaitTurn,
		PostLinkPromptActivity:      a.PostLinkPrompt,
		WaitForLinkActivity:         a.WaitForLink,
		ResubmitActivity:            a.Resubmit,
		ReportResultActivity:        a.ReportResult,
		ReportFailureActivity:       a.ReportFailure,
		ReportLinkAbandonedActivity: a.ReportLinkAbandoned,
		RemoveLabelActivity:         a.RemoveLabel,
		PlanHoldActivity:            a.PlanHold,
		HoldStateActivity:           a.HoldState,
		ReadChecksActivity:          a.ReadChecks,
		EmitRunEventActivity:        a.EmitRunEvent,
		CommentChainDroppedActivity: a.CommentChainDropped,
		EnqueueActivity:             a.Enqueue,
		ReleaseQueueActivity:        a.ReleaseQueue,
		ConflictsSourceActivity:     a.ConflictsSource,
		FindConflictsActivity:       a.FindConflicts,
		EmitConflictActivity:        a.EmitConflict,
	} {
		r.RegisterActivityWithOptions(fn, activity.RegisterOptions{Name: name})
	}
}

// heartbeating heartbeats every heartbeatEvery while work runs, with
// whatever details say at the time. work gets a context that ends when
// Temporal cancels the activity -- a worker shutting down (a gateway rollout)
// cancels its activities, so the retry starts on another replica at once
// instead of waiting out the heartbeat timeout. The abandoned work is only a
// poll or a wait, safe to drop.
func heartbeating[T any](ctx context.Context, details func() any, work func(ctx context.Context) (T, error)) (T, error) {
	beat := func() {
		if d := details(); d != nil {
			activity.RecordHeartbeat(ctx, d)
		} else {
			activity.RecordHeartbeat(ctx)
		}
	}
	beat()
	done := make(chan struct{})
	go func() {
		t := time.NewTicker(heartbeatEvery)
		defer t.Stop()
		for {
			select {
			case <-t.C:
				beat()
			case <-done:
				return
			case <-ctx.Done():
				return
			}
		}
	}()
	defer close(done)
	out, err := work(ctx)
	if err == nil && ctx.Err() != nil {
		// Cancelled mid-poll: fail the attempt so it is retried elsewhere,
		// rather than returning what an abandoned poll answered.
		var zero T
		return zero, ctx.Err()
	}
	return out, err
}

// Log writes one operational log line.
func (a *Activities) Log(_ context.Context, line string) error {
	if a.Logf != nil {
		a.Logf(line)
	} else {
		log.Print(line)
	}
	return nil
}

func (a *Activities) Acknowledge(ctx context.Context, in EventRunInput) (AckResult, error) {
	return a.Effects.Acknowledge(ctx, in.Trigger), nil
}

func (a *Activities) TrackTurn(ctx context.Context, sessionID, label string) (*TrackedTurn, error) {
	return a.Effects.TrackTurn(ctx, sessionID, label), nil
}

func (a *Activities) CompleteTurn(ctx context.Context, sessionID string, tracked *TrackedTurn, outcome TurnOutcome) error {
	a.Effects.CompleteTurn(ctx, sessionID, tracked, outcome)
	return nil
}

// remoteControlProgress is AwaitTurn's heartbeat detail.
type remoteControlProgress struct {
	RemoteControlPosted bool `json:"remoteControlPosted"`
}

// AwaitTurn polls a turn to its end, heartbeating.
func (a *Activities) AwaitTurn(ctx context.Context, in AwaitTurnInput) (TurnOutcome, error) {
	// A retry (this activity's worker died mid-poll) learns from the last
	// heartbeat whether the Remote Control link already went out.
	var posted atomic.Bool
	posted.Store(in.RemoteControlPosted)
	if activity.HasHeartbeatDetails(ctx) {
		var previous remoteControlProgress
		if activity.GetHeartbeatDetails(ctx, &previous) == nil && previous.RemoteControlPosted {
			posted.Store(true)
		}
	}
	var hooks orchestrator.PollHooks
	if gh := a.Effects.ReplyTarget(in.Trigger); gh != nil && !posted.Load() {
		hooks = a.Effects.RemoteControlHooks(gh, in.AckComment, func() { posted.Store(true) })
	}
	return heartbeating(ctx, func() any { return remoteControlProgress{RemoteControlPosted: posted.Load()} },
		func(ctx context.Context) (TurnOutcome, error) {
			return a.Effects.PollTurn(ctx, in.InvocationID, hooks), nil
		})
}

func (a *Activities) PostLinkPrompt(ctx context.Context, trigger orchestrator.AcceptedTrigger, text string) error {
	a.Effects.Comment(ctx, trigger, text)
	return nil
}

// WaitForLink waits for an identity link, heartbeating.
func (a *Activities) WaitForLink(ctx context.Context, link orchestrator.IdentityLink) (bool, error) {
	return heartbeating(ctx, func() any { return nil }, func(ctx context.Context) (bool, error) { return a.Effects.WaitForLink(ctx, link) })
}

func (a *Activities) Resubmit(ctx context.Context, in ResubmitInput) (ResubmitResult, error) {
	return a.Effects.Resubmit(ctx, in.Envelope, in.Sender, in.Traceparent), nil
}

func (a *Activities) ReportResult(ctx context.Context, trigger orchestrator.AcceptedTrigger, outcome TurnOutcome, sendHTTP bool) error {
	a.Effects.ReportResult(ctx, trigger, outcome, sendHTTP)
	return nil
}

func (a *Activities) ReportFailure(ctx context.Context, trigger orchestrator.AcceptedTrigger, message string, sendHTTP bool) error {
	a.Effects.ReportFailure(ctx, trigger, message, sendHTTP)
	return nil
}

func (a *Activities) ReportLinkAbandoned(ctx context.Context, trigger orchestrator.AcceptedTrigger) error {
	a.Effects.ReportLinkAbandoned(ctx, trigger)
	return nil
}

func (a *Activities) RemoveLabel(ctx context.Context, trigger orchestrator.AcceptedTrigger) error {
	return a.Effects.RemoveLabel(ctx, trigger)
}

func (a *Activities) PlanHold(ctx context.Context, completed CompletedRun) (HoldPlan, error) {
	return a.Effects.PlanHold(ctx, completed)
}

func (a *Activities) HoldState(ctx context.Context, waitFor IssueRef, parkedOn *IssueRef) (string, error) {
	return a.Effects.HoldState(ctx, waitFor, parkedOn), nil
}

func (a *Activities) ReadChecks(ctx context.Context, pr IssueRef) (github.ChecksReading, error) {
	return a.Effects.ReadChecks(ctx, pr)
}

func (a *Activities) EmitRunEvent(ctx context.Context, completed CompletedRun, opts EmitOptions) (EmitResult, error) {
	return a.Effects.EmitRunEvent(ctx, completed, opts), nil
}

func (a *Activities) CommentChainDropped(ctx context.Context, completed CompletedRun, parkedOn *IssueRef) error {
	a.Effects.CommentChainDropped(ctx, completed, parkedOn)
	return nil
}

func (a *Activities) Enqueue(ctx context.Context, hold QueueHold) error {
	return a.Queues.Enqueue(ctx, hold)
}

func (a *Activities) ReleaseQueue(ctx context.Context, hold QueueHold) error {
	return a.Queues.ReleaseQueue(ctx, hold)
}

func (a *Activities) ConflictsSource(_ context.Context, name string) (*ConflictsSpec, error) {
	return a.Effects.ConflictsSource(name), nil
}

func (a *Activities) FindConflicts(ctx context.Context, name string, conflicts ConflictsSpec) ([]ConflictCandidate, error) {
	return a.Effects.FindConflicts(ctx, name, conflicts), nil
}

func (a *Activities) EmitConflict(ctx context.Context, name string, candidate ConflictCandidate) (bool, error) {
	return a.Effects.EmitConflictEvent(ctx, name, candidate), nil
}
