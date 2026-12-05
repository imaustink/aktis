package runs

import (
	"errors"
	"fmt"
	"math"
	"time"

	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"

	"github.com/aktisai/orchestrator/engines/temporal/internal/integrationgw/github"
	"github.com/aktisai/orchestrator/engines/temporal/internal/integrationgw/orchestrator"
	"github.com/aktisai/orchestrator/engines/temporal/internal/integrationgw/sessionpage"
)

// The event-run workflows (docs/adr/0057). Workflow code is deterministic:
// every side effect is an activity (activities.go), time is workflow time,
// and nothing depends on map iteration order.
//
// CHANGING A WORKFLOW: these workflows outlive a release (heldRunEvent for
// weeks), and a new pod replays each from its history. Any change to the
// commands one issues -- an activity, timer, signal or child added, removed
// or reordered -- must keep the old path for running workflows, behind
// workflow.GetVersion. replay_test.go replays the committed histories in
// testdata/histories against this code and fails on a change that is not
// gated; fix the change, don't re-capture them.

// RegisterWorkflows registers every workflow of this package, the Claude
// credential ones included, under its type name.
func RegisterWorkflows(r worker.WorkflowRegistry) {
	r.RegisterWorkflowWithOptions(EventRun, workflow.RegisterOptions{Name: EventRunWorkflow})
	r.RegisterWorkflowWithOptions(HeldRunEvent, workflow.RegisterOptions{Name: HeldRunEventWorkflow})
	r.RegisterWorkflowWithOptions(RunQueue, workflow.RegisterOptions{Name: RunQueueWorkflow})
	r.RegisterWorkflowWithOptions(ConflictSweep, workflow.RegisterOptions{Name: ConflictSweepWorkflow})
	r.RegisterWorkflowWithOptions(ClaudeCredentialRefresh, workflow.RegisterOptions{Name: ClaudeCredentialRefreshWorkflow})
	r.RegisterWorkflowWithOptions(ClaudeCredentialSweep, workflow.RegisterOptions{Name: ClaudeCredentialSweepWorkflow})
	sessionpage.RegisterWorkflow(r)
}

// Activity options. Retry options are not replayed, so they may change
// without a version gate.
var (
	// effectsOptions: short side effects -- comments, labels, relays. Each is
	// best effort inside, so a retry only covers a crashed worker.
	effectsOptions = workflow.ActivityOptions{
		StartToCloseTimeout: 2 * time.Minute,
		RetryPolicy:         &temporal.RetryPolicy{MaximumAttempts: 3},
	}
	// emitOptions: publishing a run or conflict event is never retried. Each
	// attempt submits its own envelope, and the orchestrator accepts every
	// envelope it is sent as a new run -- so an attempt that dies after
	// `/invoke` accepted (a worker crash, this timeout) is not repeated: a
	// second attempt would start the next hop twice. An attempt that fails
	// this way has an unknown outcome; the workflow logs it and does not
	// publish again. An orchestrator that answers "failed" (unreachable, a
	// 5xx) is still retried, by publish's own loop.
	emitOptions = workflow.ActivityOptions{
		StartToCloseTimeout: EmitTimeout,
		RetryPolicy:         &temporal.RetryPolicy{MaximumAttempts: 1},
	}
	// checkReadOptions: one read of a held PR's checks. A transient GitHub
	// error is retried here; one that outlasts the retries only skips this
	// poll -- a failed read never concludes the hold (ChecksVerdict).
	checkReadOptions = workflow.ActivityOptions{
		StartToCloseTimeout: 2 * time.Minute,
		RetryPolicy: &temporal.RetryPolicy{
			InitialInterval: 5 * time.Second, BackoffCoefficient: 2, MaximumInterval: time.Minute, MaximumAttempts: 5,
		},
	}
	// labelOptions: label removal is retried for an hour; a stranded label
	// means a human can never re-trigger by hand.
	labelOptions = workflow.ActivityOptions{
		StartToCloseTimeout:    time.Minute,
		ScheduleToCloseTimeout: LabelRetry,
		RetryPolicy:            &temporal.RetryPolicy{InitialInterval: 2 * time.Second, BackoffCoefficient: 2, MaximumInterval: 5 * time.Minute},
	}
)

// turnOptions polls a turn for as long as it may run: the gateway's poll
// budget bounds it (TurnTimeoutMs).
func turnOptions(s RunSettings) workflow.ActivityOptions {
	return workflow.ActivityOptions{
		StartToCloseTimeout: ms(s.TurnTimeoutMs),
		HeartbeatTimeout:    time.Minute,
		RetryPolicy:         &temporal.RetryPolicy{MaximumAttempts: TurnAttempts},
	}
}

// linkOptions is the identity-link wait (LinkWaitTimeoutMs).
func linkOptions(s RunSettings) workflow.ActivityOptions {
	return workflow.ActivityOptions{
		StartToCloseTimeout: ms(s.LinkWaitTimeoutMs),
		HeartbeatTimeout:    time.Minute,
		RetryPolicy:         &temporal.RetryPolicy{MaximumAttempts: LinkAttempts},
	}
}

const (
	// queueIdle: a queue with nobody waiting closes after this long; the next
	// enqueue starts it again.
	queueIdle = time.Hour
)

// iterationsPerRun is how many checks / queue turns / sweeps a workflow runs
// before continuing as new, bounding its history. A variable only so the
// dev-server tests can reach a continue-as-new quickly; never changed at
// run time otherwise.
var iterationsPerRun = 200

// messageOf is what went wrong inside an activity's failure, rather than the
// activity wrapper's own description of having failed.
func messageOf(err error) string {
	var app *temporal.ApplicationError
	if errors.As(err, &app) {
		return app.Message()
	}
	var timeout *temporal.TimeoutError
	if errors.As(err, &timeout) {
		return timeout.Error()
	}
	if cause := errors.Unwrap(err); cause != nil {
		return cause.Error()
	}
	return err.Error()
}

// wf bundles a workflow context with its activity helpers.
type wf struct{ ctx workflow.Context }

func (w wf) exec(opts workflow.ActivityOptions, name string, out any, args ...any) error {
	return workflow.ExecuteActivity(workflow.WithActivityOptions(w.ctx, opts), name, args...).Get(w.ctx, out)
}

// effect runs a best-effort activity, ignoring its result.
func (w wf) effect(name string, args ...any) error { return w.exec(effectsOptions, name, nil, args...) }

// log writes a gateway log line; one that can't be written is not worth
// failing a workflow over.
func (w wf) log(format string, args ...any) {
	_ = w.effect(LogActivity, fmt.Sprintf(format, args...))
}

func (w wf) now() time.Time { return workflow.Now(w.ctx) }

// signalQueue signals a serialize queue's workflow; a queue that has closed
// has nobody to tell.
func (w wf) signalQueue(hold QueueHold, signal string) {
	id := RunQueueID(workflow.GetInfo(w.ctx).TaskQueueName, hold.Queue)
	_ = workflow.SignalExternalWorkflow(w.ctx, id, "", signal, hold.Holder).Get(w.ctx, nil)
}

func (w wf) continueAsNewSuggested() bool { return workflow.GetInfo(w.ctx).GetContinueAsNewSuggested() }

// EventRun is one accepted event, start to finish (docs/event-triggers.md §7):
//
//	ack -> poll -> result comment -> http reply -> remove label (always)
//	-> publish the completion (docs/adr/0052 §1), held if its trigger says so
//
// The completion goes out LAST, so the next hop's acceptance (say, re-adding
// a label this run just removed) lands after this run's cleanup rather than
// being undone by it.
func EventRun(ctx workflow.Context, in EventRunInput) (err error) {
	w := wf{ctx}
	trigger := in.Trigger
	if in.HoldsQueue != nil {
		// Tells the queue this run holds it now, so a publish that ended
		// without an answer does not let the queue move on under a live run.
		w.signalQueue(*in.HoldsQueue, ClaimSignal)
		// docs/adr/0055 §2: the queue lives exactly as long as the run that
		// holds it -- released after this run's own completion went out, so
		// the next run in the queue starts only once this one's next hop
		// exists.
		defer func() {
			dc, _ := workflow.NewDisconnectedContext(ctx)
			_ = wf{dc}.effect(ReleaseQueueActivity, *in.HoldsQueue)
		}()
	}

	// Set once the run has a final outcome to publish.
	var finished *FinishedRun
	httpSent := false
	runErr := func() error {
		var ack AckResult
		if err := w.exec(effectsOptions, AcknowledgeActivity, &ack, in); err != nil {
			return err
		}
		label := fmt.Sprintf("%s event %s → %s", in.Envelope.Source, in.Envelope.ID, triggerName(trigger))
		var tracked *TrackedTurn
		if err := w.exec(effectsOptions, TrackTurnActivity, &tracked, trigger.SessionID, label); err != nil {
			return err
		}
		var outcome TurnOutcome
		if err := w.exec(turnOptions(in.Settings), AwaitTurnActivity, &outcome,
			AwaitTurnInput{InvocationID: in.InvocationID, Trigger: trigger, AckComment: ack.AckComment}); err != nil {
			return err
		}

		// Unauthenticated turn: Result is a "link your account" prompt, not
		// finished work. It is posted whenever there is an issue to post to,
		// then -- for a provider whose token store this gateway owns -- the
		// same event is re-submitted once the link lands (the ack is not
		// repeated, and a Remote Control link is posted as its own comment:
		// the ack now sits above the prompt the human is acting on).
		if outcome.Status == orchestrator.StatusSucceeded && outcome.IdentityLinkPending && outcome.IdentityLink != nil {
			if err := w.effect(CompleteTurnActivity, trigger.SessionID, tracked, outcome); err != nil {
				return err
			}
			if err := w.effect(PostLinkPromptActivity, trigger, outcome.Result); err != nil {
				return err
			}
			var linked bool
			if err := w.exec(linkOptions(in.Settings), WaitForLinkActivity, &linked, *outcome.IdentityLink); err != nil {
				return err
			}
			if !linked {
				httpSent = true
				return w.effect(ReportLinkAbandonedActivity, trigger)
			}
			var again ResubmitResult
			if err := w.exec(effectsOptions, ResubmitActivity, &again, ResubmitInput{Envelope: in.Envelope, Sender: in.Sender, Traceparent: in.Traceparent}); err != nil {
				return err
			}
			tracked = nil
			if err := w.exec(effectsOptions, TrackTurnActivity, &tracked, trigger.SessionID, label); err != nil {
				return err
			}
			if again.Kind == RelayAccepted {
				outcome = TurnOutcome{}
				if err := w.exec(turnOptions(in.Settings), AwaitTurnActivity, &outcome, AwaitTurnInput{InvocationID: again.ID, Trigger: trigger}); err != nil {
					return err
				}
			} else {
				outcome = TurnOutcome{Status: orchestrator.StatusFailed, Error: "re-submitting the event after linking: " + again.Error}
			}
		}

		// A turn that is still a "link your account" prompt did no work, so
		// it has no completion to publish: its `succeeded` is the prompt's.
		if !outcome.IdentityLinkPending {
			finished = &FinishedRun{Status: outcome.Status, Outcome: outcome.Outcome}
		}
		if err := w.effect(CompleteTurnActivity, trigger.SessionID, tracked, outcome); err != nil {
			return err
		}
		httpSent = true
		return w.effect(ReportResultActivity, trigger, outcome, true)
	}()
	if runErr != nil {
		if temporal.IsCanceledError(runErr) {
			return runErr
		}
		// Last line of defence: the run must not end in silence where the
		// trigger declared somewhere to report to. No completion is
		// published ("the gateway failed mid-run" is not a status a trigger
		// routes on).
		finished = nil
		_ = w.effect(ReportFailureActivity, trigger, messageOf(runErr), !httpSent)
	}
	// Every outcome: a failed run is exactly when someone wants to
	// re-trigger by hand.
	if target, _ := ReplyTargetOf(trigger); target != nil && target.RemoveLabel != "" {
		if err := w.exec(labelOptions, RemoveLabelActivity, nil, trigger); err != nil {
			w.log("trigger %s: could not remove its label after retrying for an hour: %s", trigger.Name, messageOf(err))
		}
	}

	if finished != nil && trigger.OnComplete != nil && trigger.OnComplete.EmitTo != "" {
		completed := CompletedRun{Envelope: in.Envelope, Sender: in.Sender, Trigger: trigger, Finished: *finished, Traceparent: in.Traceparent}
		return w.complete(completed, in)
	}
	return nil
}

// complete publishes a completion now, or hands it to a held-event workflow
// when its trigger holds it.
func (w wf) complete(completed CompletedRun, in EventRunInput) error {
	oc := completed.Trigger.OnComplete
	if oc.WaitUntilClosed != nil || oc.Serialize != nil || oc.WaitForChecks != nil {
		var plan HoldPlan
		if err := w.exec(effectsOptions, PlanHoldActivity, &plan, completed); err != nil {
			return err
		}
		if plan.Holds() {
			// Its own workflow: a hold can last weeks, and this run is done.
			child := workflow.WithChildOptions(w.ctx, workflow.ChildWorkflowOptions{
				WorkflowID:        HeldRunEventID(workflow.GetInfo(w.ctx).TaskQueueName, in.InvocationID),
				ParentClosePolicy: enumspb.PARENT_CLOSE_POLICY_ABANDON,
				Memo:              memoOf(plan),
			})
			f := workflow.ExecuteChildWorkflow(child, HeldRunEventWorkflow, HeldRunEventInput{HoldPlan: plan, Completed: completed, Settings: in.Settings})
			return f.GetChildWorkflowExecution().Get(w.ctx, nil)
		}
	}
	return w.publish(completed, in.Settings, publishOptions{})
}

type publishOptions struct {
	resetDepth bool
	holdsQueue *QueueHold
	parkedOn   *IssueRef
	checks     *github.ChecksBody
}

// publish publishes a completion, retrying a transport failure ("failed")
// with backoff for PublishRetryWindowMs. A delivered-but-not-accepted outcome
// (ignored, rejected, a gate) is final. Releases the queue unless the publish
// started a run, which then holds it.
func (w wf) publish(completed CompletedRun, settings RunSettings, opts publishOptions) error {
	name := triggerName(completed.Trigger)
	var firstFailure time.Time
	for attempt := 1; ; attempt++ {
		var result EmitResult
		err := w.exec(emitOptions, EmitRunEventActivity, &result, completed,
			EmitOptions{ResetDepth: opts.resetDepth, HoldsQueue: opts.holdsQueue, Checks: opts.checks})
		if err != nil {
			if temporal.IsCanceledError(err) {
				return err
			}
			// Unknown outcome (see emitOptions): the next hop may already be
			// running, so it is not published again. Nor is a held queue
			// released: it is handed off. If that run started, it claims the
			// queue and releases it when it finishes; if no run claims it
			// within the claim grace, the queue moves on.
			w.log("run event %s: publish attempt %d ended without an answer (%s); not published again, so it cannot start the next hop twice", name, attempt, messageOf(err))
			if opts.holdsQueue != nil {
				w.signalQueue(*opts.holdsQueue, HandoffSignal)
			}
			return nil
		}
		if result != EmitFailed {
			// "accepted-not-started" too: no run exists to release it. And
			// "accepted-queue-free": its run was not handed the queue.
			if opts.holdsQueue != nil && result != EmitAccepted {
				_ = w.effect(ReleaseQueueActivity, *opts.holdsQueue)
			}
			return nil
		}
		now := w.now()
		if firstFailure.IsZero() {
			firstFailure = now
		}
		if now.Sub(firstFailure) >= ms(settings.PublishRetryWindowMs) {
			w.log("run event %s: publish failed %d times since %s; dropped", name, attempt, isoTime(firstFailure))
			// Say so where the run replied: a parked ticket would otherwise
			// keep looking like it is still waiting.
			_ = w.effect(CommentChainDroppedActivity, completed, opts.parkedOn)
			if opts.holdsQueue != nil {
				_ = w.effect(ReleaseQueueActivity, *opts.holdsQueue)
			}
			return nil
		}
		w.log("run event %s: publish failed (attempt %d); retrying", name, attempt)
		if err := workflow.Sleep(w.ctx, publishBackoff(settings, attempt)); err != nil {
			return err
		}
	}
}

// publishBackoff doubles from PublishRetryMs up to PublishRetryMax.
func publishBackoff(s RunSettings, attempt int) time.Duration {
	d := float64(ms(s.PublishRetryMs)) * math.Pow(2, float64(attempt-1))
	if d >= float64(PublishRetryMax) {
		return PublishRetryMax
	}
	return time.Duration(d)
}

// HeldRunEvent is docs/adr/0055 §2: a completion held until its waitFor
// issue/PR is closed (abandoned if its own issue closes first), then until
// its PR's checks finish (waitForChecks), and/or until it has its turn in a
// serialize queue -- in that order -- then published.
func HeldRunEvent(ctx workflow.Context, in HeldRunEventInput) error {
	w := wf{ctx}
	myTurn := false
	turns := workflow.GetSignalChannel(ctx, TurnSignal)
	workflow.Go(ctx, func(ctx workflow.Context) {
		for {
			turns.Receive(ctx, nil)
			myTurn = true
		}
	})
	name := triggerName(in.Completed.Trigger)

	// A run continued-as-new from its checks wait is already past waitFor.
	if in.WaitFor != nil && in.ChecksProgress == nil {
		for i := 0; i < iterationsPerRun; i++ {
			if err := workflow.Sleep(ctx, ms(in.Settings.HeldEventCheckMs)); err != nil {
				return err
			}
			var state string
			if err := w.exec(effectsOptions, HoldStateActivity, &state, *in.WaitFor, in.ParkedOn); err != nil {
				return err
			}
			if state == HoldAbandoned {
				parked := "?"
				if in.ParkedOn != nil {
					parked = RefKey(*in.ParkedOn)
				}
				w.log("held run event %s: abandoned (its issue %s was closed while waiting)", name, parked)
				return nil
			}
			if state == HoldReleased {
				break
			}
			// Memo and search attributes carry over continue-as-new.
			if i == iterationsPerRun-1 || w.continueAsNewSuggested() {
				return workflow.NewContinueAsNewError(ctx, HeldRunEventWorkflow, in)
			}
		}
	}

	var checks *github.ChecksBody
	if in.WaitForChecks != nil {
		var err error
		if checks, err = w.awaitChecks(in, name); err != nil {
			return err
		}
	}

	var holds *QueueHold
	if in.Queue != "" {
		holds = &QueueHold{Queue: in.Queue, Holder: workflow.GetInfo(ctx).WorkflowExecution.ID}
		if err := w.effect(EnqueueActivity, *holds); err != nil {
			return err
		}
		if err := workflow.Await(ctx, func() bool { return myTurn }); err != nil {
			return err
		}
	}
	return w.publish(in.Completed, in.Settings, publishOptions{resetDepth: in.Blocked, holdsQueue: holds, parkedOn: in.ParkedOn, checks: checks})
}

// awaitChecks is `onComplete.waitForChecks`: polls the PR's checks every
// ChecksPollMs until ChecksVerdict says the hold is over -- the checks on its
// current head all finished, it closed, or the timeout passed -- and returns
// the `body.checks` to publish. Its progress (start, head, last read)
// survives continue-as-new; time is workflow time, so a gateway restart
// neither restarts nor stretches the timeout.
func (w wf) awaitChecks(in HeldRunEventInput, name string) (*github.ChecksBody, error) {
	pr, timeout := in.WaitForChecks.PR, ms(in.WaitForChecks.TimeoutMs)
	poll, grace := in.Settings.checksPoll(), in.Settings.checksGrace()
	progress := ChecksProgress{StartedAt: w.now().UnixMilli()}
	if in.ChecksProgress != nil {
		progress = *in.ChecksProgress
	}
	lastError := ""
	for i := 0; ; i++ {
		var reading *github.ChecksReading
		var read github.ChecksReading
		if err := w.exec(checkReadOptions, ReadChecksActivity, &read, pr); err != nil {
			if temporal.IsCanceledError(err) {
				return nil, err
			}
			lastError = messageOf(err)
			w.log("held run event %s: could not read the checks on %s (%s); trying again next poll", name, RefKey(pr), lastError)
		} else {
			reading = &read
		}
		now := w.now().UnixMilli()
		if reading != nil {
			if reading.HeadSHA != progress.HeadSHA {
				progress.HeadSHA = reading.HeadSHA
				progress.HeadSince = now
			}
			last := *reading
			progress.Last = &last
		}
		elapsed := ms(now - progress.StartedAt)
		headSince := progress.HeadSince
		if headSince == 0 {
			headSince = progress.StartedAt
		}
		verdict := github.ChecksVerdict(reading, progress.Last, github.ChecksTiming{
			Elapsed:   elapsed,
			SinceHead: min(elapsed, ms(now-headSince)),
			Timeout:   timeout,
			Grace:     grace,
		})
		if verdict != nil && verdict.State == github.ChecksUnknown {
			// No read succeeded in the whole hold: say so plainly. A 403 on
			// every read usually means the GitHub App lacks Checks: read or
			// Commit statuses: read on this repository.
			lastErr := ""
			if lastError != "" {
				lastErr = fmt.Sprintf(" (last error: %s)", lastError)
			}
			w.log("held run event %s: WARNING no read of the checks on %s succeeded in %d minutes%s; publishing checks state unknown. A 403 usually means the GitHub App lacks the Checks: read or Commit statuses: read permission",
				name, RefKey(pr), int(math.Round(timeout.Minutes())), lastErr)
			return verdict, nil
		}
		if verdict != nil {
			at := ""
			if verdict.HeadSHA != "" {
				at = "at " + verdict.HeadSHA[:min(12, len(verdict.HeadSHA))] + " "
			}
			w.log("held run event %s: checks on %s %sare %s", name, RefKey(pr), at, verdict.State)
			return verdict, nil
		}
		if i >= iterationsPerRun-1 || w.continueAsNewSuggested() {
			next := in
			next.ChecksProgress = &progress
			return nil, workflow.NewContinueAsNewError(w.ctx, HeldRunEventWorkflow, next)
		}
		if err := workflow.Sleep(w.ctx, max(time.Millisecond, min(poll, timeout-elapsed))); err != nil {
			return nil, err
		}
	}
}

// RunQueue is one serialize queue (docs/adr/0055 §2): it hands turns to held
// events in the order they joined, one at a time. A turn ends when its holder
// releases it -- the held event itself when its publish started nothing,
// else the run it started, once that run has finished. A held event whose
// publish ended without an answer hands its turn off instead: the turn then
// lasts only until the claim grace unless a run claims it.
func RunQueue(ctx workflow.Context, in RunQueueInput) error {
	w := wf{ctx}
	// A holder that never releases (its workflow was terminated) is passed
	// over after this long -- longer than any live holder.
	holdTimeout := QueueHoldTimeout(DefaultRunSettings)
	if in.HoldTimeoutMs > 0 {
		holdTimeout = ms(in.HoldTimeoutMs)
	}
	// A handed-off turn that no run claims is passed over after this long.
	claimGrace := ms(DefaultRunSettings.QueueClaimGraceMs)
	if in.ClaimGraceMs > 0 {
		claimGrace = ms(in.ClaimGraceMs)
	}
	waiting := append([]string{}, in.Waiting...)
	current := ""
	released, claimed, handedOff := false, false, false

	onEnqueue := func(holder string) {
		if holder != current && !contains(waiting, holder) {
			waiting = append(waiting, holder)
		}
	}
	onRelease := func(holder string) {
		if holder == current && current != "" {
			released = true
			return
		}
		for i, h := range waiting {
			if h == holder {
				waiting = append(waiting[:i:i], waiting[i+1:]...)
				break
			}
		}
	}
	onClaim := func(holder string) {
		if holder == current && current != "" {
			claimed = true
		}
	}
	onHandoff := func(holder string) {
		if holder == current && current != "" {
			handedOff = true
		}
	}
	type handler struct {
		ch workflow.ReceiveChannel
		fn func(string)
	}
	handlers := []handler{
		{workflow.GetSignalChannel(ctx, EnqueueSignal), onEnqueue},
		{workflow.GetSignalChannel(ctx, ReleaseSignal), onRelease},
		{workflow.GetSignalChannel(ctx, ClaimSignal), onClaim},
		{workflow.GetSignalChannel(ctx, HandoffSignal), onHandoff},
	}
	selector := workflow.NewSelector(ctx)
	for _, h := range handlers {
		selector.AddReceive(h.ch, func(c workflow.ReceiveChannel, _ bool) {
			var holder string
			c.Receive(ctx, &holder)
			h.fn(holder)
		})
	}
	workflow.Go(ctx, func(ctx workflow.Context) {
		for {
			selector.Select(ctx)
		}
	})
	// drain hands every delivered-but-unhandled signal to its handler, so
	// none is lost with this run.
	drain := func() {
		for _, h := range handlers {
			for {
				var holder string
				if !h.ch.ReceiveAsync(&holder) {
					break
				}
				h.fn(holder)
			}
		}
	}

	for served := 0; ; served++ {
		if len(waiting) == 0 {
			ok, err := workflow.AwaitWithTimeout(ctx, queueIdle, func() bool { return len(waiting) > 0 })
			if err != nil {
				return err
			}
			if !ok {
				drain()
				if len(waiting) == 0 {
					return nil
				}
			}
		}
		if served >= iterationsPerRun || w.continueAsNewSuggested() {
			drain()
			return workflow.NewContinueAsNewError(ctx, RunQueueWorkflow, RunQueueInput{
				Queue: in.Queue, Waiting: waiting, HoldTimeoutMs: holdTimeout.Milliseconds(), ClaimGraceMs: claimGrace.Milliseconds(),
			})
		}
		current, waiting = waiting[0], waiting[1:]
		released, claimed, handedOff = false, false, false
		if err := workflow.SignalExternalWorkflow(ctx, current, "", TurnSignal, nil).Get(ctx, nil); err != nil {
			if temporal.IsCanceledError(err) {
				return err
			}
			// The holder is gone (terminated, say): nothing to wait for.
			current = ""
			continue
		}
		turnStarted := w.now()
		left := func() time.Duration { return holdTimeout - w.now().Sub(turnStarted) }
		ok, err := workflow.AwaitWithTimeout(ctx, holdTimeout, func() bool { return released || (handedOff && !claimed) })
		if err != nil {
			return err
		}
		passedOver := !ok
		if !released && !passedOver {
			// Handed off, and no run has claimed the turn yet.
			grace := min(claimGrace, left())
			claimedInTime := false
			if grace > 0 {
				if claimedInTime, err = workflow.AwaitWithTimeout(ctx, grace, func() bool { return released || claimed }); err != nil {
					return err
				}
			}
			if !claimedInTime {
				w.log("run queue %s: %s's publish ended without an answer and no run claimed the queue within %dms; passing it over", in.Queue, current, claimGrace.Milliseconds())
			} else if !released {
				if rest := left(); rest <= 0 {
					passedOver = true
				} else {
					ok, err := workflow.AwaitWithTimeout(ctx, rest, func() bool { return released })
					if err != nil {
						return err
					}
					passedOver = !ok
				}
			}
		}
		if passedOver {
			w.log("run queue %s: %s did not release the queue within %dms; passing it over", in.Queue, current, holdTimeout.Milliseconds())
		}
		current = ""
	}
}

func contains(list []string, s string) bool {
	for _, v := range list {
		if v == s {
			return true
		}
	}
	return false
}

// ConflictSweep is the `conflicts` EventSource kind (docs/adr/0055 §1): every
// interval, emit one `conflict` event per open PR that conflicts with its
// base -- once per (PR, base commit), remembered in this workflow's own
// state. One workflow per source, so replicas never sweep twice; it ends
// when its source is gone. A scan that fails is skipped, not fatal: the
// marks live only here.
func ConflictSweep(ctx workflow.Context, in ConflictSweepInput) error {
	w := wf{ctx}
	marks := map[string]int64{}
	for k, v := range in.Marks {
		marks[k] = v
	}
	for i := 0; i < iterationsPerRun; i++ {
		var spec *ConflictsSpec
		if err := w.exec(effectsOptions, ConflictsSourceActivity, &spec, in.Source); err != nil {
			return err
		}
		if spec == nil {
			return nil
		}
		now := w.now().UnixMilli()
		for key, at := range marks {
			if ms(now-at) > ConflictMarkTTL {
				delete(marks, key)
			}
		}

		var candidates []ConflictCandidate
		if err := w.exec(effectsOptions, FindConflictsActivity, &candidates, in.Source, *spec); err != nil {
			if temporal.IsCanceledError(err) {
				return err
			}
			// A slow or failing scan skips this sweep. Failing the workflow
			// would drop every mark, and its restart would emit them all
			// again.
			candidates = nil
			w.log("conflicts %s: scan failed (%s); trying again next sweep", in.Source, messageOf(err))
		}
		for _, candidate := range candidates {
			if _, marked := marks[candidate.MarkKey]; marked {
				continue
			}
			var delivered bool
			if err := w.exec(emitOptions, EmitConflictActivity, &delivered, in.Source, candidate); err != nil {
				if temporal.IsCanceledError(err) {
					return err
				}
				// Unknown outcome (see emitOptions): the event may have
				// started a run, so it is marked rather than sent again. The
				// PR's next base move emits anew.
				w.log("conflicts %s: emitting %s ended without an answer (%s); not emitted again", in.Source, candidate.MarkKey, messageOf(err))
				delivered = true
			}
			// Undelivered (the orchestrator was unreachable): try again next
			// sweep.
			if delivered {
				marks[candidate.MarkKey] = w.now().UnixMilli()
			}
		}
		if err := workflow.Sleep(ctx, ms(spec.IntervalMs)); err != nil {
			return err
		}
		if w.continueAsNewSuggested() {
			break
		}
	}
	return workflow.NewContinueAsNewError(ctx, ConflictSweepWorkflow, ConflictSweepInput{Source: in.Source, Marks: marks})
}
