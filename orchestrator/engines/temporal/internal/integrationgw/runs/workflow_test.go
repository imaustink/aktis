package runs

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/converter"
	tlog "go.temporal.io/sdk/log"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/workflow"

	"github.com/aktisai/orchestrator/engines/temporal/internal/catalog"
	"github.com/aktisai/orchestrator/engines/temporal/internal/integrationgw/claudeauth"
	"github.com/aktisai/orchestrator/engines/temporal/internal/integrationgw/credstore"
	"github.com/aktisai/orchestrator/engines/temporal/internal/integrationgw/github"
	"github.com/aktisai/orchestrator/engines/temporal/internal/integrationgw/orchestrator"
	"github.com/aktisai/orchestrator/engines/temporal/internal/integrationgw/sessionpage"
)

// Workflow tests on Temporal's test environment (time skips): the real
// activities over RunEffects and the fakes, as server.test.ts drives them.
// The cross-workflow behaviour (queues handing turns to held events, two
// replicas sharing a refresh) is in devserver_test.go.

var quietLogger = tlog.NewStructuredLogger(slog.New(slog.NewTextHandler(io.Discard, nil)))

var testStart = time.Date(2026, 3, 1, 12, 0, 0, 0, time.UTC)

// fakeQueues records the enqueue / releaseQueue activities.
type fakeQueues struct {
	mu    sync.Mutex
	calls []string
}

func (q *fakeQueues) Enqueue(_ context.Context, h QueueHold) error {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.calls = append(q.calls, "enqueue "+h.Queue+" "+h.Holder)
	return nil
}

func (q *fakeQueues) ReleaseQueue(_ context.Context, h QueueHold) error {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.calls = append(q.calls, "release "+h.Queue+" "+h.Holder)
	return nil
}

func (q *fakeQueues) Calls() []string {
	q.mu.Lock()
	defer q.mu.Unlock()
	return append([]string{}, q.calls...)
}

type wfHarness struct {
	*effectsHarness
	env     *testsuite.TestWorkflowEnvironment
	queues  *fakeQueues
	mu      sync.Mutex
	signals []string
	// signalErr fails the signal to a workflow id (a holder that is gone).
	signalErr func(id string) error
}

const tq = DefaultTaskQueue

func newWorkflowHarness(t *testing.T, claude *ClaudeActivities, mods ...func(*EffectsOptions)) *wfHarness {
	t.Helper()
	h, _ := newEffectsHarness(mods...)
	t.Cleanup(h.reply.Close)
	o := h.opts
	o.ClaudeAuthStore = h.claude
	e := NewRunEffects(o)

	var suite testsuite.WorkflowTestSuite
	suite.SetLogger(quietLogger)
	env := suite.NewTestWorkflowEnvironment()
	env.SetStartTime(testStart)
	env.SetStartWorkflowOptions(client.StartWorkflowOptions{ID: "wf", TaskQueue: tq})
	RegisterWorkflows(env)
	w := &wfHarness{effectsHarness: h, env: env, queues: &fakeQueues{}}
	(&Activities{Effects: e, Queues: w.queues, Logf: h.rec.logf}).Register(env)
	if claude == nil {
		claude = &ClaudeActivities{}
	}
	claude.Register(env)
	env.OnSignalExternalWorkflow(mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything).Return(
		func(_, id, _, signal string, arg any) error {
			w.mu.Lock()
			defer w.mu.Unlock()
			if w.signalErr != nil {
				if err := w.signalErr(id); err != nil {
					return err
				}
			}
			s := id + " " + signal
			if holder, ok := arg.(string); ok {
				s += " " + holder
			}
			w.signals = append(w.signals, s)
			return nil
		}).Maybe()
	return w
}

func (w *wfHarness) Signals() []string {
	w.mu.Lock()
	defer w.mu.Unlock()
	return append([]string{}, w.signals...)
}

func (w *wfHarness) at(d time.Duration, fn func()) { w.env.RegisterDelayedCallback(fn, d) }

// run executes a workflow and requires it to finish without error.
func (w *wfHarness) run(t *testing.T, name string, args ...any) {
	t.Helper()
	w.env.ExecuteWorkflow(name, args...)
	require.True(t, w.env.IsWorkflowCompleted())
	require.NoError(t, w.env.GetWorkflowError())
}

func runInput(trigger orchestrator.AcceptedTrigger) EventRunInput {
	return EventRunInput{
		InvocationID: "inv-1", Envelope: webhookEnvelope("delivery-123"), Sender: &orchestrator.SenderClaims{Login: "alice"},
		Trigger: trigger, Settings: DefaultRunSettings,
	}
}

func nonRetryable(msg string) error {
	return temporal.NewNonRetryableApplicationError(msg, "test", nil)
}

func runEventBody(t *testing.T, e catalog.Envelope) map[string]any {
	t.Helper()
	return roundTrip(t, e).Body.(map[string]any)
}

// --- eventRun: /invoke outcomes drive exactly the declared side effects ------

func TestEventRunOrder(t *testing.T) {
	w := newWorkflowHarness(t, nil)
	w.run(t, EventRunWorkflow, runInput(defaultTrigger(w.reply.URL)))
	require.Equal(t, []string{"comment:Starting a review…", "poll", "comment:Looks good.", "http", "removeLabel"}, w.rec.Order())
	require.Equal(t, []string{"inv-1"}, w.orch.Polls())
	require.Empty(t, w.orch.RunEvents(), "no onComplete.emitTo: nothing published")
	// The turn is on the session page the ack linked.
	entry := w.pages.GetOrCreate(context.Background(), "github:acme/widgets#7", sessionpage.IssueRef{})
	require.Len(t, entry.Turns, 1)
	require.Equal(t, "Looks good.", entry.Turns[0].Result)
}

func TestEventRunFailedTurn(t *testing.T) {
	w := newWorkflowHarness(t, nil)
	w.orch.setPoll(func(context.Context, string, orchestrator.PollHooks) orchestrator.InvokeResult {
		return orchestrator.InvokeResult{Status: orchestrator.StatusFailed, Error: "agent crashed"}
	})
	w.run(t, EventRunWorkflow, runInput(defaultTrigger(w.reply.URL)))
	require.Equal(t, "Something went wrong processing this: agent crashed", w.gh.Comments()[1].Body)
	require.JSONEq(t, `{"trigger":"github-review","sessionId":"github:acme/widgets#7","status":"failed","error":"agent crashed"}`, w.reply.Calls()[0].Body)
	require.Len(t, w.gh.Removed(), 1, "the label still comes off")
}

func TestEventRunOnlyDeclaredEffects(t *testing.T) {
	w := newWorkflowHarness(t, nil)
	w.run(t, EventRunWorkflow, runInput(orchestrator.AcceptedTrigger{Name: "t", SessionID: "event:ci:x"}))
	require.Equal(t, []string{"poll"}, w.rec.Order())
}

func TestEventRunAckFails(t *testing.T) {
	w := newWorkflowHarness(t, nil)
	w.gh.PostErr = func(n int) error {
		if n == 1 {
			return errors.New("github down")
		}
		return nil
	}
	w.run(t, EventRunWorkflow, runInput(defaultTrigger(w.reply.URL)))
	require.Equal(t, []string{"poll", "comment:Looks good.", "http", "removeLabel"}, w.rec.Order())
}

func TestEventRunRetriesLabelRemoval(t *testing.T) {
	w := newWorkflowHarness(t, nil)
	w.gh.RemoveErr = func(n int) error {
		if n <= 2 {
			return errors.New("502")
		}
		return nil
	}
	w.run(t, EventRunWorkflow, runInput(defaultTrigger(w.reply.URL)))
	require.Len(t, w.gh.Removed(), 3)
	require.NotContains(t, w.rec.Logs(), "could not remove its label")
}

func TestEventRunGivesUpOnLabelAfterAnHour(t *testing.T) {
	w := newWorkflowHarness(t, nil)
	w.gh.RemoveErr = func(int) error { return errors.New("502") }
	w.run(t, EventRunWorkflow, runInput(defaultTrigger(w.reply.URL)))
	require.Contains(t, w.rec.Logs(), "trigger github-review: could not remove its label after retrying for an hour")
	require.Greater(t, len(w.gh.Removed()), 5)
}

func TestEventRunFailsLoudlyWhenAStepFails(t *testing.T) {
	w := newWorkflowHarness(t, nil)
	w.env.OnActivity(AwaitTurnActivity, mock.Anything, mock.Anything).Return(TurnOutcome{}, nonRetryable("poll exploded"))
	trigger := triageTrigger
	trigger.Reply = defaultTrigger(w.reply.URL).Reply
	w.run(t, EventRunWorkflow, runInput(trigger))
	require.Equal(t, "Something went wrong processing this: poll exploded", w.gh.Comments()[1].Body)
	require.JSONEq(t, `{"trigger":"github-issue-triage","sessionId":"github:acme/widgets#7","status":"failed","error":"poll exploded"}`, w.reply.Calls()[0].Body)
	require.Len(t, w.gh.Removed(), 1)
	require.Empty(t, w.orch.RunEvents(), "the gateway failing mid-run is not a status to publish")
}

func TestEventRunRemoteControlEditsTheAck(t *testing.T) {
	w := newWorkflowHarness(t, nil)
	w.orch.setPoll(func(ctx context.Context, _ string, hooks orchestrator.PollHooks) orchestrator.InvokeResult {
		hooks.OnRemoteControlURL(ctx, "https://claude.ai/code/session_abc")
		hooks.OnRemoteControlURL(ctx, "https://claude.ai/code/session_abc")
		return orchestrator.InvokeResult{Status: orchestrator.StatusSucceeded, Result: "Looks good."}
	})
	w.run(t, EventRunWorkflow, runInput(defaultTrigger(w.reply.URL)))
	require.Len(t, w.gh.Edits(), 1)
	require.Equal(t, int64(1000), int64(w.gh.Edits()[0].Number))
	require.Contains(t, w.gh.Edits()[0].Body, "Watch live or take over the session here: https://claude.ai/code/session_abc")
	require.Len(t, w.gh.Comments(), 2, "ack and result only")
}

// --- identity-link auto-resume on the event path -----------------------------

func linkPending(id string) orchestrator.InvokeResult {
	return orchestrator.InvokeResult{
		Status: orchestrator.StatusSucceeded, Result: "Link your Claude account to continue: https://gw/claude-auth",
		IdentityLinkPending: true, IdentityLink: &orchestrator.IdentityLink{Provider: "claude", Subject: "client-integration-gateway"},
	}
}

func TestEventRunResumesAfterIdentityLink(t *testing.T) {
	w := newWorkflowHarness(t, nil)
	w.claude.record = &claudeauth.Record{Kind: claudeauth.KindSetupToken, Token: "t"}
	w.orch.setSubmit(func(int, catalog.Envelope) (orchestrator.EventSubmitResult, error) {
		tr := defaultTrigger(w.reply.URL)
		return orchestrator.EventSubmitResult{Kind: orchestrator.SubmitAccepted, ID: "inv-2", Trigger: &tr}, nil
	})
	w.orch.setPoll(func(ctx context.Context, id string, hooks orchestrator.PollHooks) orchestrator.InvokeResult {
		if id == "inv-1" {
			return linkPending(id)
		}
		// A Remote Control link from the resumed turn: a new comment, not an
		// edit of the ack above the prompt.
		hooks.OnRemoteControlURL(ctx, "https://claude.ai/code/session_abc")
		return orchestrator.InvokeResult{Status: orchestrator.StatusSucceeded, Result: "Resumed result."}
	})
	tp := "00-0123456789abcdef0123456789abcdef-0123456789abcdef-01"
	in := runInput(defaultTrigger(w.reply.URL))
	in.Traceparent = tp
	w.run(t, EventRunWorkflow, in)
	require.Equal(t, []string{
		"comment:Starting a review…", "poll", "comment:Link your Claude account to continue: https://gw/claude-auth",
		"poll", "comment:🤖 Watch live or take over the session here: https://claude.ai/code/session_abc",
		"comment:Resumed result.", "http", "removeLabel",
	}, w.rec.Order())
	require.Equal(t, []string{"inv-1", "inv-2"}, w.orch.Polls())
	require.Empty(t, w.gh.Edits())
	// The same event, resubmitted in the delivery's trace.
	subs := w.orch.Submits()
	require.Len(t, subs, 1)
	require.Equal(t, webhookEnvelope("delivery-123"), subs[0].Envelope)
	require.Equal(t, orchestrator.TraceIDOf(tp), orchestrator.TraceIDOf(subs[0].Traceparent))
	require.JSONEq(t, `{"trigger":"github-review","sessionId":"github:acme/widgets#7","status":"succeeded","result":"Resumed result."}`, w.reply.Calls()[0].Body)
}

func TestEventRunLinkNeverCompletes(t *testing.T) {
	w := newWorkflowHarness(t, nil)
	w.orch.setPoll(func(context.Context, string, orchestrator.PollHooks) orchestrator.InvokeResult {
		return linkPending("inv-1")
	})
	trigger := defaultTrigger(w.reply.URL)
	trigger.OnComplete = &catalog.EventTriggerOnComplete{EmitTo: "runs"}
	w.run(t, EventRunWorkflow, runInput(trigger))
	// The prompt stays standing; http says the run did not start.
	require.Equal(t, []string{"comment:Starting a review…", "poll", "comment:Link your Claude account to continue: https://gw/claude-auth", "http", "removeLabel"}, w.rec.Order())
	require.JSONEq(t, `{"trigger":"github-review","sessionId":"github:acme/widgets#7","status":"failed","error":"identity link was not completed; the run did not start"}`, w.reply.Calls()[0].Body)
	require.Empty(t, w.orch.Submits(), "no resubmit, and nothing published while parked on a link")
}

func TestEventRunLinkThisGatewayCannotWaitOn(t *testing.T) {
	w := newWorkflowHarness(t, nil)
	w.orch.setPoll(func(context.Context, string, orchestrator.PollHooks) orchestrator.InvokeResult {
		r := linkPending("inv-1")
		r.IdentityLink.Provider = "github"
		return r
	})
	trigger := triageTrigger
	w.run(t, EventRunWorkflow, runInput(trigger))
	require.Empty(t, w.orch.RunEvents())
}

// --- run-completion events ---------------------------------------------------

func TestEventRunPublishesAfterTheLabelComesOff(t *testing.T) {
	w := newWorkflowHarness(t, nil)
	w.orch.setPoll(func(context.Context, string, orchestrator.PollHooks) orchestrator.InvokeResult {
		return orchestrator.InvokeResult{Status: orchestrator.StatusSucceeded, Result: "done", Outcome: map[string]any{"madeNewCommits": true}}
	})
	w.run(t, EventRunWorkflow, runInput(triageTrigger))
	order := w.rec.Order()
	require.Equal(t, "removeLabel", order[len(order)-1])
	events := w.orch.RunEvents()
	require.Len(t, events, 1)
	body := runEventBody(t, events[0])
	require.Equal(t, "github-issue-triage", body["trigger"])
	require.Equal(t, map[string]any{"madeNewCommits": true}, body["outcome"])
	// After the cleanup: the label was off before the publish was submitted.
	require.Len(t, w.gh.Removed(), 1)
}

func TestEventRunHoldsItsQueue(t *testing.T) {
	w := newWorkflowHarness(t, nil)
	in := runInput(orchestrator.AcceptedTrigger{Name: "t", SessionID: "s"})
	in.HoldsQueue = &QueueHold{Queue: "coord:acme/widgets", Holder: "held-1"}
	w.run(t, EventRunWorkflow, in)
	require.Equal(t, []string{tq + "/run-queue:coord:acme/widgets claim held-1"}, w.Signals())
	require.Equal(t, []string{"release coord:acme/widgets held-1"}, w.queues.Calls())
}

func TestEventRunHandsAHeldCompletionToItsOwnWorkflow(t *testing.T) {
	w := newWorkflowHarness(t, nil)
	var child HeldRunEventInput
	var childID string
	w.env.OnWorkflow(HeldRunEventWorkflow, mock.Anything, mock.Anything).Return(func(ctx workflow.Context, in HeldRunEventInput) error {
		child, childID = in, workflow.GetInfo(ctx).WorkflowExecution.ID
		return nil
	})
	w.run(t, EventRunWorkflow, runInput(parkTrigger))
	require.Equal(t, tq+"/held-run-event:inv-1", childID)
	require.Equal(t, HoldPlan{WaitFor: &IssueRef{"acme", "widgets", 5}, ParkedOn: &IssueRef{"acme", "widgets", 7}, Blocked: true}, child.HoldPlan)
	require.Equal(t, "factory-park", child.Completed.Trigger.Name)
	require.Equal(t, DefaultRunSettings, child.Settings)
	require.Empty(t, w.orch.RunEvents(), "not published yet")
}

func TestEventRunPublishesAtOnceWhenTheHoldDoesNotApply(t *testing.T) {
	w := newWorkflowHarness(t, nil)
	w.gh.issueClosed(5)
	w.run(t, EventRunWorkflow, runInput(parkTrigger))
	require.Len(t, w.orch.RunEvents(), 1)
}

// --- publish ------------------------------------------------------------------

func TestPublishRetriesAFailedRelay(t *testing.T) {
	w := newWorkflowHarness(t, nil)
	w.orch.setSubmit(func(n int, _ catalog.Envelope) (orchestrator.EventSubmitResult, error) {
		if n == 1 {
			return orchestrator.EventSubmitResult{}, errors.New("orchestrator down")
		}
		return orchestrator.EventSubmitResult{Kind: orchestrator.SubmitIgnored}, nil
	})
	w.run(t, EventRunWorkflow, runInput(triageTrigger))
	require.Len(t, w.orch.RunEvents(), 2)
	require.Contains(t, w.rec.Logs(), "run event github-issue-triage: publish failed (attempt 1); retrying")
}

func TestPublishBackoff(t *testing.T) {
	s := DefaultRunSettings
	require.Equal(t, 30*time.Second, publishBackoff(s, 1))
	require.Equal(t, 60*time.Second, publishBackoff(s, 2))
	require.Equal(t, PublishRetryMax, publishBackoff(s, 10))
}

func heldInput(trigger orchestrator.AcceptedTrigger, plan HoldPlan) HeldRunEventInput {
	return HeldRunEventInput{HoldPlan: plan, Completed: completedRun(trigger), Settings: DefaultRunSettings}
}

const heldID = tq + "/held-run-event:inv-1"

func (w *wfHarness) asHeld() {
	w.env.SetStartWorkflowOptions(client.StartWorkflowOptions{ID: heldID, TaskQueue: tq})
}

func TestPublishGivesUpAfterTheRetryWindowAndFreesTheQueue(t *testing.T) {
	w := newWorkflowHarness(t, nil)
	w.asHeld()
	w.orch.setSubmit(func(int, catalog.Envelope) (orchestrator.EventSubmitResult, error) {
		return orchestrator.EventSubmitResult{}, errors.New("404 not found")
	})
	in := heldInput(intakeTrigger, HoldPlan{Queue: "coord:acme/widgets"})
	in.Settings.PublishRetryWindowMs = time.Hour.Milliseconds()
	w.at(time.Second, func() { w.env.SignalWorkflow(TurnSignal, nil) })
	w.run(t, HeldRunEventWorkflow, in)
	require.Regexp(t, `run event factory-intake: publish failed \d+ times since 2026-03-01T12:00:01.000Z; dropped`, w.rec.Logs())
	require.Contains(t, w.gh.Comments()[0].Body, "could not be delivered after retrying")
	require.Equal(t, []string{"enqueue coord:acme/widgets " + heldID, "release coord:acme/widgets " + heldID}, w.queues.Calls())
}

func TestPublishWithAnUnknownOutcomeIsNeverRepeated(t *testing.T) {
	w := newWorkflowHarness(t, nil)
	w.asHeld()
	w.env.OnActivity(EmitRunEventActivity, mock.Anything, mock.Anything, mock.Anything).Return(EmitResult(""), errors.New("worker died")).Once()
	w.at(time.Second, func() { w.env.SignalWorkflow(TurnSignal, nil) })
	w.run(t, HeldRunEventWorkflow, heldInput(intakeTrigger, HoldPlan{Queue: "coord:acme/widgets"}))
	require.Contains(t, w.rec.Logs(), "run event factory-intake: publish attempt 1 ended without an answer (worker died); not published again")
	// Handed off, not released: a run it may have started claims the queue.
	require.Equal(t, []string{tq + "/run-queue:coord:acme/widgets handoff " + heldID}, w.Signals())
	require.Equal(t, []string{"enqueue coord:acme/widgets " + heldID}, w.queues.Calls())
}

// --- heldRunEvent --------------------------------------------------------------

func TestHeldWaitUntilClosed(t *testing.T) {
	w := newWorkflowHarness(t, nil)
	w.asHeld()
	var statesBefore int
	var eventsBefore int
	w.at(12*time.Minute, func() {
		statesBefore = len(w.gh.StateCalls())
		eventsBefore = len(w.orch.RunEvents())
		w.gh.issueClosed(5)
	})
	plan := HoldPlan{WaitFor: &IssueRef{"acme", "widgets", 5}, ParkedOn: &IssueRef{"acme", "widgets", 7}, Blocked: true}
	w.run(t, HeldRunEventWorkflow, heldInput(parkTrigger, plan))
	// Read once per check interval (5 minutes): at 5 and 10 minutes, then 15.
	require.Equal(t, 4, statesBefore, "two checks, each reading both issues")
	require.Zero(t, eventsBefore)
	events := w.orch.RunEvents()
	require.Len(t, events, 1)
	body := runEventBody(t, events[0])
	require.Equal(t, "factory-park", body["trigger"])
	require.Equal(t, "5", body["params"].(map[string]any)["waitFor"])
	require.Equal(t, float64(1), body["chain"].(map[string]any)["depth"])
}

func TestHeldResetsTheDepthWhenTheWaitReallyBlocked(t *testing.T) {
	w := newWorkflowHarness(t, nil)
	w.gh.issueClosed(5)
	in := heldInput(parkTrigger, HoldPlan{WaitFor: &IssueRef{"acme", "widgets", 5}, ParkedOn: &IssueRef{"acme", "widgets", 7}, Blocked: true})
	in.Completed.Envelope = catalog.Envelope{Source: "runs", Kind: "run", ID: "e", Body: map[string]any{
		"chain": map[string]any{"id": "c", "depth": 3, "counts": map[string]any{"github-issue-triage": 3}, "origin": map[string]any{"login": "alice", "repository": "acme/widgets"}},
	}}
	w.run(t, HeldRunEventWorkflow, in)
	chain := runEventBody(t, w.orch.RunEvents()[0])["chain"].(map[string]any)
	require.Equal(t, float64(1), chain["depth"])
	require.Equal(t, map[string]any{"github-issue-triage": float64(3), "factory-park": float64(1)}, chain["counts"])
}

func TestHeldAbandonedWhenItsOwnIssueCloses(t *testing.T) {
	w := newWorkflowHarness(t, nil)
	w.gh.issueClosed(7)
	w.run(t, HeldRunEventWorkflow, heldInput(parkTrigger, HoldPlan{WaitFor: &IssueRef{"acme", "widgets", 5}, ParkedOn: &IssueRef{"acme", "widgets", 7}}))
	require.Contains(t, w.rec.Logs(), "held run event factory-park: abandoned (its issue acme/widgets#7 was closed while waiting)")
	require.Empty(t, w.orch.RunEvents())
}

func TestHeldContinuesAsNewAfterItsChecks(t *testing.T) {
	w := newWorkflowHarness(t, nil)
	in := heldInput(parkTrigger, HoldPlan{WaitFor: &IssueRef{"acme", "widgets", 5}, ParkedOn: &IssueRef{"acme", "widgets", 7}})
	in.Settings.HeldEventCheckMs = 1000
	w.env.ExecuteWorkflow(HeldRunEventWorkflow, in)
	var can *workflow.ContinueAsNewError
	require.ErrorAs(t, w.env.GetWorkflowError(), &can)
	require.Equal(t, HeldRunEventWorkflow, can.WorkflowType.Name)
	require.Len(t, w.gh.StateCalls(), 2*iterationsPerRun)
	var next HeldRunEventInput
	require.NoError(t, converter.GetDefaultDataConverter().FromPayloads(can.Input, &next))
	require.Equal(t, in, next)
}

func TestHeldSerializedWaitsForItsTurn(t *testing.T) {
	for _, c := range []struct {
		name    string
		submit  func(int, catalog.Envelope) (orchestrator.EventSubmitResult, error)
		start   error
		release bool
	}{
		{"not accepted: frees the queue", nil, nil, true},
		{"accepted: the run it started holds the queue", accepting(reviewTrigger), nil, false},
		{"accepted but its run could not start: frees the queue", accepting(reviewTrigger), errors.New("temporal down"), true},
	} {
		t.Run(c.name, func(t *testing.T) {
			w := newWorkflowHarness(t, nil)
			w.asHeld()
			w.orch.setSubmit(c.submit)
			w.starter.err = c.start
			var before int
			w.at(10*time.Minute, func() {
				before = len(w.orch.RunEvents())
				w.env.SignalWorkflow(TurnSignal, nil)
			})
			w.run(t, HeldRunEventWorkflow, heldInput(intakeTrigger, HoldPlan{Queue: "coord:acme/widgets"}))
			require.Zero(t, before, "nothing published before its turn")
			require.Len(t, w.orch.RunEvents(), 1)
			want := []string{"enqueue coord:acme/widgets " + heldID}
			if c.release {
				want = append(want, "release coord:acme/widgets "+heldID)
			} else {
				require.Equal(t, &QueueHold{Queue: "coord:acme/widgets", Holder: heldID}, w.starter.starts[0].HoldsQueue)
			}
			require.Equal(t, want, w.queues.Calls())
		})
	}
}

// --- onComplete.waitForChecks --------------------------------------------------

const (
	shaA = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
	shaB = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
)

type checksScript struct {
	mu    sync.Mutex
	reads int
}

func (s *checksScript) next() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.reads++
	return s.reads
}

func openPR(sha string) *github.PullRequestState {
	return &github.PullRequestState{Number: 12, State: "open", HeadSHA: sha}
}

func run(name, status, conclusion string) github.CheckRunInfo {
	return github.CheckRunInfo{ID: int64(len(name)), Name: name, Status: status, Conclusion: conclusion}
}

func checksInput(timeout time.Duration) HeldRunEventInput {
	return heldInput(checksTrigger, HoldPlan{WaitForChecks: &ChecksHold{PR: IssueRef{"acme", "widgets", 12}, TimeoutMs: timeout.Milliseconds()}})
}

func publishedChecks(t *testing.T, w *wfHarness) map[string]any {
	t.Helper()
	events := w.orch.RunEvents()
	require.Len(t, events, 1)
	return runEventBody(t, events[0])["checks"].(map[string]any)
}

func TestHeldChecksPass(t *testing.T) {
	w := newWorkflowHarness(t, nil)
	w.gh.setPullRequest(func(string, string, int) (*github.PullRequestState, error) { return openPR(shaA), nil })
	s := &checksScript{}
	w.gh.setChecks(func(string) (github.CommitChecks, error) {
		if s.next() <= 2 {
			return github.CommitChecks{CheckRuns: []github.CheckRunInfo{run("build", "in_progress", "")}}, nil
		}
		return github.CommitChecks{CheckRuns: []github.CheckRunInfo{run("build", "completed", "success")}}, nil
	})
	w.run(t, HeldRunEventWorkflow, checksInput(time.Hour))
	require.Equal(t, map[string]any{"state": "passing", "headSha": shaA, "failing": []any{}, "pending": []any{}}, publishedChecks(t, w))
	require.Contains(t, w.rec.Logs(), "held run event factory-checks: checks on acme/widgets#12 at aaaaaaaaaaaa are passing")
	require.Equal(t, testStart.Add(2*time.Minute), w.env.Now().UTC().Truncate(time.Minute))
}

func TestHeldChecksEvaluatesTheCurrentHead(t *testing.T) {
	w := newWorkflowHarness(t, nil)
	s := &checksScript{}
	w.gh.setPullRequest(func(string, string, int) (*github.PullRequestState, error) {
		if s.next() <= 2 {
			return openPR(shaA), nil
		}
		return openPR(shaB), nil
	})
	w.gh.setChecks(func(sha string) (github.CommitChecks, error) {
		if sha == shaA {
			return github.CommitChecks{CheckRuns: []github.CheckRunInfo{run("test", "in_progress", "")}}, nil
		}
		return github.CommitChecks{CheckRuns: []github.CheckRunInfo{run("test", "completed", "failure")}}, nil
	})
	w.run(t, HeldRunEventWorkflow, checksInput(time.Hour))
	require.Equal(t, map[string]any{"state": "failing", "headSha": shaB, "failing": []any{"test"}, "pending": []any{}}, publishedChecks(t, w))
}

func TestHeldChecksClosed(t *testing.T) {
	w := newWorkflowHarness(t, nil)
	s := &checksScript{}
	w.gh.setPullRequest(func(string, string, int) (*github.PullRequestState, error) {
		if s.next() <= 1 {
			return openPR(shaA), nil
		}
		return &github.PullRequestState{Number: 12, State: "closed", HeadSHA: shaA}, nil
	})
	w.gh.setChecks(func(string) (github.CommitChecks, error) {
		return github.CommitChecks{CheckRuns: []github.CheckRunInfo{run("test", "in_progress", "")}}, nil
	})
	w.run(t, HeldRunEventWorkflow, checksInput(time.Hour))
	require.Equal(t, "closed", publishedChecks(t, w)["state"])
}

func TestHeldChecksNoneAfterTheGrace(t *testing.T) {
	w := newWorkflowHarness(t, nil)
	w.gh.setPullRequest(func(string, string, int) (*github.PullRequestState, error) { return openPR(shaA), nil })
	w.gh.setChecks(func(string) (github.CommitChecks, error) { return github.CommitChecks{}, nil })
	w.run(t, HeldRunEventWorkflow, checksInput(time.Hour))
	require.Equal(t, map[string]any{"state": "none", "headSha": shaA, "failing": []any{}, "pending": []any{}}, publishedChecks(t, w))
	require.False(t, w.env.Now().Before(testStart.Add(3*time.Minute)), "waited out the grace")
}

func TestHeldChecksTimesOutPending(t *testing.T) {
	w := newWorkflowHarness(t, nil)
	w.gh.setPullRequest(func(string, string, int) (*github.PullRequestState, error) { return openPR(shaA), nil })
	w.gh.setChecks(func(string) (github.CommitChecks, error) {
		return github.CommitChecks{CheckRuns: []github.CheckRunInfo{run("build", "completed", "success"), run("e2e", "queued", "")}}, nil
	})
	w.run(t, HeldRunEventWorkflow, checksInput(10*time.Minute))
	require.Equal(t, map[string]any{"state": "pending", "headSha": shaA, "failing": []any{}, "pending": []any{"e2e"}}, publishedChecks(t, w))
	require.Equal(t, testStart.Add(10*time.Minute), w.env.Now().UTC().Truncate(time.Second))
}

func TestHeldChecksRetriesAGitHubError(t *testing.T) {
	w := newWorkflowHarness(t, nil)
	s := &checksScript{}
	w.gh.setPullRequest(func(string, string, int) (*github.PullRequestState, error) {
		if s.next() <= 2 {
			return nil, errors.New("GitHub GET failed: 502")
		}
		return openPR(shaA), nil
	})
	w.gh.setChecks(func(string) (github.CommitChecks, error) {
		return github.CommitChecks{CheckRuns: []github.CheckRunInfo{run("build", "completed", "success")}}, nil
	})
	w.run(t, HeldRunEventWorkflow, checksInput(time.Hour))
	require.Equal(t, "passing", publishedChecks(t, w)["state"])
	require.NotContains(t, w.rec.Logs(), "could not read the checks", "retried inside the activity")
}

func TestHeldChecksTimesOutUnknownWhenNoReadSucceeds(t *testing.T) {
	w := newWorkflowHarness(t, nil)
	w.gh.setPullRequest(func(string, string, int) (*github.PullRequestState, error) {
		return nil, errors.New("GitHub GET failed: 403")
	})
	w.run(t, HeldRunEventWorkflow, checksInput(10*time.Minute))
	require.Equal(t, map[string]any{"state": "unknown", "headSha": "", "failing": []any{}, "pending": []any{}}, publishedChecks(t, w))
	logs := w.rec.Logs()
	require.Contains(t, logs, "could not read the checks on acme/widgets#12 (GitHub GET failed: 403); trying again next poll")
	require.Contains(t, logs, "held run event factory-checks: WARNING no read of the checks on acme/widgets#12 succeeded in 10 minutes (last error: GitHub GET failed: 403); publishing checks state unknown")
}

func TestHeldChecksComposeWithWaitUntilClosed(t *testing.T) {
	w := newWorkflowHarness(t, nil)
	w.gh.setPullRequest(func(string, string, int) (*github.PullRequestState, error) { return openPR(shaA), nil })
	w.gh.setChecks(func(string) (github.CommitChecks, error) {
		return github.CommitChecks{CheckRuns: []github.CheckRunInfo{run("build", "completed", "success")}}, nil
	})
	var readsBefore int
	w.at(7*time.Minute, func() {
		readsBefore = len(w.gh.CheckCalls())
		w.gh.issueClosed(5)
	})
	in := checksInput(time.Hour)
	in.WaitFor, in.ParkedOn, in.Blocked = &IssueRef{"acme", "widgets", 5}, &IssueRef{"acme", "widgets", 12}, true
	w.run(t, HeldRunEventWorkflow, in)
	require.Zero(t, readsBefore, "the wait first, then the checks")
	require.Equal(t, "passing", publishedChecks(t, w)["state"])
}

func TestHeldChecksCarryTheirProgressAcrossContinueAsNew(t *testing.T) {
	w := newWorkflowHarness(t, nil)
	w.gh.setPullRequest(func(string, string, int) (*github.PullRequestState, error) { return openPR(shaA), nil })
	w.gh.setChecks(func(string) (github.CommitChecks, error) {
		return github.CommitChecks{CheckRuns: []github.CheckRunInfo{run("build", "in_progress", "")}}, nil
	})
	in := checksInput(time.Hour)
	in.Settings.ChecksPollMs = 1000
	w.env.ExecuteWorkflow(HeldRunEventWorkflow, in)
	var can *workflow.ContinueAsNewError
	require.ErrorAs(t, w.env.GetWorkflowError(), &can)
	var next HeldRunEventInput
	require.NoError(t, converter.GetDefaultDataConverter().FromPayloads(can.Input, &next))
	require.NotNil(t, next.ChecksProgress)
	require.Equal(t, testStart.UnixMilli(), next.ChecksProgress.StartedAt)
	require.Equal(t, shaA, next.ChecksProgress.HeadSHA)
	require.Equal(t, github.ChecksPending, next.ChecksProgress.Last.State)

	// The next run resumes the hold where it was: past the timeout already,
	// it concludes on its first read.
	w2 := newWorkflowHarness(t, nil)
	w2.env.SetStartTime(testStart.Add(2 * time.Hour))
	w2.gh.setPullRequest(func(string, string, int) (*github.PullRequestState, error) { return openPR(shaA), nil })
	w2.gh.setChecks(func(string) (github.CommitChecks, error) {
		return github.CommitChecks{CheckRuns: []github.CheckRunInfo{run("build", "in_progress", "")}}, nil
	})
	w2.run(t, HeldRunEventWorkflow, next)
	require.Equal(t, "pending", publishedChecks(t, w2)["state"])
	require.Len(t, w2.gh.CheckCalls(), 1)
}

// --- runQueue --------------------------------------------------------------------

func queueID(holder string) string { return holder + " " + TurnSignal }

func TestRunQueueServesInOrderThenCloses(t *testing.T) {
	w := newWorkflowHarness(t, nil)
	w.at(time.Minute, func() { w.env.SignalWorkflow(ReleaseSignal, "a") })
	w.at(2*time.Minute, func() { w.env.SignalWorkflow(ReleaseSignal, "b") })
	w.run(t, RunQueueWorkflow, RunQueueInput{Queue: "coord:acme/widgets", Waiting: []string{"a", "b"}})
	require.Equal(t, []string{queueID("a"), queueID("b")}, w.Signals())
	require.Equal(t, testStart.Add(2*time.Minute+queueIdle), w.env.Now().UTC().Truncate(time.Second), "closes after an idle hour")
}

func TestRunQueueEnqueueAndAWaitingHolderLeaving(t *testing.T) {
	w := newWorkflowHarness(t, nil)
	w.at(time.Minute, func() {
		w.env.SignalWorkflow(EnqueueSignal, "b")
		w.env.SignalWorkflow(EnqueueSignal, "c")
		w.env.SignalWorkflow(EnqueueSignal, "b")
		w.env.SignalWorkflow(ReleaseSignal, "c")
	})
	w.at(2*time.Minute, func() { w.env.SignalWorkflow(ReleaseSignal, "a") })
	w.at(3*time.Minute, func() { w.env.SignalWorkflow(ReleaseSignal, "b") })
	w.run(t, RunQueueWorkflow, RunQueueInput{Queue: "q", Waiting: []string{"a"}})
	require.Equal(t, []string{queueID("a"), queueID("b")}, w.Signals())
}

func TestRunQueueStartsServingAnEnqueueWhileIdle(t *testing.T) {
	w := newWorkflowHarness(t, nil)
	w.at(30*time.Minute, func() { w.env.SignalWorkflow(EnqueueSignal, "a") })
	w.at(31*time.Minute, func() { w.env.SignalWorkflow(ReleaseSignal, "a") })
	w.run(t, RunQueueWorkflow, RunQueueInput{Queue: "q"})
	require.Equal(t, []string{queueID("a")}, w.Signals())
}

func TestRunQueueHandoffNobodyClaims(t *testing.T) {
	w := newWorkflowHarness(t, nil)
	var at15 int
	w.at(time.Minute, func() { w.env.SignalWorkflow(HandoffSignal, "a") })
	w.at(15*time.Minute, func() { at15 = len(w.Signals()) })
	w.at(20*time.Minute, func() { w.env.SignalWorkflow(ReleaseSignal, "b") })
	w.run(t, RunQueueWorkflow, RunQueueInput{Queue: "q", Waiting: []string{"a", "b"}})
	require.Equal(t, 1, at15, "the claim grace has not passed")
	require.Equal(t, []string{queueID("a"), queueID("b")}, w.Signals())
	require.Contains(t, w.rec.Logs(), "run queue q: a's publish ended without an answer and no run claimed the queue within 900000ms; passing it over")
}

func TestRunQueueHandoffClaimedKeepsTheQueue(t *testing.T) {
	for _, claimFirst := range []bool{false, true} {
		w := newWorkflowHarness(t, nil)
		var at30 int
		// A run may claim before or after its publish hands off.
		first, second := HandoffSignal, ClaimSignal
		if claimFirst {
			first, second = ClaimSignal, HandoffSignal
		}
		w.at(time.Minute, func() { w.env.SignalWorkflow(first, "a") })
		w.at(2*time.Minute, func() { w.env.SignalWorkflow(second, "a") })
		w.at(30*time.Minute, func() { at30 = len(w.Signals()) })
		w.at(40*time.Minute, func() { w.env.SignalWorkflow(ReleaseSignal, "a") })
		w.at(41*time.Minute, func() { w.env.SignalWorkflow(ReleaseSignal, "b") })
		w.run(t, RunQueueWorkflow, RunQueueInput{Queue: "q", Waiting: []string{"a", "b"}})
		require.Equal(t, 1, at30, "the claimed run still holds it")
		require.Equal(t, []string{queueID("a"), queueID("b")}, w.Signals())
		require.NotContains(t, w.rec.Logs(), "passing it over")
	}
}

func TestRunQueuePassesOverAHolderThatNeverReleases(t *testing.T) {
	w := newWorkflowHarness(t, nil)
	w.at(3*time.Hour, func() { w.env.SignalWorkflow(ReleaseSignal, "b") })
	w.run(t, RunQueueWorkflow, RunQueueInput{Queue: "q", Waiting: []string{"a", "b"}, HoldTimeoutMs: (2 * time.Hour).Milliseconds()})
	require.Contains(t, w.rec.Logs(), "run queue q: a did not release the queue within 7200000ms; passing it over")
	require.Equal(t, []string{queueID("a"), queueID("b")}, w.Signals())
}

func TestRunQueueSkipsAHolderThatIsGone(t *testing.T) {
	w := newWorkflowHarness(t, nil)
	w.signalErr = func(id string) error {
		if id == "a" {
			return errors.New("workflow not found")
		}
		return nil
	}
	w.at(time.Minute, func() { w.env.SignalWorkflow(ReleaseSignal, "b") })
	w.run(t, RunQueueWorkflow, RunQueueInput{Queue: "q", Waiting: []string{"a", "b"}})
	require.Equal(t, []string{queueID("b")}, w.Signals())
}

// --- conflictSweep -------------------------------------------------------------------

const markKey = "pr-conflicts:acme/widgets#12@base1"

func (w *wfHarness) conflicting() {
	w.gh.Search = func() ([]github.PullRequestRef, error) {
		return []github.PullRequestRef{{Owner: "acme", Repo: "widgets", Number: 12}}, nil
	}
	w.gh.setPullRequest(func(string, string, int) (*github.PullRequestState, error) { return dirtyPR(), nil })
	w.gh.Actors = func() (map[string]string, error) { return map[string]string{"alice": "k5s-bot[bot]"}, nil }
}

func conflictEvents(w *wfHarness) []catalog.Envelope {
	var out []catalog.Envelope
	for _, s := range w.orch.Submits() {
		if s.Envelope.Kind == "conflict" {
			out = append(out, s.Envelope)
		}
	}
	return out
}

func TestConflictSweepEmitsOncePerMarkThenEndsWithItsSource(t *testing.T) {
	w := newWorkflowHarness(t, nil)
	w.conflicting()
	w.at(12*time.Minute, func() { w.sources.remove("pr-conflicts") })
	w.run(t, ConflictSweepWorkflow, ConflictSweepInput{Source: "pr-conflicts"})
	require.Len(t, conflictEvents(w), 1)
	require.Equal(t, 3, w.gh.Searches(), "sweeps at 0, 5 and 10 minutes")
}

func TestConflictSweepRetriesAnUndeliveredEventNextSweep(t *testing.T) {
	w := newWorkflowHarness(t, nil)
	w.conflicting()
	w.orch.setSubmit(func(n int, _ catalog.Envelope) (orchestrator.EventSubmitResult, error) {
		if n == 1 {
			return orchestrator.EventSubmitResult{}, errors.New("unreachable")
		}
		return orchestrator.EventSubmitResult{Kind: orchestrator.SubmitIgnored}, nil
	})
	w.at(12*time.Minute, func() { w.sources.remove("pr-conflicts") })
	w.run(t, ConflictSweepWorkflow, ConflictSweepInput{Source: "pr-conflicts"})
	require.Len(t, conflictEvents(w), 2)
}

func TestConflictSweepMarksAnUnknownOutcome(t *testing.T) {
	w := newWorkflowHarness(t, nil)
	w.conflicting()
	w.env.OnActivity(EmitConflictActivity, mock.Anything, mock.Anything, mock.Anything).Return(false, errors.New("worker died")).Once()
	w.at(12*time.Minute, func() { w.sources.remove("pr-conflicts") })
	w.run(t, ConflictSweepWorkflow, ConflictSweepInput{Source: "pr-conflicts"})
	require.Contains(t, w.rec.Logs(), "conflicts pr-conflicts: emitting "+markKey+" ended without an answer (worker died); not emitted again")
	require.Empty(t, conflictEvents(w))
}

func TestConflictSweepKeepsItsMarksWhenAScanFails(t *testing.T) {
	w := newWorkflowHarness(t, nil)
	w.conflicting()
	candidate := ConflictCandidate{Owner: "acme", Repo: "widgets", PR: *dirtyPR(), Assignee: ConflictAssignee{Login: "alice", AccountID: "42"}, MarkKey: markKey}
	w.env.OnActivity(FindConflictsActivity, mock.Anything, mock.Anything, mock.Anything).Return([]ConflictCandidate(nil), nonRetryable("search down")).Once()
	w.env.OnActivity(FindConflictsActivity, mock.Anything, mock.Anything, mock.Anything).Return([]ConflictCandidate{candidate}, nil)
	w.at(7*time.Minute, func() { w.sources.remove("pr-conflicts") })
	w.run(t, ConflictSweepWorkflow, ConflictSweepInput{Source: "pr-conflicts", Marks: map[string]int64{markKey: testStart.UnixMilli()}})
	require.Contains(t, w.rec.Logs(), "conflicts pr-conflicts: scan failed (search down); trying again next sweep")
	require.Empty(t, conflictEvents(w), "the mark survived the failed scan")
}

func TestConflictSweepForgetsMarksAfterTheirTTL(t *testing.T) {
	for _, c := range []struct {
		age  time.Duration
		emit int
	}{{24 * time.Hour, 0}, {ConflictMarkTTL + time.Hour, 1}} {
		w := newWorkflowHarness(t, nil)
		w.conflicting()
		w.at(time.Minute, func() { w.sources.remove("pr-conflicts") })
		w.run(t, ConflictSweepWorkflow, ConflictSweepInput{Source: "pr-conflicts", Marks: map[string]int64{markKey: testStart.Add(-c.age).UnixMilli()}})
		require.Len(t, conflictEvents(w), c.emit, c.age.String())
	}
}

func TestConflictSweepEndsAtOnceForAMissingSource(t *testing.T) {
	w := newWorkflowHarness(t, nil)
	w.run(t, ConflictSweepWorkflow, ConflictSweepInput{Source: "runs"})
	require.Zero(t, w.gh.Searches())
}

// --- Claude credential workflows -----------------------------------------------------

// fakeRenewer is a claudeauth.Renewer with scripted answers.
type fakeRenewer struct {
	mu     sync.Mutex
	renew  func(ctx context.Context, subject string) (claudeauth.RenewResult, error)
	due    func(n int) (claudeauth.SweepListing, error)
	renews []string
	dues   int
}

func (f *fakeRenewer) Renew(ctx context.Context, subject string, margin time.Duration, rejected string) (claudeauth.RenewResult, error) {
	f.mu.Lock()
	entry := fmt.Sprintf("%s %s", subject, margin)
	if rejected != "" {
		entry += " rejected=" + rejected
	}
	f.renews = append(f.renews, entry)
	fn := f.renew
	f.mu.Unlock()
	if fn == nil {
		return claudeauth.RenewResult{Status: claudeauth.StatusNotNeeded}, nil
	}
	return fn(ctx, subject)
}

func (f *fakeRenewer) Due(context.Context, time.Duration) (claudeauth.SweepListing, error) {
	f.mu.Lock()
	f.dues++
	n, fn := f.dues, f.due
	f.mu.Unlock()
	if fn == nil {
		return claudeauth.SweepListing{Kind: claudeauth.SweepListed}, nil
	}
	return fn(n)
}

func (f *fakeRenewer) Renews() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]string{}, f.renews...)
}

func TestClaudeCredentialRefreshAFailedActivityIsAResult(t *testing.T) {
	w := newWorkflowHarness(t, nil)
	w.env.OnActivity(RefreshClaudeCredentialActivity, mock.Anything, mock.Anything).Return(ClaudeCredentialRefreshResult{}, errors.New("worker died")).Once()
	w.run(t, ClaudeCredentialRefreshWorkflow, ClaudeCredentialRefreshInput{Subject: "s", MarginMs: 1000})
	var result ClaudeCredentialRefreshResult
	require.NoError(t, w.env.GetWorkflowResult(&result))
	require.Equal(t, ClaudeCredentialRefreshResult{Status: RefreshFailed, Detail: "worker died"}, result)
}

func TestClaudeCredentialRefreshPassesTheResultThrough(t *testing.T) {
	renewer := &fakeRenewer{renew: func(context.Context, string) (claudeauth.RenewResult, error) {
		yes := true
		return claudeauth.RenewResult{Status: claudeauth.StatusRefreshed, CredentialsJSON: "{secret}", Persisted: &yes, ExpiresAt: "2026-03-02T00:00:00Z"}, nil
	}}
	w := newWorkflowHarness(t, &ClaudeActivities{Renewer: renewer})
	w.run(t, ClaudeCredentialRefreshWorkflow, ClaudeCredentialRefreshInput{Subject: "s", MarginMs: 60_000})
	var result ClaudeCredentialRefreshResult
	require.NoError(t, w.env.GetWorkflowResult(&result))
	// A persisted refresh hands nothing back: the caller reads the store.
	require.Equal(t, ClaudeCredentialRefreshResult{Status: "refreshed", ExpiresAt: "2026-03-02T00:00:00Z"}, result)
	require.Equal(t, []string{"s 1m0s"}, renewer.Renews())
}

func TestClaudeCredentialSweep(t *testing.T) {
	renewer := &fakeRenewer{
		due: func(n int) (claudeauth.SweepListing, error) {
			switch n {
			case 1:
				return claudeauth.SweepListing{Kind: claudeauth.SweepListed, Examined: 5, Due: []string{"a", "b", "c", "d"}, Unrefreshable: 1}, nil
			case 2, 3, 4: // every attempt of the second sweep's listing
				return claudeauth.SweepListing{}, errors.New("apiserver down")
			case 5:
				return claudeauth.SweepListing{Kind: claudeauth.SweepFailed, Detail: "list forbidden"}, nil
			case 6:
				return claudeauth.SweepListing{Kind: claudeauth.SweepListed, Examined: 2}, nil
			}
			return claudeauth.SweepListing{Kind: claudeauth.SweepStop, Reason: "refresh is turned off"}, nil
		},
		renew: func(_ context.Context, subject string) (claudeauth.RenewResult, error) {
			switch subject {
			case "a":
				return claudeauth.RenewResult{Status: claudeauth.StatusRefreshed}, nil
			case "b":
				return claudeauth.RenewResult{Status: claudeauth.StatusNotNeeded}, nil
			case "c":
				return claudeauth.RenewResult{Status: claudeauth.StatusMissing}, nil
			}
			return claudeauth.RenewResult{Status: claudeauth.StatusTransient, Detail: "503"}, nil
		},
	}
	w := newWorkflowHarness(t, &ClaudeActivities{Renewer: renewer, SweepInterval: 10 * time.Minute, SweepMargin: time.Hour})
	w.run(t, ClaudeCredentialSweepWorkflow, ClaudeCredentialSweepInput{IntervalMs: time.Hour.Milliseconds()})
	logs := w.rec.Logs()
	require.Contains(t, logs, "[claude-refresh] sweep: 5 examined, 1 refreshed, 1 already fresh, 0 already refreshing, 2 still due")
	require.Contains(t, logs, "[claude-refresh] sweep could not list stored credentials: apiserver down")
	require.Contains(t, logs, "[claude-refresh] sweep could not list stored credentials: list forbidden")
	require.Contains(t, logs, "[claude-refresh] sweep disabled: refresh is turned off")
	require.Equal(t, 1, strings.Count(logs, "[claude-refresh] sweep: "), "a sweep with nothing due logs nothing")
	require.Equal(t, []string{"a 1h0m0s", "b 1h0m0s", "c 1h0m0s", "d 1h0m0s"}, renewer.Renews())
	// The configured interval, not the starting one, between sweeps: the
	// failed listing kept the last one.
	require.Equal(t, testStart.Add(4*10*time.Minute), w.env.Now().UTC().Truncate(time.Minute))
}

func TestClaudeCredentialSweepContinuesAsNewDaily(t *testing.T) {
	w := newWorkflowHarness(t, &ClaudeActivities{Renewer: &fakeRenewer{}})
	w.env.ExecuteWorkflow(ClaudeCredentialSweepWorkflow, ClaudeCredentialSweepInput{IntervalMs: time.Hour.Milliseconds()})
	var can *workflow.ContinueAsNewError
	require.ErrorAs(t, w.env.GetWorkflowError(), &can)
	require.Equal(t, testStart.Add(24*time.Hour), w.env.Now().UTC().Truncate(time.Second))
}

func TestClaudeActivities(t *testing.T) {
	ctx := context.Background()
	t.Run("without a renewer: refresh is disabled and the sweep stops", func(t *testing.T) {
		a := &ClaudeActivities{}
		r, err := a.RefreshClaudeCredential(ctx, ClaudeCredentialRefreshInput{Subject: "s"})
		require.NoError(t, err)
		require.Equal(t, ClaudeCredentialRefreshResult{Status: "disabled"}, r)
		plan, err := a.ClaudeCredentialsDue(ctx)
		require.NoError(t, err)
		require.Equal(t, ClaudeCredentialSweepPlan{
			SweepListing: claudeauth.SweepListing{Kind: claudeauth.SweepStop, Reason: "Claude auth is not configured on this gateway"},
			IntervalMs:   time.Hour.Milliseconds(), MarginMs: (4 * time.Hour).Milliseconds(),
		}, plan)
	})
	t.Run("seals an unpersisted refresh, under the store's key", func(t *testing.T) {
		key := make([]byte, 32)
		_, _ = rand.Read(key)
		no := false
		a := &ClaudeActivities{Key: key, Renewer: &fakeRenewer{renew: func(context.Context, string) (claudeauth.RenewResult, error) {
			return claudeauth.RenewResult{Status: claudeauth.StatusRefreshed, CredentialsJSON: `{"claudeAiOauth":{"refreshToken":"rt-2"}}`, Persisted: &no}, nil
		}}}
		r, err := a.RefreshClaudeCredential(ctx, ClaudeCredentialRefreshInput{Subject: "s"})
		require.NoError(t, err)
		require.NotContains(t, r.SealedCredentialsJSON, "rt-2")
		plain, err := credstore.DecryptField(key, r.SealedCredentialsJSON)
		require.NoError(t, err)
		require.Equal(t, `{"claudeAiOauth":{"refreshToken":"rt-2"}}`, plain)
	})
	t.Run("a renewer error fails the activity", func(t *testing.T) {
		a := &ClaudeActivities{Renewer: &fakeRenewer{
			renew: func(context.Context, string) (claudeauth.RenewResult, error) {
				return claudeauth.RenewResult{}, errors.New("boom")
			},
			due: func(int) (claudeauth.SweepListing, error) { return claudeauth.SweepListing{}, errors.New("down") },
		}}
		_, err := a.RefreshClaudeCredential(ctx, ClaudeCredentialRefreshInput{Subject: "s"})
		require.Error(t, err)
		_, err = a.ClaudeCredentialsDue(ctx)
		require.Error(t, err)
	})
}
