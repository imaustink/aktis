package runs

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	enumspb "go.temporal.io/api/enums/v1"
	historypb "go.temporal.io/api/history/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/testsuite"
	"google.golang.org/protobuf/encoding/protojson"

	"github.com/aktisai/orchestrator/engines/temporal/internal/catalog"
	"github.com/aktisai/orchestrator/engines/temporal/internal/integrationgw/claudeauth"
	"github.com/aktisai/orchestrator/engines/temporal/internal/integrationgw/github"
	"github.com/aktisai/orchestrator/engines/temporal/internal/integrationgw/orchestrator"
)

// These run against a real Temporal dev server (the `temporal` CLI on PATH,
// else one the SDK downloads), because what they check is the server's:
// workflows signalling each other (a queue handing turns to held events),
// workflow-id conflicts (one sweep, one refresh per subject across
// replicas), memo carried over continue-as-new and listed through
// visibility, and the histories the replay test holds the workflows to.
//
// CAPTURE_INTEGRATION_GATEWAY_HISTORIES=1 rewrites testdata/histories from
// TestCaptureHistories; a comma-separated list of scenario names rewrites
// only those. Only for a NEW history covering a new path -- never to make
// the replay test pass after a change; gate the change with GetVersion
// instead.

var (
	devServerOnce sync.Once
	devServer     *testsuite.DevServer
	devClient     client.Client
	devServerErr  error
)

// TestMain stops the dev server, if a test started one: a running child
// holds the test's output open and `go test` fails waiting for it.
func TestMain(m *testing.M) {
	code := m.Run()
	if devClient != nil {
		devClient.Close()
	}
	if devServer != nil {
		_ = devServer.Stop()
	}
	os.Exit(code)
}

func devServerClient(t *testing.T) client.Client {
	t.Helper()
	if testing.Short() {
		t.Skip("needs a Temporal dev server")
	}
	devServerOnce.Do(func() {
		opts := testsuite.DevServerOptions{LogLevel: "error", ClientOptions: &client.Options{Logger: quietLogger}}
		if path, err := exec.LookPath("temporal"); err == nil {
			opts.ExistingPath = path
		}
		devServer, devServerErr = testsuite.StartDevServer(context.Background(), opts)
		if devServerErr == nil {
			devClient, devServerErr = client.Dial(client.Options{HostPort: devServer.FrontendHostPort(), Logger: quietLogger})
		}
	})
	require.NoError(t, devServerErr, "start a Temporal dev server")
	return devClient
}

func uniqueQueue() string { return fmt.Sprintf("integration-gateway-test-%d", time.Now().UnixNano()) }

// fastSettings are run settings that make a held event's checks, retries
// and grace periods take milliseconds.
func fastSettings() RunSettings {
	return RunSettings{
		HeldEventCheckMs: 100, TurnTimeoutMs: 30_000, LinkWaitTimeoutMs: 30_000,
		PublishRetryMs: 50, PublishRetryWindowMs: 3_000, QueueClaimGraceMs: 1_000,
		ChecksPollMs: 100, ChecksGraceMs: 300,
	}
}

// live is the gateway's run side on a real worker: RunEffects over the
// fakes, TemporalRuns, and NewWorker.
type live struct {
	*effectsHarness
	c       client.Client
	queue   string
	runs    *TemporalRuns
	effects *RunEffects
}

// startLive starts a worker on queue. setup runs first, so what it sets on
// the fakes happens before any activity reads it.
func startLive(t *testing.T, c client.Client, queue string, settings RunSettings, claude *ClaudeActivities, setup func(l *live)) *live {
	t.Helper()
	h, _ := newEffectsHarness()
	t.Cleanup(h.reply.Close)
	l := &live{effectsHarness: h, c: c, queue: queue}
	l.runs = &TemporalRuns{Client: c, TaskQueue: queue, Settings: settings, Logf: func(f string, a ...any) { h.rec.logf(fmt.Sprintf(f, a...)) }}
	if setup != nil {
		setup(l)
	}
	o := h.opts
	o.Runs = l.runs
	o.ClaudeAuthStore = h.claude
	l.effects = NewRunEffects(o)
	w := NewWorker(c, queue, &Activities{Effects: l.effects, Queues: l.runs, Logf: h.rec.logf}, claude)
	require.NoError(t, w.Start())
	t.Cleanup(w.Stop)
	return l
}

// deliver relays a webhook the way the server does, and starts its run.
func (l *live) deliver(t *testing.T, id string) {
	t.Helper()
	ctx := context.Background()
	out, err := l.effects.RelayEvent(ctx, webhookEnvelope(id), &orchestrator.SenderClaims{Login: "alice"}, StartSpan("webhook", "", 0, nil), nil)
	require.NoError(t, err)
	require.Equal(t, RelayAccepted, out.Relay)
	require.NoError(t, out.After(ctx))
}

func (l *live) logged(s string) func() bool {
	return func() bool { return strings.Contains(l.rec.Logs(), s) }
}

func eventually(t *testing.T, cond func() bool, msg string) {
	t.Helper()
	require.Eventually(t, cond, 20*time.Second, 20*time.Millisecond, msg)
}

func status(t *testing.T, c client.Client, id string) enumspb.WorkflowExecutionStatus {
	t.Helper()
	desc, err := c.DescribeWorkflowExecution(context.Background(), id, "")
	if err != nil {
		return enumspb.WORKFLOW_EXECUTION_STATUS_UNSPECIFIED
	}
	return desc.WorkflowExecutionInfo.Status
}

func runID(t *testing.T, c client.Client, id string) string {
	t.Helper()
	desc, err := c.DescribeWorkflowExecution(context.Background(), id, "")
	require.NoError(t, err)
	return desc.WorkflowExecutionInfo.Execution.RunId
}

var coordinateTrigger = orchestrator.AcceptedTrigger{
	Name:      "factory-coordinate",
	SessionID: "factory-coordinate:acme/widgets#7",
	Reply:     &catalog.RenderedReply{GitHub: &catalog.RenderedGitHubReply{Repository: "acme/widgets", IssueNumber: 7}},
	Params:    map[string]string{"repository": "acme/widgets", "number": "7"},
}

// eventScript answers webhooks with `webhook` (ids inv-w-N) and run events
// with run(n) for the nth run event.
func eventScript(webhook orchestrator.AcceptedTrigger, run func(n int, e catalog.Envelope) (orchestrator.EventSubmitResult, error)) func(int, catalog.Envelope) (orchestrator.EventSubmitResult, error) {
	var webhooks, runs atomic.Int32
	return func(_ int, e catalog.Envelope) (orchestrator.EventSubmitResult, error) {
		if e.Kind == "run" {
			return run(int(runs.Add(1)), e)
		}
		t := webhook
		return orchestrator.EventSubmitResult{Kind: orchestrator.SubmitAccepted, ID: fmt.Sprintf("inv-w-%d", webhooks.Add(1)), Trigger: &t}, nil
	}
}

func ignored() (orchestrator.EventSubmitResult, error) {
	return orchestrator.EventSubmitResult{Kind: orchestrator.SubmitIgnored}, nil
}

func acceptedAs(id string, t orchestrator.AcceptedTrigger) (orchestrator.EventSubmitResult, error) {
	return orchestrator.EventSubmitResult{Kind: orchestrator.SubmitAccepted, ID: id, Trigger: &t}, nil
}

// gatedPolls blocks the polls of the invocations in gates until their
// channel closes.
func gatedPolls(gates map[string]chan struct{}) func(ctx context.Context, id string, _ orchestrator.PollHooks) orchestrator.InvokeResult {
	return func(ctx context.Context, id string, _ orchestrator.PollHooks) orchestrator.InvokeResult {
		if gate, ok := gates[id]; ok {
			select {
			case <-gate:
			case <-ctx.Done():
			}
		}
		return orchestrator.InvokeResult{Status: orchestrator.StatusSucceeded, Result: "done"}
	}
}

// --- a run, end to end --------------------------------------------------------

func TestLiveEventRunEndToEnd(t *testing.T) {
	c := devServerClient(t)
	l := startLive(t, c, uniqueQueue(), fastSettings(), nil, func(l *live) {
		l.orch.Submit = eventScript(triageTrigger, func(int, catalog.Envelope) (orchestrator.EventSubmitResult, error) { return ignored() })
	})
	l.deliver(t, "delivery-123")
	eventually(t, func() bool { return len(l.orch.RunEvents()) == 1 }, "the completion is published")
	require.Equal(t, []string{"poll", "removeLabel"}, l.rec.Order()[:2])
	require.Equal(t, "github-issue-triage", runEventBody(t, l.orch.RunEvents()[0])["trigger"])
	eventually(t, func() bool {
		return status(t, c, EventRunID(l.queue, "inv-w-1")) == enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED
	}, "the run's workflow completes")
}

func TestLiveStartEventRunWhileItRunsIsANoOp(t *testing.T) {
	c := devServerClient(t)
	gate := make(chan struct{})
	l := startLive(t, c, uniqueQueue(), fastSettings(), nil, func(l *live) {
		l.orch.PollFn = gatedPolls(map[string]chan struct{}{"inv-1": gate})
	})
	ctx := context.Background()
	in := runInput(orchestrator.AcceptedTrigger{Name: "t", SessionID: "s"})
	require.NoError(t, l.runs.StartEventRun(ctx, in))
	first := runID(t, c, EventRunID(l.queue, "inv-1"))
	require.NoError(t, l.runs.StartEventRun(ctx, in))
	require.Equal(t, first, runID(t, c, EventRunID(l.queue, "inv-1")))
	close(gate)
	eventually(t, func() bool {
		return status(t, c, EventRunID(l.queue, "inv-1")) == enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED
	}, "it completes")
	require.Equal(t, []string{"inv-1"}, l.orch.Polls())
}

// --- serialize queues (docs/adr/0055 §2) ---------------------------------------

const coordQueue = "coord:acme/widgets"

// deliverTwoInOneQueue delivers two INTAKE webhooks, the second once the
// first's held event holds the queue.
func deliverTwoInOneQueue(t *testing.T, l *live) {
	t.Helper()
	l.deliver(t, "d-1")
	eventually(t, func() bool {
		return status(t, l.c, RunQueueID(l.queue, coordQueue)) == enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING
	}, "the first held event joined the queue")
	l.deliver(t, "d-2")
}

func TestLiveSerializeWaitsForTheRunTheFirstStarted(t *testing.T) {
	c := devServerClient(t)
	gate := make(chan struct{})
	l := startLive(t, c, uniqueQueue(), fastSettings(), nil, func(l *live) {
		l.orch.Submit = eventScript(intakeTrigger, func(n int, _ catalog.Envelope) (orchestrator.EventSubmitResult, error) {
			return acceptedAs(fmt.Sprintf("inv-r-%d", n), coordinateTrigger)
		})
		l.orch.PollFn = gatedPolls(map[string]chan struct{}{"inv-r-1": gate})
	})
	deliverTwoInOneQueue(t, l)
	eventually(t, func() bool { return len(l.orch.RunEvents()) == 1 }, "the first completion goes out")
	time.Sleep(1500 * time.Millisecond)
	require.Len(t, l.orch.RunEvents(), 1, "the second waits while the run the first started is running")
	close(gate)
	eventually(t, func() bool { return len(l.orch.RunEvents()) == 2 }, "then it has its turn")
	require.NotContains(t, l.rec.Logs(), "passing it over")
}

func TestLiveSerializeFreesTheQueueWhenNotAccepted(t *testing.T) {
	c := devServerClient(t)
	l := startLive(t, c, uniqueQueue(), fastSettings(), nil, func(l *live) {
		l.orch.Submit = eventScript(intakeTrigger, func(int, catalog.Envelope) (orchestrator.EventSubmitResult, error) { return ignored() })
	})
	deliverTwoInOneQueue(t, l)
	eventually(t, func() bool { return len(l.orch.RunEvents()) == 2 }, "both go out, one after the other")
}

func TestLiveHandoffNobodyClaimsMovesOnWithinTheGrace(t *testing.T) {
	c := devServerClient(t)
	l := startLive(t, c, uniqueQueue(), fastSettings(), nil, func(l *live) {
		l.orch.Submit = eventScript(intakeTrigger, func(n int, _ catalog.Envelope) (orchestrator.EventSubmitResult, error) {
			if n == 1 {
				panic("the worker died mid-publish")
			}
			return ignored()
		})
	})
	deliverTwoInOneQueue(t, l)
	eventually(t, func() bool { return len(l.orch.RunEvents()) == 2 }, "the queue moved on")
	require.Contains(t, l.rec.Logs(), "publish attempt 1 ended without an answer")
	require.Contains(t, l.rec.Logs(), "no run claimed the queue within 1000ms; passing it over")
}

func TestLiveHandoffClaimedKeepsTheQueueAndNeverPublishesTwice(t *testing.T) {
	c := devServerClient(t)
	gate := make(chan struct{})
	var l *live
	l = startLive(t, c, uniqueQueue(), fastSettings(), nil, func(lv *live) {
		lv.orch.Submit = eventScript(intakeTrigger, func(n int, e catalog.Envelope) (orchestrator.EventSubmitResult, error) {
			if n == 1 {
				// The orchestrator accepted it and its run started; then the
				// publish died before it could answer.
				hold := &QueueHold{Queue: coordQueue, Holder: HeldRunEventID(lv.queue, "inv-w-1")}
				if err := lv.runs.StartEventRun(context.Background(), EventRunInput{
					InvocationID: "inv-r-1", Envelope: e, Sender: &orchestrator.SenderClaims{Login: "alice"}, Trigger: coordinateTrigger, HoldsQueue: hold,
				}); err != nil {
					return orchestrator.EventSubmitResult{}, err
				}
				panic("the worker died after /invoke accepted")
			}
			return ignored()
		})
		lv.orch.PollFn = gatedPolls(map[string]chan struct{}{"inv-r-1": gate})
	})
	deliverTwoInOneQueue(t, l)
	eventually(t, l.logged("publish attempt 1 ended without an answer"), "the publish ends without an answer")
	time.Sleep(2 * time.Second)
	require.Len(t, l.orch.RunEvents(), 1, "the run that started claimed the queue past the grace")
	close(gate)
	eventually(t, func() bool { return len(l.orch.RunEvents()) == 2 }, "released when its run finished")
	require.NotContains(t, l.rec.Logs(), "passing it over")
	time.Sleep(300 * time.Millisecond)
	require.Len(t, l.orch.RunEvents(), 2, "the first completion was never published again")
}

// --- waitUntilClosed (docs/adr/0055 §2) ------------------------------------------

func TestLiveWaitUntilClosedListsTheHoldAcrossContinueAsNew(t *testing.T) {
	c := devServerClient(t)
	settings := fastSettings()
	settings.HeldEventCheckMs = 20
	iterationsPerRun = 5
	t.Cleanup(func() { iterationsPerRun = 200 })
	l := startLive(t, c, uniqueQueue(), settings, nil, func(l *live) {
		l.orch.Submit = eventScript(parkTrigger, func(int, catalog.Envelope) (orchestrator.EventSubmitResult, error) { return ignored() })
	})
	ctx := context.Background()
	l.deliver(t, "d-1")
	id := HeldRunEventID(l.queue, "inv-w-1")
	want := []HeldMemo{{ParkedOn: "acme/widgets#7", WaitFor: "acme/widgets#5"}}
	eventually(t, func() bool { held, _ := l.runs.ListHeld(ctx); return len(held) == 1 }, "the hold is listed")
	first := runID(t, c, id)
	eventually(t, func() bool { return runID(t, c, id) != first }, "it continued as new")
	eventually(t, func() bool {
		held, _ := l.runs.ListHeld(ctx)
		return len(held) == 1 && held[0] == want[0] && runID(t, c, id) != first
	}, "its memo carried over")
	require.Empty(t, l.orch.RunEvents())

	l.gh.issueClosed(5)
	eventually(t, func() bool { return len(l.orch.RunEvents()) == 1 }, "published once the issue closes")
	eventually(t, func() bool { held, _ := l.runs.ListHeld(ctx); return len(held) == 0 }, "and no longer listed")
}

func TestLiveRefusesAWaitCycle(t *testing.T) {
	c := devServerClient(t)
	l := startLive(t, c, uniqueQueue(), fastSettings(), nil, func(l *live) {
		l.orch.Submit = eventScript(parkTrigger, func(int, catalog.Envelope) (orchestrator.EventSubmitResult, error) { return ignored() })
	})
	ctx := context.Background()
	// #5 waits on #9, #9 on #7: #7 waiting on #5 would close the loop.
	hold := func(parked, waitFor int) HeldRunEventInput {
		return HeldRunEventInput{HoldPlan: HoldPlan{WaitFor: &IssueRef{"acme", "widgets", waitFor}, ParkedOn: &IssueRef{"acme", "widgets", parked}}, Completed: completedRun(parkTrigger)}
	}
	require.NoError(t, l.runs.StartHeld(ctx, "x", hold(5, 9)))
	require.NoError(t, l.runs.StartHeld(ctx, "y", hold(9, 7)))
	require.NoError(t, l.runs.StartHeld(ctx, "y", hold(9, 7)), "starting it twice is a no-op")
	eventually(t, func() bool { held, _ := l.runs.ListHeld(ctx); return len(held) == 2 }, "both holds are listed")
	l.deliver(t, "d-1")
	eventually(t, func() bool { return len(l.orch.RunEvents()) == 1 }, "published at once")
	require.Contains(t, l.rec.Logs(), "acme/widgets#5 is already waiting on acme/widgets#7; that would be a cycle")
}

// --- the conflict sweep (docs/adr/0055 §1) -----------------------------------------

func TestLiveConflictSweepOnePerSourceUntilItIsGone(t *testing.T) {
	c := devServerClient(t)
	l := startLive(t, c, uniqueQueue(), fastSettings(), nil, func(l *live) {
		l.sources.interval = 100 * time.Millisecond
		l.gh.Search = func() ([]github.PullRequestRef, error) {
			return []github.PullRequestRef{{Owner: "acme", Repo: "widgets", Number: 12}}, nil
		}
		l.gh.PullRequest = func(string, string, int) (*github.PullRequestState, error) { return dirtyPR(), nil }
		l.gh.Actors = func() (map[string]string, error) { return map[string]string{"alice": "k5s-bot[bot]"}, nil }
	})
	ctx := context.Background()
	var wg sync.WaitGroup
	for range 3 {
		wg.Add(1)
		go func() { defer wg.Done(); l.runs.EnsureConflictSweeps(ctx, []string{"pr-conflicts"}) }()
	}
	wg.Wait()
	id := ConflictSweepID(l.queue, "pr-conflicts")
	first := runID(t, c, id)
	eventually(t, func() bool { return l.gh.Searches() >= 3 }, "it sweeps")
	l.runs.EnsureConflictSweeps(ctx, []string{"pr-conflicts"})
	require.Equal(t, first, runID(t, c, id), "however often it is ensured")
	events := 0
	for _, s := range l.orch.Submits() {
		if s.Envelope.Kind == "conflict" {
			events++
		}
	}
	require.Equal(t, 1, events, "one conflict event per PR and base commit")

	l.sources.remove("pr-conflicts")
	eventually(t, func() bool { return status(t, c, id) == enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED }, "it ends with its source")
}

// --- Claude credentials on Temporal --------------------------------------------------

func newKey(t *testing.T) []byte {
	t.Helper()
	key := make([]byte, 32)
	_, err := rand.Read(key)
	require.NoError(t, err)
	return key
}

// payloads is every payload's data in a workflow's latest history, as text.
func payloads(t *testing.T, c client.Client, id string) string {
	t.Helper()
	iter := c.GetWorkflowHistory(context.Background(), id, "", false, enumspb.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
	var b strings.Builder
	for iter.HasNext() {
		e, err := iter.Next()
		require.NoError(t, err)
		for _, p := range e.GetActivityTaskCompletedEventAttributes().GetResult().GetPayloads() {
			b.Write(p.GetData())
		}
		for _, p := range e.GetWorkflowExecutionCompletedEventAttributes().GetResult().GetPayloads() {
			b.Write(p.GetData())
		}
		for _, p := range e.GetActivityTaskScheduledEventAttributes().GetInput().GetPayloads() {
			b.Write(p.GetData())
		}
	}
	return b.String()
}

func TestLiveClaudeRefreshOneRefreshForEveryReplica(t *testing.T) {
	c := devServerClient(t)
	key := newKey(t)
	gate := make(chan struct{})
	yes := true
	renewer := &fakeRenewer{renew: func(ctx context.Context, subject string) (claudeauth.RenewResult, error) {
		select {
		case <-gate:
		case <-ctx.Done():
		}
		return claudeauth.RenewResult{Status: claudeauth.StatusRefreshed, CredentialsJSON: `{"refreshToken":"rt-2"}`, Persisted: &yes}, nil
	}}
	queue := uniqueQueue()
	startLive(t, c, queue, fastSettings(), &ClaudeActivities{Renewer: renewer, Key: key}, nil)
	replica := func() *TemporalClaudeCredentials {
		return &TemporalClaudeCredentials{Client: c, TaskQueue: queue, Key: key, Wait: 10 * time.Second, Logf: t.Logf}
	}

	ctx := context.Background()
	results := make(chan error, 2)
	for _, r := range []*TemporalClaudeCredentials{replica(), replica()} {
		go func() {
			blob, err := r.Refresh(ctx, "github:alice", time.Hour, "")
			if err == nil && blob != "" {
				err = fmt.Errorf("a persisted refresh hands back %q", blob)
			}
			results <- err
		}()
	}
	eventually(t, func() bool { return len(renewer.Renews()) == 1 }, "one refresh started")
	time.Sleep(300 * time.Millisecond)
	close(gate)
	require.NoError(t, <-results)
	require.NoError(t, <-results)
	require.Equal(t, []string{"github:alice 1h0m0s"}, renewer.Renews(), "two replicas spent ONE refresh token")
	require.NotContains(t, payloads(t, c, ClaudeCredentialRefreshID(queue, "github:alice")), "rt-2", "a persisted refresh's tokens are not in history at all")

	// A later refresh is a fresh run.
	_, err := replica().Refresh(ctx, "github:alice", time.Hour, "")
	require.NoError(t, err)
	require.Len(t, renewer.Renews(), 2)
}

// A forced caller that attaches to an unforced refresh already running never
// had its refused token checked: once that run is over it starts its own.
func TestLiveClaudeRefreshForcedCallerRetriesAfterAnUnforcedRun(t *testing.T) {
	c := devServerClient(t)
	key := newKey(t)
	gate := make(chan struct{})
	renewer := &fakeRenewer{renew: func(ctx context.Context, subject string) (claudeauth.RenewResult, error) {
		select {
		case <-gate:
		case <-ctx.Done():
		}
		return claudeauth.RenewResult{Status: claudeauth.StatusNotNeeded}, nil
	}}
	queue := uniqueQueue()
	startLive(t, c, queue, fastSettings(), &ClaudeActivities{Renewer: renewer, Key: key}, nil)
	creds := &TemporalClaudeCredentials{Client: c, TaskQueue: queue, Key: key, Wait: 10 * time.Second, Logf: t.Logf}

	ctx := context.Background()
	unforced, forced := make(chan error, 1), make(chan error, 1)
	go func() { _, err := creds.Refresh(ctx, "github:alice", time.Hour, ""); unforced <- err }()
	eventually(t, func() bool { return len(renewer.Renews()) == 1 }, "the unforced refresh started")
	go func() { _, err := creds.Refresh(ctx, "github:alice", time.Hour, "fp-old"); forced <- err }()
	time.Sleep(300 * time.Millisecond)
	require.Len(t, renewer.Renews(), 1, "the forced caller attached to the running refresh")
	close(gate)
	require.NoError(t, <-unforced)
	require.NoError(t, <-forced)
	require.Equal(t, []string{"github:alice 1h0m0s", "github:alice 1h0m0s rejected=fp-old"}, renewer.Renews())

	// A forced run that checked the caller's own token is not repeated.
	_, err := creds.Refresh(ctx, "github:alice", time.Hour, "fp-old")
	require.NoError(t, err)
	require.Len(t, renewer.Renews(), 3)
}

func TestLiveClaudeRefreshHandsOverAnUnpersistedBlobSealed(t *testing.T) {
	c := devServerClient(t)
	key := newKey(t)
	no := false
	blob := `{"claudeAiOauth":{"accessToken":"at-2","refreshToken":"rt-2"}}`
	renewer := &fakeRenewer{renew: func(context.Context, string) (claudeauth.RenewResult, error) {
		return claudeauth.RenewResult{Status: claudeauth.StatusRefreshed, CredentialsJSON: blob, Persisted: &no}, nil
	}}
	queue := uniqueQueue()
	startLive(t, c, queue, fastSettings(), &ClaudeActivities{Renewer: renewer, Key: key}, nil)
	creds := &TemporalClaudeCredentials{Client: c, TaskQueue: queue, Key: key, Logf: t.Logf}
	got, err := creds.Refresh(context.Background(), "github:alice", time.Hour, "")
	require.NoError(t, err)
	require.Equal(t, blob, got)
	history := payloads(t, c, ClaudeCredentialRefreshID(queue, "github:alice"))
	require.NotContains(t, history, "rt-2", "never in the clear in history")
	require.NotContains(t, history, "at-2")
}

func TestLiveClaudeRefreshFailures(t *testing.T) {
	c := devServerClient(t)
	key := newKey(t)
	renewer := &fakeRenewer{renew: func(ctx context.Context, subject string) (claudeauth.RenewResult, error) {
		if subject == "slow" {
			select {
			case <-time.After(3 * time.Second):
			case <-ctx.Done():
			}
			return claudeauth.RenewResult{Status: claudeauth.StatusNotNeeded}, nil
		}
		return claudeauth.RenewResult{}, errors.New("store unreachable")
	}}
	queue := uniqueQueue()
	startLive(t, c, queue, fastSettings(), &ClaudeActivities{Renewer: renewer, Key: key}, nil)
	creds := &TemporalClaudeCredentials{Client: c, TaskQueue: queue, Key: key, Wait: 300 * time.Millisecond, Logf: t.Logf}
	_, err := creds.Refresh(context.Background(), "slow", time.Hour, "")
	require.EqualError(t, err, "the refresh did not finish within 300ms", "the stored credential is served instead")
	creds.Wait = 10 * time.Second
	_, err = creds.Refresh(context.Background(), "broken", time.Hour, "")
	require.EqualError(t, err, "the refresh failed: store unreachable")
}

func TestLiveClaudeSweepOnceForEveryReplicaThenStandsDown(t *testing.T) {
	c := devServerClient(t)
	renewer := &fakeRenewer{due: func(n int) (claudeauth.SweepListing, error) {
		if n <= 2 {
			return claudeauth.SweepListing{Kind: claudeauth.SweepListed, Examined: 1, Due: []string{"github:alice"}}, nil
		}
		return claudeauth.SweepListing{Kind: claudeauth.SweepStop, Reason: "the store cannot enumerate"}, nil
	}, renew: func(context.Context, string) (claudeauth.RenewResult, error) {
		return claudeauth.RenewResult{Status: claudeauth.StatusRefreshed}, nil
	}}
	queue := uniqueQueue()
	l := startLive(t, c, queue, fastSettings(), &ClaudeActivities{Renewer: renewer, SweepInterval: 200 * time.Millisecond, SweepMargin: time.Hour}, nil)
	ctx := context.Background()
	var wg sync.WaitGroup
	for range 3 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			(&TemporalClaudeCredentials{Client: c, TaskQueue: queue, Logf: t.Logf}).EnsureSweep(ctx, time.Hour)
		}()
	}
	wg.Wait()
	id := ClaudeCredentialSweepID(queue)
	eventually(t, func() bool { return status(t, c, id) == enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED }, "it stands down")
	require.Equal(t, []string{"github:alice 1h0m0s", "github:alice 1h0m0s"}, renewer.Renews(), "one sweep: two listings, one refresh each")
	require.Contains(t, l.rec.Logs(), "[claude-refresh] sweep: 1 examined, 1 refreshed, 0 already fresh, 0 already refreshing, 0 still due")
	require.Contains(t, l.rec.Logs(), "[claude-refresh] sweep disabled: the store cannot enumerate")
}

// --- captured histories (replay_test.go) ----------------------------------------------

// captures reports whether CAPTURE_INTEGRATION_GATEWAY_HISTORIES asks for a
// scenario.
func captures(name string) bool {
	want := os.Getenv("CAPTURE_INTEGRATION_GATEWAY_HISTORIES")
	if want == "1" {
		return true
	}
	for _, w := range strings.Split(want, ",") {
		if strings.TrimSpace(w) == name {
			return true
		}
	}
	return false
}

func writeHistory(t *testing.T, c client.Client, id, name string) {
	t.Helper()
	iter := c.GetWorkflowHistory(context.Background(), id, "", false, enumspb.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
	history := &historypb.History{}
	for iter.HasNext() {
		event, err := iter.Next()
		require.NoError(t, err)
		history.Events = append(history.Events, event)
	}
	raw, err := protojson.MarshalOptions{Indent: " "}.Marshal(history)
	require.NoError(t, err)
	require.NoError(t, os.MkdirAll(filepath.Join("testdata", "histories"), 0o755))
	require.NoError(t, os.WriteFile(filepath.Join("testdata", "histories", name), append(raw, '\n'), 0o644))
}

// TestCaptureHistories records one history per workflow type, each down the
// paths a long-lived execution takes, on the production task queue.
func TestCaptureHistories(t *testing.T) {
	if os.Getenv("CAPTURE_INTEGRATION_GATEWAY_HISTORIES") == "" {
		t.Skip("set CAPTURE_INTEGRATION_GATEWAY_HISTORIES=1 to re-record testdata/histories")
	}
	c := devServerClient(t)
	ctx := context.Background()
	const q = DefaultTaskQueue

	t.Run("serialize", func(t *testing.T) {
		if !captures("serialize") {
			t.Skip()
		}
		// Two queue turns: a release (the first publish was not accepted),
		// then a handoff that a started run claims.
		var l *live
		l = startLive(t, c, q, fastSettings(), nil, func(lv *live) {
			lv.orch.Submit = eventScript(intakeTrigger, func(n int, e catalog.Envelope) (orchestrator.EventSubmitResult, error) {
				if n == 1 {
					return ignored()
				}
				hold := &QueueHold{Queue: coordQueue, Holder: HeldRunEventID(q, "inv-w-2")}
				if err := lv.runs.StartEventRun(ctx, EventRunInput{InvocationID: "inv-r-2", Envelope: e, Sender: &orchestrator.SenderClaims{Login: "alice"}, Trigger: coordinateTrigger, HoldsQueue: hold}); err != nil {
					return orchestrator.EventSubmitResult{}, err
				}
				panic("the worker died after /invoke accepted")
			})
		})
		deliverTwoInOneQueue(t, l)
		eventually(t, func() bool {
			return status(t, c, EventRunID(q, "inv-r-2")) == enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED &&
				status(t, c, HeldRunEventID(q, "inv-w-2")) == enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED
		}, "both turns are over")
		time.Sleep(500 * time.Millisecond)
		writeHistory(t, c, RunQueueID(q, coordQueue), "run-queue-two-turns.json")
		writeHistory(t, c, HeldRunEventID(q, "inv-w-2"), "held-run-event-serialize-handoff.json")
		writeHistory(t, c, EventRunID(q, "inv-r-2"), "event-run-claims-queue.json")
		require.NoError(t, c.TerminateWorkflow(ctx, RunQueueID(q, coordQueue), "", "captured"))
	})

	t.Run("wait-until-closed", func(t *testing.T) {
		if !captures("wait-until-closed") {
			t.Skip()
		}
		// An identity-link resume, a retried label removal, a held publish
		// that fails once.
		l := startLive(t, c, q, fastSettings(), nil, func(l *live) {
			l.claude.record = &claudeauth.Record{Kind: claudeauth.KindSetupToken, Token: "t"}
			park := parkTrigger
			park.Reply = &catalog.RenderedReply{GitHub: &catalog.RenderedGitHubReply{Repository: "acme/widgets", IssueNumber: 7, Ack: "On it.", RemoveLabel: "ai-park", Result: true}}
			l.orch.Submit = eventScript(park, func(n int, _ catalog.Envelope) (orchestrator.EventSubmitResult, error) {
				if n == 1 {
					return orchestrator.EventSubmitResult{}, errors.New("orchestrator down")
				}
				return ignored()
			})
			l.orch.PollFn = func(_ context.Context, id string, _ orchestrator.PollHooks) orchestrator.InvokeResult {
				if id == "inv-w-1" {
					return linkPending(id)
				}
				return orchestrator.InvokeResult{Status: orchestrator.StatusSucceeded, Result: "Parked."}
			}
			l.gh.RemoveErr = func(n int) error {
				if n == 1 {
					return errors.New("502")
				}
				return nil
			}
		})
		l.deliver(t, "d-1")
		held := HeldRunEventID(q, "inv-w-1")
		eventually(t, func() bool { return status(t, c, held) == enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING }, "held")
		time.Sleep(500 * time.Millisecond)
		l.gh.issueClosed(5)
		eventually(t, func() bool { return status(t, c, held) == enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED }, "published")
		require.Len(t, l.orch.RunEvents(), 2)
		writeHistory(t, c, EventRunID(q, "inv-w-1"), "event-run-identity-link-then-hold.json")
		writeHistory(t, c, held, "held-run-event-wait-until-closed.json")
	})

	t.Run("wait-for-checks", func(t *testing.T) {
		if !captures("wait-for-checks") {
			t.Skip()
		}
		// A pending read, a failed read, a push, then passing checks.
		var reads atomic.Int32
		l := startLive(t, c, q, fastSettings(), nil, func(l *live) {
			l.gh.PullRequest = func(string, string, int) (*github.PullRequestState, error) {
				switch n := reads.Add(1); {
				case n == 1:
					return openPR(shaA), nil
				case n == 2:
					return nil, errors.New("GitHub GET failed: 502")
				default:
					return openPR(shaB), nil
				}
			}
			var checks atomic.Int32
			l.gh.Checks = func(sha string) (github.CommitChecks, error) {
				if sha == shaA || checks.Add(1) == 1 {
					return github.CommitChecks{CheckRuns: []github.CheckRunInfo{run("build", "in_progress", "")}}, nil
				}
				return github.CommitChecks{CheckRuns: []github.CheckRunInfo{run("build", "completed", "success")}}, nil
			}
		})
		in := checksInput(time.Hour)
		require.NoError(t, l.runs.StartHeld(ctx, "checks-1", in))
		id := HeldRunEventID(q, "checks-1")
		eventually(t, func() bool { return status(t, c, id) == enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED }, "published")
		require.Equal(t, "passing", publishedChecks(t, &wfHarness{effectsHarness: l.effectsHarness})["state"])
		writeHistory(t, c, id, "held-run-event-wait-for-checks.json")
	})

	t.Run("conflict-sweep", func(t *testing.T) {
		if !captures("conflict-sweep") {
			t.Skip()
		}
		// Emits once per mark across sweeps, then ends with its source.
		l := startLive(t, c, q, fastSettings(), nil, func(l *live) {
			l.sources.interval = 100 * time.Millisecond
			l.gh.Search = func() ([]github.PullRequestRef, error) {
				return []github.PullRequestRef{{Owner: "acme", Repo: "widgets", Number: 12}}, nil
			}
			l.gh.PullRequest = func(string, string, int) (*github.PullRequestState, error) { return dirtyPR(), nil }
			l.gh.Actors = func() (map[string]string, error) { return map[string]string{"alice": "k5s-bot[bot]"}, nil }
		})
		l.runs.EnsureConflictSweeps(ctx, []string{"pr-conflicts"})
		eventually(t, func() bool { return l.gh.Searches() >= 3 }, "three sweeps")
		l.sources.remove("pr-conflicts")
		id := ConflictSweepID(q, "pr-conflicts")
		eventually(t, func() bool { return status(t, c, id) == enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED }, "ended")
		writeHistory(t, c, id, "conflict-sweep.json")
	})

	t.Run("claude-credential-sweep", func(t *testing.T) {
		if !captures("claude-credential-sweep") {
			t.Skip()
		}
		// A child refresh, a subject already refreshing, a failed listing,
		// then a stop.
		gate := make(chan struct{})
		renewer := &fakeRenewer{
			due: func(n int) (claudeauth.SweepListing, error) {
				switch n {
				case 1:
					return claudeauth.SweepListing{Kind: claudeauth.SweepListed, Examined: 2, Due: []string{"github:alice", "github:bob"}}, nil
				case 2:
					return claudeauth.SweepListing{Kind: claudeauth.SweepFailed, Detail: "list forbidden"}, nil
				}
				return claudeauth.SweepListing{Kind: claudeauth.SweepStop, Reason: "refresh is turned off"}, nil
			},
			renew: func(ctx context.Context, subject string) (claudeauth.RenewResult, error) {
				if subject == "github:bob" {
					select {
					case <-gate:
					case <-ctx.Done():
					}
				}
				return claudeauth.RenewResult{Status: claudeauth.StatusRefreshed}, nil
			},
		}
		l := startLive(t, c, q, fastSettings(), &ClaudeActivities{Renewer: renewer, SweepInterval: 100 * time.Millisecond, SweepMargin: time.Hour}, nil)
		creds := &TemporalClaudeCredentials{Client: c, TaskQueue: q, Wait: 20 * time.Second, Logf: t.Logf}
		// bob's refresh is already running when the sweep reaches him.
		bob := make(chan error, 1)
		go func() { _, err := creds.Refresh(ctx, "github:bob", time.Hour, ""); bob <- err }()
		eventually(t, func() bool { return len(renewer.Renews()) == 1 }, "bob's refresh is running")
		creds.EnsureSweep(ctx, 100*time.Millisecond)
		id := ClaudeCredentialSweepID(q)
		eventually(t, func() bool { return status(t, c, id) == enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED }, "it stands down")
		close(gate)
		require.NoError(t, <-bob)
		require.Contains(t, l.rec.Logs(), "[claude-refresh] sweep: 2 examined, 1 refreshed, 0 already fresh, 1 already refreshing, 0 still due")
		writeHistory(t, c, id, "claude-credential-sweep.json")
	})

	t.Run("claude-credential-refresh", func(t *testing.T) {
		if !captures("claude-credential-refresh") {
			t.Skip()
		}
		// An activity that fails is a result, not a retry.
		renewer := &fakeRenewer{renew: func(context.Context, string) (claudeauth.RenewResult, error) {
			return claudeauth.RenewResult{}, errors.New("store unreachable")
		}}
		startLive(t, c, q, fastSettings(), &ClaudeActivities{Renewer: renewer}, nil)
		creds := &TemporalClaudeCredentials{Client: c, TaskQueue: q, Logf: t.Logf}
		_, err := creds.Refresh(ctx, "github:carol", time.Hour, "")
		require.EqualError(t, err, "the refresh failed: store unreachable")
		writeHistory(t, c, ClaudeCredentialRefreshID(q, "github:carol"), "claude-credential-refresh-failed.json")
	})
}
