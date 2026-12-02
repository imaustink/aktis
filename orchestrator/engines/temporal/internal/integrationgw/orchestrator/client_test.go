package orchestrator

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"io"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/aktisai/orchestrator/engines/temporal/internal/catalog"
)

// --- Invoke / Poll ---

func TestInvokePostsThenPollsUntilSucceeded(t *testing.T) {
	s := &scripted{steps: []step{
		respondJSON(202, map[string]any{"id": "run-1"}),
		respondJSON(200, map[string]any{"status": "pending"}),
		respondJSON(200, map[string]any{"status": "succeeded", "result": "opened PR #7"}),
	}}
	r := newTestClient(t, s).Invoke(context.Background(), "do the thing", "github:acme/widgets#42", "", PollHooks{})
	assert.Equal(t, InvokeResult{Status: StatusSucceeded, Result: "opened PR #7"}, r)
	calls := s.Calls()
	assert.Equal(t, "POST", calls[0].Method)
	assert.Equal(t, "http://orchestrator:8081/invoke", calls[0].URL)
	assert.JSONEq(t, `{"request":"do the thing","session_id":"github:acme/widgets#42"}`, calls[0].Body)
	assert.Equal(t, "application/json", calls[0].Headers.Get("content-type"))
	assert.Equal(t, "http://orchestrator:8081/invoke/run-1", calls[1].URL)
}

func TestTokenResolvedFreshOnEveryRequest(t *testing.T) {
	s := &scripted{steps: []step{
		respondJSON(202, map[string]any{"id": "run-1"}),
		respondJSON(200, map[string]any{"status": "succeeded", "result": "done"}),
	}}
	tokens := []string{"tok-a", "tok-b"}
	var n atomic.Int32
	c := newTestClient(t, s, func(o *Options) {
		o.Token = func(context.Context) (string, error) { return tokens[n.Add(1)-1], nil }
	})
	c.Invoke(context.Background(), "do the thing", "session-1", "", PollHooks{})
	assert.EqualValues(t, 2, n.Load())
	assert.Equal(t, "Bearer tok-a", s.Calls()[0].Headers.Get("authorization"))
	assert.Equal(t, "Bearer tok-b", s.Calls()[1].Headers.Get("authorization"))
}

func TestIdentityLinkFlowOmittedUnlessPassed(t *testing.T) {
	for flow, want := range map[string]string{
		"":       `{"request":"do the thing","session_id":"session-1"}`,
		"device": `{"request":"do the thing","session_id":"session-1","identity_link_flow":"device"}`,
	} {
		s := &scripted{steps: []step{
			respondJSON(202, map[string]any{"id": "run-4"}),
			respondJSON(200, map[string]any{"status": "succeeded", "result": "done"}),
		}}
		newTestClient(t, s).Invoke(context.Background(), "do the thing", "session-1", flow, PollHooks{})
		assert.JSONEq(t, want, s.Calls()[0].Body)
	}
}

func TestInvokeSurfacesAFailedTurn(t *testing.T) {
	s := &scripted{steps: []step{
		respondJSON(202, map[string]any{"id": "run-2"}),
		respondJSON(200, map[string]any{"status": "failed", "error": "boom"}),
	}}
	r := newTestClient(t, s).Invoke(context.Background(), "x", "session-1", "", PollHooks{})
	assert.Equal(t, InvokeResult{Status: StatusFailed, Error: "boom"}, r)
}

func TestInvokeRejected(t *testing.T) {
	s := &scripted{steps: []step{respond(401, "unauthorized")}}
	r := newTestClient(t, s).Invoke(context.Background(), "x", "session-1", "", PollHooks{})
	assert.Equal(t, StatusFailed, r.Status)
	assert.Contains(t, r.Error, "401")
	assert.Len(t, s.Calls(), 1, "a non-ok /invoke is never retried: it could start a turn twice")
}

// A re-trigger landing in a rollout's no-ready-backend window surfaces as a
// transport error, not a non-ok response; unretried, the turn was dropped
// silently.
func TestInvokeRetriesTheInitialPostOnANetworkError(t *testing.T) {
	s := &scripted{steps: []step{
		fail("connect ECONNREFUSED"),
		fail("connect ECONNREFUSED"),
		respondJSON(202, map[string]any{"id": "run-1"}),
		respondJSON(200, map[string]any{"status": "succeeded", "result": "recovered reply"}),
	}}
	r := newTestClient(t, s).Invoke(context.Background(), "x", "session-1", "", PollHooks{})
	assert.Equal(t, InvokeResult{Status: StatusSucceeded, Result: "recovered reply"}, r)
	assert.Len(t, s.Calls(), 4)
}

func TestInvokeFailsOnceTheNetworkErrorOutlastsTheRetryBudget(t *testing.T) {
	s := &scripted{steps: []step{fail("connect ECONNREFUSED")}}
	r := newTestClient(t, s).Invoke(context.Background(), "x", "session-1", "", PollHooks{})
	assert.Equal(t, StatusFailed, r.Status)
	assert.Contains(t, r.Error, "ECONNREFUSED")
	assert.Len(t, s.Calls(), acceptRetryAttempts)
}

// The other half of the same rollout: a poll sent into the endpoint-sync gap.
func TestPollRetriesANetworkError(t *testing.T) {
	s := &scripted{steps: []step{
		respondJSON(202, map[string]any{"id": "run-1"}),
		fail("UND_ERR_CONNECT_TIMEOUT"),
		fail("connect ECONNREFUSED"),
		respondJSON(200, map[string]any{"status": "succeeded", "result": "survived the roll"}),
	}}
	r := newTestClient(t, s).Invoke(context.Background(), "x", "session-1", "", PollHooks{})
	assert.Equal(t, InvokeResult{Status: StatusSucceeded, Result: "survived the roll"}, r)
}

// The retried poll reaches the NEW pod, which never heard of this id: a
// reported failure is a comment; an escaped error is silence.
func TestPollReportsAPodThatNoLongerKnowsTheTurn(t *testing.T) {
	s := &scripted{steps: []step{
		respondJSON(202, map[string]any{"id": "run-1"}),
		fail("UND_ERR_CONNECT_TIMEOUT"),
		respond(404, "not found"),
	}}
	r := newTestClient(t, s).Invoke(context.Background(), "x", "session-1", "", PollHooks{})
	assert.Equal(t, StatusFailed, r.Status)
	assert.Contains(t, r.Error, "404")
}

// The relay, not the turn, bounds this: retrying a dead orchestrator to the
// deadline starves the NEXT turn.
func TestPollGivesUpAfterABoundedNumberOfFailures(t *testing.T) {
	s := &scripted{steps: []step{
		respondJSON(202, map[string]any{"id": "run-1"}),
		fail("UND_ERR_CONNECT_TIMEOUT"),
	}}
	c := newTestClient(t, s, func(o *Options) { o.PollTimeout = 10 * time.Minute })
	r := c.Invoke(context.Background(), "x", "session-1", "", PollHooks{})
	assert.Equal(t, StatusFailed, r.Status)
	assert.LessOrEqual(t, len(s.Calls()), 6, "1 accept + a small, bounded number of polls")
}

func TestPollReportsUnreachableDistinctlyFromNeverFinished(t *testing.T) {
	s := &scripted{steps: []step{
		respondJSON(202, map[string]any{"id": "run-1"}),
		fail("UND_ERR_CONNECT_TIMEOUT"),
	}}
	r := newTestClient(t, s, func(o *Options) { o.PollTimeout = 20 * time.Millisecond }).
		Invoke(context.Background(), "x", "session-1", "", PollHooks{})
	assert.Equal(t, StatusFailed, r.Status)
	assert.Contains(t, r.Error, "unreachable")
	assert.Contains(t, r.Error, "UND_ERR_CONNECT_TIMEOUT")
}

func TestOnRunningFiresOnceOnTheFirstNonIdentityPendingPoll(t *testing.T) {
	s := &scripted{steps: []step{
		respondJSON(202, map[string]any{"id": "run-r"}),
		respondJSON(200, map[string]any{"status": "pending"}),
		respondJSON(200, map[string]any{"status": "pending"}),
		respondJSON(200, map[string]any{"status": "succeeded", "result": "opened PR #9"}),
	}}
	running := 0
	r := newTestClient(t, s).Invoke(context.Background(), "x", "session-1", "device",
		PollHooks{OnRunning: func(context.Context) { running++ }})
	assert.Equal(t, StatusSucceeded, r.Status)
	assert.Equal(t, 1, running)
}

func TestOnRunningSilentWhileIdentityLinkPending(t *testing.T) {
	s := &scripted{steps: []step{
		respondJSON(202, map[string]any{"id": "run-p"}),
		respondJSON(200, map[string]any{"status": "pending", "identityLinkPending": true}),
		respondJSON(200, map[string]any{
			"status":              "succeeded",
			"result":              "To continue, please [link your Claude account](https://gw/claude-auth/x).",
			"identityLinkPending": true,
			"identityLink":        map[string]any{"provider": "claude", "subject": "client-integration-gateway"},
		}),
	}}
	running := 0
	r := newTestClient(t, s).Invoke(context.Background(), "triage this", "session-1", "device",
		PollHooks{OnRunning: func(context.Context) { running++ }})
	assert.Zero(t, running)
	assert.True(t, r.IdentityLinkPending)
	assert.Equal(t, &IdentityLink{Provider: "claude", Subject: "client-integration-gateway"}, r.IdentityLink)
	assert.Contains(t, r.Result, "link your Claude account")
}

func TestOnRemoteControlURLFiresOnce(t *testing.T) {
	rc := map[string]any{"status": "pending", "remoteControlUrl": "https://claude.ai/code/session_abc"}
	s := &scripted{steps: []step{
		respondJSON(202, map[string]any{"id": "run-rc"}),
		respondJSON(200, rc),
		respondJSON(200, rc),
		respondJSON(200, map[string]any{"status": "succeeded", "result": "opened PR #9"}),
	}}
	var urls []string
	r := newTestClient(t, s).Invoke(context.Background(), "x", "session-1", "device", PollHooks{
		OnRunning:          func(context.Context) {},
		OnRemoteControlURL: func(_ context.Context, u string) { urls = append(urls, u) },
	})
	assert.Equal(t, StatusSucceeded, r.Status)
	assert.Equal(t, []string{"https://claude.ai/code/session_abc"}, urls)
}

func TestOnRemoteControlURLNeverFiresWithoutOne(t *testing.T) {
	s := &scripted{steps: []step{
		respondJSON(202, map[string]any{"id": "run-plain"}),
		respondJSON(200, map[string]any{"status": "pending"}),
		respondJSON(200, map[string]any{"status": "succeeded", "result": "opened PR #9"}),
	}}
	fired := false
	newTestClient(t, s).Invoke(context.Background(), "x", "session-1", "device",
		PollHooks{OnRemoteControlURL: func(context.Context, string) { fired = true }})
	assert.False(t, fired)
}

func TestPollTimesOut(t *testing.T) {
	now := time.Unix(0, 0)
	s := &scripted{steps: []step{
		respondJSON(202, map[string]any{"id": "run-3"}),
		respondJSON(200, map[string]any{"status": "pending"}),
	}}
	c := newTestClient(t, s, func(o *Options) {
		o.PollInterval = 10 * time.Millisecond
		o.PollTimeout = 25 * time.Millisecond
		o.Now = func() time.Time { return now }
		o.Sleep = func(_ context.Context, d time.Duration) error { now = now.Add(d); return nil }
	})
	r := c.Invoke(context.Background(), "x", "session-1", "", PollHooks{})
	assert.Equal(t, StatusTimedOut, r.Status)
	assert.Equal(t, "no terminal result within 25ms", r.Error)
}

func TestPollStringifiesANonStringResult(t *testing.T) {
	s := &scripted{steps: []step{respond(200, `{"status":"succeeded","result":{ "a" : [1, 2] }}`)}}
	r := newTestClient(t, s).Poll(context.Background(), "inv-1", PollHooks{})
	assert.Equal(t, `{"a":[1,2]}`, r.Result)
}

// --- run outcomes (docs/adr/0052) ---

func TestPollPassesAnObjectOutcomeThrough(t *testing.T) {
	outcome := map[string]any{"pullRequest": map[string]any{"number": float64(12), "url": "https://github.com/acme/widgets/pull/12"}, "madeNewCommits": true}
	s := &scripted{steps: []step{respondJSON(200, map[string]any{"status": "succeeded", "result": "tok", "outcome": outcome})}}
	r := newTestClient(t, s).Poll(context.Background(), "inv-1", PollHooks{})
	assert.Equal(t, InvokeResult{Status: StatusSucceeded, Result: "tok", Outcome: outcome}, r)
}

func TestPollDropsANonObjectOutcome(t *testing.T) {
	for name, outcome := range map[string]any{"an array": []int{1}, "a string": "ready", "null": nil, "a number": 3} {
		s := &scripted{steps: []step{respondJSON(200, map[string]any{"status": "succeeded", "result": "tok", "outcome": outcome})}}
		r := newTestClient(t, s).Poll(context.Background(), "inv-1", PollHooks{})
		assert.Nil(t, r.Outcome, name)
	}
}

// --- accepted-trigger parsing ---

func TestParseAcceptedTriggerParamsAndEmitTo(t *testing.T) {
	got := ParseAcceptedTrigger(map[string]any{
		"name": "factory-review", "sessionId": "s", "reply": nil,
		"params":     map[string]any{"repository": "acme/widgets", "number": "12", "bogus": float64(12), "nested": map[string]any{"a": "b"}},
		"onComplete": map[string]any{"emitTo": "runs"},
	})
	assert.Equal(t, &AcceptedTrigger{
		Name: "factory-review", SessionID: "s",
		Params:     map[string]string{"repository": "acme/widgets", "number": "12"},
		OnComplete: &catalog.EventTriggerOnComplete{EmitTo: "runs"},
	}, got)
}

func TestParseAcceptedTriggerOmitsJunk(t *testing.T) {
	got := ParseAcceptedTrigger(map[string]any{"name": "t", "sessionId": "s", "reply": nil, "params": []any{"x"}, "onComplete": map[string]any{"emitTo": float64(7)}})
	assert.Equal(t, &AcceptedTrigger{Name: "t", SessionID: "s"}, got)
	assert.Equal(t, &AcceptedTrigger{}, ParseAcceptedTrigger(nil))
}

func onCompleteOf(oc map[string]any) *catalog.EventTriggerOnComplete {
	oc["emitTo"] = "runs"
	return ParseAcceptedTrigger(map[string]any{"name": "t", "sessionId": "s", "onComplete": oc}).OnComplete
}

func TestParseOnCompleteWaitUntilClosedAndSerialize(t *testing.T) {
	assert.Equal(t, &catalog.EventTriggerOnComplete{
		EmitTo:          "runs",
		WaitUntilClosed: &catalog.OnCompleteWaitUntilClosed{RepositoryParam: "repository", NumberParam: "waitFor"},
		Serialize:       &catalog.OnCompleteSerialize{Group: "coord", KeyParam: "repository"},
	}, onCompleteOf(map[string]any{
		"waitUntilClosed": map[string]any{"repositoryParam": "repository", "numberParam": "waitFor"},
		"serialize":       map[string]any{"group": "coord", "keyParam": "repository"},
	}))
	assert.Equal(t, &catalog.EventTriggerOnComplete{EmitTo: "runs"}, onCompleteOf(map[string]any{
		"waitUntilClosed": map[string]any{"repositoryParam": "", "numberParam": float64(3)},
		"serialize":       "x",
	}))
}

func TestParseOnCompleteWaitForChecks(t *testing.T) {
	thirty := 30
	assert.Equal(t, &catalog.OnCompleteWaitForChecks{RepositoryParam: "repository", NumberParam: "number", TimeoutMinutes: &thirty},
		onCompleteOf(map[string]any{"waitForChecks": map[string]any{"repositoryParam": "repository", "numberParam": "number", "timeoutMinutes": float64(30)}}).WaitForChecks)
	bare := &catalog.OnCompleteWaitForChecks{RepositoryParam: "repository", NumberParam: "number"}
	assert.Equal(t, bare, onCompleteOf(map[string]any{"waitForChecks": map[string]any{"repositoryParam": "repository", "numberParam": "number"}}).WaitForChecks)
	for _, timeout := range []any{float64(0), float64(361), 1.5, "30", nil} {
		assert.Equal(t, bare, onCompleteOf(map[string]any{"waitForChecks": map[string]any{"repositoryParam": "repository", "numberParam": "number", "timeoutMinutes": timeout}}).WaitForChecks, timeout)
	}
	for _, junk := range []any{
		map[string]any{"repositoryParam": "", "numberParam": "number"},
		map[string]any{"repositoryParam": "repository", "numberParam": float64(3)},
		"x", []any{}, true,
	} {
		assert.Equal(t, &catalog.EventTriggerOnComplete{EmitTo: "runs"}, onCompleteOf(map[string]any{"waitForChecks": junk}), junk)
	}
}

func TestParseOnCompleteInFlight(t *testing.T) {
	assert.Equal(t, &catalog.OnCompleteInFlight{RepositoryParam: "r", NumberParam: "n", IssueLabels: []string{"a", "b"}},
		onCompleteOf(map[string]any{"inFlight": map[string]any{"repositoryParam": "r", "numberParam": "n", "issueLabels": []any{"a", "", float64(3), "b"}}}).InFlight)
	assert.Equal(t, &catalog.OnCompleteInFlight{RepositoryParam: "r", NumberParam: "n"},
		onCompleteOf(map[string]any{"inFlight": map[string]any{"repositoryParam": "r", "numberParam": "n", "issueLabels": "x"}}).InFlight)
	assert.Nil(t, onCompleteOf(map[string]any{"inFlight": map[string]any{"repositoryParam": "r"}}).InFlight)
}

func TestParseOnCompleteNewSegmentOnlyOnARealTrue(t *testing.T) {
	assert.True(t, onCompleteOf(map[string]any{"newSegment": true}).NewSegment)
	for _, junk := range []any{false, "true", float64(1), map[string]any{}, nil} {
		assert.False(t, onCompleteOf(map[string]any{"newSegment": junk}).NewSegment, junk)
	}
}

// --- live-session tunnel (ADR 0026) ---

func TestCheckLive(t *testing.T) {
	s := &scripted{steps: []step{respondJSON(200, map[string]any{"live": true, "agentRunId": "run-42"})}}
	assert.Equal(t, LiveStatus{Live: true, AgentRunID: "run-42"}, newTestClient(t, s).CheckLive(context.Background(), "github:acme/widgets#7"))
	assert.Equal(t, "http://orchestrator:8081/sessions/live?sessionId=github%3Aacme%2Fwidgets%237", s.Calls()[0].URL)
	assert.Equal(t, "Bearer tok", s.Calls()[0].Headers.Get("authorization"))

	assert.Equal(t, LiveStatus{}, newTestClient(t, &scripted{steps: []step{respond(500, "")}}).CheckLive(context.Background(), "s1"))
	assert.Equal(t, LiveStatus{}, newTestClient(t, &scripted{steps: []step{fail("connection refused")}}).CheckLive(context.Background(), "s1"))
}

func TestProbeLiveDistinguishesConfirmedFromUnknown(t *testing.T) {
	probe := func(st step) LiveProbe {
		return newTestClient(t, &scripted{steps: []step{st}}).ProbeLive(context.Background(), "s1")
	}
	assert.Equal(t, LiveProbe{Status: LiveYes, AgentRunID: "run-42"}, probe(respondJSON(200, map[string]any{"live": true, "agentRunId": "run-42"})))
	assert.Equal(t, LiveProbe{Status: LiveNo}, probe(respondJSON(200, map[string]any{"live": false})))
	assert.Equal(t, LiveProbe{Status: LiveUnknown}, probe(respond(500, "")))
	assert.Equal(t, LiveProbe{Status: LiveUnknown}, probe(fail("connection refused")))
	assert.Equal(t, LiveProbe{Status: LiveUnknown}, probe(respond(200, "not json")))
}

func TestOpenEventStream(t *testing.T) {
	s := &scripted{steps: []step{respond(200, "data: x\n\n")}}
	res, err := newTestClient(t, s).OpenEventStream(context.Background(), "run-42", "github:acme/widgets#7")
	require.NoError(t, err)
	defer res.Body.Close()
	b, _ := io.ReadAll(res.Body)
	assert.Equal(t, "data: x\n\n", string(b), "the raw response, unbuffered")
	c := s.Calls()[0]
	assert.Equal(t, "http://orchestrator:8081/agent-runs/run-42/events?sessionId=github%3Aacme%2Fwidgets%237", c.URL)
	assert.Equal(t, "Bearer tok", c.Headers.Get("authorization"))
	assert.Equal(t, "text/event-stream", c.Headers.Get("accept"))
}

func TestForwardOpencode(t *testing.T) {
	s := &scripted{steps: []step{respondJSON(200, map[string]any{"status": 204})}}
	r, err := newTestClient(t, s).ForwardOpencode(context.Background(), "run-42", "github:acme/widgets#7", OpencodeRequest{
		Method: "POST", Path: "/session/ses_1/prompt_async",
		Body: map[string]any{"parts": []any{map[string]any{"type": "text", "text": "continue"}}},
	})
	require.NoError(t, err)
	assert.Equal(t, 204, r.Status)
	c := s.Calls()[0]
	assert.Equal(t, "POST", c.Method)
	assert.Equal(t, "http://orchestrator:8081/agent-runs/run-42/opencode?sessionId=github%3Aacme%2Fwidgets%237", c.URL)
	assert.JSONEq(t, `{"method":"POST","path":"/session/ses_1/prompt_async","body":{"parts":[{"type":"text","text":"continue"}]}}`, c.Body)

	_, err = newTestClient(t, &scripted{steps: []step{respond(502, "bad gateway")}}).
		ForwardOpencode(context.Background(), "run-42", "s1", OpencodeRequest{Method: "GET", Path: "/session"})
	require.ErrorContains(t, err, "502")
}

// --- SubmitEvent (docs/event-triggers.md §5) ---

var testEnvelope = catalog.Envelope{
	Source: "github", Kind: "webhook", ID: "d-1", Time: "2026-10-13T12:00:00Z",
	Headers: map[string]string{"x-github-event": "issues"},
	Body:    map[string]any{"action": "labeled"},
	Sender:  map[string]any{"login": "alice", "isBot": false}, Repository: "acme/widgets",
}

func TestSubmitEventPostsDeviceFlowAndDoesNotPoll(t *testing.T) {
	s := &scripted{steps: []step{respondJSON(200, map[string]any{"status": "ignored"})}}
	r, err := newTestClient(t, s).SubmitEvent(context.Background(), testEnvelope, nil, "")
	require.NoError(t, err)
	assert.Equal(t, EventSubmitResult{Kind: SubmitIgnored}, r)
	require.Len(t, s.Calls(), 1)
	envJSON, _ := json.Marshal(testEnvelope)
	assert.JSONEq(t, `{"event":`+string(envJSON)+`,"identity_link_flow":"device"}`, s.Calls()[0].Body)
	assert.Empty(t, s.Calls()[0].Headers.Get(TraceparentHeader))
}

func TestSubmitEventForwardsTraceparent(t *testing.T) {
	s := &scripted{steps: []step{respondJSON(200, map[string]any{"status": "ignored"})}}
	tp := "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"
	_, err := newTestClient(t, s).SubmitEvent(context.Background(), testEnvelope, nil, tp)
	require.NoError(t, err)
	assert.Equal(t, tp, s.Calls()[0].Headers.Get("traceparent"))
}

func TestSubmitEvent422IsRejected(t *testing.T) {
	s := &scripted{steps: []step{respondJSON(422, map[string]any{"status": "failed", "error": "param number: no such key"})}}
	r, err := newTestClient(t, s).SubmitEvent(context.Background(), testEnvelope, nil, "")
	require.NoError(t, err)
	assert.Equal(t, EventSubmitResult{Kind: SubmitRejected, Error: "param number: no such key"}, r)

	r, err = newTestClient(t, &scripted{steps: []step{respond(422, "")}}).SubmitEvent(context.Background(), testEnvelope, nil, "")
	require.NoError(t, err)
	assert.Equal(t, "unprocessable event", r.Error)
}

func TestSubmitEvent202IsAccepted(t *testing.T) {
	trigger := map[string]any{"name": "review", "sessionId": "github:acme/widgets#7",
		"reply": map[string]any{"github": map[string]any{"repository": "acme/widgets", "issueNumber": 7}}}
	s := &scripted{steps: []step{respondJSON(202, map[string]any{"id": "inv-1", "status": "pending", "trigger": trigger})}}
	r, err := newTestClient(t, s).SubmitEvent(context.Background(), testEnvelope, nil, "")
	require.NoError(t, err)
	assert.Equal(t, EventSubmitResult{Kind: SubmitAccepted, ID: "inv-1", Trigger: &AcceptedTrigger{
		Name: "review", SessionID: "github:acme/widgets#7",
		Reply: &catalog.RenderedReply{GitHub: &catalog.RenderedGitHubReply{Repository: "acme/widgets", IssueNumber: 7}},
	}}, r)
}

func TestSubmitEvent403IdentityErrorPassedBackVerbatim(t *testing.T) {
	raw := `{"status":"failed","error":{"code":"identity_link_required","message":"link first","linkUrl":"https://gw/x"}}`
	s := &scripted{steps: []step{respond(403, raw)}}
	r, err := newTestClient(t, s).SubmitEvent(context.Background(), testEnvelope, nil, "")
	require.NoError(t, err)
	assert.Equal(t, SubmitIdentityRequired, r.Kind)
	assert.Equal(t, IdentityLinkRequired, r.Identity.Code)
	assert.Equal(t, "link first", r.Identity.Message)
	out, _ := json.Marshal(r.Identity)
	assert.Equal(t, raw, string(out))

	// A 403 that is not an identity error is a failure.
	_, err = newTestClient(t, &scripted{steps: []step{respond(403, `{"error":{"code":"forbidden","message":"no"}}`)}}).
		SubmitEvent(context.Background(), testEnvelope, nil, "")
	require.Error(t, err)
}

func TestSubmitEventAnyOtherAnswerFails(t *testing.T) {
	_, err := newTestClient(t, &scripted{steps: []step{respond(401, "nope")}}).SubmitEvent(context.Background(), testEnvelope, nil, "")
	require.EqualError(t, err, "/invoke answered 401: nope")
	// A 202 without an id is never "accepted".
	_, err = newTestClient(t, &scripted{steps: []step{respond(202, `{"status":"pending"}`)}}).SubmitEvent(context.Background(), testEnvelope, nil, "")
	require.Error(t, err)
	_, err = newTestClient(t, &scripted{steps: []step{fail("ECONNREFUSED")}}).SubmitEvent(context.Background(), testEnvelope, nil, "")
	require.ErrorContains(t, err, "/invoke unreachable")
}

func TestSubmitEventSignsOnlyAVerifiedLoginWithASecret(t *testing.T) {
	ignored := respondJSON(200, map[string]any{"status": "ignored"})
	withSecret := func(o *Options) { o.SenderAssertionSecret = "s3cret" }

	s := &scripted{steps: []step{ignored}}
	_, err := newTestClient(t, s, withSecret).SubmitEvent(context.Background(), testEnvelope, &SenderClaims{Login: "alice"}, "")
	require.NoError(t, err)
	assertion := s.Calls()[0].Headers.Get("x-gateway-user-assertion")
	require.NotEmpty(t, assertion)
	payload, sig, found := strings.Cut(assertion, ".")
	require.True(t, found)
	raw, err := base64.RawURLEncoding.DecodeString(payload)
	require.NoError(t, err)
	assert.Equal(t, "alice", decode(t, string(raw))["login"])
	mac := hmac.New(sha256.New, []byte("s3cret"))
	mac.Write([]byte(payload))
	assert.Equal(t, base64.RawURLEncoding.EncodeToString(mac.Sum(nil)), sig)

	// envelope.sender.login is present, but no VERIFIED login was passed.
	s = &scripted{steps: []step{ignored}}
	_, _ = newTestClient(t, s, withSecret).SubmitEvent(context.Background(), testEnvelope, nil, "")
	assert.Empty(t, s.Calls()[0].Headers.Get("x-gateway-user-assertion"))

	// No secret: never signed.
	s = &scripted{steps: []step{ignored}}
	_, _ = newTestClient(t, s).SubmitEvent(context.Background(), testEnvelope, &SenderClaims{Login: "alice"}, "")
	assert.Empty(t, s.Calls()[0].Headers.Get("x-gateway-user-assertion"))
}

// --- side-effect-free reads (/events/prefilter, /events/compile) ---

func TestPrefilterRetriesA5xxAndAConnectionFailure(t *testing.T) {
	s := &scripted{steps: []step{
		respondJSON(503, map[string]any{"error": "orchestrator is shutting down; retry"}),
		fail("ECONNRESET"),
		respondJSON(200, map[string]any{"couldMatch": true, "sender": map[string]any{
			"loginFrom":   map[string]any{"ok": true, "type": "string", "value": "alice"},
			"isBotFrom":   map[string]any{"ok": false},
			"accountFrom": map[string]any{"ok": false, "error": "no such key"},
			"junk":        "x",
		}}),
	}}
	r, err := newTestClient(t, s).Prefilter(context.Background(), testEnvelope, &SenderExpressions{LoginFrom: "body.sender.login"})
	require.NoError(t, err)
	assert.Equal(t, PrefilterResult{CouldMatch: true, Sender: map[string]CelResult{
		"loginFrom":   {OK: true, Type: "string", Value: "alice"},
		"isBotFrom":   {Error: "evaluation failed"},
		"accountFrom": {Error: "no such key"},
	}}, r)
	assert.Len(t, s.Calls(), 3)
	assert.Equal(t, "http://orchestrator:8081/events/prefilter", s.Calls()[0].URL)
	body := decode(t, s.Calls()[0].Body)
	assert.Equal(t, map[string]any{"loginFrom": "body.sender.login"}, body["sender"])
}

func TestPrefilterOmitsSenderWhenNil(t *testing.T) {
	s := &scripted{steps: []step{respondJSON(200, map[string]any{"couldMatch": false})}}
	r, err := newTestClient(t, s).Prefilter(context.Background(), testEnvelope, nil)
	require.NoError(t, err)
	assert.False(t, r.CouldMatch)
	_, has := decode(t, s.Calls()[0].Body)["sender"]
	assert.False(t, has)
}

func TestPrefilterFailsAfterRetriesNamingTheLastError(t *testing.T) {
	s := &scripted{steps: []step{respondJSON(500, map[string]any{"error": "boom"})}}
	_, err := newTestClient(t, s).Prefilter(context.Background(), testEnvelope, nil)
	require.EqualError(t, err, `/events/prefilter failed: 500 {"error":"boom"}`)
	assert.Len(t, s.Calls(), 3)
}

func TestPrefilterDoesNotRetryA4xx(t *testing.T) {
	s := &scripted{steps: []step{respondJSON(401, map[string]any{"error": "unauthorized"})}}
	_, err := newTestClient(t, s).Prefilter(context.Background(), testEnvelope, nil)
	require.Error(t, err)
	assert.Len(t, s.Calls(), 1)
}

func TestPrefilterRejectsAnUnexpectedBody(t *testing.T) {
	for _, body := range []string{`{"couldMatch":"yes"}`, `[]`, `"x"`} {
		_, err := newTestClient(t, &scripted{steps: []step{respond(200, body)}}).Prefilter(context.Background(), testEnvelope, nil)
		require.EqualError(t, err, "/events/prefilter returned an unexpected body", body)
	}
	_, err := newTestClient(t, &scripted{steps: []step{respond(200, "nope")}}).Prefilter(context.Background(), testEnvelope, nil)
	require.EqualError(t, err, "/events/prefilter returned non-JSON: nope")
}

func TestCompileReturnsWhatDoesNotCompile(t *testing.T) {
	s := &scripted{steps: []step{respondJSON(200, map[string]any{"errors": map[string]any{"body.(": "Syntax error", "x": float64(1)}})}}
	errs, err := newTestClient(t, s).Compile(context.Background(), []string{"body.a", "body.("})
	require.NoError(t, err)
	assert.Equal(t, map[string]string{"body.(": "Syntax error", "x": "does not compile"}, errs)
	assert.Equal(t, "http://orchestrator:8081/events/compile", s.Calls()[0].URL)
	assert.JSONEq(t, `{"expressions":["body.a","body.("]}`, s.Calls()[0].Body)
}

func TestPrefilterAttemptsAreBounded(t *testing.T) {
	s := &scripted{steps: []step{hang()}}
	c := newTestClient(t, s, func(o *Options) { o.ReadTimeout = 10 * time.Millisecond })
	_, err := c.Prefilter(context.Background(), testEnvelope, nil)
	require.Error(t, err)
	assert.True(t, strings.HasPrefix(err.Error(), "/events/prefilter unreachable: "), err.Error())
	assert.Len(t, s.Calls(), 3)
}

// compile runs before a webhook's 202; a retry would push the worst case past
// the provider's ~10s timeout.
func TestCompileFailsAfterOneTimeoutWithNoRetry(t *testing.T) {
	s := &scripted{steps: []step{hang()}}
	slept := 0
	c := newTestClient(t, s, func(o *Options) {
		o.ReadTimeout = 10 * time.Millisecond
		o.Sleep = func(context.Context, time.Duration) error { slept++; return nil }
	})
	_, err := c.Compile(context.Background(), []string{"body.a"})
	require.Error(t, err)
	assert.True(t, strings.HasPrefix(err.Error(), "/events/compile unreachable: "), err.Error())
	assert.Len(t, s.Calls(), 1)
	assert.Zero(t, slept)
}

func TestCompileDoesNotRetryA5xx(t *testing.T) {
	s := &scripted{steps: []step{respondJSON(503, map[string]any{"error": "shutting down"})}}
	_, err := newTestClient(t, s).Compile(context.Background(), []string{"body.a"})
	require.Error(t, err)
	assert.Len(t, s.Calls(), 1)
}

func TestCompileRejectsAnUnexpectedBody(t *testing.T) {
	s := &scripted{steps: []step{respondJSON(200, map[string]any{"nope": true})}}
	_, err := newTestClient(t, s).Compile(context.Background(), []string{"body.a"})
	require.EqualError(t, err, "/events/compile returned an unexpected body")
}

func TestEncodeURIComponent(t *testing.T) {
	assert.Equal(t, "github%3Aacme%2Fwidgets%237", EncodeURIComponent("github:acme/widgets#7"))
	assert.Equal(t, "a-_.!~*'()b%20%2B%26%3D%C3%A9", EncodeURIComponent("a-_.!~*'()b +&=é"))
}

func TestBaseURLTrailingSlashTrimmed(t *testing.T) {
	s := &scripted{steps: []step{respondJSON(200, map[string]any{"live": false})}}
	newTestClient(t, s, func(o *Options) { o.BaseURL = "http://orchestrator:8081/" }).ProbeLive(context.Background(), "s")
	assert.Equal(t, "http://orchestrator:8081/sessions/live?sessionId=s", s.Calls()[0].URL)
}
