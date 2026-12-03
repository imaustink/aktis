package runs

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"net/http"
	"regexp"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/aktisai/orchestrator/engines/temporal/internal/catalog"
	"github.com/aktisai/orchestrator/engines/temporal/internal/integrationgw/claudeauth"
	"github.com/aktisai/orchestrator/engines/temporal/internal/integrationgw/github"
	"github.com/aktisai/orchestrator/engines/temporal/internal/integrationgw/orchestrator"
)

var ctx = context.Background()

func hmacHex(secret, data string) string {
	m := hmac.New(sha256.New, []byte(secret))
	m.Write([]byte(data))
	return hex.EncodeToString(m.Sum(nil))
}

// --- the relay and sender claims (server.test.ts) --------------------------

func TestRelayEventOutcomes(t *testing.T) {
	span := StartSpan("webhook", "", 0, nil)
	t.Run("ignored: logs and does nothing else", func(t *testing.T) {
		h, e := newEffectsHarness()
		out, err := e.RelayEvent(ctx, webhookEnvelope("d"), nil, span, nil)
		require.NoError(t, err)
		require.Equal(t, WebhookOutcome{Status: 202, Relay: RelayIgnored}, out)
		require.Contains(t, h.rec.Logs(), "no trigger matched (ignored)")
	})
	t.Run("422: logs and does nothing else", func(t *testing.T) {
		h, e := newEffectsHarness()
		h.orch.setSubmit(func(int, catalog.Envelope) (orchestrator.EventSubmitResult, error) {
			return orchestrator.EventSubmitResult{Kind: orchestrator.SubmitRejected, Error: "issueNumber did not render to a positive integer"}, nil
		})
		out, _ := e.RelayEvent(ctx, webhookEnvelope("d"), nil, span, nil)
		require.Equal(t, RelayRejected, out.Relay)
		require.Nil(t, out.After)
		require.Regexp(t, `\(422\): issueNumber did not render`, h.rec.Logs())
	})
	t.Run("unreachable: failed", func(t *testing.T) {
		h, e := newEffectsHarness()
		h.orch.setSubmit(func(int, catalog.Envelope) (orchestrator.EventSubmitResult, error) {
			return orchestrator.EventSubmitResult{}, errors.New("/invoke unreachable: refused")
		})
		out, _ := e.RelayEvent(ctx, webhookEnvelope("d"), nil, span, nil)
		require.Equal(t, WebhookOutcome{Status: 202, Relay: RelayFailed}, out)
		require.Contains(t, h.rec.Logs(), "relay failed: /invoke unreachable")
	})
	t.Run("accepted: starts its run after the response, in the delivery's trace", func(t *testing.T) {
		h, e := newEffectsHarness()
		h.orch.setSubmit(accepting(defaultTrigger("http://x")))
		hold := &QueueHold{Queue: "q", Holder: "h"}
		sender := &orchestrator.SenderClaims{Login: "alice"}
		out, _ := e.RelayEvent(ctx, webhookEnvelope("d"), sender, span, hold)
		require.Equal(t, RelayAccepted, out.Relay)
		require.Empty(t, h.starter.starts)
		require.NoError(t, out.After(ctx))
		require.Len(t, h.starter.starts, 1)
		in := h.starter.starts[0]
		require.Equal(t, "inv-1", in.InvocationID)
		require.Equal(t, sender, in.Sender)
		require.Equal(t, hold, in.HoldsQueue)
		require.Equal(t, span.Traceparent(), in.Traceparent)
		require.Equal(t, span.Traceparent(), h.orch.Submits()[0].Traceparent)
	})
}

func identityError(onIdentityError bool) orchestrator.EventSubmitResult {
	gh := map[string]any{"repository": "acme/widgets", "issueNumber": 7}
	if onIdentityError {
		gh["onIdentityError"] = true
	}
	raw, _ := json.Marshal(map[string]any{"status": "failed", "error": map[string]any{
		"code": "identity_link_required", "message": "alice: link your GitHub account so swe can act as you: https://gw/connections",
		"trigger": map[string]any{"name": "review", "sessionId": "s", "reply": map[string]any{"github": gh}},
	}})
	return orchestrator.EventSubmitResult{Kind: orchestrator.SubmitIdentityRequired, Identity: &orchestrator.IdentityErrorBody{
		Code: "identity_link_required", Message: "alice: link your GitHub account so swe can act as you: https://gw/connections", Raw: raw,
	}}
}

func TestRelayIdentityRequired(t *testing.T) {
	for _, optIn := range []bool{false, true} {
		h, e := newEffectsHarness()
		h.orch.setSubmit(func(int, catalog.Envelope) (orchestrator.EventSubmitResult, error) { return identityError(optIn), nil })
		out, err := e.RelayEvent(ctx, webhookEnvelope("d"), &orchestrator.SenderClaims{Login: "alice"}, StartSpan("w", "", 0, nil), nil)
		require.NoError(t, err)
		// The engine's identity error body, verbatim.
		require.Equal(t, http.StatusForbidden, out.Status)
		body, _ := json.Marshal(out.Body)
		require.Contains(t, string(body), "link your GitHub account")
		require.NoError(t, out.After(ctx))
		if optIn {
			// Posted on the issue only when the trigger opts in.
			require.Equal(t, []commentCall{{"acme", "widgets", 7, "alice: link your GitHub account so swe can act as you: https://gw/connections"}}, h.gh.Comments())
		} else {
			require.Empty(t, h.gh.Comments())
		}
	}
}

func TestSenderClaims(t *testing.T) {
	cases := []struct {
		name     string
		subjects *fakeSubjects
		want     orchestrator.SenderClaims
	}{
		{"one linked subject", &fakeSubjects{subjects: []string{"openwebui:alice"}}, orchestrator.SenderClaims{Login: "alice", AccountID: "583231", Subject: "openwebui:alice", SubjectStatus: "linked"}},
		{"no linked subject", &fakeSubjects{}, orchestrator.SenderClaims{Login: "alice", AccountID: "583231", SubjectStatus: "unlinked"}},
		{"several linked subjects", &fakeSubjects{subjects: []string{"a", "b"}}, orchestrator.SenderClaims{Login: "alice", AccountID: "583231", SubjectStatus: "ambiguous"}},
		{"a failed lookup", &fakeSubjects{err: errors.New("apiserver down")}, orchestrator.SenderClaims{Login: "alice", AccountID: "583231", SubjectStatus: "unavailable"}},
	}
	for _, c := range cases {
		t.Run("vouches for the sender's account id and subject: "+c.name, func(t *testing.T) {
			_, e := newEffectsHarness(func(o *EffectsOptions) { o.SenderSubjects = c.subjects })
			require.Equal(t, c.want, e.SenderClaims(ctx, "github-ids", "alice", "583231"))
			require.Equal(t, [][2]string{{"github", "583231"}}, c.subjects.calls)
		})
	}
	t.Run("is unavailable, never linked, when no store is configured", func(t *testing.T) {
		_, e := newEffectsHarness()
		require.Equal(t, orchestrator.SenderClaims{Login: "alice", AccountID: "583231", SubjectStatus: "unavailable"}, e.SenderClaims(ctx, "s", "alice", "583231"))
	})
	t.Run("no account id: just the login", func(t *testing.T) {
		_, e := newEffectsHarness()
		require.Equal(t, orchestrator.SenderClaims{Login: "alice"}, e.SenderClaims(ctx, "s", "alice", ""))
	})
}

// --- the run's own steps ---------------------------------------------------

func TestAcknowledge(t *testing.T) {
	t.Run("posts the ack with a session page link", func(t *testing.T) {
		h, e := newEffectsHarness()
		ack := e.Acknowledge(ctx, defaultTrigger("http://x"))
		require.NotNil(t, ack.AckComment)
		c := h.gh.Comments()[0]
		require.Equal(t, "acme/widgets#7", RefKey(IssueRef{c.Owner, c.Repo, c.Number}))
		m := regexp.MustCompile(`https://gateway\.example\.com/sessions/([A-Za-z0-9_-]+)`).FindStringSubmatch(c.Body)
		require.NotNil(t, m)
		entry, ok := h.pages.GetByToken(ctx, m[1])
		require.True(t, ok)
		require.Equal(t, "github:acme/widgets#7", entry.SessionID)
		require.Equal(t, 7, entry.IssueNumber)
		require.Equal(t, c.Body, ack.AckComment.Body)
	})
	handoff := orchestrator.AcceptedTrigger{Name: "factory-handoff", SessionID: "github:acme/widgets#12", Reply: &catalog.RenderedReply{GitHub: &catalog.RenderedGitHubReply{
		Repository: "acme/widgets", IssueNumber: 12, Ack: "Ready for review.", AddLabels: []string{"ai-reviewed", ""}, Assignees: []string{"alice"},
	}}}
	t.Run("applies addLabels and assignees with the ack (empty entries dropped)", func(t *testing.T) {
		h, e := newEffectsHarness()
		e.Acknowledge(ctx, handoff)
		require.Equal(t, []string{"comment:Ready for review.", "addLabels:ai-reviewed", "assign:alice"}, h.rec.Order())
	})
	t.Run("is best effort: a failed ack or label add is reported and the rest proceeds", func(t *testing.T) {
		h, e := newEffectsHarness()
		h.gh.PostErr = func(int) error { return errors.New("github down") }
		h.gh.AddLabelsErr = func() error { return errors.New("422 after retries") }
		ack := e.Acknowledge(ctx, handoff)
		require.Nil(t, ack.AckComment)
		require.Equal(t, []string{"assign:alice"}, h.rec.Order())
		require.Len(t, h.rec.Reported(), 2)
	})
	t.Run("does nothing without reply.github", func(t *testing.T) {
		h, e := newEffectsHarness()
		e.Acknowledge(ctx, orchestrator.AcceptedTrigger{Name: "t", SessionID: "event:ci:x"})
		require.Empty(t, h.rec.Order())
	})
}

func TestSessionPageTurns(t *testing.T) {
	h, e := newEffectsHarness()
	e.Acknowledge(ctx, defaultTrigger("http://x"))
	tracked := e.TrackTurn(ctx, "github:acme/widgets#7", "turn")
	require.NotNil(t, tracked)
	e.CompleteTurn(ctx, "github:acme/widgets#7", tracked, TurnOutcome{Status: "succeeded", Result: "Looks good."})
	m := regexp.MustCompile(`/sessions/([A-Za-z0-9_-]+)`).FindStringSubmatch(h.gh.Comments()[0].Body)
	entry, _ := h.pages.GetByToken(ctx, m[1])
	require.Len(t, entry.Turns, 1)
	require.Equal(t, "Looks good.", entry.Turns[0].Result)
	// A session without a page has no turns to track.
	require.Nil(t, e.TrackTurn(ctx, "other", "turn"))
}

func TestRemoteControlHooks(t *testing.T) {
	gh := &GithubReplyTarget{Owner: "acme", Repo: "widgets", IssueNumber: 7}
	link := "https://claude.ai/code/session_abc"
	line := "🤖 Watch live or take over the session here: " + link
	t.Run("edits the link into the ack, at most once", func(t *testing.T) {
		h, e := newEffectsHarness()
		posted := 0
		hooks := e.RemoteControlHooks(gh, &AckComment{ID: 1000, Body: "Starting a review…"}, func() { posted++ })
		hooks.OnRemoteControlURL(ctx, link)
		hooks.OnRemoteControlURL(ctx, link)
		require.Equal(t, []commentCall{{"acme", "widgets", 1000, "Starting a review…\n\n" + line}}, h.gh.Edits())
		require.Empty(t, h.gh.Comments())
		require.Equal(t, 1, posted)
	})
	t.Run("posts it as its own comment when there is no ack to edit", func(t *testing.T) {
		h, e := newEffectsHarness()
		e.RemoteControlHooks(gh, nil, nil).OnRemoteControlURL(ctx, link)
		require.Empty(t, h.gh.Edits())
		require.Equal(t, []commentCall{{"acme", "widgets", 7, line}}, h.gh.Comments())
	})
	t.Run("falls back to its own comment when editing the ack fails", func(t *testing.T) {
		h, e := newEffectsHarness()
		h.gh.UpdateErr = func() error { return errors.New("422") }
		e.RemoteControlHooks(gh, &AckComment{ID: 1000, Body: "ack"}, nil).OnRemoteControlURL(ctx, link)
		require.Len(t, h.gh.Edits(), 1)
		require.Equal(t, []commentCall{{"acme", "widgets", 7, line}}, h.gh.Comments())
	})
}

func TestReportResultAndHTTPReply(t *testing.T) {
	t.Run("http reply: exact body, signature verifiable with the trigger's secret, literal url", func(t *testing.T) {
		h, e := newEffectsHarness()
		e.ReportResult(ctx, defaultTrigger(h.reply.URL), TurnOutcome{Status: "succeeded", Result: "Looks good."}, true)
		require.Equal(t, []string{"comment:Looks good.", "http"}, h.rec.Order())
		call := h.reply.Calls()[0]
		require.Equal(t, "/results", call.Path)
		require.JSONEq(t, `{"trigger":"github-review","sessionId":"github:acme/widgets#7","status":"succeeded","result":"Looks good."}`, call.Body)
		require.Equal(t, "sha256="+hmacHex("callback-secret", call.Body), call.Headers.Get(EventSignatureHeader))
		require.Equal(t, "application/json", call.Headers.Get("content-type"))
	})
	t.Run("failure: the result comment explains, the http reply says failed", func(t *testing.T) {
		h, e := newEffectsHarness()
		e.ReportResult(ctx, defaultTrigger(h.reply.URL), TurnOutcome{Status: "failed", Error: "agent crashed"}, true)
		require.Equal(t, "Something went wrong processing this: agent crashed", h.gh.Comments()[0].Body)
		require.JSONEq(t, `{"trigger":"github-review","sessionId":"github:acme/widgets#7","status":"failed","error":"agent crashed"}`, h.reply.Calls()[0].Body)
	})
	t.Run("does not send an http reply whose signing secret is unavailable", func(t *testing.T) {
		h, e := newEffectsHarness(func(o *EffectsOptions) { o.Secrets = mapSecrets{} })
		e.ReportResult(ctx, defaultTrigger(h.reply.URL), TurnOutcome{Status: "succeeded"}, true)
		require.Empty(t, h.reply.Calls())
		require.Contains(t, h.rec.Logs(), "reply.http not sent (signing secret callback/secret unavailable)")
	})
	t.Run("sendHTTP false: no callback", func(t *testing.T) {
		h, e := newEffectsHarness()
		e.ReportResult(ctx, defaultTrigger(h.reply.URL), TurnOutcome{Status: "succeeded"}, false)
		require.Empty(t, h.reply.Calls())
	})
	t.Run("never follows a redirect", func(t *testing.T) {
		h, e := newEffectsHarness()
		redirect := newReplyServer(h.rec)
		redirect.Config.Handler = http.RedirectHandler(h.reply.URL+"/elsewhere", http.StatusFound)
		e.ReportResult(ctx, defaultTrigger(redirect.URL), TurnOutcome{Status: "succeeded"}, true)
		require.Empty(t, h.reply.Calls())
		require.Contains(t, h.rec.Logs(), "reply.http answered 302")
	})
	t.Run("refuses an unsupported scheme or invalid url", func(t *testing.T) {
		h, e := newEffectsHarness()
		e.ReportResult(ctx, defaultTrigger("file:///etc"), TurnOutcome{Status: "succeeded"}, true)
		require.Contains(t, h.rec.Logs(), "reply.http not sent (unsupported scheme file:)")
		e.ReportResult(ctx, defaultTrigger("::"), TurnOutcome{Status: "succeeded"}, true)
		require.Contains(t, h.rec.Logs(), "reply.http not sent (invalid url)")
	})
	t.Run("reportFailure and reportLinkAbandoned", func(t *testing.T) {
		h, e := newEffectsHarness()
		e.ReportFailure(ctx, defaultTrigger(h.reply.URL), "boom", true)
		require.Equal(t, "Something went wrong processing this: boom", h.gh.Comments()[0].Body)
		e.ReportLinkAbandoned(ctx, defaultTrigger(h.reply.URL))
		calls := h.reply.Calls()
		require.Len(t, calls, 2)
		require.JSONEq(t, `{"trigger":"github-review","sessionId":"github:acme/widgets#7","status":"failed","error":"identity link was not completed; the run did not start"}`, calls[1].Body)
		require.Len(t, h.gh.Comments(), 1, "the issue already shows the link prompt")
	})
}

func TestRemoveLabel(t *testing.T) {
	h, e := newEffectsHarness()
	require.NoError(t, e.RemoveLabel(ctx, defaultTrigger("http://x")))
	require.Equal(t, []commentCall{{"acme", "widgets", 7, "ai-review"}}, h.gh.Removed())
	h.gh.RemoveErr = func(int) error { return errors.New("502") }
	require.Error(t, e.RemoveLabel(ctx, defaultTrigger("http://x")), "a failure is returned, for Temporal to retry")
	require.NoError(t, e.RemoveLabel(ctx, orchestrator.AcceptedTrigger{Name: "t"}))
}

func TestWaitForLink(t *testing.T) {
	h, e := newEffectsHarness(func(o *EffectsOptions) { o.ResumeWait = 20_000_000_000 })
	h.claude.record = &claudeauth.Record{Kind: claudeauth.KindSetupToken, Token: "t"}
	// Read from a fresh harness's options: ClaudeAuthStore is set below.
	e = NewRunEffects(func() EffectsOptions {
		o := h.opts
		o.ClaudeAuthStore = h.claude
		o.ResumeWait = h.opts.ResumeWait
		return o
	}())
	ok, err := e.WaitForLink(ctx, orchestrator.IdentityLink{Provider: "claude", Subject: "client-integration-gateway"})
	require.NoError(t, err)
	require.True(t, ok)
	ok, _ = e.WaitForLink(ctx, orchestrator.IdentityLink{Provider: "claude-remote", Subject: "s"})
	require.True(t, ok)
	require.Equal(t, []string{"client-integration-gateway 20s setup-token", "s 20s login"}, h.claude.Waits())
	// A provider whose store this gateway does not own can't be waited on.
	ok, _ = e.WaitForLink(ctx, orchestrator.IdentityLink{Provider: "github", Subject: "s"})
	require.False(t, ok)
	h.claude.record = nil
	ok, _ = e.WaitForLink(ctx, orchestrator.IdentityLink{Provider: "claude", Subject: "s"})
	require.False(t, ok, "the link never landed")
}

func TestResubmit(t *testing.T) {
	h, e := newEffectsHarness()
	h.orch.setSubmit(accepting(defaultTrigger("http://x")))
	require.Equal(t, ResubmitResult{Kind: "accepted", ID: "inv-1"}, e.Resubmit(ctx, webhookEnvelope("d"), nil, ""))
	require.Equal(t, ResubmitResult{Kind: "failed", Error: "no trigger matched"}, e.Resubmit(ctx, webhookEnvelope("d"), nil, ""))
	h.orch.setSubmit(func(int, catalog.Envelope) (orchestrator.EventSubmitResult, error) { return identityError(false), nil })
	require.Equal(t, ResubmitResult{Kind: "failed", Error: "identity_link_required"}, e.Resubmit(ctx, webhookEnvelope("d"), nil, ""))
	// The same event, in the delivery's trace.
	tp := "00-0123456789abcdef0123456789abcdef-0123456789abcdef-01"
	e.Resubmit(ctx, webhookEnvelope("d"), nil, tp)
	subs := h.orch.Submits()
	require.Equal(t, orchestrator.TraceIDOf(tp), orchestrator.TraceIDOf(subs[len(subs)-1].Traceparent))
	require.Equal(t, webhookEnvelope("d"), subs[len(subs)-1].Envelope)
}

// --- holds (docs/adr/0055 §2) ----------------------------------------------

var (
	parkTrigger = orchestrator.AcceptedTrigger{
		Name:       "factory-park",
		SessionID:  "event:park",
		Reply:      &catalog.RenderedReply{GitHub: &catalog.RenderedGitHubReply{Repository: "acme/widgets", IssueNumber: 7}},
		Params:     map[string]string{"repository": "acme/widgets", "number": "7", "waitFor": "5"},
		OnComplete: &catalog.EventTriggerOnComplete{EmitTo: "runs", WaitUntilClosed: &catalog.OnCompleteWaitUntilClosed{RepositoryParam: "repository", NumberParam: "waitFor"}},
	}
	intakeTrigger = orchestrator.AcceptedTrigger{
		Name:       "factory-intake",
		SessionID:  "event:intake",
		Reply:      &catalog.RenderedReply{GitHub: &catalog.RenderedGitHubReply{Repository: "acme/widgets", IssueNumber: 7}},
		Params:     map[string]string{"repository": "acme/widgets", "number": "7"},
		OnComplete: &catalog.EventTriggerOnComplete{EmitTo: "runs", Serialize: &catalog.OnCompleteSerialize{Group: "coord", KeyParam: "repository"}},
	}
	checksTrigger = orchestrator.AcceptedTrigger{
		Name:       "factory-checks",
		SessionID:  "event:checks",
		Reply:      &catalog.RenderedReply{GitHub: &catalog.RenderedGitHubReply{Repository: "acme/widgets", IssueNumber: 12}},
		Params:     map[string]string{"repository": "acme/widgets", "number": "12"},
		OnComplete: &catalog.EventTriggerOnComplete{EmitTo: "runs", WaitForChecks: &catalog.OnCompleteWaitForChecks{RepositoryParam: "repository", NumberParam: "number"}},
	}
)

func withParams(t orchestrator.AcceptedTrigger, kv ...string) orchestrator.AcceptedTrigger {
	params := map[string]string{}
	for k, v := range t.Params {
		params[k] = v
	}
	for i := 0; i < len(kv); i += 2 {
		params[kv[i]] = kv[i+1]
	}
	t.Params = params
	return t
}

func completedRun(trigger orchestrator.AcceptedTrigger) CompletedRun {
	return CompletedRun{Envelope: webhookEnvelope("delivery-123"), Sender: &orchestrator.SenderClaims{Login: "alice"}, Trigger: trigger, Finished: FinishedRun{Status: "succeeded"}}
}

func TestPlanHold(t *testing.T) {
	t.Run("holds a waitUntilClosed completion while the issue is open", func(t *testing.T) {
		h, e := newEffectsHarness()
		plan, err := e.PlanHold(ctx, completedRun(parkTrigger))
		require.NoError(t, err)
		require.Equal(t, HoldPlan{WaitFor: &IssueRef{"acme", "widgets", 5}, ParkedOn: &IssueRef{"acme", "widgets", 7}, Blocked: true}, plan)
		require.Equal(t, []IssueRef{{"acme", "widgets", 5}}, h.gh.StateCalls())
		require.Contains(t, h.rec.Logs(), "held until acme/widgets#5 is closed")
	})
	for _, c := range []struct{ name, waitFor, why string }{
		{"its own issue", "7", "its own issue"},
		{"an unusable number", "none", "are not a repository and number"},
	} {
		t.Run("does not wait on "+c.name, func(t *testing.T) {
			h, e := newEffectsHarness()
			plan, _ := e.PlanHold(ctx, completedRun(withParams(parkTrigger, "waitFor", c.waitFor)))
			require.False(t, plan.Holds())
			require.Contains(t, h.rec.Logs(), c.why)
		})
	}
	t.Run("does not wait on an issue that is already closed", func(t *testing.T) {
		h, e := newEffectsHarness()
		h.gh.issueClosed(5)
		plan, _ := e.PlanHold(ctx, completedRun(parkTrigger))
		require.False(t, plan.Holds())
		require.Contains(t, h.rec.Logs(), "is already closed")
	})
	t.Run("holds when the issue's state can't be read", func(t *testing.T) {
		h, e := newEffectsHarness()
		h.gh.setIssueState(func(string, string, int) (github.IssueState, error) { return "", errors.New("502") })
		plan, _ := e.PlanHold(ctx, completedRun(parkTrigger))
		require.NotNil(t, plan.WaitFor)
		require.Len(t, h.rec.Reported(), 1)
	})
	t.Run("refuses a wait cycle: #7 waiting on #5 while #5 waits on #7 (through #9)", func(t *testing.T) {
		h, e := newEffectsHarness()
		h.starter.held = []HeldMemo{{ParkedOn: "acme/widgets#5", WaitFor: "acme/widgets#9"}, {ParkedOn: "acme/widgets#9", WaitFor: "acme/widgets#7"}}
		plan, _ := e.PlanHold(ctx, completedRun(parkTrigger))
		require.False(t, plan.Holds())
		require.Contains(t, h.rec.Logs(), "acme/widgets#5 is already waiting on acme/widgets#7; that would be a cycle")
	})
	t.Run("a loop among other holds is not a cycle through this one", func(t *testing.T) {
		h, e := newEffectsHarness()
		h.starter.held = []HeldMemo{{ParkedOn: "acme/widgets#5", WaitFor: "acme/widgets#9"}, {ParkedOn: "acme/widgets#9", WaitFor: "acme/widgets#5"}}
		plan, _ := e.PlanHold(ctx, completedRun(parkTrigger))
		require.NotNil(t, plan.WaitFor)
	})
	t.Run("waitForChecks: the PR and its timeout (60 minutes unless set)", func(t *testing.T) {
		h, e := newEffectsHarness()
		plan, _ := e.PlanHold(ctx, completedRun(checksTrigger))
		require.Equal(t, &ChecksHold{PR: IssueRef{"acme", "widgets", 12}, TimeoutMs: 3_600_000}, plan.WaitForChecks)
		require.False(t, plan.Blocked, "the checks wait does not reset the depth")
		require.Contains(t, h.rec.Logs(), "held until the checks on acme/widgets#12 finish (at most 60 minutes)")
		ten := 10
		custom := checksTrigger
		custom.OnComplete = &catalog.EventTriggerOnComplete{EmitTo: "runs", WaitForChecks: &catalog.OnCompleteWaitForChecks{RepositoryParam: "repository", NumberParam: "number", TimeoutMinutes: &ten}}
		plan, _ = e.PlanHold(ctx, completedRun(custom))
		require.Equal(t, int64(600_000), plan.WaitForChecks.TimeoutMs)
	})
	for _, kv := range [][]string{{"number", "none"}, {"repository", "not a repo"}} {
		t.Run("waitForChecks with "+kv[0]+" unusable publishes at once without body.checks", func(t *testing.T) {
			h, e := newEffectsHarness()
			plan, _ := e.PlanHold(ctx, completedRun(withParams(checksTrigger, kv...)))
			require.False(t, plan.Holds())
			require.Regexp(t, `not waiting for checks .*publishing without body.checks`, h.rec.Logs())
		})
	}
	t.Run("serialize: the queue is <group>:<key>; an empty key does not serialize", func(t *testing.T) {
		h, e := newEffectsHarness()
		plan, _ := e.PlanHold(ctx, completedRun(intakeTrigger))
		require.Equal(t, HoldPlan{Queue: "coord:acme/widgets"}, plan)
		plan, _ = e.PlanHold(ctx, completedRun(withParams(intakeTrigger, "repository", "")))
		require.False(t, plan.Holds())
		require.Contains(t, h.rec.Logs(), "not serializing (param repository is empty)")
	})
}

func TestHoldState(t *testing.T) {
	h, e := newEffectsHarness()
	waitFor, parked := IssueRef{"acme", "widgets", 5}, &IssueRef{"acme", "widgets", 7}
	require.Equal(t, HoldWaiting, e.HoldState(ctx, waitFor, parked))
	h.gh.issueClosed(5)
	require.Equal(t, HoldReleased, e.HoldState(ctx, waitFor, parked))
	h.gh.issueClosed(7)
	require.Equal(t, HoldAbandoned, e.HoldState(ctx, waitFor, parked))
	h.gh.setIssueState(func(string, string, int) (github.IssueState, error) { return "", errors.New("502") })
	require.Equal(t, HoldWaiting, e.HoldState(ctx, waitFor, parked), "an unreadable state keeps it waiting")
}

func TestReadChecks(t *testing.T) {
	sha := "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
	pr := IssueRef{"acme", "widgets", 12}
	h, e := newEffectsHarness()
	h.gh.setPullRequest(func(string, string, int) (*github.PullRequestState, error) {
		return &github.PullRequestState{Number: 12, State: "open", HeadSHA: sha}, nil
	})
	h.gh.setChecks(func(string) (github.CommitChecks, error) {
		return github.CommitChecks{CheckRuns: []github.CheckRunInfo{{ID: 1, Name: "build", Status: "completed", Conclusion: "success"}, {ID: 2, Name: "test", Status: "in_progress"}}}, nil
	})
	r, err := e.ReadChecks(ctx, pr)
	require.NoError(t, err)
	require.Equal(t, github.ChecksReading{State: github.ChecksPending, HeadSHA: sha, Failing: []string{}, Pending: []string{"test"}}, r)
	require.Equal(t, []string{sha}, h.gh.CheckCalls())

	h.gh.setPullRequest(func(string, string, int) (*github.PullRequestState, error) {
		return &github.PullRequestState{Number: 12, State: "closed", HeadSHA: sha}, nil
	})
	r, _ = e.ReadChecks(ctx, pr)
	require.Equal(t, github.ChecksReading{State: github.ChecksClosed, HeadSHA: sha, Failing: []string{}, Pending: []string{}}, r)
	h.gh.setPullRequest(func(string, string, int) (*github.PullRequestState, error) { return nil, nil })
	r, _ = e.ReadChecks(ctx, pr)
	require.Equal(t, github.ChecksClosed, r.State, "gone reads as closed")

	h.gh.setPullRequest(func(string, string, int) (*github.PullRequestState, error) {
		return &github.PullRequestState{Number: 12, State: "open", HeadSHA: "nope"}, nil
	})
	_, err = e.ReadChecks(ctx, pr)
	require.ErrorContains(t, err, "has no readable head commit")
	h.gh.setPullRequest(func(string, string, int) (*github.PullRequestState, error) {
		return nil, errors.New("GitHub GET failed: 502")
	})
	_, err = e.ReadChecks(ctx, pr)
	require.Error(t, err, "a failed read is never a state")
}

func TestCommentChainDropped(t *testing.T) {
	h, e := newEffectsHarness()
	e.CommentChainDropped(ctx, completedRun(intakeTrigger), nil)
	require.Contains(t, h.gh.Comments()[0].Body, "could not be delivered after retrying for 24 hours")
	noReply := intakeTrigger
	noReply.Reply = nil
	e.CommentChainDropped(ctx, completedRun(noReply), &IssueRef{"acme", "widgets", 9})
	require.Equal(t, 9, h.gh.Comments()[1].Number, "falls back to the parked issue")
}

// --- run-completion events (docs/adr/0052 §1) --------------------------------

var (
	triageTrigger = orchestrator.AcceptedTrigger{
		Name:       "github-issue-triage",
		SessionID:  "github:acme/widgets#7",
		Reply:      &catalog.RenderedReply{GitHub: &catalog.RenderedGitHubReply{Repository: "acme/widgets", IssueNumber: 7, RemoveLabel: "ai-triage"}},
		Params:     map[string]string{"repository": "acme/widgets", "number": "7"},
		OnComplete: &catalog.EventTriggerOnComplete{EmitTo: "runs"},
	}
	reviewTrigger = orchestrator.AcceptedTrigger{
		Name:       "factory-review",
		SessionID:  "github:acme/widgets#12",
		Reply:      &catalog.RenderedReply{GitHub: &catalog.RenderedGitHubReply{Repository: "acme/widgets", IssueNumber: 12, RemoveLabel: "ai-review"}},
		Params:     map[string]string{"repository": "acme/widgets", "number": "12"},
		OnComplete: &catalog.EventTriggerOnComplete{EmitTo: "runs"},
	}
	phaseTrigger = orchestrator.AcceptedTrigger{
		Name:       "factory-next-phase",
		SessionID:  "github:acme/widgets#7",
		Reply:      &catalog.RenderedReply{GitHub: &catalog.RenderedGitHubReply{Repository: "acme/widgets", IssueNumber: 7}},
		Params:     map[string]string{"repository": "acme/widgets", "number": "7"},
		OnComplete: &catalog.EventTriggerOnComplete{EmitTo: "runs", NewSegment: true},
	}
)

// runEventFrom is the run event a completion of trigger publishes, as the
// next hop receives it (round-tripped through JSON, as through the engine).
func roundTrip(t *testing.T, e catalog.Envelope) catalog.Envelope {
	t.Helper()
	b, err := json.Marshal(e)
	require.NoError(t, err)
	var out catalog.Envelope
	require.NoError(t, json.Unmarshal(b, &out))
	return out
}

func chainJSON(t *testing.T, e catalog.Envelope) map[string]any {
	t.Helper()
	return roundTrip(t, e).Body.(map[string]any)["chain"].(map[string]any)
}

func TestEmitRunEvent(t *testing.T) {
	pr := map[string]any{"pullRequest": map[string]any{"number": float64(12), "url": "https://github.com/acme/widgets/pull/12"}, "madeNewCommits": true}

	t.Run("publishes the finished run with trigger, status, params, outcome and a new chain", func(t *testing.T) {
		h, e := newEffectsHarness()
		c := completedRun(triageTrigger)
		c.Finished.Outcome = pr
		require.Equal(t, EmitNotAccepted, e.EmitRunEvent(ctx, c, EmitOptions{}), "ignored")
		sub := h.orch.Submits()[0]
		got := roundTrip(t, sub.Envelope)
		require.Equal(t, catalog.Envelope{
			Source: "runs", Kind: "run", ID: "00000000-0000-4000-8000-000000000001", Time: "2026-01-01T00:00:00.000Z",
			Headers: map[string]string{}, Sender: map[string]any{"login": "alice", "isBot": false}, Repository: "acme/widgets",
			Body: map[string]any{
				"trigger": "github-issue-triage", "status": "succeeded",
				"params":  map[string]any{"repository": "acme/widgets", "number": "7"},
				"outcome": pr,
				"chain": map[string]any{"id": "delivery-123", "depth": float64(1), "counts": map[string]any{"github-issue-triage": float64(1)},
					"origin": map[string]any{"login": "alice", "repository": "acme/widgets"}},
			},
		}, got)
		// Relayed with the re-verified sender, exactly as a webhook's.
		require.Equal(t, &orchestrator.SenderClaims{Login: "alice"}, sub.Sender)
		require.Equal(t, []string{"alice"}, h.resolver.Calls())
		require.Equal(t, "acme", h.resolver.repos[0].Owner)
	})
	t.Run("carries the origin's account id and vouches for its subject on every hop", func(t *testing.T) {
		h, e := newEffectsHarness(func(o *EffectsOptions) { o.SenderSubjects = &fakeSubjects{subjects: []string{"openwebui:alice"}} })
		c := completedRun(triageTrigger)
		c.Sender = &orchestrator.SenderClaims{Login: "alice", AccountID: "583231"}
		e.EmitRunEvent(ctx, c, EmitOptions{})
		sub := h.orch.Submits()[0]
		require.Equal(t, map[string]any{"login": "alice", "accountId": "583231", "repository": "acme/widgets"}, chainJSON(t, sub.Envelope)["origin"])
		require.Equal(t, &orchestrator.SenderClaims{Login: "alice", AccountID: "583231", Subject: "openwebui:alice", SubjectStatus: "linked"}, sub.Sender)
	})
	t.Run("publishes a failed run too, with outcome {}", func(t *testing.T) {
		h, e := newEffectsHarness()
		c := completedRun(triageTrigger)
		c.Finished = FinishedRun{Status: "failed"}
		e.EmitRunEvent(ctx, c, EmitOptions{})
		body := roundTrip(t, h.orch.Submits()[0].Envelope).Body.(map[string]any)
		require.Equal(t, "failed", body["status"])
		require.Equal(t, map[string]any{}, body["outcome"])
	})
	for _, c := range []struct{ name, emitTo, why string }{
		{"a missing source", "nope", "no such usable EventSource"},
		{"a webhook source", "github", "source is kind webhook, not run"},
		{"a cron source", "nightly", "source is kind cron, not run"},
	} {
		t.Run("skips (and logs) emitTo naming "+c.name, func(t *testing.T) {
			h, e := newEffectsHarness()
			trigger := triageTrigger
			trigger.OnComplete = &catalog.EventTriggerOnComplete{EmitTo: c.emitTo}
			require.Equal(t, EmitNotAccepted, e.EmitRunEvent(ctx, completedRun(trigger), EmitOptions{}))
			require.Contains(t, h.rec.Logs(), c.why)
			require.Empty(t, h.orch.Submits())
		})
	}
	t.Run("can't emit for a chain with no verified human (a cron tick)", func(t *testing.T) {
		h, e := newEffectsHarness()
		c := completedRun(triageTrigger)
		c.Sender = nil
		require.Equal(t, EmitNotAccepted, e.EmitRunEvent(ctx, c, EmitOptions{}))
		require.Contains(t, h.rec.Logs(), "skipped (the chain has no verified human sender to act as)")
	})
	t.Run("can't emit for an unreadable chain", func(t *testing.T) {
		h, e := newEffectsHarness()
		c := completedRun(triageTrigger)
		c.Envelope = catalog.Envelope{Kind: "run", Body: map[string]any{"chain": map[string]any{"id": "x", "depth": -1}}}
		require.Equal(t, EmitNotAccepted, e.EmitRunEvent(ctx, c, EmitOptions{}))
		require.Contains(t, h.rec.Logs(), "skipped (the run's chain metadata is unreadable)")
	})
	t.Run("drops the hop when the origin no longer verifies, and says so on the issue", func(t *testing.T) {
		h, e := newEffectsHarness()
		h.resolver.thenAnswer(false)
		require.Equal(t, EmitNotAccepted, e.EmitRunEvent(ctx, completedRun(triageTrigger), EmitOptions{}))
		require.Contains(t, h.rec.Logs(), "dropped, chain origin alice no longer verifies")
		require.Empty(t, h.orch.Submits())
		require.Contains(t, h.gh.Comments()[0].Body, "alice could not be re-verified")
	})

	// hop publishes trigger's completion of a run started by `from`.
	hop := func(t *testing.T, e *RunEffects, h *effectsHarness, from catalog.Envelope, trigger orchestrator.AcceptedTrigger, opts EmitOptions) (EmitResult, catalog.Envelope) {
		t.Helper()
		c := completedRun(trigger)
		c.Envelope = from
		before := len(h.orch.Submits())
		result := e.EmitRunEvent(ctx, c, opts)
		subs := h.orch.Submits()
		if len(subs) == before {
			return result, catalog.Envelope{}
		}
		return result, roundTrip(t, subs[len(subs)-1].Envelope)
	}

	t.Run("a run started by a run event publishes the next hop: depth and that trigger's count go up, origin is kept", func(t *testing.T) {
		h, e := newEffectsHarness()
		_, first := hop(t, e, h, webhookEnvelope("delivery-123"), triageTrigger, EmitOptions{})
		_, second := hop(t, e, h, first, reviewTrigger, EmitOptions{})
		_, third := hop(t, e, h, second, reviewTrigger, EmitOptions{})
		require.Equal(t, map[string]any{"id": "delivery-123", "depth": float64(2),
			"counts": map[string]any{"github-issue-triage": float64(1), "factory-review": float64(1)},
			"origin": map[string]any{"login": "alice", "repository": "acme/widgets"}}, chainJSON(t, second))
		require.Equal(t, float64(3), chainJSON(t, third)["depth"])
		require.Equal(t, map[string]any{"github-issue-triage": float64(1), "factory-review": float64(2)}, chainJSON(t, third)["counts"])
		for _, s := range h.orch.Submits() {
			require.Equal(t, &orchestrator.SenderClaims{Login: "alice"}, s.Sender)
			require.Equal(t, map[string]any{"login": "alice", "isBot": false}, s.Envelope.Sender)
		}
	})
	t.Run("drops a hop past the depth cap and comments on the run's issue/PR; allows one right up to it", func(t *testing.T) {
		h, e := newEffectsHarness(func(o *EffectsOptions) { o.RunEventMaxDepth = 2 })
		_, first := hop(t, e, h, webhookEnvelope("delivery-123"), triageTrigger, EmitOptions{})
		_, second := hop(t, e, h, first, reviewTrigger, EmitOptions{})
		require.Equal(t, float64(2), chainJSON(t, second)["depth"])
		result, third := hop(t, e, h, second, reviewTrigger, EmitOptions{})
		require.Equal(t, EmitNotAccepted, result)
		require.Empty(t, third.Kind)
		require.Contains(t, h.rec.Logs(), "dropped, chain delivery-123 would reach depth 3 (max 2)")
		require.Equal(t, commentCall{"acme", "widgets", 12, "Stopped the automated chain here: it exceeded 2 steps."}, h.gh.Comments()[0])
	})
	t.Run("resetDepth (a wait that really blocked) restarts the depth, keeping counts", func(t *testing.T) {
		h, e := newEffectsHarness(func(o *EffectsOptions) { o.RunEventMaxDepth = 1 })
		_, first := hop(t, e, h, webhookEnvelope("delivery-123"), triageTrigger, EmitOptions{})
		_, second := hop(t, e, h, first, parkTrigger, EmitOptions{ResetDepth: true})
		require.Equal(t, float64(1), chainJSON(t, second)["depth"])
		require.Equal(t, map[string]any{"github-issue-triage": float64(1), "factory-park": float64(1)}, chainJSON(t, second)["counts"])
	})
	t.Run("newSegment restarts the depth and counts a segment; a normal hop carries segments through", func(t *testing.T) {
		h, e := newEffectsHarness(func(o *EffectsOptions) { o.RunEventMaxDepth = 2 })
		_, a := hop(t, e, h, webhookEnvelope("delivery-123"), triageTrigger, EmitOptions{})
		_, b := hop(t, e, h, a, reviewTrigger, EmitOptions{})
		_, c := hop(t, e, h, b, phaseTrigger, EmitOptions{})
		_, d := hop(t, e, h, c, reviewTrigger, EmitOptions{})
		require.NotContains(t, chainJSON(t, a), "segments")
		require.NotContains(t, chainJSON(t, b), "segments")
		require.Equal(t, map[string]any{"id": "delivery-123", "depth": float64(1), "segments": float64(1),
			"counts": map[string]any{"github-issue-triage": float64(1), "factory-review": float64(1), "factory-next-phase": float64(1)},
			"origin": map[string]any{"login": "alice", "repository": "acme/widgets"}}, chainJSON(t, c))
		require.Equal(t, float64(2), chainJSON(t, d)["depth"])
		require.Equal(t, float64(1), chainJSON(t, d)["segments"])
	})
	t.Run("a newSegment wait that really blocked restarts the depth once and still counts the segment", func(t *testing.T) {
		h, e := newEffectsHarness()
		park := parkTrigger
		park.OnComplete = &catalog.EventTriggerOnComplete{EmitTo: "runs", NewSegment: true, WaitUntilClosed: parkTrigger.OnComplete.WaitUntilClosed}
		_, a := hop(t, e, h, webhookEnvelope("delivery-123"), triageTrigger, EmitOptions{})
		_, b := hop(t, e, h, a, park, EmitOptions{ResetDepth: true})
		require.Equal(t, float64(1), chainJSON(t, b)["depth"])
		require.Equal(t, float64(1), chainJSON(t, b)["segments"])
	})
	t.Run("drops a completion past the segment cap (default 8) and comments", func(t *testing.T) {
		h, e := newEffectsHarness()
		from := webhookEnvelope("delivery-123")
		for i := 1; i <= 8; i++ {
			_, from = hop(t, e, h, from, phaseTrigger, EmitOptions{})
			require.Equal(t, float64(i), chainJSON(t, from)["segments"])
		}
		result, _ := hop(t, e, h, from, phaseTrigger, EmitOptions{})
		require.Equal(t, EmitNotAccepted, result)
		require.Contains(t, h.rec.Logs(), "would reach segment 9 (max 8)")
		require.Equal(t, commentCall{"acme", "widgets", 7, "Stopped the automated chain here: it exceeded 8 phases."}, h.gh.Comments()[0])
	})
	t.Run("body.checks only when a checks hold ran", func(t *testing.T) {
		h, e := newEffectsHarness()
		checks := &github.ChecksBody{State: github.ChecksPassing, HeadSHA: "a", Failing: []string{}, Pending: []string{}}
		_, ev := hop(t, e, h, webhookEnvelope("d"), checksTrigger, EmitOptions{Checks: checks})
		require.Equal(t, map[string]any{"state": "passing", "headSha": "a", "failing": []any{}, "pending": []any{}}, ev.Body.(map[string]any)["checks"])
		_, ev = hop(t, e, h, webhookEnvelope("d"), checksTrigger, EmitOptions{})
		require.NotContains(t, ev.Body.(map[string]any), "checks")
	})

	t.Run("outcomes", func(t *testing.T) {
		hold := &QueueHold{Queue: "coord:acme/widgets", Holder: "held"}
		h, e := newEffectsHarness()
		h.orch.setSubmit(accepting(reviewTrigger, reviewTrigger))
		require.Equal(t, EmitAccepted, e.EmitRunEvent(ctx, completedRun(triageTrigger), EmitOptions{HoldsQueue: hold}))
		require.Equal(t, hold, h.starter.starts[0].HoldsQueue, "the run it started holds the queue")
		h.starter.err = errors.New("temporal unreachable")
		require.Equal(t, EmitAcceptedNotStarted, e.EmitRunEvent(ctx, completedRun(triageTrigger), EmitOptions{HoldsQueue: hold}))
		require.Contains(t, h.rec.Logs(), "accepted, but its run could not be started")
		h.orch.setSubmit(func(int, catalog.Envelope) (orchestrator.EventSubmitResult, error) {
			return orchestrator.EventSubmitResult{Kind: orchestrator.SubmitRejected, Error: "bad"}, nil
		})
		require.Equal(t, EmitNotAccepted, e.EmitRunEvent(ctx, completedRun(triageTrigger), EmitOptions{}))
		h.orch.setSubmit(func(int, catalog.Envelope) (orchestrator.EventSubmitResult, error) {
			return orchestrator.EventSubmitResult{}, errors.New("404 not found")
		})
		require.Equal(t, EmitFailed, e.EmitRunEvent(ctx, completedRun(triageTrigger), EmitOptions{}))
	})
}

func TestEmitRunEventInFlight(t *testing.T) {
	reading := intakeTrigger
	reading.OnComplete = &catalog.EventTriggerOnComplete{EmitTo: "runs", Serialize: intakeTrigger.OnComplete.Serialize,
		InFlight: &catalog.OnCompleteInFlight{RepositoryParam: "repository", NumberParam: "number", IssueLabels: []string{"ai-triage", "ai-waiting"}}}
	hold := &QueueHold{Queue: "coord:acme/widgets", Holder: "held"}

	t.Run("reads the board, leaves out the run's own issue, and keeps the queue for a busy board", func(t *testing.T) {
		h, e := newEffectsHarness()
		h.gh.OpenWork = func() (github.OpenWork, error) {
			return github.OpenWork{PullRequests: []int{12}, Issues: []int{7, 9}}, nil
		}
		h.orch.setSubmit(accepting(reviewTrigger))
		require.Equal(t, EmitAccepted, e.EmitRunEvent(ctx, completedRun(reading), EmitOptions{HoldsQueue: hold}))
		require.Equal(t, [][]string{{"ai-triage", "ai-waiting"}}, h.gh.workCalls)
		body := roundTrip(t, h.orch.Submits()[0].Envelope).Body.(map[string]any)
		require.Equal(t, map[string]any{"pullRequests": []any{float64(12)}, "issues": []any{float64(9)}}, body["inFlight"])
		require.Equal(t, hold, h.starter.starts[0].HoldsQueue)
	})
	t.Run("on an empty board, the run it starts does not hold the queue", func(t *testing.T) {
		h, e := newEffectsHarness()
		h.gh.OpenWork = func() (github.OpenWork, error) { return github.OpenWork{PullRequests: []int{}, Issues: []int{7}}, nil }
		h.orch.setSubmit(accepting(reviewTrigger))
		require.Equal(t, EmitAcceptedQueueFree, e.EmitRunEvent(ctx, completedRun(reading), EmitOptions{HoldsQueue: hold}))
		require.Nil(t, h.starter.starts[0].HoldsQueue)
		body := roundTrip(t, h.orch.Submits()[0].Envelope).Body.(map[string]any)
		require.Equal(t, map[string]any{"pullRequests": []any{}, "issues": []any{}}, body["inFlight"])
		require.Contains(t, h.rec.Logs(), "nothing in flight in acme/widgets")
	})
	t.Run("leaves inFlight out when GitHub cannot be read, so the board is never mistaken for empty", func(t *testing.T) {
		h, e := newEffectsHarness()
		h.gh.OpenWork = func() (github.OpenWork, error) { return github.OpenWork{}, errors.New("502") }
		e.EmitRunEvent(ctx, completedRun(reading), EmitOptions{})
		require.NotContains(t, roundTrip(t, h.orch.Submits()[0].Envelope).Body.(map[string]any), "inFlight")
		require.Contains(t, h.rec.Logs(), "in-flight work could not be read")
	})
	t.Run("leaves it out when its params are unusable", func(t *testing.T) {
		h, e := newEffectsHarness()
		e.EmitRunEvent(ctx, completedRun(withParams(reading, "number", "x")), EmitOptions{})
		require.NotContains(t, roundTrip(t, h.orch.Submits()[0].Envelope).Body.(map[string]any), "inFlight")
		require.Contains(t, h.rec.Logs(), "in-flight work not read")
	})
}

// --- conflicts (docs/adr/0055 §1) ------------------------------------------

func dirtyPR() *github.PullRequestState {
	f := false
	return &github.PullRequestState{
		Number: 12, State: "open", Title: "Add widgets", URL: "https://github.com/acme/widgets/pull/12",
		Mergeable: &f, MergeableState: "dirty", BaseRef: "main", BaseSHA: "base1", HeadRef: "feature", HeadSHA: "head1",
		Labels: []string{}, Assignees: []github.Assignee{{Login: "alice", ID: 42}},
	}
}

func conflictsHarness(pr func(*github.PullRequestState), actors map[string]string) (*effectsHarness, *RunEffects) {
	h, e := newEffectsHarness()
	h.gh.Search = func() ([]github.PullRequestRef, error) {
		return []github.PullRequestRef{{Owner: "acme", Repo: "widgets", Number: 12}}, nil
	}
	h.gh.setPullRequest(func(string, string, int) (*github.PullRequestState, error) {
		p := dirtyPR()
		if pr != nil {
			pr(p)
		}
		return p, nil
	})
	h.gh.Actors = func() (map[string]string, error) { return actors, nil }
	return h, e
}

func TestFindConflicts(t *testing.T) {
	spec := ConflictsSpec{Author: "app/k5s-bot", SkipLabels: []string{"ai-triage"}}
	appAssigned := map[string]string{"alice": "k5s-bot[bot]", "mallory": "k5s-bot[bot]"}

	t.Run("finds a conflicting PR with an App-assigned assignee who verifies", func(t *testing.T) {
		h, e := conflictsHarness(nil, appAssigned)
		found := e.FindConflicts(ctx, "pr-conflicts", spec)
		require.Len(t, found, 1)
		require.Equal(t, ConflictAssignee{Login: "alice", AccountID: "42"}, found[0].Assignee)
		require.Equal(t, "pr-conflicts:acme/widgets#12@base1", found[0].MarkKey)
		require.Equal(t, 1, h.gh.Searches())
	})
	tru := true
	for name, patch := range map[string]func(*github.PullRequestState){
		"mergeable":             func(p *github.PullRequestState) { p.Mergeable, p.MergeableState = &tru, "clean" },
		"not computed yet":      func(p *github.PullRequestState) { p.Mergeable, p.MergeableState = nil, "unknown" },
		"a draft":               func(p *github.PullRequestState) { p.Draft = true },
		"carrying a skip label": func(p *github.PullRequestState) { p.Labels = []string{"ai-triage"} },
		"unassigned":            func(p *github.PullRequestState) { p.Assignees = nil },
		"assigned only to someone who does not verify": func(p *github.PullRequestState) {
			p.Assignees = []github.Assignee{{Login: "mallory", ID: 1}}
		},
	} {
		t.Run("skips a PR that is "+name, func(t *testing.T) {
			_, e := conflictsHarness(patch, appAssigned)
			require.Empty(t, e.FindConflicts(ctx, "pr-conflicts", spec))
		})
	}
	t.Run("skips an assignee a person assigned, even one who verifies", func(t *testing.T) {
		h, e := conflictsHarness(nil, map[string]string{"alice": "some-triager"})
		require.Empty(t, e.FindConflicts(ctx, "pr-conflicts", spec))
		require.Contains(t, h.rec.Logs(), "not running as assignee alice (assigned by some-triager, not k5s-bot[bot])")
	})
	t.Run("uses the App-assigned assignee and passes over one a person added", func(t *testing.T) {
		_, e := conflictsHarness(func(p *github.PullRequestState) {
			p.Assignees = []github.Assignee{{Login: "mallory", ID: 1}, {Login: "alice", ID: 42}}
		}, map[string]string{"mallory": "some-triager", "alice": "K5S-Bot[bot]"})
		found := e.FindConflicts(ctx, "pr-conflicts", spec)
		require.Len(t, found, 1)
		require.Equal(t, "alice", found[0].Assignee.Login)
	})
	t.Run("a failed search or PR read is reported, not fatal", func(t *testing.T) {
		h, e := conflictsHarness(nil, appAssigned)
		h.gh.setPullRequest(func(string, string, int) (*github.PullRequestState, error) { return nil, errors.New("502") })
		require.Empty(t, e.FindConflicts(ctx, "pr-conflicts", spec))
		h.gh.Search = func() ([]github.PullRequestRef, error) { return nil, errors.New("search down") }
		require.Empty(t, e.FindConflicts(ctx, "pr-conflicts", spec))
		require.Len(t, h.rec.Reported(), 2)
	})
}

func TestEmitConflictEvent(t *testing.T) {
	h, e := newEffectsHarness()
	c := ConflictCandidate{Owner: "acme", Repo: "widgets", PR: *dirtyPR(), Assignee: ConflictAssignee{Login: "alice", AccountID: "42"}, MarkKey: "k"}
	require.True(t, e.EmitConflictEvent(ctx, "pr-conflicts", c))
	sub := h.orch.Submits()[0]
	got := roundTrip(t, sub.Envelope)
	require.Equal(t, "pr-conflicts", got.Source)
	require.Equal(t, "conflict", got.Kind)
	require.Equal(t, map[string]any{"login": "alice", "isBot": false}, got.Sender)
	require.Equal(t, "acme/widgets", got.Repository)
	require.Equal(t, map[string]any{"pullRequest": map[string]any{
		"number": float64(12), "url": "https://github.com/acme/widgets/pull/12", "title": "Add widgets",
		"baseRef": "main", "baseSha": "base1", "headRef": "feature", "headSha": "head1",
	}}, got.Body)
	require.Equal(t, "alice", sub.Sender.Login)
	require.Equal(t, "42", sub.Sender.AccountID)
	require.Contains(t, h.rec.Logs(), "acme/widgets#12 conflicts with main@base1; emitting a conflict event as alice")

	h.orch.setSubmit(func(int, catalog.Envelope) (orchestrator.EventSubmitResult, error) {
		return orchestrator.EventSubmitResult{}, errors.New("down")
	})
	require.False(t, e.EmitConflictEvent(ctx, "pr-conflicts", c), "unreachable: retried next sweep")
}

func TestConflictsSource(t *testing.T) {
	h, e := newEffectsHarness()
	require.Equal(t, &ConflictsSpec{Author: "app/k5s-bot", IntervalMs: 300_000, SkipLabels: []string{"ai-triage"}}, e.ConflictsSource("pr-conflicts"))
	require.Nil(t, e.ConflictsSource("runs"))
	h.sources.remove("pr-conflicts")
	require.Nil(t, e.ConflictsSource("pr-conflicts"))
}
