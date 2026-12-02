package runs

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"net/url"
	"regexp"
	"slices"
	"strings"
	"time"

	"github.com/google/uuid"
	"go.opentelemetry.io/otel/trace"

	"github.com/aktisai/orchestrator/engines/temporal/internal/catalog"
	"github.com/aktisai/orchestrator/engines/temporal/internal/integrationgw/claudeauth"
	"github.com/aktisai/orchestrator/engines/temporal/internal/integrationgw/eventsources"
	"github.com/aktisai/orchestrator/engines/temporal/internal/integrationgw/github"
	"github.com/aktisai/orchestrator/engines/temporal/internal/integrationgw/identity"
	"github.com/aktisai/orchestrator/engines/temporal/internal/integrationgw/orchestrator"
	"github.com/aktisai/orchestrator/engines/temporal/internal/integrationgw/sessionpage"
	"github.com/aktisai/orchestrator/engines/temporal/internal/rbac"
)

const (
	// EventSignatureHeader carries a signed `reply.http` callback's HMAC.
	EventSignatureHeader = "x-event-signature"
	httpReplyTimeout     = 10 * time.Second
	// DefaultRunEventMaxDepth is RUN_EVENT_MAX_DEPTH's default.
	DefaultRunEventMaxDepth = 12
	// DefaultRunEventMaxSegments is RUN_EVENT_MAX_SEGMENTS's default.
	DefaultRunEventMaxSegments = 8
	// DefaultResumeWait is how long a parked turn waits for the user to
	// finish linking their account before giving up (they can always
	// re-trigger later). Matches the link flow's own ~10-minute expiry.
	DefaultResumeWait = 10 * time.Minute
)

// GitHub is the slice of github.Client the run effects use.
type GitHub interface {
	PostIssueComment(ctx context.Context, owner, repo string, issueNumber int, body string) (int64, error)
	UpdateIssueComment(ctx context.Context, owner, repo string, commentID int64, body string) error
	RemoveIssueLabel(ctx context.Context, owner, repo string, issueNumber int, label string) error
	AddIssueLabels(ctx context.Context, owner, repo string, issueNumber int, labels []string) error
	AddIssueAssignees(ctx context.Context, owner, repo string, issueNumber int, assignees []string) error
	GetIssueState(ctx context.Context, owner, repo string, number int) (github.IssueState, error)
	SearchOpenPullRequests(ctx context.Context, author string) ([]github.PullRequestRef, error)
	GetPullRequest(ctx context.Context, owner, repo string, number int) (*github.PullRequestState, error)
	GetAssignmentActors(ctx context.Context, owner, repo string, number int) (map[string]string, error)
	ListOpenWork(ctx context.Context, owner, repo string, issueLabels []string) (github.OpenWork, error)
	GetCommitChecks(ctx context.Context, owner, repo, sha string) (github.CommitChecks, error)
}

var _ GitHub = (*github.Client)(nil)

// Orchestrator is the slice of orchestrator.Client the run effects use.
type Orchestrator interface {
	SubmitEvent(ctx context.Context, event catalog.Envelope, sender *orchestrator.SenderClaims, traceparent string) (orchestrator.EventSubmitResult, error)
	Poll(ctx context.Context, id string, hooks orchestrator.PollHooks) orchestrator.InvokeResult
}

var _ Orchestrator = (*orchestrator.Client)(nil)

// SenderSubjects maps a verified sender's account id to the subjects their
// links live under (docs/adr/0049 §5): the identity-link store.
type SenderSubjects interface {
	FindSubjectsByAccount(ctx context.Context, provider, accountID string) ([]string, error)
}

// RunStarter starts the workflows the gateway's runs live in
// (*TemporalRuns).
type RunStarter interface {
	// StartEventRun starts one accepted event's run (its Settings are the
	// starter's). Idempotent per invocation.
	StartEventRun(ctx context.Context, in EventRunInput) error
	// ListHeld is the holds of every completion now held (docs/adr/0055 §2),
	// for the cycle guard.
	ListHeld(ctx context.Context) ([]HeldMemo, error)
}

// Relay outcomes (WebhookOutcome.Relay).
const (
	RelayIgnored          = "ignored"
	RelayRejected         = "rejected"
	RelayFailed           = "failed"
	RelayIdentityRequired = "identity-required"
	RelayAccepted         = "accepted"
)

// WebhookOutcome is how a delivery is answered: a status (and optional JSON
// body) sent once the relay's accept is known, plus any work that continues
// after the response (an accepted run, an opt-in identity-error comment).
type WebhookOutcome struct {
	Status int
	// Body is JSON-encoded as the response, when set.
	Body any
	// After, when set, runs after the response is sent.
	After func(ctx context.Context) error
	// Relay is how the orchestrator answered the relay ("" when nothing was
	// relayed).
	Relay string
}

// EffectsOptions configures RunEffects. Optional fields may be left zero.
type EffectsOptions struct {
	EventSources     eventsources.Lookup
	Secrets          eventsources.SecretLookup
	IdentityResolver identity.Resolver
	SenderSubjects   SenderSubjects
	Orchestrator     Orchestrator
	GitHub           GitHub
	// ReplyClient sends `reply.http` callbacks; it must not follow
	// redirects. Default: a client that doesn't, with a 10s timeout.
	ReplyClient   *http.Client
	SessionPages  sessionpage.Store
	PublicBaseURL string
	// ClaudeAuthStore is the store an identity-link wait watches (providers
	// `claude` and `claude-remote`).
	ClaudeAuthStore     claudeauth.Store
	ResumeWait          time.Duration
	RunEventMaxDepth    int
	RunEventMaxSegments int
	Runs                RunStarter
	Logf                func(line string)
	Report              func(err error)
	Now                 func() time.Time
	// NewID makes a run or conflict event's id (a UUID by default).
	NewID func() string
}

// RunEffects is every side effect of an event's run (docs/event-triggers.md
// §7), shared by the HTTP server (the relay, session-page turns) and the run
// activities. Best effort unless a method says otherwise: failures are
// reported, never returned.
type RunEffects struct {
	o EffectsOptions
}

// NewRunEffects builds RunEffects, filling defaults.
func NewRunEffects(o EffectsOptions) *RunEffects {
	if o.Logf == nil {
		o.Logf = func(line string) { log.Print(line) }
	}
	if o.Report == nil {
		o.Report = func(err error) { log.Print(err) }
	}
	if o.Now == nil {
		o.Now = time.Now
	}
	if o.NewID == nil {
		o.NewID = func() string { return uuid.NewString() }
	}
	if o.ReplyClient == nil {
		o.ReplyClient = &http.Client{
			Timeout:       httpReplyTimeout,
			CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
		}
	}
	if o.ResumeWait <= 0 {
		o.ResumeWait = DefaultResumeWait
	}
	if o.RunEventMaxDepth <= 0 {
		o.RunEventMaxDepth = DefaultRunEventMaxDepth
	}
	if o.RunEventMaxSegments <= 0 {
		o.RunEventMaxSegments = DefaultRunEventMaxSegments
	}
	return &RunEffects{o: o}
}

func (e *RunEffects) logf(format string, args ...any) { e.o.Logf(fmt.Sprintf(format, args...)) }

// best runs fn and reports its error.
func (e *RunEffects) best(fn func() error) {
	if err := fn(); err != nil {
		e.o.Report(err)
	}
}

func isoTime(t time.Time) string { return t.UTC().Format("2006-01-02T15:04:05.000Z") }

// ReadSecret reads one key of one Secret; "" when there is no secret source
// or it can't be read.
func (e *RunEffects) ReadSecret(ctx context.Context, name, key string, refresh bool) string {
	if e.o.Secrets == nil {
		return ""
	}
	v, ok := e.o.Secrets.Get(ctx, name, key, refresh)
	if !ok {
		return ""
	}
	return v
}

// ReplyTarget is `reply.github`, validated; an unusable one is logged and
// treated as absent.
func (e *RunEffects) ReplyTarget(trigger orchestrator.AcceptedTrigger) *GithubReplyTarget {
	target, problem := ReplyTargetOf(trigger)
	if problem != "" {
		e.o.Logf(problem)
	}
	return target
}

// RelayEvent sends the envelope to `/invoke` and handles the three §5
// outcomes. Only an accepted event has side effects -- its run, started as a
// workflow -- and only the ones its trigger's `reply` declares.
func (e *RunEffects) RelayEvent(ctx context.Context, envelope catalog.Envelope, sender *orchestrator.SenderClaims, span Span, holdsQueue *QueueHold) (WebhookOutcome, error) {
	submitted, err := e.o.Orchestrator.SubmitEvent(ctx, envelope, sender, span.Traceparent())
	e.logf("event %s/%s: trace %s", envelope.Source, envelope.ID, span.TraceID())
	if err != nil {
		// The TypeScript client answered an unreachable orchestrator as
		// kind "failed"; the Go client returns it as an error.
		submitted = orchestrator.EventSubmitResult{Kind: RelayFailed, Error: err.Error()}
	}
	span.Set(map[string]any{"aktis.event.outcome": submitted.Kind})
	switch submitted.Kind {
	case orchestrator.SubmitIgnored:
		e.logf("event %s/%s: no trigger matched (ignored)", envelope.Source, envelope.ID)
		return WebhookOutcome{Status: http.StatusAccepted, Relay: RelayIgnored}, nil
	case orchestrator.SubmitRejected:
		e.logf("event %s/%s: trigger matched but failed for this event (422): %s", envelope.Source, envelope.ID, submitted.Error)
		return WebhookOutcome{Status: http.StatusAccepted, Relay: RelayRejected}, nil
	case RelayFailed:
		e.logf("event %s/%s: relay failed: %s", envelope.Source, envelope.ID, submitted.Error)
		span.Fail("relay_failed")
		return WebhookOutcome{Status: http.StatusAccepted, Relay: RelayFailed}, nil
	case orchestrator.SubmitIdentityRequired:
		body := submitted.Identity
		login := "?"
		if sender != nil && sender.Login != "" {
			login = sender.Login
		}
		e.logf("event %s/%s: refused, %s for sender %s", envelope.Source, envelope.ID, body.Code, login)
		// docs/adr/0050 §4: a refused delivery is a short trace ending in an
		// error span that carries the code.
		span.Set(map[string]any{"aktis.identity_error": body.Code})
		span.Fail(body.Code)
		return WebhookOutcome{
			Status: http.StatusForbidden,
			Body:   body,
			After:  func(ctx context.Context) error { return e.PostIdentityError(ctx, *body) },
			Relay:  RelayIdentityRequired,
		}, nil
	case orchestrator.SubmitAccepted:
		trigger := orchestrator.AcceptedTrigger{}
		if submitted.Trigger != nil {
			trigger = *submitted.Trigger
		}
		span.Set(map[string]any{"aktis.trigger": trigger.Name, "aktis.invocation_id": submitted.ID})
		in := EventRunInput{
			InvocationID: submitted.ID,
			Envelope:     envelope,
			Sender:       sender,
			Trigger:      trigger,
			Traceparent:  span.Traceparent(),
			HoldsQueue:   holdsQueue,
		}
		return WebhookOutcome{
			Status: http.StatusAccepted,
			After:  func(ctx context.Context) error { return e.o.Runs.StartEventRun(ctx, in) },
			Relay:  RelayAccepted,
		}, nil
	}
	return WebhookOutcome{}, fmt.Errorf("event %s/%s: unexpected relay outcome %q", envelope.Source, envelope.ID, submitted.Kind)
}

// PostIdentityError: GitHub never reads a webhook's response body, so a
// trigger may opt in to having the 403's printable message posted where the
// sender will see it (`reply.github.onIdentityError`, docs/adr/0049).
func (e *RunEffects) PostIdentityError(ctx context.Context, body orchestrator.IdentityErrorBody) error {
	var parsed struct {
		Error struct {
			Trigger map[string]any `json:"trigger"`
		} `json:"error"`
	}
	if json.Unmarshal(body.Raw, &parsed) != nil || parsed.Error.Trigger == nil {
		return nil
	}
	accepted := orchestrator.ParseAcceptedTrigger(parsed.Error.Trigger)
	gh := e.ReplyTarget(*accepted)
	if gh == nil || !accepted.Reply.GitHub.OnIdentityError {
		return nil
	}
	_, err := e.o.GitHub.PostIssueComment(ctx, gh.Owner, gh.Repo, gh.IssueNumber, body.Message)
	return err
}

// SenderClaims is what the gateway vouches for about a verified sender
// (docs/adr/0049 §5): their login, and -- when the source extracts an
// account id -- the one subject that account is linked under, or why there
// isn't one. A lookup failure is "unavailable", which fails closed.
func (e *RunEffects) SenderClaims(ctx context.Context, sourceName, login, accountID string) orchestrator.SenderClaims {
	claims := orchestrator.SenderClaims{Login: login}
	if accountID == "" {
		return claims
	}
	claims.AccountID = accountID
	if e.o.SenderSubjects == nil {
		claims.SubjectStatus = rbac.SenderSubjectUnavailable
		return claims
	}
	subjects, err := e.o.SenderSubjects.FindSubjectsByAccount(ctx, "github", accountID)
	switch {
	case err != nil:
		e.o.Report(err)
		claims.SubjectStatus = rbac.SenderSubjectUnavailable
	case len(subjects) == 1:
		claims.Subject = subjects[0]
		claims.SubjectStatus = rbac.SenderSubjectLinked
	case len(subjects) > 1:
		e.logf("webhook %s: sender %s is linked under %d subjects (ambiguous)", sourceName, login, len(subjects))
		claims.SubjectStatus = rbac.SenderSubjectAmbiguous
	default:
		claims.SubjectStatus = rbac.SenderSubjectUnlinked
	}
	return claims
}

// --- the run's own steps ---------------------------------------------------

// Acknowledge posts the ack (+ session page link) and applies the status
// labels and assignees, at acceptance (docs/adr/0052 §3).
func (e *RunEffects) Acknowledge(ctx context.Context, trigger orchestrator.AcceptedTrigger) AckResult {
	gh := e.ReplyTarget(trigger)
	if gh == nil {
		return AckResult{}
	}
	pageURL := ""
	if gh.SessionPage && e.o.SessionPages != nil && e.o.PublicBaseURL != "" {
		// The issue follow-ups reply to is stored on the entry; it is never
		// derived from the session id (an operator template).
		entry := e.o.SessionPages.GetOrCreate(ctx, trigger.SessionID, sessionpage.IssueRef{Owner: gh.Owner, Repo: gh.Repo, IssueNumber: gh.IssueNumber})
		if entry.Token != "" {
			pageURL = strings.TrimRight(e.o.PublicBaseURL, "/") + "/sessions/" + entry.Token
		}
	}
	var parts []string
	if gh.Ack != "" {
		parts = append(parts, gh.Ack)
	}
	if pageURL != "" {
		parts = append(parts, "Follow along or send follow-ups: "+pageURL)
	}
	var out AckResult
	if ack := strings.Join(parts, "\n\n"); ack != "" {
		e.best(func() error {
			id, err := e.o.GitHub.PostIssueComment(ctx, gh.Owner, gh.Repo, gh.IssueNumber, ack)
			if err == nil && id != 0 {
				out.AckComment = &AckComment{ID: id, Body: ack}
			}
			return err
		})
	}
	// Bot-authored, so they never re-enter routing.
	if len(gh.AddLabels) > 0 {
		e.best(func() error { return e.o.GitHub.AddIssueLabels(ctx, gh.Owner, gh.Repo, gh.IssueNumber, gh.AddLabels) })
	}
	if len(gh.Assignees) > 0 {
		e.best(func() error {
			return e.o.GitHub.AddIssueAssignees(ctx, gh.Owner, gh.Repo, gh.IssueNumber, gh.Assignees)
		})
	}
	return out
}

// TrackTurn adds a pending turn to the session's page, when it has one.
func (e *RunEffects) TrackTurn(ctx context.Context, sessionID, request string) *TrackedTurn {
	if e.o.SessionPages == nil {
		return nil
	}
	added, ok := e.o.SessionPages.AddTurn(ctx, sessionID, request)
	if !ok {
		return nil
	}
	return &TrackedTurn{TurnIndex: added.TurnIndex}
}

// CompleteTurn records a tracked turn's outcome.
func (e *RunEffects) CompleteTurn(ctx context.Context, sessionID string, tracked *TrackedTurn, outcome TurnOutcome) {
	if tracked == nil || e.o.SessionPages == nil {
		return
	}
	o := sessionpage.Outcome{Status: sessionpage.TurnSucceeded, Result: outcome.Result}
	if outcome.Status != orchestrator.StatusSucceeded {
		o = sessionpage.Outcome{Status: sessionpage.TurnFailed, Error: orDefault(outcome.Error, "unknown error")}
	}
	e.o.SessionPages.CompleteTurn(ctx, sessionID, tracked.TurnIndex, o)
}

func orDefault(s, fallback string) string {
	if s == "" {
		return fallback
	}
	return s
}

// RemoteControlHooks surfaces the Remote Control link (at most once) on the
// trigger's issue when the delegated agent reports one: edited INTO the
// posted ack, keeping one "starting work" comment, or -- with no ack to edit,
// or a failed edit -- posted as its own comment, since the link is the one
// thing a human needs to take over. onPosted runs when the link goes out.
func (e *RunEffects) RemoteControlHooks(gh *GithubReplyTarget, ack *AckComment, onPosted func()) orchestrator.PollHooks {
	posted := false
	return orchestrator.PollHooks{
		OnRemoteControlURL: func(ctx context.Context, link string) {
			if posted {
				return
			}
			posted = true
			if onPosted != nil {
				onPosted()
			}
			line := "🤖 Watch live or take over the session here: " + link
			if ack != nil {
				err := e.o.GitHub.UpdateIssueComment(ctx, gh.Owner, gh.Repo, ack.ID, ack.Body+"\n\n"+line)
				if err == nil {
					return
				}
				e.o.Report(err)
			}
			e.best(func() error {
				_, err := e.o.GitHub.PostIssueComment(ctx, gh.Owner, gh.Repo, gh.IssueNumber, line)
				return err
			})
		},
	}
}

// PollTurn polls a turn to its end. A transport failure is the result's, not
// an error.
func (e *RunEffects) PollTurn(ctx context.Context, invocationID string, hooks orchestrator.PollHooks) TurnOutcome {
	return TurnOutcomeOf(e.o.Orchestrator.Poll(ctx, invocationID, hooks))
}

// Comment posts text where the trigger replies on GitHub, if anywhere.
func (e *RunEffects) Comment(ctx context.Context, trigger orchestrator.AcceptedTrigger, text string) {
	if gh := e.ReplyTarget(trigger); gh != nil {
		e.best(func() error {
			_, err := e.o.GitHub.PostIssueComment(ctx, gh.Owner, gh.Repo, gh.IssueNumber, text)
			return err
		})
	}
}

// WaitForLink waits for a pending identity link to complete. Only providers
// whose token store this gateway itself owns can be waited on -- `claude`
// (setup-token) and `claude-remote` (full login, docs/adr/0027's follow-up).
// False for anything else, or a link that never landed within the wait
// window.
func (e *RunEffects) WaitForLink(ctx context.Context, link orchestrator.IdentityLink) (bool, error) {
	var kind claudeauth.Kind
	switch link.Provider {
	case "claude":
		kind = claudeauth.KindSetupToken
	case "claude-remote":
		kind = claudeauth.KindLogin
	default:
		return false, nil
	}
	if e.o.ClaudeAuthStore == nil {
		return false, nil
	}
	record, err := e.o.ClaudeAuthStore.WaitForCompletion(ctx, link.Subject, e.o.ResumeWait, kind)
	if err != nil {
		return false, err
	}
	return record != nil, nil
}

// Resubmit re-submits an event after a completed identity link; the resumed
// turn stays in the delivery's trace.
func (e *RunEffects) Resubmit(ctx context.Context, envelope catalog.Envelope, sender *orchestrator.SenderClaims, traceparent string) ResubmitResult {
	hop := StartSpan("event resubmit", traceparent, trace.SpanKindClient, map[string]any{"aktis.event_source": envelope.Source})
	defer hop.End()
	again, err := e.o.Orchestrator.SubmitEvent(ctx, envelope, sender, hop.Traceparent())
	if err != nil {
		hop.Set(map[string]any{"aktis.event.outcome": RelayFailed})
		hop.Fail("relay_failed")
		return ResubmitResult{Kind: RelayFailed, Error: err.Error()}
	}
	hop.Set(map[string]any{"aktis.event.outcome": again.Kind})
	switch again.Kind {
	case orchestrator.SubmitAccepted:
		return ResubmitResult{Kind: RelayAccepted, ID: again.ID}
	case orchestrator.SubmitIgnored:
		return ResubmitResult{Kind: RelayFailed, Error: "no trigger matched"}
	case orchestrator.SubmitIdentityRequired:
		hop.Fail(again.Identity.Code)
		return ResubmitResult{Kind: RelayFailed, Error: again.Identity.Code}
	default:
		return ResubmitResult{Kind: RelayFailed, Error: again.Error}
	}
}

// ReportResult posts the result comment (`reply.github.result`) and sends
// the `reply.http` callback.
func (e *RunEffects) ReportResult(ctx context.Context, trigger orchestrator.AcceptedTrigger, outcome TurnOutcome, sendHTTP bool) {
	if gh := e.ReplyTarget(trigger); gh != nil && gh.Result {
		text := outcome.Result
		if outcome.Status != orchestrator.StatusSucceeded {
			text = "Something went wrong processing this: " + orDefault(outcome.Error, "unknown error")
		}
		e.best(func() error {
			_, err := e.o.GitHub.PostIssueComment(ctx, gh.Owner, gh.Repo, gh.IssueNumber, text)
			return err
		})
	}
	if cb := replyHTTP(trigger); cb != nil && sendHTTP {
		e.best(func() error { return e.PostHTTPReply(ctx, *cb, trigger, outcome) })
	}
}

func replyHTTP(trigger orchestrator.AcceptedTrigger) *catalog.EventHTTPReply {
	if trigger.Reply == nil {
		return nil
	}
	return trigger.Reply.HTTP
}

// ReportFailure says, wherever the trigger reports, that a run failed before
// it could report.
func (e *RunEffects) ReportFailure(ctx context.Context, trigger orchestrator.AcceptedTrigger, message string, sendHTTP bool) {
	if gh := e.ReplyTarget(trigger); gh != nil && gh.Result {
		e.best(func() error {
			_, err := e.o.GitHub.PostIssueComment(ctx, gh.Owner, gh.Repo, gh.IssueNumber, "Something went wrong processing this: "+message)
			return err
		})
	}
	if cb := replyHTTP(trigger); cb != nil && sendHTTP {
		e.best(func() error {
			return e.PostHTTPReply(ctx, *cb, trigger, TurnOutcome{Status: orchestrator.StatusFailed, Error: message})
		})
	}
}

// ReportLinkAbandoned: the identity-link wait ended without a link, so no run
// started. Only the HTTP callback hears about it (the issue already shows the
// link prompt).
func (e *RunEffects) ReportLinkAbandoned(ctx context.Context, trigger orchestrator.AcceptedTrigger) {
	if cb := replyHTTP(trigger); cb != nil {
		e.best(func() error {
			return e.PostHTTPReply(ctx, *cb, trigger, TurnOutcome{Status: orchestrator.StatusFailed, Error: "identity link was not completed; the run did not start"})
		})
	}
}

// RemoveLabel removes `reply.github.removeLabel`. Returns the failure (the
// caller retries).
func (e *RunEffects) RemoveLabel(ctx context.Context, trigger orchestrator.AcceptedTrigger) error {
	gh := e.ReplyTarget(trigger)
	if gh == nil || gh.RemoveLabel == "" {
		return nil
	}
	return e.o.GitHub.RemoveIssueLabel(ctx, gh.Owner, gh.Repo, gh.IssueNumber, gh.RemoveLabel)
}

// PostHTTPReply is `reply.http`: POST the outcome to the trigger's LITERAL
// url (it comes only from the EventTrigger CR -- never from event content).
// With `secretRef`, `x-event-signature: sha256=<hex hmac(secret, body)>` over
// the exact bytes sent; a signing secret that can't be read means the reply
// is NOT sent. Redirects are not followed.
func (e *RunEffects) PostHTTPReply(ctx context.Context, reply catalog.EventHTTPReply, trigger orchestrator.AcceptedTrigger, outcome TurnOutcome) error {
	u, err := url.Parse(reply.URL)
	if err != nil || u.Scheme == "" {
		e.logf("trigger %s: reply.http not sent (invalid url)", trigger.Name)
		return nil
	}
	if u.Scheme != "http" && u.Scheme != "https" {
		e.logf("trigger %s: reply.http not sent (unsupported scheme %s:)", trigger.Name, u.Scheme)
		return nil
	}
	if u.Host == "" {
		e.logf("trigger %s: reply.http not sent (invalid url)", trigger.Name)
		return nil
	}
	succeeded := outcome.Status == orchestrator.StatusSucceeded
	payload := struct {
		Trigger   string  `json:"trigger"`
		SessionID string  `json:"sessionId"`
		Status    string  `json:"status"`
		Result    *string `json:"result,omitempty"`
		Error     *string `json:"error,omitempty"`
	}{Trigger: trigger.Name, SessionID: trigger.SessionID, Status: orchestrator.StatusFailed}
	if succeeded {
		payload.Status = orchestrator.StatusSucceeded
		payload.Result = &outcome.Result
	} else {
		msg := orDefault(outcome.Error, "unknown error")
		payload.Error = &msg
	}
	body, _ := json.Marshal(payload)
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, reply.URL, bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("content-type", "application/json")
	if ref := reply.SecretRef; ref != nil {
		secret := e.ReadSecret(ctx, ref.Name, ref.Key, false)
		if secret == "" {
			e.logf("trigger %s: reply.http not sent (signing secret %s/%s unavailable)", trigger.Name, ref.Name, ref.Key)
			return nil
		}
		mac := hmac.New(sha256.New, []byte(secret))
		mac.Write(body)
		req.Header.Set(EventSignatureHeader, "sha256="+hex.EncodeToString(mac.Sum(nil)))
	}
	res, err := e.o.ReplyClient.Do(req)
	if err != nil {
		return err
	}
	defer func() { _ = res.Body.Close() }()
	if res.StatusCode < 200 || res.StatusCode > 299 {
		e.logf("trigger %s: reply.http answered %d", trigger.Name, res.StatusCode)
	}
	return nil
}

// --- completions (docs/adr/0052 §1, docs/adr/0055 §2) ---------------------

func triggerName(t orchestrator.AcceptedTrigger) string { return orDefault(t.Name, "trigger") }

func issueRef(owner, repo string, number int) *IssueRef {
	return &IssueRef{Owner: owner, Repo: repo, Number: number}
}

// PlanHold is which holds a completion really waits on. A hold whose params
// are unusable is dropped with a log line -- a broken hold degrades to
// publishing now, never to a stalled chain. Two guards on `waitUntilClosed`,
// both of which also publish at once: waiting on the run's own issue (it
// could never close first), and a cycle (the issue waited on is itself held
// waiting, directly or through others, on this run's issue).
func (e *RunEffects) PlanHold(ctx context.Context, completed CompletedRun) (HoldPlan, error) {
	trigger := completed.Trigger
	oc := trigger.OnComplete
	if oc == nil {
		return HoldPlan{}, nil
	}
	params := trigger.Params
	tag := fmt.Sprintf("run event %s -> %s", triggerName(trigger), oc.EmitTo)
	var parkedOn *IssueRef
	if gh := e.ReplyTarget(trigger); gh != nil {
		parkedOn = issueRef(gh.Owner, gh.Repo, gh.IssueNumber)
	}

	var waitFor *IssueRef
	if w := oc.WaitUntilClosed; w != nil {
		owner, repo, repoOK := splitRepository(params[w.RepositoryParam])
		number, numOK := PositiveInt(params[w.NumberParam])
		switch {
		case !repoOK || !numOK:
			e.logf("%s: not waiting (waitUntilClosed params %s/%s are not a repository and number)", tag, w.RepositoryParam, w.NumberParam)
		case parkedOn != nil && RefKey(*issueRef(owner, repo, number)) == RefKey(*parkedOn):
			e.logf("%s: not waiting (it would wait on its own issue %s)", tag, RefKey(*parkedOn))
		default:
			candidate := issueRef(owner, repo, number)
			cycle := false
			if parkedOn != nil {
				var err error
				if cycle, err = e.waitsOn(ctx, *candidate, *parkedOn); err != nil {
					return HoldPlan{}, err
				}
			}
			if cycle {
				e.logf("%s: not waiting (%s is already waiting on %s; that would be a cycle)", tag, RefKey(*candidate), RefKey(*parkedOn))
				break
			}
			state, err := e.o.GitHub.GetIssueState(ctx, owner, repo, number)
			if err != nil {
				// Unknown: hold it, and let the checks find out.
				e.o.Report(err)
				state = github.IssueOpen
			}
			if state == github.IssueOpen {
				waitFor = candidate
			} else {
				e.logf("%s: not waiting (%s is already %s)", tag, RefKey(*candidate), state)
			}
		}
	}

	// Bad params publish at once, without `body.checks`: CEL routes on
	// `has(body.checks)`, never on a state nobody read.
	var checks *ChecksHold
	if w := oc.WaitForChecks; w != nil {
		owner, repo, repoOK := splitRepository(params[w.RepositoryParam])
		number, numOK := PositiveInt(params[w.NumberParam])
		if repoOK && numOK {
			var raw *float64
			if w.TimeoutMinutes != nil {
				f := float64(*w.TimeoutMinutes)
				raw = &f
			}
			minutes := github.ChecksTimeoutMinutes(raw)
			checks = &ChecksHold{PR: *issueRef(owner, repo, number), TimeoutMs: (time.Duration(minutes) * time.Minute).Milliseconds()}
		} else {
			e.logf("%s: not waiting for checks (waitForChecks params %s/%s are not a repository and number); publishing without body.checks", tag, w.RepositoryParam, w.NumberParam)
		}
	}

	queue := ""
	if s := oc.Serialize; s != nil {
		if key := params[s.KeyParam]; key != "" {
			queue = s.Group + ":" + key
		} else {
			e.logf("%s: not serializing (param %s is empty)", tag, s.KeyParam)
		}
	}

	plan := HoldPlan{WaitFor: waitFor, WaitForChecks: checks, Queue: queue}
	if waitFor != nil {
		plan.Blocked = true
		plan.ParkedOn = parkedOn
	}
	if plan.Holds() {
		var holds []string
		if waitFor != nil {
			holds = append(holds, fmt.Sprintf("until %s is closed", RefKey(*waitFor)))
		}
		if checks != nil {
			holds = append(holds, fmt.Sprintf("until the checks on %s finish (at most %d minutes)", RefKey(checks.PR), checks.TimeoutMs/60000))
		}
		if queue != "" {
			holds = append(holds, fmt.Sprintf("until queue %s is free", queue))
		}
		e.logf("%s: held %s", tag, strings.Join(holds, " and "))
	}
	return plan, nil
}

// waitsOn reports whether from is held waiting -- directly or through other
// held events -- on target.
func (e *RunEffects) waitsOn(ctx context.Context, from, target IssueRef) (bool, error) {
	held, err := e.o.Runs.ListHeld(ctx)
	if err != nil {
		return false, err
	}
	next := map[string]string{}
	for _, h := range held {
		if h.ParkedOn != "" && h.WaitFor != "" {
			next[h.ParkedOn] = h.WaitFor
		}
	}
	goal := RefKey(target)
	seen := map[string]bool{}
	for cur := RefKey(from); cur != ""; cur = next[cur] {
		if cur == goal {
			return true, nil
		}
		if seen[cur] {
			return false, nil
		}
		seen[cur] = true
	}
	return false, nil
}

// HoldState re-reads a held event's issues from GitHub. An unreadable state
// keeps it waiting.
func (e *RunEffects) HoldState(ctx context.Context, waitFor IssueRef, parkedOn *IssueRef) string {
	if parkedOn != nil {
		state, err := e.o.GitHub.GetIssueState(ctx, parkedOn.Owner, parkedOn.Repo, parkedOn.Number)
		if err != nil {
			e.o.Report(err)
			return HoldWaiting
		}
		if state != github.IssueOpen {
			return HoldAbandoned
		}
	}
	state, err := e.o.GitHub.GetIssueState(ctx, waitFor.Owner, waitFor.Repo, waitFor.Number)
	if err != nil {
		e.o.Report(err)
		return HoldWaiting
	}
	if state == github.IssueOpen {
		return HoldWaiting
	}
	return HoldReleased
}

var headSHA = regexp.MustCompile(`(?i)^[0-9a-f]{7,64}$`)

// ReadChecks is `onComplete.waitForChecks`: the PR re-read (a push mid-hold
// moves its head) and the check runs and commit statuses on its head,
// classified. "closed" when it is closed, merged or gone. Returns an error
// when GitHub can't be read -- the activity retries; it is never read as a
// state.
func (e *RunEffects) ReadChecks(ctx context.Context, pr IssueRef) (github.ChecksReading, error) {
	pull, err := e.o.GitHub.GetPullRequest(ctx, pr.Owner, pr.Repo, pr.Number)
	if err != nil {
		return github.ChecksReading{}, err
	}
	if pull == nil || pull.State != "open" {
		sha := ""
		if pull != nil {
			sha = pull.HeadSHA
		}
		return github.ChecksReading{State: github.ChecksClosed, HeadSHA: sha, Failing: []string{}, Pending: []string{}}, nil
	}
	if !headSHA.MatchString(pull.HeadSHA) {
		return github.ChecksReading{}, fmt.Errorf("pull request %s has no readable head commit (%s)", RefKey(pr), jsonText(pull.HeadSHA))
	}
	checks, err := e.o.GitHub.GetCommitChecks(ctx, pr.Owner, pr.Repo, pull.HeadSHA)
	if err != nil {
		return github.ChecksReading{}, err
	}
	c := github.ClassifyChecks(checks.CheckRuns, checks.Statuses)
	failing, pending := c.Failing, c.Pending
	if failing == nil {
		failing = []string{}
	}
	if pending == nil {
		pending = []string{}
	}
	return github.ChecksReading{State: c.State, HeadSHA: pull.HeadSHA, Failing: failing, Pending: pending}, nil
}

// CommentChainDropped is a best-effort notice on the held run's issue that
// its follow-up will never be published.
func (e *RunEffects) CommentChainDropped(ctx context.Context, completed CompletedRun, parkedOn *IssueRef) {
	target := parkedOn
	if gh := e.ReplyTarget(completed.Trigger); gh != nil {
		target = issueRef(gh.Owner, gh.Repo, gh.IssueNumber)
	}
	if target == nil {
		return
	}
	e.best(func() error {
		_, err := e.o.GitHub.PostIssueComment(ctx, target.Owner, target.Repo, target.Number,
			"Stopped the automated chain here: its next step could not be delivered after retrying for 24 hours. This needs a human to pick it up.")
		return err
	})
}

// EmitRunEvent publishes one run's completion to its trigger's
// `onComplete.emitTo` run source (docs/adr/0052 §1) through the same relay a
// webhook takes. Three deterministic gates, each of which stops the chain
// here (logged; the first two also commented where the run replied):
//
//   - the global depth cap (RunEventMaxDepth) and, for a trigger with
//     `onComplete.newSegment`, the global segment cap (RunEventMaxSegments),
//     neither of which any trigger can raise;
//   - the origin must re-verify NOW: a human whose access was revoked
//     mid-chain stops it, and every hop still acts as a verified person;
//   - the target must be a run source, and the chain must have a human
//     origin at all (a run event never carries a bot or a made-up sender).
func (e *RunEffects) EmitRunEvent(ctx context.Context, completed CompletedRun, opts EmitOptions) EmitResult {
	trigger := completed.Trigger
	if trigger.OnComplete == nil {
		return EmitNotAccepted
	}
	emitTo := trigger.OnComplete.EmitTo
	tag := fmt.Sprintf("run event %s -> %s", triggerName(trigger), emitTo)
	target, found := e.o.EventSources.Get(emitTo)
	if !found || target == nil || target.Kind != eventsources.KindRun {
		why := "no such usable EventSource"
		if found && target != nil {
			why = fmt.Sprintf("source is kind %s, not run", target.Kind)
		}
		e.logf("%s: skipped (%s)", tag, why)
		return EmitNotAccepted
	}
	chain := ChainOf(completed.Envelope, completed.Sender)
	if chain == nil {
		e.logf("%s: skipped (the run's chain metadata is unreadable)", tag)
		return EmitNotAccepted
	}
	origin := chain.Origin
	if origin == nil {
		e.logf("%s: skipped (the chain has no verified human sender to act as)", tag)
		return EmitNotAccepted
	}

	// A new segment (one phase of a multi-phase chain) restarts the depth
	// too, but unlike a wait there is no human step between phases, so the
	// segments have a global cap of their own.
	newSegment := trigger.OnComplete.NewSegment
	segments := chain.Segments
	if newSegment {
		segments++
	}
	counts := make(map[string]int, len(chain.Counts)+1)
	for k, v := range chain.Counts {
		counts[k] = v
	}
	counts[trigger.Name]++
	next := RunChain{
		ID: chain.ID,
		// A hold that waited on a human merging something is not a runaway
		// loop: the depth restarts there. Counts are kept, so per-trigger
		// caps still bound the chain.
		Depth:    chain.Depth + 1,
		Segments: segments,
		Counts:   counts,
		Origin:   origin,
	}
	if opts.ResetDepth || newSegment {
		next.Depth = 1
	}
	if newSegment && segments > e.o.RunEventMaxSegments {
		e.logf("%s: dropped, chain %s would reach segment %d (max %d)", tag, chain.ID, segments, e.o.RunEventMaxSegments)
		e.Comment(ctx, trigger, fmt.Sprintf("Stopped the automated chain here: it exceeded %d phases.", e.o.RunEventMaxSegments))
		return EmitNotAccepted
	}
	if next.Depth > e.o.RunEventMaxDepth {
		e.logf("%s: dropped, chain %s would reach depth %d (max %d)", tag, chain.ID, next.Depth, e.o.RunEventMaxDepth)
		e.Comment(ctx, trigger, fmt.Sprintf("Stopped the automated chain here: it exceeded %d steps.", e.o.RunEventMaxDepth))
		return EmitNotAccepted
	}

	var repoContext *identity.RepoContext
	if owner, repo, ok := splitRepository(origin.Repository); ok {
		repoContext = &identity.RepoContext{Owner: owner, Repo: repo}
	}
	// The resolver fails closed (nil) on a GitHub or identity-link error as
	// well as on revoked access, so either stops the chain here.
	if e.o.IdentityResolver.Resolve(ctx, origin.Login, false, repoContext) == nil {
		e.logf("%s: dropped, chain origin %s no longer verifies", tag, origin.Login)
		e.Comment(ctx, trigger, fmt.Sprintf("Stopped the automated chain here: %s could not be re-verified for the next step.", origin.Login))
		return EmitNotAccepted
	}
	claims := e.SenderClaims(ctx, emitTo, origin.Login, origin.AccountID)

	// Read now, after every hold was released: with `serialize`, whatever
	// was ahead in the queue is on the board by the time this one reads it.
	inFlight := e.readInFlight(ctx, trigger, tag)
	idle := inFlight != nil && len(inFlight.PullRequests) == 0 && len(inFlight.Issues) == 0

	params := trigger.Params
	if params == nil {
		params = map[string]string{}
	}
	outcome := completed.Finished.Outcome
	if outcome == nil {
		outcome = map[string]any{}
	}
	body := map[string]any{
		"trigger": trigger.Name,
		"status":  completed.Finished.Status,
		"params":  params,
		"outcome": outcome,
		"chain":   next,
	}
	if inFlight != nil {
		body["inFlight"] = inFlight
	}
	// Only a `waitForChecks` hold that ran sets it (docs/event-triggers.md §10).
	if opts.Checks != nil {
		body["checks"] = opts.Checks
	}
	event := catalog.Envelope{
		Source:     emitTo,
		Kind:       "run",
		ID:         e.o.NewID(),
		Time:       isoTime(e.o.Now()),
		Headers:    map[string]string{},
		Sender:     map[string]any{"login": origin.Login, "isBot": false},
		Repository: origin.Repository,
		Body:       body,
	}
	// Its own span, in the finished run's trace, so a chain reads as one trace.
	attrs := map[string]any{
		"aktis.event_source":      emitTo,
		"aktis.event_id":          event.ID,
		"aktis.completed_trigger": trigger.Name,
		"aktis.chain_depth":       next.Depth,
	}
	if next.Segments > 0 {
		attrs["aktis.chain_segments"] = next.Segments
	}
	span := StartSpan("run event", completed.Traceparent, trace.SpanKindClient, attrs)
	// docs/adr/0055 §3: the queue orders runs that decide something against
	// the work in flight. Published onto an empty board there is nothing to
	// decide against, and this event's issue is already marked in flight, so
	// the run it starts does not hold the queue: the publish frees it.
	handsQueue := opts.HoldsQueue
	if idle {
		handsQueue = nil
		e.logf("%s: nothing in flight in %s", tag, orDefault(params[trigger.OnComplete.InFlight.RepositoryParam], "?"))
	}
	relayed, err := e.RelayEvent(ctx, event, &claims, span, handsQueue)
	if err != nil {
		span.Fail("internal_error")
		span.End()
		e.o.Report(err)
		return EmitFailed
	}
	span.End()
	if relayed.Relay == RelayAccepted {
		// The next hop's run is its own workflow. A start that fails even
		// after the starter's own retries is reported, not "failed": the
		// orchestrator already accepted the event, so publishing it again
		// would start a second run. Nor is it "accepted": no run exists to
		// release a queue this publish held.
		if relayed.After != nil {
			if err := relayed.After(ctx); err != nil {
				e.o.Report(err)
				e.logf("%s: accepted, but its run could not be started", tag)
				return EmitAcceptedNotStarted
			}
		}
		if opts.HoldsQueue != nil && handsQueue == nil {
			return EmitAcceptedQueueFree
		}
		return EmitAccepted
	}
	if relayed.After != nil {
		e.best(func() error { return relayed.After(ctx) })
	}
	if relayed.Relay == RelayFailed {
		return EmitFailed
	}
	return EmitNotAccepted
}

// InFlight is a run event's `body.inFlight` (docs/adr/0055 §3).
type InFlight struct {
	PullRequests []int `json:"pullRequests"`
	Issues       []int `json:"issues"`
}

// readInFlight is `onComplete.inFlight`: the repository's open pull requests
// and labeled open issues, other than the run's own issue. Nil when unset,
// unusable, or unreadable -- routed as an unknown board, never as an empty
// one.
func (e *RunEffects) readInFlight(ctx context.Context, trigger orchestrator.AcceptedTrigger, tag string) *InFlight {
	spec := trigger.OnComplete.InFlight
	if spec == nil {
		return nil
	}
	owner, repo, repoOK := splitRepository(trigger.Params[spec.RepositoryParam])
	own, numOK := PositiveInt(trigger.Params[spec.NumberParam])
	if !repoOK || !numOK {
		e.logf("%s: in-flight work not read (inFlight params %s/%s are not a repository and number)", tag, spec.RepositoryParam, spec.NumberParam)
		return nil
	}
	labels := spec.IssueLabels
	if labels == nil {
		labels = []string{}
	}
	work, err := e.o.GitHub.ListOpenWork(ctx, owner, repo, labels)
	if err != nil {
		e.o.Report(err)
		e.logf("%s: in-flight work could not be read", tag)
		return nil
	}
	without := func(ns []int) []int {
		out := []int{}
		for _, n := range ns {
			if n != own {
				out = append(out, n)
			}
		}
		return out
	}
	return &InFlight{PullRequests: without(work.PullRequests), Issues: without(work.Issues)}
}

// --- conflicts (docs/adr/0055 §1) -----------------------------------------

// ConflictsSource is a `conflicts` source's current spec, or nil once it is
// gone (or no longer that kind).
func (e *RunEffects) ConflictsSource(name string) *ConflictsSpec {
	source, ok := e.o.EventSources.Get(name)
	if !ok || source == nil || source.Kind != eventsources.KindConflicts || source.Conflicts == nil {
		return nil
	}
	c := source.Conflicts
	skip := c.SkipLabels
	if skip == nil {
		skip = []string{}
	}
	return &ConflictsSpec{Author: c.Author, IntervalMs: c.Interval.Milliseconds(), SkipLabels: skip}
}

// FindConflicts is the open pull requests `author` opened that now conflict
// with their base. Deterministic on purpose: which PRs conflict is GitHub's
// `mergeable_state`. A PR is skipped when it is a draft, carries one of
// `skipLabels` (a run is already on it), GitHub hasn't computed mergeability
// yet, or it has no assignee who still verifies. Only an assignment the App
// itself made counts: anyone with triage access can set assignees, and must
// not be able to pick whose credentials a write run uses.
func (e *RunEffects) FindConflicts(ctx context.Context, name string, conflicts ConflictsSpec) []ConflictCandidate {
	prs, err := e.o.GitHub.SearchOpenPullRequests(ctx, conflicts.Author)
	if err != nil {
		e.o.Report(err)
		return []ConflictCandidate{}
	}
	found := []ConflictCandidate{}
	for _, ref := range prs {
		c, err := e.considerConflict(ctx, name, conflicts, ref.Owner, ref.Repo, ref.Number)
		if err != nil {
			e.o.Report(err)
			continue
		}
		if c != nil {
			found = append(found, *c)
		}
	}
	return found
}

func (e *RunEffects) considerConflict(ctx context.Context, name string, conflicts ConflictsSpec, owner, repo string, number int) (*ConflictCandidate, error) {
	tag := fmt.Sprintf("conflicts %s: %s/%s#%d", name, owner, repo, number)
	pr, err := e.o.GitHub.GetPullRequest(ctx, owner, repo, number)
	if err != nil {
		return nil, err
	}
	if pr == nil || pr.State != "open" || pr.Draft {
		return nil, nil
	}
	if pr.Mergeable == nil || *pr.Mergeable || pr.MergeableState != "dirty" {
		return nil, nil
	}
	for _, l := range pr.Labels {
		if slices.Contains(conflicts.SkipLabels, l) {
			e.logf("%s: conflicts, but skipped (label %s -- a run is already on it)", tag, l)
			return nil, nil
		}
	}
	app := strings.ToLower(ActorLogin(conflicts.Author))
	actors := map[string]string{}
	if len(pr.Assignees) > 0 {
		if actors, err = e.o.GitHub.GetAssignmentActors(ctx, owner, repo, number); err != nil {
			return nil, err
		}
	}
	for _, a := range pr.Assignees {
		by, known := actors[strings.ToLower(a.Login)]
		if strings.ToLower(by) != app || !known {
			e.logf("%s: not running as assignee %s (assigned by %s, not %s)", tag, a.Login, orDefault(by, "unknown"), ActorLogin(conflicts.Author))
			continue
		}
		if e.o.IdentityResolver.Resolve(ctx, a.Login, false, &identity.RepoContext{Owner: owner, Repo: repo}) != nil {
			assignee := ConflictAssignee{Login: a.Login}
			if a.ID != 0 {
				assignee.AccountID = fmt.Sprint(a.ID)
			}
			return &ConflictCandidate{
				Owner:    owner,
				Repo:     repo,
				PR:       *pr,
				Assignee: assignee,
				MarkKey:  fmt.Sprintf("%s:%s/%s#%d@%s", name, owner, repo, number, pr.BaseSHA),
			}, nil
		}
	}
	e.logf("%s: conflicts, but skipped (no App-assigned assignee who verifies to run the resync as)", tag)
	return nil, nil
}

// EmitConflictEvent relays one `conflict` event for a pull request the sweep
// found conflicting, acting as its verified assignee. A fresh chain: the PR's
// earlier chain ended when it was handed off. True unless the orchestrator
// could not be reached (the sweep then retries).
func (e *RunEffects) EmitConflictEvent(ctx context.Context, source string, c ConflictCandidate) bool {
	base := c.PR.BaseSHA
	if len(base) > 7 {
		base = base[:7]
	}
	e.logf("conflicts %s: %s/%s#%d conflicts with %s@%s; emitting a conflict event as %s", source, c.Owner, c.Repo, c.PR.Number, c.PR.BaseRef, base, c.Assignee.Login)
	claims := e.SenderClaims(ctx, source, c.Assignee.Login, c.Assignee.AccountID)
	envelope := catalog.Envelope{
		Source:     source,
		Kind:       "conflict",
		ID:         e.o.NewID(),
		Time:       isoTime(e.o.Now()),
		Headers:    map[string]string{},
		Sender:     map[string]any{"login": c.Assignee.Login, "isBot": false},
		Repository: c.Owner + "/" + c.Repo,
		Body: map[string]any{
			"pullRequest": map[string]any{
				"number":  c.PR.Number,
				"url":     c.PR.URL,
				"title":   c.PR.Title,
				"baseRef": c.PR.BaseRef,
				"baseSha": c.PR.BaseSHA,
				"headRef": c.PR.HeadRef,
				"headSha": c.PR.HeadSHA,
			},
		},
	}
	span := StartSpan("conflict event", "", trace.SpanKindClient, map[string]any{"aktis.event_source": source, "aktis.event_id": envelope.ID})
	relayed, err := e.RelayEvent(ctx, envelope, &claims, span, nil)
	if err != nil {
		span.Fail("internal_error")
		span.End()
		e.o.Report(err)
		return false
	}
	span.End()
	if relayed.After != nil {
		e.best(func() error { return relayed.After(ctx) })
	}
	return relayed.Relay != RelayFailed
}
