// Package runs is integration-gateway's event runs on Temporal
// (docs/adr/0057, in Go since docs/adr/0063): every accepted event's run, the
// held run-completion events and their serialize queues (docs/adr/0055 §2),
// the conflict sweep (docs/adr/0055 §1), and the Claude credential refresh and
// sweep (claudeauth's RefreshSerializer).
//
// What used to be an in-process promise backed by three Redis stores -- the
// in-flight run with its lease, the owed label removal, the held run event
// with its queue -- is a workflow here: Temporal keeps its place, so a gateway
// that dies mid-run costs nothing but a retried activity on another replica.
//
// Workflow types, ids, the task queue, signals and JSON payload shapes are the
// TypeScript gateway's, since docs and other code refer to them. Nothing
// replays across the swap (docs/adr/0063 §1): there is no deployment whose
// in-flight TypeScript executions must survive it.
package runs

import (
	"encoding/json"
	"fmt"
	"math"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/aktisai/orchestrator/engines/temporal/internal/catalog"
	"github.com/aktisai/orchestrator/engines/temporal/internal/integrationgw/github"
	"github.com/aktisai/orchestrator/engines/temporal/internal/integrationgw/orchestrator"
)

// The data the workflows carry, and the pure rules they apply. Everything
// here is plain JSON and pure functions: workflow code calls it, so it must
// not touch the network or the clock.

// IssueRef is a GitHub issue or pull request.
type IssueRef struct {
	Owner  string `json:"owner"`
	Repo   string `json:"repo"`
	Number int    `json:"number"`
}

// RefKey is `owner/repo#number`, lowercased: how holds name an issue.
func RefKey(r IssueRef) string {
	return strings.ToLower(fmt.Sprintf("%s/%s#%d", r.Owner, r.Repo, r.Number))
}

// Repository is `owner/name`, each a GitHub-legal segment -- what lands in a
// REST path.
var Repository = regexp.MustCompile(`^([A-Za-z0-9_.-]+)/([A-Za-z0-9_.-]+)$`)

// splitRepository returns owner and repo of a valid `owner/name`.
func splitRepository(s string) (owner, repo string, ok bool) {
	m := Repository.FindStringSubmatch(s)
	if m == nil {
		return "", "", false
	}
	return m[1], m[2], true
}

// ActorLogin is the login a `conflicts.author` search qualifier acts as on
// GitHub: `app/<slug>` is `<slug>[bot]`.
func ActorLogin(author string) string {
	if slug, ok := strings.CutPrefix(author, "app/"); ok {
		return slug + "[bot]"
	}
	return author
}

var positiveIntRE = regexp.MustCompile(`^[1-9][0-9]*$`)

// maxSafeInteger is JavaScript's Number.MAX_SAFE_INTEGER: chain counts and
// issue numbers stay within it, as they did in the TypeScript gateway.
const maxSafeInteger = 1<<53 - 1

// PositiveInt reads a positive integer from a string param (params arrive in
// their §4 string form). ok is false for anything else.
func PositiveInt(value string) (int, bool) {
	v := strings.TrimSpace(value)
	if !positiveIntRE.MatchString(v) {
		return 0, false
	}
	n, err := strconv.ParseInt(v, 10, 64)
	if err != nil || n > maxSafeInteger || n > math.MaxInt {
		return 0, false
	}
	return int(n), true
}

// ChainOrigin is the verified human who started a chain.
type ChainOrigin struct {
	Login      string `json:"login"`
	AccountID  string `json:"accountId,omitempty"`
	Repository string `json:"repository"`
}

// RunChain is the chain a run belongs to (docs/adr/0052 §1), carried in every
// run event's `body.chain`. A webhook/cron delivery starts one at depth 0;
// each run event is one deeper.
type RunChain struct {
	// ID is the id of the envelope that started the chain.
	ID    string `json:"id"`
	Depth int    `json:"depth"`
	// Segments is how many new segments the chain has started
	// (`onComplete.newSegment`): each restarts Depth at 1. Omitted until the
	// first one -- read as 0.
	Segments int `json:"segments,omitempty"`
	// Counts are completed runs per trigger name in this chain.
	Counts map[string]int `json:"counts"`
	// Origin is absent for a sourceless sender (cron, a webhook without
	// `sender`), which cannot emit.
	Origin *ChainOrigin `json:"origin,omitempty"`
}

// countOf reads a non-negative safe integer from decoded JSON.
func countOf(v any) (int, bool) {
	n, ok := v.(json.Number)
	if !ok {
		return 0, false
	}
	i, err := strconv.ParseInt(string(n), 10, 64)
	if err != nil || i < 0 || i > maxSafeInteger {
		// A fraction ("1.5"), an exponent or an out-of-range value.
		return 0, false
	}
	return int(i), true
}

// ParseChain reads back a run event's `body.chain`. The gateway wrote it, and
// a run source has no HTTP route, but the engine round-trips it, so it is
// checked rather than trusted: an unreadable chain stops emission (fail
// closed) rather than restarting at depth 0, which would defeat the depth
// cap. raw may be decoded JSON or any value that encodes to it.
func ParseChain(raw any) *RunChain {
	if raw == nil {
		return nil
	}
	b, err := json.Marshal(raw)
	if err != nil {
		return nil
	}
	dec := json.NewDecoder(strings.NewReader(string(b)))
	dec.UseNumber()
	var c map[string]any
	if dec.Decode(&c) != nil || c == nil {
		return nil
	}
	id, _ := c["id"].(string)
	depth, depthOK := countOf(c["depth"])
	if id == "" || !depthOK {
		return nil
	}
	out := &RunChain{ID: id, Depth: depth, Counts: map[string]int{}}
	// Like depth: a bad segment count would otherwise reset the segment cap.
	if s, present := c["segments"]; present {
		n, ok := countOf(s)
		if !ok {
			return nil
		}
		out.Segments = n
	}
	counts, ok := c["counts"].(map[string]any)
	if !ok {
		return nil
	}
	for name, v := range counts {
		n, ok := countOf(v)
		if !ok {
			return nil
		}
		out.Counts[name] = n
	}
	if o, present := c["origin"]; present {
		origin, ok := o.(map[string]any)
		if !ok {
			return nil
		}
		login, _ := origin["login"].(string)
		repository, repoOK := origin["repository"].(string)
		if login == "" || !repoOK {
			return nil
		}
		co := &ChainOrigin{Login: login, Repository: repository}
		if a, present := origin["accountId"]; present {
			s, ok := a.(string)
			if !ok {
				return nil
			}
			co.AccountID = s
		}
		out.Origin = co
	}
	return out
}

// ChainOf is the chain an accepted envelope belongs to. A run event carries
// it in its body; anything else starts a new one, whose origin is the
// delivery's VERIFIED sender -- `sender` is only ever set for a login the
// source's provider resolved.
func ChainOf(envelope catalog.Envelope, sender *orchestrator.SenderClaims) *RunChain {
	if envelope.Kind == "run" {
		body, _ := envelope.Body.(map[string]any)
		if body == nil {
			return nil
		}
		return ParseChain(body["chain"])
	}
	chain := &RunChain{ID: envelope.ID, Depth: 0, Counts: map[string]int{}}
	if sender != nil && sender.Login != "" {
		chain.Origin = &ChainOrigin{Login: sender.Login, AccountID: sender.AccountID, Repository: envelope.Repository}
	}
	return chain
}

// GithubReplyTarget is the validated `reply.github` of an accepted trigger,
// with its repository split.
type GithubReplyTarget struct {
	Owner       string
	Repo        string
	IssueNumber int
	Ack         string
	SessionPage bool
	Result      bool
	RemoveLabel string
	// AddLabels and Assignees are applied at acceptance (docs/adr/0052 §3);
	// only non-empty strings survive validation.
	AddLabels []string
	Assignees []string
}

// nonEmptyStrings drops blank entries; they would only earn a 422 from GitHub.
func nonEmptyStrings(values []string) []string {
	var out []string
	for _, v := range values {
		if strings.TrimSpace(v) != "" {
			out = append(out, v)
		}
	}
	return out
}

func jsonText(v any) string {
	b, err := json.Marshal(v)
	if err != nil {
		return "undefined"
	}
	return string(b)
}

// ReplyTargetOf is `reply.github` from the orchestrator, validated. An
// unusable one is treated as absent (it would only produce 404s against a
// garbage path); problem says why, for the caller to log.
func ReplyTargetOf(trigger orchestrator.AcceptedTrigger) (target *GithubReplyTarget, problem string) {
	if trigger.Reply == nil || trigger.Reply.GitHub == nil {
		return nil, ""
	}
	gh := trigger.Reply.GitHub
	owner, repo, ok := splitRepository(gh.Repository)
	if !ok || gh.IssueNumber <= 0 || gh.IssueNumber > maxSafeInteger {
		return nil, fmt.Sprintf("trigger %s: reply.github ignored (repository %s / issueNumber %s unusable)",
			trigger.Name, jsonText(gh.Repository), jsonText(gh.IssueNumber))
	}
	return &GithubReplyTarget{
		Owner:       owner,
		Repo:        repo,
		IssueNumber: int(gh.IssueNumber),
		Ack:         gh.Ack,
		SessionPage: gh.SessionPage,
		Result:      gh.Result,
		RemoveLabel: gh.RemoveLabel,
		AddLabels:   nonEmptyStrings(gh.AddLabels),
		Assignees:   nonEmptyStrings(gh.Assignees),
	}, ""
}

// TurnOutcome is a turn's terminal result as the workflows carry it:
// orchestrator.InvokeResult with the TypeScript gateway's JSON names.
type TurnOutcome struct {
	// Status is orchestrator.StatusSucceeded, StatusFailed or StatusTimedOut.
	Status string `json:"status"`
	Result string `json:"result,omitempty"`
	Error  string `json:"error,omitempty"`
	// IdentityLinkPending: Result is a "link your account" prompt, not
	// finished work.
	IdentityLinkPending bool                       `json:"identityLinkPending,omitempty"`
	IdentityLink        *orchestrator.IdentityLink `json:"identityLink,omitempty"`
	// Outcome is the run's structured outcome (docs/adr/0052 §2).
	Outcome map[string]any `json:"outcome,omitempty"`
}

// TurnOutcomeOf converts the orchestrator client's result.
func TurnOutcomeOf(r orchestrator.InvokeResult) TurnOutcome {
	return TurnOutcome{
		Status:              r.Status,
		Result:              r.Result,
		Error:               r.Error,
		IdentityLinkPending: r.IdentityLinkPending,
		IdentityLink:        r.IdentityLink,
		Outcome:             r.Outcome,
	}
}

// FinishedRun is how a run ended, for its completion event.
type FinishedRun struct {
	Status  string         `json:"status"`
	Outcome map[string]any `json:"outcome,omitempty"`
}

// EmitResult is how publishing a run event ended.
type EmitResult string

const (
	// EmitAccepted: accepted, and its run started.
	EmitAccepted EmitResult = "accepted"
	// EmitAcceptedNotStarted: accepted, but its run could not be started.
	// Final, since a second publish would be a second acceptance, and no run
	// will release a queue it was to hold.
	EmitAcceptedNotStarted EmitResult = "accepted-not-started"
	// EmitAcceptedQueueFree: accepted and started, but published onto an
	// empty `inFlight` board, so its run does not hold the queue
	// (docs/adr/0055 §3).
	EmitAcceptedQueueFree EmitResult = "accepted-queue-free"
	// EmitNotAccepted: delivered but not accepted (or stopped by a gate) --
	// final.
	EmitNotAccepted EmitResult = "not-accepted"
	// EmitFailed: a transport failure worth retrying.
	EmitFailed EmitResult = "failed"
)

// QueueHold is a serialize queue (docs/adr/0055 §2) and who holds it.
type QueueHold struct {
	Queue string `json:"queue"`
	// Holder is the held-event workflow that took the queue; the run it
	// started releases it under the same name.
	Holder string `json:"holder"`
}

// RunSettings are fixed when a run starts, so a replay never reads config.
// Durations are milliseconds, as in the TypeScript payloads.
type RunSettings struct {
	// HeldEventCheckMs is how often a held `waitUntilClosed` event re-reads
	// its issues (docs/adr/0055 §2).
	HeldEventCheckMs int64 `json:"heldEventCheckMs"`
	// PublishRetryMs is the first wait before re-publishing a completion the
	// orchestrator could not take; it doubles, to PublishRetryMax.
	PublishRetryMs int64 `json:"publishRetryMs"`
	// PublishRetryWindowMs is how long a completion keeps being retried after
	// its first failed publish. "failed" covers an unreachable orchestrator,
	// but also permanent errors, so retrying must end: long enough to ride
	// out an outage, short enough that a poison event stops calling the
	// orchestrator.
	PublishRetryWindowMs int64 `json:"publishRetryWindowMs"`
	// TurnTimeoutMs is how long polling one turn may take: the gateway's poll
	// budget (GATEWAY_POLL_TIMEOUT_MS), plus slack.
	TurnTimeoutMs int64 `json:"turnTimeoutMs"`
	// LinkWaitTimeoutMs is how long an identity-link wait may take:
	// GATEWAY_RESUME_WAIT_MS, plus slack.
	LinkWaitTimeoutMs int64 `json:"linkWaitTimeoutMs"`
	// QueueClaimGraceMs is how long a serialize queue waits, after its
	// holder's publish ended with an unknown outcome, for the run that
	// publish may have started to claim the queue (docs/adr/0055 §2).
	// Unclaimed by then, the queue moves on. It outlasts the emit attempt
	// that may still be running past its timeout (EmitTimeout) plus the
	// run's start retries.
	QueueClaimGraceMs int64 `json:"queueClaimGraceMs"`
	// ChecksPollMs is how often a held `waitForChecks` event re-reads its
	// PR's checks (GATEWAY_CHECKS_POLL_INTERVAL_MS); 0 means the default.
	ChecksPollMs int64 `json:"checksPollMs,omitempty"`
	// ChecksGraceMs is how long zero checks on a PR's head is read as "CI has
	// not registered yet" (3 minutes; shorter only in tests); 0 means the
	// default.
	ChecksGraceMs int64 `json:"checksGraceMs,omitempty"`
}

func ms(n int64) time.Duration { return time.Duration(n) * time.Millisecond }

// DefaultRunSettings are the settings before config overrides them.
var DefaultRunSettings = RunSettings{
	HeldEventCheckMs:     (5 * time.Minute).Milliseconds(),
	TurnTimeoutMs:        (15*time.Minute + 10*time.Minute).Milliseconds(),
	LinkWaitTimeoutMs:    (10*time.Minute + 10*time.Minute).Milliseconds(),
	PublishRetryMs:       (30 * time.Second).Milliseconds(),
	PublishRetryWindowMs: (24 * time.Hour).Milliseconds(),
	// EmitTimeout (10 minutes) plus five.
	QueueClaimGraceMs: (15 * time.Minute).Milliseconds(),
	ChecksPollMs:      time.Minute.Milliseconds(),
	ChecksGraceMs:     (3 * time.Minute).Milliseconds(),
}

// NewRunSettings is DefaultRunSettings with the gateway's config applied:
// each poll may also wait on an identity link and its resumed turn, so the
// slack keeps Temporal from cutting off a poll the gateway still allows. Zero
// or nil leaves a default; the check intervals are at least a second.
func NewRunSettings(pollTimeout, resumeWait time.Duration, heldEventCheck, checksPoll *time.Duration) RunSettings {
	s := DefaultRunSettings
	if pollTimeout > 0 {
		s.TurnTimeoutMs = (pollTimeout + 10*time.Minute).Milliseconds()
	}
	if resumeWait > 0 {
		s.LinkWaitTimeoutMs = (resumeWait + 10*time.Minute).Milliseconds()
	}
	if heldEventCheck != nil {
		s.HeldEventCheckMs = max(time.Second, *heldEventCheck).Milliseconds()
	}
	if checksPoll != nil {
		s.ChecksPollMs = max(time.Second, *checksPoll).Milliseconds()
	}
	return s
}

func (s RunSettings) checksPoll() time.Duration {
	if s.ChecksPollMs > 0 {
		return ms(s.ChecksPollMs)
	}
	return ms(DefaultRunSettings.ChecksPollMs)
}

func (s RunSettings) checksGrace() time.Duration {
	if s.ChecksGraceMs > 0 {
		return ms(s.ChecksGraceMs)
	}
	return ms(DefaultRunSettings.ChecksGraceMs)
}

const (
	// PublishRetryMax is the longest wait between two publishes of one
	// completion (the backoff doubles up to this).
	PublishRetryMax = 15 * time.Minute
	// EmitTimeout is how long one publish (an emit activity) may take; it is
	// never retried (workflows.go).
	EmitTimeout = 10 * time.Minute
	// ConflictMarkTTL: a conflict mark outlives any plausible gap between a
	// conflict and the next base move.
	ConflictMarkTTL = 30 * 24 * time.Hour
	// TurnAttempts is how many attempts polling one turn gets, each up to
	// TurnTimeoutMs.
	TurnAttempts = 10
	// LinkAttempts is how many attempts one identity-link wait gets, each up
	// to LinkWaitTimeoutMs.
	LinkAttempts = 3
	// LabelRetry is how long a run keeps retrying its label removal.
	LabelRetry = time.Hour
)

// QueueHoldTimeout is how long a serialize queue waits for its holder to
// release before passing it over (docs/adr/0055 §2). It must outlast any
// holder that is still alive, or two runs from one queue overlap, so it is
// the worst case of both holders back to back -- the held event publishing
// (retried for PublishRetryWindowMs), then the run that publish started: two
// turns (before and after an identity link) at every poll retry, the link
// wait, the hour of label retries, and its own completion's publish -- plus
// an hour for the short steps in between. Only a holder that is gone
// (terminated) ever reaches it: a held event whose publish started no run
// releases the queue itself, or -- when it cannot know -- hands it off, and
// the queue then waits only QueueClaimGraceMs for a run to claim it.
func QueueHoldTimeout(s RunSettings) time.Duration {
	publish := ms(s.PublishRetryWindowMs) + PublishRetryMax + EmitTimeout
	run := 2*TurnAttempts*ms(s.TurnTimeoutMs) + LinkAttempts*ms(s.LinkWaitTimeoutMs) + LabelRetry
	return 2*publish + run + time.Hour
}

// EventRunInput is one accepted event, as eventRun receives it. The
// TypeScript input's `resumed` (runs handed over by the pre-Temporal drain)
// is gone with the drain (docs/adr/0063 §1).
type EventRunInput struct {
	// InvocationID is the invocation the orchestrator accepted the event as;
	// the workflow id derives from it.
	InvocationID string                       `json:"invocationId"`
	Envelope     catalog.Envelope             `json:"envelope"`
	Sender       *orchestrator.SenderClaims   `json:"sender,omitempty"`
	Trigger      orchestrator.AcceptedTrigger `json:"trigger"`
	Traceparent  string                       `json:"traceparent,omitempty"`
	// HoldsQueue is the serialize queue this run holds (docs/adr/0055 §2),
	// released once it has finished.
	HoldsQueue *QueueHold  `json:"holdsQueue,omitempty"`
	Settings   RunSettings `json:"settings"`
}

// CompletedRun is a finished run whose completion event is still to be
// published.
type CompletedRun struct {
	Envelope    catalog.Envelope             `json:"envelope"`
	Sender      *orchestrator.SenderClaims   `json:"sender,omitempty"`
	Trigger     orchestrator.AcceptedTrigger `json:"trigger"`
	Finished    FinishedRun                  `json:"finished"`
	Traceparent string                       `json:"traceparent,omitempty"`
}

// ChecksHold is `onComplete.waitForChecks` as planned: held (after waitFor,
// before the queue) until the checks on PR's current head finish, it closes,
// or TimeoutMs passes; published with `body.checks`.
type ChecksHold struct {
	PR        IssueRef `json:"pr"`
	TimeoutMs int64    `json:"timeoutMs"`
}

// HoldPlan is which holds a completion waits on (docs/adr/0055 §2). None set:
// publish now (every hold was unusable, or already released).
type HoldPlan struct {
	WaitFor *IssueRef `json:"waitFor,omitempty"`
	// ParkedOn is the held run's own issue: closing it abandons the wait.
	ParkedOn *IssueRef `json:"parkedOn,omitempty"`
	// Queue is `serialize`'s `<group>:<key>`.
	Queue string `json:"queue,omitempty"`
	// Blocked: WaitFor was open when held, so the chain's depth restarts
	// when it is published.
	Blocked       bool        `json:"blocked,omitempty"`
	WaitForChecks *ChecksHold `json:"waitForChecks,omitempty"`
}

// Holds reports whether the plan holds the completion at all.
func (p HoldPlan) Holds() bool { return p.WaitFor != nil || p.Queue != "" || p.WaitForChecks != nil }

// ChecksProgress is where a waitForChecks hold has got to, carried across
// continue-as-new. Times are workflow time, ms since the epoch.
type ChecksProgress struct {
	StartedAt int64 `json:"startedAt"`
	// HeadSHA is the head commit last read, and HeadSince when it was first
	// seen.
	HeadSHA   string `json:"headSha,omitempty"`
	HeadSince int64  `json:"headSince,omitempty"`
	// Last is the last successful read.
	Last *github.ChecksReading `json:"last,omitempty"`
}

// HeldRunEventInput is a held completion, as heldRunEvent receives it.
type HeldRunEventInput struct {
	HoldPlan
	Completed CompletedRun `json:"completed"`
	Settings  RunSettings  `json:"settings"`
	// ChecksProgress is set once the hold has reached its checks wait (so
	// WaitFor is behind it): a continued-as-new run resumes there.
	ChecksProgress *ChecksProgress `json:"checksProgress,omitempty"`
}

// HeldMemo is what heldRunEvent records in its memo, so a new hold can see
// what is already waiting on what.
type HeldMemo struct {
	ParkedOn string `json:"parkedOn,omitempty"`
	WaitFor  string `json:"waitFor,omitempty"`
}

// memoOf is the memo a held event starts with.
func memoOf(p HoldPlan) map[string]any {
	memo := map[string]any{}
	if p.ParkedOn != nil {
		memo["parkedOn"] = RefKey(*p.ParkedOn)
	}
	if p.WaitFor != nil {
		memo["waitFor"] = RefKey(*p.WaitFor)
	}
	return memo
}

// ConflictAssignee is who a conflict event acts as.
type ConflictAssignee struct {
	Login     string `json:"login"`
	AccountID string `json:"accountId,omitempty"`
}

// ConflictCandidate is one pull request the conflict sweep found conflicting
// with its base (docs/adr/0055 §1).
type ConflictCandidate struct {
	Owner    string                  `json:"owner"`
	Repo     string                  `json:"repo"`
	PR       github.PullRequestState `json:"pr"`
	Assignee ConflictAssignee        `json:"assignee"`
	// MarkKey is once per (source, PR, base commit).
	MarkKey string `json:"markKey"`
}

// ConflictsSpec is a `conflicts` source's current config, as the sweep
// carries it.
type ConflictsSpec struct {
	Author     string   `json:"author"`
	IntervalMs int64    `json:"intervalMs"`
	SkipLabels []string `json:"skipLabels"`
}

// Workflow ids: one per invocation, held event, queue and conflicts source,
// each under its task queue -- so two releases sharing a Temporal namespace
// never share a queue or a sweep.

// EventRunID is one accepted event's run.
func EventRunID(taskQueue, invocationID string) string {
	return taskQueue + "/event-run:" + invocationID
}

// HeldRunEventID is one held completion.
func HeldRunEventID(taskQueue, id string) string { return taskQueue + "/held-run-event:" + id }

// RunQueueID is one serialize queue.
func RunQueueID(taskQueue, queue string) string { return taskQueue + "/run-queue:" + queue }

// ConflictSweepID is one conflicts source's sweep.
func ConflictSweepID(taskQueue, source string) string {
	return taskQueue + "/conflict-sweep:" + source
}

// ClaudeCredentialRefreshID is one subject's refresh, so two replicas
// refreshing one Claude credential share a run. The subject is URI-encoded:
// it is any string the orchestrator keys credentials by, and must not be able
// to collide with another subject's id or carry a separator.
func ClaudeCredentialRefreshID(taskQueue, subject string) string {
	return taskQueue + "/claude-credential-refresh:" + orchestrator.EncodeURIComponent(subject)
}

// ClaudeCredentialSweepID is the one sweep per task queue.
func ClaudeCredentialSweepID(taskQueue string) string {
	return taskQueue + "/claude-credential-sweep"
}
