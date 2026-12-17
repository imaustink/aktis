package runs

import (
	"github.com/aktisai/orchestrator/engines/temporal/internal/catalog"
	"github.com/aktisai/orchestrator/engines/temporal/internal/integrationgw/claudeauth"
	"github.com/aktisai/orchestrator/engines/temporal/internal/integrationgw/github"
	"github.com/aktisai/orchestrator/engines/temporal/internal/integrationgw/orchestrator"
)

// The names the workflows, their callers and the docs share. They are the
// TypeScript gateway's (docs/adr/0063 §1).

// DefaultTaskQueue is TEMPORAL_TASK_QUEUE's default.
const DefaultTaskQueue = "integration-gateway"

// Workflow types.
const (
	EventRunWorkflow                = "eventRun"
	HeldRunEventWorkflow            = "heldRunEvent"
	RunQueueWorkflow                = "runQueue"
	ConflictSweepWorkflow           = "conflictSweep"
	ClaudeCredentialRefreshWorkflow = "claudeCredentialRefresh"
	ClaudeCredentialSweepWorkflow   = "claudeCredentialSweep"
)

// Signals.
const (
	// EnqueueSignal joins a runQueue (arg: the holder's workflow id).
	EnqueueSignal = "enqueue"
	// ReleaseSignal frees a runQueue turn, or leaves the line (arg: holder).
	ReleaseSignal = "release"
	// TurnSignal tells a heldRunEvent it holds its queue now (no arg).
	TurnSignal = "turn"
	// ClaimSignal: a run started by a holder's publish now holds the queue
	// (arg: holder; sent when the run starts).
	ClaimSignal = "claim"
	// HandoffSignal: a holder whose publish ended with an unknown outcome --
	// the queue is the run's, if one claims it (arg: holder).
	HandoffSignal = "handoff"
)

// Activity names, registered by name so a workflow never depends on a Go
// method value. Each is one side effect (RunEffects). Unless its
// documentation says otherwise an activity is best effort: it reports a
// failure and returns, so a failed comment never stops a run from finishing.
const (
	// LogActivity writes one operational log line.
	LogActivity = "log"
	// AcknowledgeActivity: acceptance (docs/event-triggers.md §7,
	// docs/adr/0052 §3) -- the ack (+ session page link), status labels,
	// assignees. Returns the posted ack, so a Remote Control link can be
	// edited into it.
	AcknowledgeActivity = "acknowledge"
	// TrackTurnActivity adds a turn to the session page, when the session
	// has one.
	TrackTurnActivity    = "trackTurn"
	CompleteTurnActivity = "completeTurn"
	// AwaitTurnActivity polls the turn to its end (heartbeating), surfacing a
	// Remote Control link at most once. Retried on another worker if this one
	// dies: the orchestrator answers the same invocation whichever process
	// polls it.
	AwaitTurnActivity = "awaitTurn"
	// PostLinkPromptActivity posts an identity-link prompt where the trigger
	// replies.
	PostLinkPromptActivity = "postLinkPrompt"
	// WaitForLinkActivity waits (heartbeating) for a link this gateway's own
	// store can see. False when it can't wait on that provider, or the link
	// never landed.
	WaitForLinkActivity = "waitForLink"
	// ResubmitActivity re-submits the event after a completed link.
	ResubmitActivity = "resubmit"
	// ReportResultActivity: the result comment (when `reply.github.result`)
	// and the `reply.http` callback.
	ReportResultActivity = "reportResult"
	// ReportFailureActivity is the last line of defence: a run must not end
	// in silence where its trigger declared somewhere to report.
	ReportFailureActivity = "reportFailure"
	// ReportLinkAbandonedActivity: the identity-link wait ended without a
	// link, so no run started; tells the `reply.http` callback (the issue
	// already shows the prompt).
	ReportLinkAbandonedActivity = "reportLinkAbandoned"
	// RemoveLabelActivity removes `reply.github.removeLabel`. FAILS on
	// failure, so Temporal retries it.
	RemoveLabelActivity = "removeLabel"
	// PlanHoldActivity: docs/adr/0055 §2 -- which holds a completion really
	// waits on, with the self- and cycle-guards applied.
	PlanHoldActivity = "planHold"
	// HoldStateActivity: a held event's issues -- "released" once waitFor is
	// closed or gone, "abandoned" once parkedOn is.
	HoldStateActivity = "holdState"
	// ReadChecksActivity: `onComplete.waitForChecks` -- the PR's state and
	// the checks on its CURRENT head commit, classified. FAILS when GitHub
	// can't be read, so Temporal retries it: a failed read never concludes a
	// state.
	ReadChecksActivity = "readChecks"
	// EmitRunEventActivity: docs/adr/0052 §1 -- publishes a completion to its
	// `onComplete.emitTo`, behind the depth cap and per-hop
	// re-verification. Never retried (see workflows.go).
	EmitRunEventActivity = "emitRunEvent"
	// CommentChainDroppedActivity tells the held run's issue that its chain
	// stopped: the next step could not be delivered.
	CommentChainDroppedActivity = "commentChainDropped"
	// EnqueueActivity joins (starting it if needed) a serialize queue's
	// workflow.
	EnqueueActivity = "enqueue"
	// ReleaseQueueActivity frees a queue the holder holds; a no-op otherwise.
	ReleaseQueueActivity = "releaseQueue"
	// ConflictsSourceActivity: a `conflicts` source's current spec, or nil
	// once it is gone (or no longer that kind).
	ConflictsSourceActivity = "conflictsSource"
	// FindConflictsActivity: docs/adr/0055 §1 -- the source's open PRs that
	// conflict and have an App-assigned assignee who verifies.
	FindConflictsActivity = "findConflicts"
	// EmitConflictActivity relays one conflict event; true unless the
	// orchestrator could not be reached. Never retried.
	EmitConflictActivity = "emitConflict"

	// RefreshClaudeCredentialActivity re-reads a subject's `login`
	// credential and, when it is inside the margin of expiry, refreshes and
	// persists it. NOT idempotent -- a repeat after Anthropic rotated the
	// token would spend a dead one -- so the workflow never retries it.
	RefreshClaudeCredentialActivity = "refreshClaudeCredential"
	// ClaudeCredentialsDueActivity is the sweep's listing, with this
	// replica's current interval and margin.
	ClaudeCredentialsDueActivity = "claudeCredentialsDue"
)

// AckComment is a posted comment a later edit can extend.
type AckComment struct {
	ID   int64  `json:"id"`
	Body string `json:"body"`
}

// AckResult is AcknowledgeActivity's answer.
type AckResult struct {
	AckComment *AckComment `json:"ackComment,omitempty"`
}

// TrackedTurn is a session-page turn TrackTurnActivity added.
type TrackedTurn struct {
	TurnIndex int `json:"turnIndex"`
}

// AwaitTurnInput is AwaitTurnActivity's argument.
type AwaitTurnInput struct {
	InvocationID string                       `json:"invocationId"`
	Trigger      orchestrator.AcceptedTrigger `json:"trigger"`
	AckComment   *AckComment                  `json:"ackComment,omitempty"`
	// RemoteControlPosted: the link already went out.
	RemoteControlPosted bool `json:"remoteControlPosted,omitempty"`
}

// ResubmitInput is ResubmitActivity's argument.
type ResubmitInput struct {
	Envelope    catalog.Envelope           `json:"envelope"`
	Sender      *orchestrator.SenderClaims `json:"sender,omitempty"`
	Traceparent string                     `json:"traceparent,omitempty"`
}

// ResubmitResult is ResubmitActivity's answer: Kind "accepted" with ID, or
// "failed" with Error.
type ResubmitResult struct {
	Kind  string `json:"kind"`
	ID    string `json:"id,omitempty"`
	Error string `json:"error,omitempty"`
}

// Hold states HoldStateActivity answers.
const (
	HoldWaiting   = "waiting"
	HoldReleased  = "released"
	HoldAbandoned = "abandoned"
)

// EmitOptions is EmitRunEventActivity's second argument.
type EmitOptions struct {
	ResetDepth bool       `json:"resetDepth,omitempty"`
	HoldsQueue *QueueHold `json:"holdsQueue,omitempty"`
	// Checks becomes `body.checks` (docs/event-triggers.md §10).
	Checks *github.ChecksBody `json:"checks,omitempty"`
}

// RunQueueInput starts (or continues) a serialize queue.
type RunQueueInput struct {
	Queue   string   `json:"queue"`
	Waiting []string `json:"waiting,omitempty"`
	// HoldTimeoutMs defaults to QueueHoldTimeout(DefaultRunSettings), and
	// ClaimGraceMs to DefaultRunSettings.QueueClaimGraceMs.
	HoldTimeoutMs int64 `json:"holdTimeoutMs,omitempty"`
	ClaimGraceMs  int64 `json:"claimGraceMs,omitempty"`
}

// ConflictSweepInput starts (or continues) a conflicts source's sweep. Marks
// are workflow time, ms since the epoch, per mark key.
type ConflictSweepInput struct {
	Source string           `json:"source"`
	Marks  map[string]int64 `json:"marks,omitempty"`
}

// The Claude credential workflows' payloads. Everything here lands in
// workflow history, so none of it carries token material in the clear.

// ClaudeCredentialRefreshInput starts one subject's refresh.
type ClaudeCredentialRefreshInput struct {
	Subject  string `json:"subject"`
	MarginMs int64  `json:"marginMs"`
	// RejectedAccessTokenSHA256 is set by a caller whose access token was
	// refused upstream: claudeauth.AccessTokenFingerprint of that token (never
	// the token). The refresh runs, due or not, while the stored credential
	// still holds it.
	RejectedAccessTokenSHA256 string `json:"rejectedAccessTokenSha256,omitempty"`
}

// RefreshFailed is ClaudeCredentialRefreshResult.Status for a refresh whose
// activity failed (a crashed worker, its timeout).
const RefreshFailed = "failed"

// ClaudeCredentialRefreshResult is a refresh's outcome: a
// claudeauth.RefreshStatus, or RefreshFailed.
type ClaudeCredentialRefreshResult struct {
	Status    string `json:"status"`
	ExpiresAt string `json:"expiresAt,omitempty"`
	Detail    string `json:"detail,omitempty"`
	// SealedCredentialsJSON is set only when the credential was refreshed
	// but did not persist: the refreshed blob, encrypted under the
	// credential store's key (it is the only live copy, and the caller
	// attached to this workflow may be on another replica). Absent otherwise
	// -- the store has the blob to serve.
	SealedCredentialsJSON string `json:"sealedCredentialsJson,omitempty"`
	// RejectedAccessTokenSHA256 echoes the run's input: the refused token it
	// checked the store against, "" for an unforced run. A forced caller that
	// attached to a run checking some other token (or none) knows from this
	// that its own token was never checked.
	RejectedAccessTokenSHA256 string `json:"rejectedAccessTokenSha256,omitempty"`
}

// ClaudeCredentialSweepPlan is one sweep's listing plus the interval to wait
// before the next sweep and the margin each due subject is refreshed with.
type ClaudeCredentialSweepPlan struct {
	claudeauth.SweepListing
	IntervalMs int64 `json:"intervalMs"`
	MarginMs   int64 `json:"marginMs"`
}

// ClaudeCredentialSweepInput starts (or continues) the sweep.
type ClaudeCredentialSweepInput struct {
	// IntervalMs is the interval to wait when a listing could not say (it
	// failed).
	IntervalMs int64 `json:"intervalMs"`
}
