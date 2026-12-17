package runs

import (
	"context"
	"errors"
	"fmt"
	"log"
	"time"

	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"
	"google.golang.org/grpc/codes"
	grpcstatus "google.golang.org/grpc/status"

	"github.com/aktisai/orchestrator/engines/temporal/internal/integrationgw/claudeauth"
	"github.com/aktisai/orchestrator/engines/temporal/internal/integrationgw/credstore"
)

// The Claude credential workflows. Anthropic rotates the refresh token on
// every refresh, so two replicas refreshing one subject from the same stored
// token would each spend it and the second would invalidate the first: the
// refresh is serialized by running it as the subject's one workflow
// (ClaudeCredentialRefreshID), which every replica starts or attaches to. The
// sweep renews idle links before their refresh token ages out.
//
// Token material never goes into workflow history in the clear. A refresh
// that persisted leaves its result in the store, and the caller reads it
// from there; only a refresh that could NOT be persisted has to hand its blob
// back through the workflow (it is the only live copy, and the caller may be
// on another replica), and then it is sealed under the credential store's
// own key, which every replica holds.

const (
	// DefaultRefreshWait is how long a read waits for a refresh before
	// serving the stored credential.
	DefaultRefreshWait = 30 * time.Second
	// DefaultSweepInterval and DefaultSweepMargin are the sweep's interval
	// and margin when config gives none.
	DefaultSweepInterval = time.Hour
	DefaultSweepMargin   = 4 * time.Hour
	// sweepsPerRun before continuing as new: a day at the default hourly
	// interval.
	sweepsPerRun = 24
)

var (
	// refreshOptions: the refresh is never retried. A retry after an attempt
	// that got as far as the token endpoint would spend a dead token.
	// Failures the activity can see (a 5xx, a rejection, a store that would
	// not take the result) are its result, not an error; only a crashed
	// worker or this timeout fails it, and then the stored credential is
	// served unchanged and the next read or sweep tries again.
	refreshOptions = workflow.ActivityOptions{
		StartToCloseTimeout: 5 * time.Minute,
		RetryPolicy:         &temporal.RetryPolicy{MaximumAttempts: 1},
	}
	// sweepOptions: the sweep's listing (a read) and its log lines are safe
	// to retry.
	sweepOptions = workflow.ActivityOptions{
		StartToCloseTimeout: 5 * time.Minute,
		RetryPolicy:         &temporal.RetryPolicy{MaximumAttempts: 3},
	}
)

// ClaudeCredentialRefresh refreshes one subject's `login` credential. Its id
// is the subject's, and callers start it with USE_EXISTING, so every replica
// asking for the same subject at once shares this one run. The activity
// re-reads the store, so a run started just after another finished finds the
// credential fresh and does nothing.
func ClaudeCredentialRefresh(ctx workflow.Context, in ClaudeCredentialRefreshInput) (ClaudeCredentialRefreshResult, error) {
	var result ClaudeCredentialRefreshResult
	err := workflow.ExecuteActivity(workflow.WithActivityOptions(ctx, refreshOptions), RefreshClaudeCredentialActivity, in).Get(ctx, &result)
	if err != nil {
		if temporal.IsCanceledError(err) {
			return ClaudeCredentialRefreshResult{}, err
		}
		return ClaudeCredentialRefreshResult{Status: RefreshFailed, Detail: messageOf(err), RejectedAccessTokenSHA256: in.RejectedAccessTokenSHA256}, nil
	}
	result.RejectedAccessTokenSHA256 = in.RejectedAccessTokenSHA256
	return result, nil
}

// ClaudeCredentialSweep renews every stored `login` credential inside the
// sweep margin, on a timer, whether or not anything is reading it --
// refresh-on-read only fires when something reads, and a refresh token is
// not valid forever, so an idle link would otherwise age out. One per task
// queue (ClaudeCredentialSweepID), started if not running by every replica,
// so replicas never sweep twice.
//
// Each due subject is refreshed by a child ClaudeCredentialRefresh with the
// subject's own id, one at a time -- the same workflow a read starts, so a
// sweep and a launch never refresh one subject twice. A subject whose
// refresh is already running (a launch got there first) is skipped: that
// refresh is renewing it. Children are abandoned rather than terminated with
// the sweep, since a launch may be attached to one.
//
// Ends when the listing says there is nothing it may do (refresh disabled, a
// store that cannot enumerate): a replica starts it again on its next check.
func ClaudeCredentialSweep(ctx workflow.Context, in ClaudeCredentialSweepInput) error {
	w := wf{ctx}
	sweepLog := func(format string, args ...any) {
		_ = w.exec(sweepOptions, LogActivity, nil, fmt.Sprintf(format, args...))
	}
	interval := in.IntervalMs
	for i := 0; i < sweepsPerRun; i++ {
		var plan ClaudeCredentialSweepPlan
		if err := w.exec(sweepOptions, ClaudeCredentialsDueActivity, &plan); err != nil {
			if temporal.IsCanceledError(err) {
				return err
			}
			sweepLog("[claude-refresh] sweep could not list stored credentials: %s", messageOf(err))
		} else {
			interval = plan.IntervalMs
			switch plan.Kind {
			case claudeauth.SweepStop:
				sweepLog("[claude-refresh] sweep disabled: %s", plan.Reason)
				return nil
			case claudeauth.SweepFailed:
				// Deliberately loud: a list that failed is not an empty store.
				sweepLog("[claude-refresh] sweep could not list stored credentials: %s", plan.Detail)
			default:
				refreshed, alreadyFresh, stillDue, alreadyRunning := 0, 0, plan.Unrefreshable, 0
				for _, subject := range plan.Due {
					child := workflow.WithChildOptions(ctx, workflow.ChildWorkflowOptions{
						WorkflowID:        ClaudeCredentialRefreshID(workflow.GetInfo(ctx).TaskQueueName, subject),
						ParentClosePolicy: enumspb.PARENT_CLOSE_POLICY_ABANDON,
					})
					var result ClaudeCredentialRefreshResult
					err := workflow.ExecuteChildWorkflow(child, ClaudeCredentialRefreshWorkflow,
						ClaudeCredentialRefreshInput{Subject: subject, MarginMs: plan.MarginMs}).Get(ctx, &result)
					switch {
					case err != nil && temporal.IsCanceledError(err):
						return err
					case err != nil && temporal.IsWorkflowExecutionAlreadyStartedError(err):
						alreadyRunning++
					case err != nil:
						stillDue++
					case result.Status == string(claudeauth.StatusRefreshed):
						refreshed++
					case result.Status == string(claudeauth.StatusNotNeeded):
						// Refreshed already by the time its child ran (a read,
						// or another replica's sweep).
						alreadyFresh++
					case result.Status != string(claudeauth.StatusMissing):
						stillDue++
					}
				}
				if refreshed > 0 || alreadyFresh > 0 || stillDue > 0 || alreadyRunning > 0 {
					sweepLog("[claude-refresh] sweep: %d examined, %d refreshed, %d already fresh, %d already refreshing, %d still due",
						plan.Examined, refreshed, alreadyFresh, alreadyRunning, stillDue)
				}
			}
		}
		if err := workflow.Sleep(ctx, ms(interval)); err != nil {
			return err
		}
		if w.continueAsNewSuggested() {
			break
		}
	}
	return workflow.NewContinueAsNewError(ctx, ClaudeCredentialSweepWorkflow, ClaudeCredentialSweepInput{IntervalMs: interval})
}

// ClaudeActivities are the Claude credential workflows' activities.
// Registered on every worker, configured or not, so a workflow never finds
// one missing.
type ClaudeActivities struct {
	// Renewer is nil where Claude auth is not configured: every refresh
	// finds nothing, and the sweep stops.
	Renewer claudeauth.Renewer
	// Key is the credential store's encryption key, to seal an unpersisted
	// blob.
	Key           []byte
	SweepInterval time.Duration
	SweepMargin   time.Duration
}

// Register registers both activities under their names.
func (a *ClaudeActivities) Register(r worker.ActivityRegistry) {
	r.RegisterActivityWithOptions(a.RefreshClaudeCredential, activity.RegisterOptions{Name: RefreshClaudeCredentialActivity})
	r.RegisterActivityWithOptions(a.ClaudeCredentialsDue, activity.RegisterOptions{Name: ClaudeCredentialsDueActivity})
}

func (a *ClaudeActivities) interval() time.Duration {
	if a.SweepInterval > 0 {
		return a.SweepInterval
	}
	return DefaultSweepInterval
}

func (a *ClaudeActivities) margin() time.Duration {
	if a.SweepMargin > 0 {
		return a.SweepMargin
	}
	return DefaultSweepMargin
}

// RefreshClaudeCredential renews one subject's credential.
func (a *ClaudeActivities) RefreshClaudeCredential(ctx context.Context, in ClaudeCredentialRefreshInput) (ClaudeCredentialRefreshResult, error) {
	if a.Renewer == nil {
		return ClaudeCredentialRefreshResult{Status: string(claudeauth.StatusDisabled)}, nil
	}
	r, err := a.Renewer.Renew(ctx, in.Subject, ms(in.MarginMs), in.RejectedAccessTokenSHA256)
	if err != nil {
		return ClaudeCredentialRefreshResult{}, err
	}
	out := ClaudeCredentialRefreshResult{Status: string(r.Status), ExpiresAt: r.ExpiresAt, Detail: r.Detail}
	if r.Status == claudeauth.StatusRefreshed && r.Persisted != nil && !*r.Persisted && r.CredentialsJSON != "" {
		// The only live copy. Without a key to seal it there is no safe way
		// to hand it on; the renewer has already said this link needs
		// re-linking.
		if a.Key != nil {
			sealed, err := credstore.EncryptField(a.Key, r.CredentialsJSON)
			if err != nil {
				log.Printf("[claude-refresh] could not seal the unpersisted credential for %s: %v", in.Subject, err)
			} else {
				out.SealedCredentialsJSON = sealed
			}
		}
	}
	return out, nil
}

// ClaudeCredentialsDue is the sweep's listing.
func (a *ClaudeActivities) ClaudeCredentialsDue(ctx context.Context) (ClaudeCredentialSweepPlan, error) {
	plan := ClaudeCredentialSweepPlan{IntervalMs: a.interval().Milliseconds(), MarginMs: a.margin().Milliseconds()}
	if a.Renewer == nil {
		plan.SweepListing = claudeauth.SweepListing{Kind: claudeauth.SweepStop, Reason: "Claude auth is not configured on this gateway"}
		return plan, nil
	}
	listing, err := a.Renewer.Due(ctx, a.margin())
	if err != nil {
		return ClaudeCredentialSweepPlan{}, err
	}
	plan.SweepListing = listing
	return plan, nil
}

// TemporalClaudeCredentials is the gateway's side of the Claude credential
// workflows: starting or attaching to a subject's refresh, and keeping the
// sweep running. It implements claudeauth.RefreshSerializer.
type TemporalClaudeCredentials struct {
	Client    client.Client
	TaskQueue string
	// Key is the credential store's encryption key
	// (IDENTITY_LINK_ENCRYPTION_KEY, decoded).
	Key []byte
	// Wait is how long a read waits for the refresh's result
	// (DefaultRefreshWait when zero).
	Wait time.Duration
	Logf func(format string, args ...any)
}

var _ claudeauth.RefreshSerializer = (*TemporalClaudeCredentials)(nil)

func (t *TemporalClaudeCredentials) logf(format string, args ...any) {
	if t.Logf != nil {
		t.Logf(format, args...)
		return
	}
	log.Printf(format, args...)
}

// Refresh starts subject's refresh, or attaches to the one running
// (USE_EXISTING), and waits for its result. A refresh that ended keeps its id
// free for the next one (the default reuse policy). Returns an error when
// Temporal can't be reached or the refresh does not answer within Wait; the
// read path then serves the stored credential and never refreshes on its
// own.
//
// A caller that attaches to a running refresh gets that refresh's input, not
// its own. So a forced caller (rejected set) that attached to a run checking
// some other token, or none, starts the refresh again once that run is over:
// its own token was never checked, and the store may still hold it. The new
// run re-checks the store, so a token that run replaced costs nothing more.
// Bounded by forcedAttempts and, with every attempt, by Wait.
func (t *TemporalClaudeCredentials) Refresh(ctx context.Context, subject string, margin time.Duration, rejected string) (string, error) {
	wait := t.Wait
	if wait <= 0 {
		wait = DefaultRefreshWait
	}
	waitCtx, cancel := context.WithTimeout(ctx, wait)
	defer cancel()
	var result ClaudeCredentialRefreshResult
	for attempt := 1; ; attempt++ {
		var err error
		result, err = t.refreshOnce(ctx, waitCtx, wait, subject, margin, rejected)
		if err != nil {
			return "", err
		}
		if rejected == "" || result.RejectedAccessTokenSHA256 == rejected || attempt >= forcedAttempts {
			break
		}
		t.logf("[claude-refresh] %s's refused access token was not checked by the refresh it attached to; refreshing again", subject)
	}
	if result.Status == RefreshFailed {
		return "", fmt.Errorf("the refresh failed: %s", orDefault(result.Detail, "no detail"))
	}
	if result.SealedCredentialsJSON == "" {
		return "", nil
	}
	return credstore.DecryptField(t.Key, result.SealedCredentialsJSON)
}

// forcedAttempts bounds how many refreshes a forced caller starts or attaches
// to before it settles for what the last one left.
const forcedAttempts = 3

// refreshOnce starts subject's refresh, or attaches to the running one, and
// waits (within waitCtx) for its result.
func (t *TemporalClaudeCredentials) refreshOnce(ctx, waitCtx context.Context, wait time.Duration, subject string, margin time.Duration, rejected string) (ClaudeCredentialRefreshResult, error) {
	run, err := t.Client.ExecuteWorkflow(waitCtx, client.StartWorkflowOptions{
		ID:                       ClaudeCredentialRefreshID(t.TaskQueue, subject),
		TaskQueue:                t.TaskQueue,
		WorkflowIDConflictPolicy: enumspb.WORKFLOW_ID_CONFLICT_POLICY_USE_EXISTING,
	}, ClaudeCredentialRefreshWorkflow, ClaudeCredentialRefreshInput{Subject: subject, MarginMs: margin.Milliseconds(), RejectedAccessTokenSHA256: rejected})
	if err != nil {
		if ctx.Err() == nil && waitCtx.Err() != nil {
			return ClaudeCredentialRefreshResult{}, fmt.Errorf("the refresh did not finish within %dms", wait.Milliseconds())
		}
		return ClaudeCredentialRefreshResult{}, err
	}
	var result ClaudeCredentialRefreshResult
	if err := run.Get(waitCtx, &result); err != nil {
		if ctx.Err() == nil && (waitCtx.Err() != nil || isWaitCut(err)) {
			return ClaudeCredentialRefreshResult{}, fmt.Errorf("the refresh did not finish within %dms", wait.Milliseconds())
		}
		return ClaudeCredentialRefreshResult{}, err
	}
	return result, nil
}

// isWaitCut reports whether err is the result fetch being cut short by a
// deadline or a cancellation. While the caller's ctx is live, the only such
// source is the Wait timeout, and the long poll can surface it -- as a gRPC
// DeadlineExceeded, or a stream reset (Canceled) -- a moment before waitCtx
// itself reports done.
func isWaitCut(err error) bool {
	var deadline *serviceerror.DeadlineExceeded
	var canceled *serviceerror.Canceled
	return errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled) ||
		errors.As(err, &deadline) || errors.As(err, &canceled) ||
		grpcstatus.Code(err) == codes.DeadlineExceeded || grpcstatus.Code(err) == codes.Canceled
}

// EnsureSweep makes sure the one sweep runs; one already running is left
// alone. Called by every replica at startup and then periodically, so a
// sweep that ended (disabled on another replica, say) comes back.
func (t *TemporalClaudeCredentials) EnsureSweep(ctx context.Context, interval time.Duration) {
	if interval <= 0 {
		interval = DefaultSweepInterval
	}
	_, err := t.Client.ExecuteWorkflow(ctx, client.StartWorkflowOptions{
		ID:                       ClaudeCredentialSweepID(t.TaskQueue),
		TaskQueue:                t.TaskQueue,
		WorkflowIDConflictPolicy: enumspb.WORKFLOW_ID_CONFLICT_POLICY_USE_EXISTING,
	}, ClaudeCredentialSweepWorkflow, ClaudeCredentialSweepInput{IntervalMs: interval.Milliseconds()})
	var started *serviceerror.WorkflowExecutionAlreadyStarted
	if err != nil && !errors.As(err, &started) {
		t.logf("[claude-refresh] could not start the credential sweep: %v", err)
	}
}
