package claudeauth

import (
	"context"
	"fmt"
	"log"
	"net/http"
	"sync"
	"time"
)

// RenewerOptions configures CredentialRenewer.
type RenewerOptions struct {
	// Store is read and written; Due additionally needs it to implement
	// Enumerator.
	Store Store
	// Disabled leaves stored credentials strictly alone (the operational off
	// switch, GATEWAY_CLAUDE_CREDENTIAL_REFRESH=false).
	Disabled   bool
	HTTPClient *http.Client
	TokenURL   string
	ClientID   string
	Now        func() time.Time
	// Logf defaults to log.Printf. Never given token material.
	Logf func(format string, args ...any)
}

// CredentialRenewer refreshes and persists one subject's stored `login`
// credential -- the body of the claudeCredentialRefresh workflow's one
// activity, and so the only code in the gateway that ever spends a stored
// refresh token. It implements Renewer.
//
// It must only ever run inside that workflow: the workflow's id is the
// subject's, so Temporal runs at most one per subject across every replica,
// and that is the whole of the serialization. Two callers refreshing the same
// credential concurrently would each spend the same refresh token, and
// whichever landed second would invalidate the first.
//
// It re-reads the store rather than trusting the caller's copy: by the time a
// refresh runs, an earlier one (or a re-link) may already have rotated the
// token, and refreshing from a stale blob would spend a dead
// token.
type CredentialRenewer struct {
	o RenewerOptions

	// Belt and braces within one worker: an activity Temporal has already
	// timed out may still be running here, and a new refresh of the subject
	// must not overlap it. Across replicas the workflow id is what
	// serializes.
	mu       sync.Mutex
	inFlight map[string]chan struct{}
}

var _ Renewer = (*CredentialRenewer)(nil)

// NewRenewer builds a CredentialRenewer.
func NewRenewer(o RenewerOptions) *CredentialRenewer {
	if o.Now == nil {
		o.Now = time.Now
	}
	if o.Logf == nil {
		o.Logf = log.Printf
	}
	return &CredentialRenewer{o: o, inFlight: map[string]chan struct{}{}}
}

// Renew implements Renewer.
func (r *CredentialRenewer) Renew(ctx context.Context, subject string, margin time.Duration, rejected string) (RenewResult, error) {
	for {
		r.mu.Lock()
		pending, busy := r.inFlight[subject]
		if !busy {
			done := make(chan struct{})
			r.inFlight[subject] = done
			r.mu.Unlock()
			defer func() {
				r.mu.Lock()
				delete(r.inFlight, subject)
				r.mu.Unlock()
				close(done)
			}()
			return r.renewOnce(ctx, subject, margin, rejected)
		}
		r.mu.Unlock()
		select {
		case <-pending:
		case <-ctx.Done():
			return RenewResult{}, ctx.Err()
		}
	}
}

func (r *CredentialRenewer) renewOnce(ctx context.Context, subject string, margin time.Duration, rejected string) (RenewResult, error) {
	if r.o.Disabled {
		return RenewResult{Status: StatusDisabled}, nil
	}
	rec, err := r.o.Store.Get(ctx, subject, KindLogin)
	if err != nil {
		return RenewResult{}, err
	}
	if rec == nil || rec.CredentialsJSON == "" {
		return RenewResult{Status: StatusMissing}, nil
	}
	blob := rec.CredentialsJSON
	// A refused token forces a refresh only while it is still the stored
	// one: checked here, against the store and inside the serialization, so
	// that callers refused with the same token, queued behind one another,
	// rotate the login once between them.
	refused := rejected != "" && HoldsAccessTokenFingerprint(blob, rejected)
	if !refused && !NeedsRefresh(blob, margin, r.o.Now()) {
		return RenewResult{Status: StatusNotNeeded}, nil
	}

	outcome := RefreshBlob(ctx, blob, RefreshDeps{HTTPClient: r.o.HTTPClient, TokenURL: r.o.TokenURL, ClientID: r.o.ClientID, Now: r.o.Now})
	if outcome.Status != StatusRefreshed || outcome.CredentialsJSON == "" {
		// Nothing was rotated, so the stored credential is still whatever it
		// was. `rejected` is worth saying out loud (a human will have to
		// re-link) but deleting the record is deliberately NOT done here: the
		// orchestrator's existing re-auth path owns invalidation, and a
		// refresh endpoint hiccup that merely looked like a rejection must not
		// cost a working link.
		detail := ""
		if outcome.Detail != "" {
			detail = ": " + outcome.Detail
		}
		r.o.Logf("[claude-refresh] %s for %s%s; serving the stored credential unchanged", outcome.Status, subject, detail)
		return RenewResult{Status: outcome.Status, Detail: outcome.Detail}, nil
	}

	// From here the OLD refresh token is dead and this blob is the only
	// living copy of the credential. Persisting it is not bookkeeping, it is
	// the difference between a durable link and a re-link prompt.
	refreshed := RenewResult{Status: StatusRefreshed, CredentialsJSON: outcome.CredentialsJSON, ExpiresAt: outcome.ExpiresAt}
	notPersisted := func() (RenewResult, error) {
		f := false
		refreshed.Persisted = &f
		return refreshed, nil
	}
	if err := r.o.Store.Set(ctx, subject, Record{
		Kind:            KindLogin,
		CredentialsJSON: outcome.CredentialsJSON,
		CreatedAt:       isoTime(r.o.Now()),
	}); err != nil {
		r.o.Logf("[claude-refresh] FAILED TO PERSIST refreshed credential for %s (%v). "+
			"The previous refresh token is already spent, so this link will need re-linking.", subject, err)
		// Still hand back the live blob: this caller can at least succeed.
		return notPersisted()
	}
	readBack, err := r.o.Store.Get(ctx, subject, KindLogin)
	if err != nil || readBack == nil || readBack.CredentialsJSON != outcome.CredentialsJSON {
		// Set swallows its own storage errors by design, so a silent drop
		// would otherwise be indistinguishable from success -- and it is the
		// one outcome that destroys the link.
		r.o.Logf("[claude-refresh] STORED-BUT-UNVERIFIED for %s: the refreshed credential did not read back. "+
			"The previous refresh token is already spent, so the stored credential is now stale and this link will need re-linking.", subject)
		return notPersisted()
	}
	r.o.Logf("[claude-refresh] refreshed %s's Remote Control credential (expires %s)", subject, outcome.ExpiresAt)
	t := true
	refreshed.Persisted = &t
	return refreshed, nil
}

// Due implements Renewer: every subject whose `login` credential is inside
// margin of expiry and can be refreshed at all.
func (r *CredentialRenewer) Due(ctx context.Context, margin time.Duration) (SweepListing, error) {
	if r.o.Disabled {
		return SweepListing{Kind: SweepStop, Reason: "Claude credential refresh is disabled"}, nil
	}
	enum, ok := r.o.Store.(Enumerator)
	if !ok {
		// Standing down is stated, not silent: a sweeper that quietly did
		// nothing would look exactly like a working one right up until
		// someone's link expired.
		return SweepListing{Kind: SweepStop, Reason: "this credential store cannot enumerate subjects"}, nil
	}
	subjects, err := enum.ListSubjects(ctx, KindLogin)
	if err != nil {
		// A list that failed is not an empty store, and treating it as one is
		// how a sweep does nothing forever: the workflow says so out loud.
		return SweepListing{Kind: SweepFailed, Detail: err.Error()}, nil
	}
	due := []string{}
	unrefreshable := 0
	for _, subject := range subjects {
		rec, err := r.o.Store.Get(ctx, subject, KindLogin)
		if err != nil || rec == nil || rec.CredentialsJSON == "" || !NeedsRefresh(rec.CredentialsJSON, margin, r.o.Now()) {
			continue
		}
		if IsRefreshable(rec.CredentialsJSON) {
			due = append(due, subject)
		} else {
			unrefreshable++
		}
	}
	return SweepListing{Kind: SweepListed, Examined: len(subjects), Due: due, Unrefreshable: unrefreshable}, nil
}

// RefresherOptions configures Refresher.
type RefresherOptions struct {
	Store      Store
	Serializer RefreshSerializer
	// Disabled leaves stored credentials strictly alone.
	Disabled bool
	// Margin defaults to DefaultRefreshMargin
	// (GATEWAY_CLAUDE_CREDENTIAL_REFRESH_MARGIN_MS).
	Margin time.Duration
	Now    func() time.Time
	Logf   func(format string, args ...any)
}

type refreshCall struct {
	done chan struct{}
	blob string
}

// Refresher is the read path: the freshest `login` blob for a subject, about
// to be handed to a run.
//
// A healthy blob never leaves the process. A due one is refreshed through the
// RefreshSerializer -- the subject's one Temporal workflow -- and never here:
// a refresh here would be serialized only within this process, and the
// gateway runs as several. Concurrent callers in this process share one
// in-flight refresh first, so a burst of launches costs one workflow start;
// callers on other replicas attach to the same workflow.
type Refresher struct {
	o        RefresherOptions
	mu       sync.Mutex
	inFlight map[string]*refreshCall
}

// NewRefresher builds a Refresher.
func NewRefresher(o RefresherOptions) *Refresher {
	if o.Margin <= 0 {
		o.Margin = DefaultRefreshMargin
	}
	if o.Now == nil {
		o.Now = time.Now
	}
	if o.Logf == nil {
		o.Logf = log.Printf
	}
	return &Refresher{o: o, inFlight: map[string]*refreshCall{}}
}

// EnsureFresh returns the freshest `login` blob for subject, refreshing (via
// the serializer) first when it is at or near expiry. "" means nothing is
// stored. A failed refresh yields the blob that was already stored, so the
// caller is never worse off than before; the only error is a failed initial
// store read.
func (f *Refresher) EnsureFresh(ctx context.Context, subject string) (string, error) {
	rec, err := f.o.Store.Get(ctx, subject, KindLogin)
	if err != nil {
		return "", err
	}
	if rec == nil || rec.CredentialsJSON == "" {
		return "", nil
	}
	blob := rec.CredentialsJSON
	if f.o.Disabled || !NeedsRefresh(blob, f.o.Margin, f.o.Now()) {
		return blob, nil
	}
	if !IsRefreshable(blob) {
		f.o.Logf("[claude-refresh] unrefreshable for %s: blob carries no refreshToken; serving the stored credential unchanged", subject)
		return blob, nil
	}

	f.mu.Lock()
	if call, ok := f.inFlight[subject]; ok {
		f.mu.Unlock()
		select {
		case <-call.done:
			return call.blob, nil
		case <-ctx.Done():
			return blob, nil
		}
	}
	call := &refreshCall{done: make(chan struct{})}
	f.inFlight[subject] = call
	f.mu.Unlock()

	call.blob = f.refresh(ctx, subject, blob)
	f.mu.Lock()
	delete(f.inFlight, subject)
	f.mu.Unlock()
	close(call.done)
	return call.blob, nil
}

// ForceFresh is EnsureFresh for a caller that was refused with the stored
// access token (docs/adr/0065 §5: the egress proxy, after a 401 from
// Anthropic): when the stored blob still holds rejected, it is refreshed
// through the serializer even though it isn't due. When it holds another
// token (a refresh already replaced it) that one is served, so callers that
// were refused with one token cause one refresh between them, and a caller
// that doesn't know the stored token can force nothing. The check here only
// saves a workflow start: the one that counts is repeated inside the
// serialized refresh (Renewer.Renew), which is what holds concurrent callers
// to one rotation.
func (f *Refresher) ForceFresh(ctx context.Context, subject, rejected string) (string, error) {
	rec, err := f.o.Store.Get(ctx, subject, KindLogin)
	if err != nil {
		return "", err
	}
	if rec == nil || rec.CredentialsJSON == "" {
		return "", nil
	}
	blob := rec.CredentialsJSON
	if f.o.Disabled || !HoldsAccessToken(blob, rejected) {
		return f.EnsureFresh(ctx, subject)
	}
	if !IsRefreshable(blob) {
		f.o.Logf("[claude-refresh] unrefreshable for %s: blob carries no refreshToken; serving the stored credential unchanged", subject)
		return blob, nil
	}
	f.o.Logf("[claude-refresh] %s's access token was refused upstream; refreshing it before it is due", subject)
	return f.refreshWith(ctx, subject, blob, AccessTokenFingerprint(rejected)), nil
}

func (f *Refresher) refresh(ctx context.Context, subject, blob string) string {
	return f.refreshWith(ctx, subject, blob, "")
}

func (f *Refresher) refreshWith(ctx context.Context, subject, blob, rejected string) (out string) {
	defer func() {
		// A panicking serializer must not strand the callers sharing this
		// refresh, nor cost the caller its stored credential.
		if p := recover(); p != nil {
			f.o.Logf("[claude-refresh] REFRESH UNAVAILABLE for %s (%v); serving the stored credential unrefreshed.", subject, p)
			out = blob
		}
	}()
	live, err := f.o.Serializer.Refresh(ctx, subject, f.o.Margin, rejected)
	if err != nil {
		// Never fall back to refreshing here: an unserialized refresh is the
		// rotation race this all exists to prevent. The stored blob is what
		// the caller would have had before refresh existed, and it is only
		// inside its margin, not necessarily expired.
		f.o.Logf("%s", fmt.Sprintf("[claude-refresh] REFRESH UNAVAILABLE for %s (%v); "+
			"serving the stored credential unrefreshed. While this persists, no Claude credential is being renewed.", subject, err))
		return blob
	}
	if live != "" {
		return live
	}
	// Refreshed and persisted, refreshed by someone else first, or left alone
	// (transient, rejected): the store has the blob to serve either way.
	rec, err := f.o.Store.Get(ctx, subject, KindLogin)
	if err != nil || rec == nil || rec.CredentialsJSON == "" {
		return blob
	}
	return rec.CredentialsJSON
}

func isoTime(t time.Time) string { return t.UTC().Format("2006-01-02T15:04:05.000Z") }
