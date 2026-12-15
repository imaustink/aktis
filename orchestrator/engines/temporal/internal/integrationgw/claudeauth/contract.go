// Package claudeauth holds per-user Claude Code credentials (docs/adr/0027):
// the `claude setup-token` and `claude auth login --claudeai` PTY flows, the
// Secret-backed store (docs/adr/0034), the refresh of stored `login`
// credentials, and the gateway's /claude-auth routes.
//
// This file is the contract other gateway packages build against: the run
// workflows (package runs) read the store and drive refreshes through
// Renewer and RefreshSerializer, and must not import anything else here.
// Port of claude-auth/store.ts and the shared types of
// claude-auth/credential-refresher.ts.
package claudeauth

import (
	"context"
	"time"
)

// Kind is which Claude Code credential flow produced a record.
type Kind string

const (
	// KindSetupToken is a `claude setup-token` OAuth token.
	KindSetupToken Kind = "setup-token"
	// KindLogin is the full `claude auth login --claudeai` credentials file,
	// needed for Remote Control.
	KindLogin Kind = "login"
)

// Record is a linked Claude Code credential for one subject. Exactly one of
// Token (setup-token) and CredentialsJSON (login) is set, discriminated by
// Kind. A subject can hold one of each at once, stored under distinct object
// name prefixes.
type Record struct {
	Kind            Kind   `json:"kind"`
	Token           string `json:"token,omitempty"`
	CredentialsJSON string `json:"credentialsJson,omitempty"`
	CreatedAt       string `json:"createdAt"`
}

// RekeyResult is the outcome of Store.Rekey.
type RekeyResult string

const (
	RekeyMoved    RekeyResult = "moved"
	RekeyNotFound RekeyResult = "not-found"
	RekeyOccupied RekeyResult = "occupied"
)

// Store is the durable, subject-keyed credential store. An empty Kind means
// KindSetupToken on every method, as in the TypeScript store.
type Store interface {
	// Get returns nil, nil when nothing is linked.
	Get(ctx context.Context, subject string, kind Kind) (*Record, error)
	Set(ctx context.Context, subject string, record Record) error
	// WaitForCompletion returns as soon as a record lands, or nil once
	// timeout elapses.
	WaitForCompletion(ctx context.Context, subject string, timeout time.Duration, kind Kind) (*Record, error)
	// Delete removes a subject's record: the re-auth path when a run reports
	// an expired or invalid credential, so the next attempt starts a fresh
	// flow instead of repeating the bad credential.
	Delete(ctx context.Context, subject string, kind Kind) error
	// Rekey moves a record between subjects without clobbering an existing
	// destination (docs/adr/0031). The caller must have established that
	// both subjects are the same human.
	Rekey(ctx context.Context, fromSubject, toSubject string, kind Kind) (RekeyResult, error)
	// CreateWritebackToken mints a single-purpose, expiring bearer token (a
	// run's credential grant) that authorizes only reading subject's fresh
	// `login` record (POST /claude-auth/api/credential, the egress proxy's
	// call). It returns the backing Secret's name so the AgentRun it is
	// minted for can own it.
	CreateWritebackToken(ctx context.Context, subject string, ttl time.Duration) (token, secretName string, err error)
	// ResolveWritebackToken returns the token's subject, or "" when it is
	// unknown or expired.
	ResolveWritebackToken(ctx context.Context, token string) (string, error)
}

// Enumerator is the optional part of Store that enumerates: only the
// Secret-backed store implements it (a label-selector scan, a deliberate
// exception to its read-path rule). A store without it cannot sweep, which
// the sweeper reports and stands down on, never reading it as "no links".
type Enumerator interface {
	ListSubjects(ctx context.Context, kind Kind) ([]string, error)
	// SweepExpiredWritebackTokens deletes grants whose window ended more than
	// grace ago, and returns how many.
	SweepExpiredWritebackTokens(ctx context.Context, now time.Time, grace time.Duration) (int, error)
}

// RefreshStatus is the outcome of refreshing one credentials blob.
// Mirrors credential-refresher.ts's RefreshStatus plus RenewResult's extra
// "missing" and "disabled".
type RefreshStatus string

const (
	StatusRefreshed RefreshStatus = "refreshed"
	// StatusNotNeeded: still comfortably valid; nothing was sent.
	StatusNotNeeded RefreshStatus = "not-needed"
	// StatusUnrefreshable: no refresh token in the blob, or the blob is not
	// a credentials file.
	StatusUnrefreshable RefreshStatus = "unrefreshable"
	// StatusRejected: the service rejected the refresh token itself; the
	// link is dead and needs a human.
	StatusRejected RefreshStatus = "rejected"
	// StatusTransient: network, 5xx or unparseable; the stored credential is
	// untouched and retrying later is right.
	StatusTransient RefreshStatus = "transient"
	// StatusMissing: nothing stored for the subject (RenewResult only).
	StatusMissing RefreshStatus = "missing"
	// StatusDisabled: refresh is turned off or not configured (RenewResult only).
	StatusDisabled RefreshStatus = "disabled"
)

// RenewResult is what renewing one subject's stored `login` credential did.
type RenewResult struct {
	Status RefreshStatus `json:"status"`
	// CredentialsJSON is the refreshed blob, on "refreshed" only.
	CredentialsJSON string `json:"credentialsJson,omitempty"`
	// Persisted, on "refreshed": whether the blob read back from the store.
	// False means the old refresh token is spent and this blob is the only
	// live copy; it must still reach the caller.
	Persisted *bool  `json:"persisted,omitempty"`
	ExpiresAt string `json:"expiresAt,omitempty"`
	Detail    string `json:"detail,omitempty"`
}

// SweepKind discriminates SweepListing.
type SweepKind string

const (
	// SweepStop: the sweep has nothing it may do here (refresh disabled, a
	// store that cannot enumerate); it ends.
	SweepStop SweepKind = "stop"
	// SweepFailed: the listing itself failed; the next sweep tries again.
	SweepFailed SweepKind = "failed"
	SweepListed SweepKind = "listed"
)

// SweepListing is one sweep's listing: the subjects due for renewal, or why
// there is nothing to sweep. Fields belong to the kind named in their
// comment; JSON names match the TypeScript union so it can sit in workflow
// payloads unchanged.
type SweepListing struct {
	Kind          SweepKind `json:"kind"`
	Reason        string    `json:"reason,omitempty"`        // stop
	Detail        string    `json:"detail,omitempty"`        // failed
	Examined      int       `json:"examined,omitempty"`      // listed
	Due           []string  `json:"due,omitempty"`           // listed
	Unrefreshable int       `json:"unrefreshable,omitempty"` // listed
}

// Renewer refreshes and persists stored `login` credentials. It is the body
// of the claudeCredentialRefresh workflow's activity and must only run
// inside that workflow, whose per-subject id is the whole of the
// serialization: two concurrent refreshes would each spend the same refresh
// token. Implemented by this package's port of ClaudeCredentialRenewer.
//
// rejected, when set, is the AccessTokenFingerprint of an access token
// refused upstream: the stored credential is refreshed while it still holds
// that token, due or not. It is checked against the store inside the
// serialized refresh, so callers refused with one token rotate it once.
type Renewer interface {
	Renew(ctx context.Context, subject string, margin time.Duration, rejected string) (RenewResult, error)
	Due(ctx context.Context, margin time.Duration) (SweepListing, error)
}

// RefreshSerializer runs (or attaches to the running) refresh of subject.
// It returns the blob to serve when the store does not have it (refreshed,
// but it would not persist); "" means read the store again. Implemented by
// package runs over the subject's Temporal workflow; consumed by this
// package's read-path refresher. rejected is as for Renewer.Renew.
type RefreshSerializer interface {
	Refresh(ctx context.Context, subject string, margin time.Duration, rejected string) (credentialsJSON string, err error)
}
