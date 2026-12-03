// Package idlink links a chat user's own external identities (GitHub via the
// OAuth Device Flow or authorization code, and any generic authorization-code
// provider such as Atlassian, Google or Slack) and serves the resulting
// credentials to agent-orchestrator (docs/adr/0022, 0027, 0040).
//
// Port of the TypeScript gateway's src/identity-link/*: the linkers, the
// provider registry, the Secret-backed store and the /identity-link routes.
package idlink

import (
	"context"
	"time"
)

// LinkedCredential is a linked external-identity credential for one
// (provider, subject) pair.
type LinkedCredential struct {
	GithubLogin string
	Token       string
	ExpiresAt   string
	// RefreshToken is "" when the provider issued none.
	RefreshToken string
	// RefreshExpiresAt is "" when unknown.
	RefreshExpiresAt string

	// AccountID is the provider's own id for this account (an Atlassian
	// account id, a GitHub numeric user id, ...).
	//
	// Added ALONGSIDE GithubLogin rather than replacing it, deliberately.
	// Claude credentials are keyed on a canonical `github:<login>` subject
	// (docs/adr/0029), and re-keying that path is what produced the triage
	// re-authorization loop in PR #144 -- reverted by #145. So this field
	// records a non-GitHub identity without touching how anything is keyed:
	// the subject a credential is stored under is still whatever the caller
	// already resolved to, and nothing reads this field to decide where to
	// look.
	AccountID string
}

// Store is the durable, subject-keyed store for linked external-identity
// credentials.
//
// "Durable" is the whole contract: the Redis predecessor ran with persistence
// disabled on an emptyDir, and a restart deleted every link in the cluster
// (docs/adr/0034). K8sSecretStore is the implementation.
type Store interface {
	// Get returns nil, nil when nothing is linked.
	Get(ctx context.Context, provider, subject string) (*LinkedCredential, error)
	Set(ctx context.Context, provider, subject string, cred LinkedCredential) error
	// WaitForCompletion returns as soon as a credential lands for
	// (provider, subject), or nil once timeout elapses. Lets a caller
	// (agent-orchestrator, across the HTTP /wait route) hold a connection open
	// across the OAuth browser round-trip instead of re-checking on every chat
	// turn.
	WaitForCompletion(ctx context.Context, provider, subject string, timeout time.Duration) (*LinkedCredential, error)
	// Delete forgets a subject's credential for provider -- the Connections
	// page's Disconnect (docs/adr/0046). Local only: the grant at the
	// provider is untouched, which the page tells the user. A no-op when
	// nothing is stored.
	Delete(ctx context.Context, provider, subject string) error
}

// AccountFinder is the optional part of Store that resolves a provider
// account id to subjects (docs/adr/0049 §5) -- how a webhook sender is
// resolved to the subject their links live under.
//
// Keyed by account id, never login: a login can be renamed and then
// re-registered by someone else, and a login index would hand the new owner
// the old one's token. Returns an error on a lookup failure, so a caller can
// tell "nobody linked" from "could not tell". A store without it resolves
// nobody, which fails closed.
type AccountFinder interface {
	FindSubjectsByAccount(ctx context.Context, provider, accountID string) ([]string, error)
}

// isoTime formats t as JavaScript's toISOString does, the format every
// stored timestamp has always had.
func isoTime(t time.Time) string { return t.UTC().Format("2006-01-02T15:04:05.000Z") }

// parseISO parses a stored timestamp (Date.parse's ISO subset); ok=false for
// anything unparseable, which callers treat as NaN.
func parseISO(s string) (time.Time, bool) {
	if s == "" {
		return time.Time{}, false
	}
	t, err := time.Parse(time.RFC3339Nano, s)
	if err != nil {
		return time.Time{}, false
	}
	return t, true
}
