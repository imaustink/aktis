package connections

import (
	"context"
	"sort"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/aktisai/orchestrator/engines/temporal/internal/integrationgw/claudeauth"
	"github.com/aktisai/orchestrator/engines/temporal/internal/integrationgw/idlink"
)

// ConnectionState is a row's state.
type ConnectionState string

const (
	StateConnected      ConnectionState = "connected"
	StateNeedsReconnect ConnectionState = "needs-reconnect"
	StateNotConnected   ConnectionState = "not-connected"
	StateBlocked        ConnectionState = "blocked"
)

// ConnectionStatus is what the user has linked for a provider.
type ConnectionStatus struct {
	State ConnectionState
	// Account is the linked account, as the provider names it -- a login or
	// an account id.
	Account string
	// Detail is why a blocked row cannot be connected yet.
	Detail string
}

// ConnectStart is where to send the browser to link (Redirect), or why it
// cannot be linked from here (Blocked). Exactly one is set.
type ConnectStart struct {
	Redirect string
	Blocked  string
}

// ConnectionProvider is one row on the Connections page (docs/adr/0046):
// what the user has linked for a provider, and how to link or unlink it.
//
// Every function takes the user's CHAT subject (`openwebui:<id>`). A
// provider whose credentials are keyed differently -- Claude, on the
// canonical `github:<login>` principal (docs/adr/0029) -- resolves that
// itself, the same way agent-orchestrator does, so the page never invents a
// key.
type ConnectionProvider struct {
	ID          string
	Label       string
	Description string
	// RevokeURL is where to revoke the grant at the provider itself;
	// Disconnect only forgets our copy.
	RevokeURL  string
	Status     func(ctx context.Context, subject string) (ConnectionStatus, error)
	Connect    func(ctx context.Context, subject string) (ConnectStart, error)
	Disconnect func(ctx context.Context, subject string) error
}

type descriptor struct {
	label, description, revokeURL string
	order                         int
}

var descriptors = map[string]descriptor{
	"github": {
		label:       "GitHub",
		description: "Lets agents read repositories you can see and act on GitHub as you.",
		revokeURL:   "https://github.com/settings/apps/authorizations",
		order:       0,
	},
	"claude": {
		label:       "Claude",
		description: "Runs coding agents on your own Claude subscription.",
		order:       1,
	},
	"claude-remote": {
		label:       "Claude Remote Control",
		description: "Lets you watch and steer a running coding agent from the Claude app.",
		order:       2,
	},
	"atlassian": {
		label:       "Atlassian",
		description: "Answers from Confluence knowledge bases, limited to pages you can read.",
		revokeURL:   "https://id.atlassian.com/manage-profile/apps",
		order:       3,
	},
	"google": {
		label:       "Google Drive",
		description: "Answers from Drive knowledge bases, limited to files you can open.",
		revokeURL:   "https://myaccount.google.com/connections",
		order:       4,
	},
	"slack": {
		label:       "Slack",
		description: "Answers from Slack knowledge bases, limited to channels you're in.",
		revokeURL:   "https://slack.com/apps/manage",
		order:       5,
	},
	"fastmail": {
		label:       "Fastmail",
		description: "Answers from your mailbox and sends email as you when you ask.",
		// Fastmail's Privacy & Security settings, where connected apps and API
		// tokens are listed. Its exact sub-page is not documented, so this
		// links to the section rather than guessing a deeper path.
		revokeURL: "https://app.fastmail.com/settings/security",
		order:     6,
	},
}

func describe(id string) descriptor {
	if d, ok := descriptors[id]; ok {
		return d
	}
	label := id
	if r, size := utf8.DecodeRuneInString(id); size > 0 {
		label = strings.ToUpper(string(r)) + id[size:]
	}
	return descriptor{label: label, description: "Lets agents act on this service as you.", order: 100}
}

// aliveAt is `Date.parse(iso) > now`: an unparseable timestamp is never
// alive.
func aliveAt(iso string, now time.Time) bool {
	t, err := time.Parse(time.RFC3339Nano, iso)
	return err == nil && t.After(now)
}

// CredentialStatus reports whether a stored credential can still produce a
// working token: either the access token is unexpired, or a refresh token is
// there to mint a new one. An empty ExpiresAt means the provider issued a
// non-expiring token (Slack).
func CredentialStatus(cred *idlink.LinkedCredential, now time.Time) ConnectionStatus {
	if cred == nil {
		return ConnectionStatus{State: StateNotConnected}
	}
	accessAlive := cred.ExpiresAt == "" || aliveAt(cred.ExpiresAt, now)
	refreshAlive := cred.RefreshToken != "" && (cred.RefreshExpiresAt == "" || aliveAt(cred.RefreshExpiresAt, now))
	account := cred.GithubLogin
	if account == "" {
		account = cred.AccountID
	}
	state := StateNeedsReconnect
	if accessAlive || refreshAlive {
		state = StateConnected
	}
	return ConnectionStatus{State: state, Account: account}
}

// CredentialStore is what the providers need of the identity-link store.
type CredentialStore interface {
	Get(ctx context.Context, provider, subject string) (*idlink.LinkedCredential, error)
	Delete(ctx context.Context, provider, subject string) error
}

// GithubAuthCode is what the providers need of the GitHub linker
// (*idlink.GithubLinker, authcode flow configured).
type GithubAuthCode interface {
	StartAuthCode(ctx context.Context, subject string) (idlink.AuthCodeStart, error)
}

// AuthCodeStarter is what the providers need of an authorization-code linker
// (*idlink.AuthCodeLinker).
type AuthCodeStarter interface {
	Provider() string
	StartAuthCode(subject string) idlink.AuthCodeStart
}

// ClaudeStore is what the providers need of the Claude credential store.
type ClaudeStore interface {
	Get(ctx context.Context, subject string, kind claudeauth.Kind) (*claudeauth.Record, error)
	Delete(ctx context.Context, subject string, kind claudeauth.Kind) error
}

// ClaudeProviders configures the Claude rows.
type ClaudeProviders struct {
	Store ClaudeStore
	// Start starts a PTY flow and returns its paste-the-code page URL
	// (*claudeauth.API.StartPageFlow).
	Start func(ctx context.Context, subject string, kind claudeauth.Kind) (string, error)
	// LoginEnabled is whether the `login` (Remote Control) flow is wired up
	// on this gateway.
	LoginEnabled bool
}

// BuildProvidersOptions configures BuildConnectionProviders.
type BuildProvidersOptions struct {
	Store CredentialStore
	// GithubLinker is set only when the GitHub authcode flow is configured;
	// the page cannot drive the device flow.
	GithubLinker GithubAuthCode
	// AuthCodeLinkers in configuration order.
	AuthCodeLinkers []AuthCodeStarter
	Claude          *ClaudeProviders
	Now             func() time.Time
}

// BuildConnectionProviders builds the page's rows, in a stable order.
func BuildConnectionProviders(o BuildProvidersOptions) []ConnectionProvider {
	now := o.Now
	if now == nil {
		now = time.Now
	}
	var providers []ConnectionProvider

	identityLinkProvider := func(id string, start func(ctx context.Context, subject string) (string, error)) ConnectionProvider {
		d := describe(id)
		return ConnectionProvider{
			ID: id, Label: d.label, Description: d.description, RevokeURL: d.revokeURL,
			Status: func(ctx context.Context, subject string) (ConnectionStatus, error) {
				cred, err := o.Store.Get(ctx, id, subject)
				if err != nil {
					return ConnectionStatus{}, err
				}
				return CredentialStatus(cred, now()), nil
			},
			Connect: func(ctx context.Context, subject string) (ConnectStart, error) {
				u, err := start(ctx, subject)
				if err != nil {
					return ConnectStart{}, err
				}
				return ConnectStart{Redirect: u}, nil
			},
			Disconnect: func(ctx context.Context, subject string) error { return o.Store.Delete(ctx, id, subject) },
		}
	}

	if o.GithubLinker != nil {
		linker := o.GithubLinker
		providers = append(providers, identityLinkProvider("github", func(ctx context.Context, s string) (string, error) {
			start, err := linker.StartAuthCode(ctx, s)
			return start.AuthorizeURL, err
		}))
	}
	for _, linker := range o.AuthCodeLinkers {
		linker := linker
		providers = append(providers, identityLinkProvider(linker.Provider(), func(_ context.Context, s string) (string, error) {
			return linker.StartAuthCode(s).AuthorizeURL, nil
		}))
	}

	if c := o.Claude; c != nil {
		type row struct {
			id   string
			kind claudeauth.Kind
		}
		kinds := []row{{"claude", claudeauth.KindSetupToken}}
		if c.LoginEnabled {
			kinds = append(kinds, row{"claude-remote", claudeauth.KindLogin})
		}
		// Claude credentials are keyed on the GitHub-derived principal so one
		// authorization serves chat and triage alike (docs/adr/0029, 0031).
		// Without a GitHub link there is no principal to file it under.
		principalFor := func(ctx context.Context, subject string) (string, error) {
			cred, err := o.Store.Get(ctx, "github", subject)
			if err != nil || cred == nil || cred.GithubLogin == "" {
				return "", err
			}
			return "github:" + strings.ToLower(cred.GithubLogin), nil
		}
		for _, k := range kinds {
			k := k
			d := describe(k.id)
			providers = append(providers, ConnectionProvider{
				ID: k.id, Label: d.label, Description: d.description, RevokeURL: d.revokeURL,
				Status: func(ctx context.Context, subject string) (ConnectionStatus, error) {
					principal, err := principalFor(ctx, subject)
					if err != nil {
						return ConnectionStatus{}, err
					}
					if principal == "" {
						return ConnectionStatus{State: StateBlocked, Detail: "Connect GitHub first."}, nil
					}
					// A record may still sit under the raw subject if it
					// predates principals; agent-orchestrator moves it on
					// next use.
					record, err := c.Store.Get(ctx, principal, k.kind)
					if err != nil {
						return ConnectionStatus{}, err
					}
					if record == nil {
						if record, err = c.Store.Get(ctx, subject, k.kind); err != nil {
							return ConnectionStatus{}, err
						}
					}
					if record != nil {
						return ConnectionStatus{State: StateConnected}, nil
					}
					return ConnectionStatus{State: StateNotConnected}, nil
				},
				Connect: func(ctx context.Context, subject string) (ConnectStart, error) {
					principal, err := principalFor(ctx, subject)
					if err != nil {
						return ConnectStart{}, err
					}
					if principal == "" {
						return ConnectStart{Blocked: "Connect GitHub first."}, nil
					}
					u, err := c.Start(ctx, principal, k.kind)
					if err != nil {
						return ConnectStart{}, err
					}
					return ConnectStart{Redirect: u}, nil
				},
				Disconnect: func(ctx context.Context, subject string) error {
					principal, err := principalFor(ctx, subject)
					if err != nil {
						return err
					}
					if principal != "" {
						if err := c.Store.Delete(ctx, principal, k.kind); err != nil {
							return err
						}
					}
					return c.Store.Delete(ctx, subject, k.kind)
				},
			})
		}
	}

	sort.SliceStable(providers, func(i, j int) bool { return describe(providers[i].ID).order < describe(providers[j].ID).order })
	return providers
}
