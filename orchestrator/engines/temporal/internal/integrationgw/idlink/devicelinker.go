package idlink

import (
	"context"
	"errors"
	"log"
	"net/http"
	"strconv"
	"time"

	"github.com/aktisai/orchestrator/engines/temporal/internal/githubapp"
)

const githubProvider = "github"

// refreshSkew: a stored token is refreshed once it is within this long of
// expiring (or already expired).
const refreshSkew = 60 * time.Second

// AuthCodeStateTTLSeconds is how long an authcode `state` token remains valid
// between starting and completing the flow (10 minutes).
const AuthCodeStateTTLSeconds = 600

// GithubLinkerOptions configures GithubLinker.
type GithubLinkerOptions struct {
	ClientID string
	// Scope "" is omitted from the device-flow request.
	Scope string
	Store Store
	// GithubBaseURL is the OAuth/web host; "" means https://github.com.
	GithubBaseURL string
	// APIBaseURL is the REST API host (api.github.com in production) --
	// distinct from GithubBaseURL. Used only for the post-link GET /user
	// login lookup. "" means https://api.github.com.
	APIBaseURL string
	// HTTPClient is used for every GitHub call; nil means http.DefaultClient.
	HTTPClient *http.Client
	// ClientSecret is the GitHub App client secret; required by the
	// authorization-code flow and by token refresh, not by the device flow.
	ClientSecret string
	// StateSecret signs/verifies the authcode `state`; authcode only.
	StateSecret string
	// RedirectURI must exactly match the GitHub App's registered OAuth
	// callback URL; authcode only.
	RedirectURI string
	// Now is injectable for tests; nil means time.Now.
	Now func() time.Time
	// Logf defaults to log.Printf. Never given token material.
	Logf func(format string, args ...any)
}

// AuthCodeStart is what starting an authorization-code link returns. Field
// order is the wire order.
type AuthCodeStart struct {
	Flow             string `json:"flow"`
	AuthorizeURL     string `json:"authorizeUrl"`
	ExpiresInSeconds int    `json:"expiresInSeconds"`
}

// DeviceFlowStart is what starting a device-flow link returns.
type DeviceFlowStart struct {
	VerificationURI     string `json:"verificationUri"`
	UserCode            string `json:"userCode"`
	DeviceCode          string `json:"deviceCode"`
	ExpiresInSeconds    int    `json:"expiresInSeconds"`
	PollIntervalSeconds int    `json:"pollIntervalSeconds"`
}

// PollStatus is a device-flow poll outcome as this linker reports it.
type PollStatus string

const (
	PollPending  PollStatus = "pending"
	PollComplete PollStatus = "complete"
	PollExpired  PollStatus = "expired"
	PollDenied   PollStatus = "denied"
)

// GithubToken is a usable GitHub user token and the login it belongs to.
type GithubToken struct {
	Token       string `json:"token"`
	GithubLogin string `json:"githubLogin"`
}

// GithubLinker orchestrates GitHub's OAuth Device Flow (and its
// authorization-code alternative) on top of a Store. Stateless about
// in-flight device codes -- Start/Poll are plain passthroughs to GitHub; the
// only durable state this owns is the linked credential itself, written on
// Poll's "complete" outcome. The caller (the HTTP API layer) carries
// deviceCode from Start to Poll.
type GithubLinker struct {
	o GithubLinkerOptions
}

// NewGithubLinker builds a GithubLinker.
func NewGithubLinker(o GithubLinkerOptions) *GithubLinker {
	if o.Now == nil {
		o.Now = time.Now
	}
	if o.Logf == nil {
		o.Logf = log.Printf
	}
	if o.APIBaseURL == "" {
		o.APIBaseURL = githubapp.DefaultAPIURL
	}
	return &GithubLinker{o: o}
}

// Start starts a device-flow link.
func (l *GithubLinker) Start(ctx context.Context, _ string) (DeviceFlowStart, error) {
	started, err := githubapp.StartDeviceFlow(ctx, l.o.HTTPClient, l.o.ClientID, l.o.Scope, l.o.GithubBaseURL)
	if err != nil {
		return DeviceFlowStart{}, err
	}
	return DeviceFlowStart{
		VerificationURI:     started.VerificationURI,
		UserCode:            started.UserCode,
		DeviceCode:          started.DeviceCode,
		ExpiresInSeconds:    started.ExpiresInSeconds,
		PollIntervalSeconds: started.PollIntervalSeconds,
	}, nil
}

// Poll polls a device-flow link once, persisting the credential on success.
func (l *GithubLinker) Poll(ctx context.Context, subject, deviceCode string) (PollStatus, error) {
	result, err := githubapp.PollDeviceFlow(ctx, l.o.HTTPClient, l.o.ClientID, deviceCode, l.o.GithubBaseURL, l.o.Now())
	if err != nil {
		return "", err
	}
	switch result.Status {
	case githubapp.DevicePollPending:
		return PollPending, nil
	case githubapp.DevicePollSlowDown:
		// This linker doesn't expose GitHub's renegotiated retry interval
		// back to the caller -- slow_down is simply treated as still-pending.
		return PollPending, nil
	case githubapp.DevicePollExpired:
		return PollExpired, nil
	case githubapp.DevicePollDenied:
		return PollDenied, nil
	case githubapp.DevicePollComplete:
		login, accountID, err := l.fetchGithubAccount(ctx, result.Token)
		if err != nil {
			return "", err
		}
		if err := l.o.Store.Set(ctx, githubProvider, subject, LinkedCredential{
			GithubLogin:      login,
			AccountID:        accountID,
			Token:            result.Token,
			ExpiresAt:        result.ExpiresAt,
			RefreshToken:     result.RefreshToken,
			RefreshExpiresAt: result.RefreshExpiresAt,
		}); err != nil {
			return "", err
		}
		return PollComplete, nil
	}
	return "", errors.New("unexpected device-flow poll status " + string(result.Status))
}

// StartAuthCode starts the OAuth authorization-code flow: it signs a
// short-lived state binding this attempt to subject and builds the URL a
// browser should be redirected to. Unlike Start/Poll, this (and
// CompleteAuthCode) requires StateSecret/RedirectURI (and, for completion,
// ClientSecret) -- device-flow-only deployments need not set them, so the
// check happens here rather than in the constructor.
func (l *GithubLinker) StartAuthCode(_ context.Context, subject string) (AuthCodeStart, error) {
	if l.o.StateSecret == "" {
		return AuthCodeStart{}, errors.New("GithubDeviceFlowLinker.startAuthCode requires options.stateSecret to be configured")
	}
	if l.o.RedirectURI == "" {
		return AuthCodeStart{}, errors.New("GithubDeviceFlowLinker.startAuthCode requires options.redirectUri to be configured")
	}
	state := githubapp.SignState(githubapp.OAuthStatePayload{Provider: githubProvider, Subject: subject}, l.o.StateSecret, l.o.Now())
	return AuthCodeStart{
		Flow:             "authcode",
		AuthorizeURL:     githubapp.BuildAuthorizeURL(l.o.ClientID, l.o.RedirectURI, state, l.o.Scope, l.o.GithubBaseURL),
		ExpiresInSeconds: AuthCodeStateTTLSeconds,
	}, nil
}

// CompleteAuthCode completes the authorization-code flow from GitHub's
// redirect. It returns ok=false (never an error) for every expected "bad
// request" outcome -- an invalid/expired/tampered state, or GitHub rejecting
// the code -- since those are routine callback-abuse/expiry cases, not bugs.
// It errors only on genuine misconfiguration (missing
// ClientSecret/StateSecret/RedirectURI) or a failure after the exchange
// succeeded.
func (l *GithubLinker) CompleteAuthCode(ctx context.Context, state, code string) (subject string, ok bool, err error) {
	switch {
	case l.o.ClientSecret == "":
		return "", false, errors.New("GithubDeviceFlowLinker.completeAuthCode requires options.clientSecret to be configured")
	case l.o.StateSecret == "":
		return "", false, errors.New("GithubDeviceFlowLinker.completeAuthCode requires options.stateSecret to be configured")
	case l.o.RedirectURI == "":
		return "", false, errors.New("GithubDeviceFlowLinker.completeAuthCode requires options.redirectUri to be configured")
	}
	verified, valid := githubapp.VerifyState(state, l.o.StateSecret, AuthCodeStateTTLSeconds, l.o.Now())
	if !valid {
		return "", false, nil
	}
	exchanged, err := githubapp.ExchangeCodeForToken(ctx, l.o.HTTPClient, l.o.ClientID, l.o.ClientSecret, code, l.o.RedirectURI, l.o.GithubBaseURL, l.o.Now())
	if err != nil {
		// GitHub rejected the code (already used/expired) -- expected
		// failure, not a bug.
		return "", false, nil
	}
	login, accountID, err := l.fetchGithubAccount(ctx, exchanged.Token)
	if err != nil {
		return "", false, err
	}
	if err := l.o.Store.Set(ctx, githubProvider, verified.Subject, LinkedCredential{
		GithubLogin:      login,
		AccountID:        accountID,
		Token:            exchanged.Token,
		ExpiresAt:        exchanged.ExpiresAt,
		RefreshToken:     exchanged.RefreshToken,
		RefreshExpiresAt: exchanged.RefreshExpiresAt,
	}); err != nil {
		return "", false, err
	}
	return verified.Subject, true, nil
}

// WaitForCompletion blocks until a credential lands for subject, or returns
// nil once timeout elapses. Delegates entirely to the store's own wait (no
// renewal logic, unlike GetValidToken) -- the /wait route calls this right
// after the OAuth callback's write.
func (l *GithubLinker) WaitForCompletion(ctx context.Context, subject string, timeout time.Duration) (*GithubToken, error) {
	cred, err := l.o.Store.WaitForCompletion(ctx, githubProvider, subject, timeout)
	if err != nil || cred == nil {
		return nil, err
	}
	return &GithubToken{Token: cred.Token, GithubLogin: cred.GithubLogin}, nil
}

// GetValidToken returns a usable token for subject, refreshing it first when
// it is within refreshSkew of expiry. nil means "not linked, or the link is
// dead" -- the caller's cue to re-link.
func (l *GithubLinker) GetValidToken(ctx context.Context, subject string) (*GithubToken, error) {
	cred, err := l.o.Store.Get(ctx, githubProvider, subject)
	if err != nil || cred == nil {
		return nil, err
	}
	if exp, ok := parseISO(cred.ExpiresAt); ok && exp.Sub(l.o.Now()) > refreshSkew {
		return &GithubToken{Token: cred.Token, GithubLogin: cred.GithubLogin}, nil
	}
	if cred.RefreshToken == "" {
		return nil, nil
	}
	if l.o.ClientSecret == "" {
		// Loudly, not silently: without a secret this grant CANNOT succeed,
		// so every link would die ~8h after creation and re-prompt forever --
		// with a six-month-valid refresh token sitting right there. That is a
		// deployment misconfiguration, and the symptom (endless re-linking)
		// points nowhere near the cause unless it is said out loud.
		l.o.Logf("[identity-link] cannot refresh the github user token: no clientSecret configured (GITHUB_APP_CLIENT_SECRET). " +
			"The link will be treated as dead and the user re-prompted on every turn.")
		return nil, nil
	}
	refreshed, err := githubapp.RefreshUserToken(ctx, l.o.HTTPClient, l.o.ClientID, l.o.ClientSecret, cred.RefreshToken, l.o.GithubBaseURL, l.o.Now())
	if err != nil {
		// The link is dead (refresh token expired/revoked) -- caller must
		// re-link. Logged rather than swallowed: this is the one path that
		// turns a working link into a re-prompt, and it was silent while a
		// missing client secret made it fire for every user on every turn.
		l.o.Logf("[identity-link] github token refresh failed; treating the link as dead and re-prompting: %v", err)
		return nil, nil
	}
	// Keep the account id, and backfill it on a record linked before it was
	// recorded (docs/adr/0049 §5): until then a webhook sender cannot be
	// resolved to this subject. Best-effort -- a failed lookup costs only
	// that, never the refreshed token.
	accountID := cred.AccountID
	if accountID == "" {
		if _, id, err := l.fetchGithubAccount(ctx, refreshed.Token); err != nil {
			l.o.Logf("[identity-link] could not backfill the github account id on refresh: %v", err)
		} else {
			accountID = id
		}
	}
	if err := l.o.Store.Set(ctx, githubProvider, subject, LinkedCredential{
		GithubLogin:      cred.GithubLogin,
		AccountID:        accountID,
		Token:            refreshed.Token,
		ExpiresAt:        refreshed.ExpiresAt,
		RefreshToken:     refreshed.RefreshToken,
		RefreshExpiresAt: refreshed.RefreshExpiresAt,
	}); err != nil {
		// GitHub's refresh token rotated, so the store now holds a spent one;
		// still hand back the working token rather than dropping it.
		l.o.Logf("[identity-link] CRITICAL: refreshed github for %s but could not persist it: %v", subject, err)
	}
	return &GithubToken{Token: refreshed.Token, GithubLogin: cred.GithubLogin}, nil
}

// GetLinkedLogin returns the linked account's GitHub login, regardless of
// whether its access token is still usable.
//
// Separate from GetValidToken on purpose, and the distinction is the point of
// docs/adr/0031: knowing WHICH ACCOUNT a caller proved control of is an
// identity question, while GetValidToken answers a credential question.
// Conflating them made an expired token read as "this person has no GitHub
// identity", so the orchestrator re-prompted for a link it already had -- on
// every turn.
//
// Deliberately returns NO token: nothing that needs the login needs the
// credential, and keeping them apart is what stops the next caller
// conflating them again.
func (l *GithubLinker) GetLinkedLogin(ctx context.Context, subject string) (string, error) {
	cred, err := l.o.Store.Get(ctx, githubProvider, subject)
	if err != nil || cred == nil {
		return "", err
	}
	return cred.GithubLogin, nil
}

// fetchGithubAccount returns the linked account's login and its immutable
// numeric id. The id is what a webhook sender is resolved by (docs/adr/0049
// §5): a login can be renamed and re-registered by someone else, the id
// cannot.
func (l *GithubLinker) fetchGithubAccount(ctx context.Context, token string) (login, accountID string, err error) {
	user, err := githubapp.FetchGithubUser(ctx, l.o.HTTPClient, token, l.o.APIBaseURL)
	if err != nil {
		return "", "", err
	}
	return user.Login, strconv.FormatInt(user.ID, 10), nil
}
