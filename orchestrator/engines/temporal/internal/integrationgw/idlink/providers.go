package idlink

import (
	"os"
	"regexp"
	"strings"
)

// OAuth provider configuration for the identity-link flows.
//
// IdentityProvider CRs already model `flow: oauth` as the generic extension
// point -- its doc comment says a new OAuth provider "needs no
// agent-orchestrator code change at all, just a new CR" (docs/adr/0027). That
// was true of the orchestrator and not of this gateway, where the provider set
// was the literal {"github"}. This file is the missing half: the per-provider
// data those CRs assume exists.
//
// Two OAuth shapes are needed, not one:
//
//   - device -- GitHub's Device Flow. The user is shown a code, the gateway
//     polls. No redirect URI, so it works for a user who never leaves chat.
//   - authcode -- Atlassian 3LO, and what most providers offer. The user is
//     redirected to the provider and back to /identity-link/:provider/callback
//     with a state this gateway minted.
//
// Credentials are read from the environment, never from a CR: a client secret
// belongs in a Secret mount, and putting it in a CR would make the catalog a
// place secrets live.

// FlowKind is which OAuth shape a provider uses.
type FlowKind string

const (
	FlowDevice   FlowKind = "device"
	FlowAuthCode FlowKind = "authcode"
)

// Param is one ordered query parameter.
type Param struct{ Key, Value string }

// TokenEncoding is how a token request body is encoded.
type TokenEncoding string

const (
	TokenEncodingJSON TokenEncoding = "json"
	TokenEncodingForm TokenEncoding = "form"
)

// IdentityEndpoint is an endpoint returning the linked account's own id, and
// the JSON field to read it from.
type IdentityEndpoint struct{ URL, Field string }

// OAuthProviderConfig is one provider's OAuth configuration.
type OAuthProviderConfig struct {
	// Name matches the IdentityProvider CR's metadata.name.
	Name     string
	Kind     FlowKind
	ClientID string
	// ClientSecret is "" for device flow, which has no client secret.
	ClientSecret string
	// AuthorizeURL is where the user is sent to approve.
	AuthorizeURL string
	// TokenURL is where a code (or device code) is exchanged for tokens.
	TokenURL string
	Scopes   []string
	// AuthorizeParams are extra query parameters the provider requires on the
	// authorization URL, beyond the standard
	// client_id/redirect_uri/scope/state/response_type, in order.
	//
	// Atlassian 3LO needs audience=api.atlassian.com here: without it
	// auth.atlassian.com/authorize rejects the request outright and the link
	// never completes.
	AuthorizeParams []Param
	// RotatesRefreshToken: whether this provider ROTATES its refresh token on
	// every refresh.
	//
	// Load-bearing rather than informational. When it rotates, the instant
	// the provider returns new tokens the old refresh token is dead, so the
	// new blob is the only living copy of the credential and must be
	// persisted -- or complained about loudly -- rather than dropped. That is
	// the failure that produced the claude-remote re-authorization loop
	// (claudeauth's credential refresher). Atlassian rotates.
	RotatesRefreshToken bool
	// Identity is optional: a provider without one simply stores no
	// AccountID. Recorded for provenance, never for keying (docs/adr/0029).
	Identity *IdentityEndpoint
	// ScopeParam is the authorize-URL parameter scopes go in; "" means
	// "scope". Slack is the exception: a USER token -- the only kind that can
	// search as the caller -- is requested through user_scope, and scope is
	// reserved for bot scopes this flow never asks for.
	ScopeParam string
	// TokenRequestEncoding: standard providers take JSON (the default, "").
	// Slack's oauth.v2.access accepts ONLY form encoding and rejects JSON.
	TokenRequestEncoding TokenEncoding
	// UserTokenFromAuthedUser reads the user token from
	// authed_user.access_token rather than the top level. Slack returns the
	// BOT token at the top level and the user token -- the one that searches
	// as the caller -- nested under authed_user.
	UserTokenFromAuthedUser bool
	// ResultOkInBody: the provider signals failure with HTTP 200 and
	// {ok:false, error} instead of a non-2xx status. Slack does this; without
	// checking it, a failed exchange reads as an empty token rather than an
	// error.
	ResultOkInBody bool
	// PKCE sends an S256 code challenge on the authorize URL and the matching
	// verifier on the code exchange (RFC 7636). Fastmail needs it: it
	// registers PUBLIC clients, which have no client secret, so PKCE is what
	// binds the code to the gateway that asked for it.
	PKCE bool
	// TokensDoNotExpire: a missing expires_in means "never" rather than
	// "already expired". True for default Slack user tokens (token rotation
	// is opt-in and out of scope here).
	TokensDoNotExpire bool
}

var scopeSplit = regexp.MustCompile(`[\s,]+`)

func splitScopes(raw string) []string {
	out := []string{}
	for _, s := range scopeSplit.Split(raw, -1) {
		if s != "" {
			out = append(out, s)
		}
	}
	return out
}

func envOr(getenv func(string) string, key, def string) string {
	if v := getenv(key); v != "" {
		return v
	}
	return def
}

// githubConfig is GitHub's Device Flow, unchanged.
func githubConfig(getenv func(string) string) *OAuthProviderConfig {
	clientID := getenv("GITHUB_OAUTH_CLIENT_ID")
	if clientID == "" {
		return nil
	}
	var scopes []string
	for _, s := range strings.Split(envOr(getenv, "GITHUB_OAUTH_SCOPES", "repo,read:org"), ",") {
		scopes = append(scopes, strings.TrimSpace(s))
	}
	return &OAuthProviderConfig{
		Name:         "github",
		Kind:         FlowDevice,
		ClientID:     clientID,
		AuthorizeURL: "https://github.com/login/device/code",
		TokenURL:     "https://github.com/login/oauth/access_token",
		Scopes:       scopes,
		// GitHub user-to-server tokens without expiry enabled do not rotate;
		// the existing flow has always assumed this.
		RotatesRefreshToken: false,
	}
}

// atlassianConfig is Atlassian 3LO, for Confluence-backed knowledge bases
// (docs/adr/0040).
//
// offline_access is required or no refresh token is issued at all, and an
// access token lasts about an hour -- which for a corpus people query all day
// means a link that silently stops working before lunch.
func atlassianConfig(getenv func(string) string) *OAuthProviderConfig {
	clientID, clientSecret := getenv("ATLASSIAN_CLIENT_ID"), getenv("ATLASSIAN_CLIENT_SECRET")
	if clientID == "" || clientSecret == "" {
		return nil
	}
	// GRANULAR scopes. The default used to be the classic set, which no
	// longer works at all: Atlassian removed the v1 content endpoints those
	// scopes reach, and they now answer `410 Gone`. A deployment that set the
	// client id and secret without also setting ATLASSIAN_SCOPES would link
	// successfully and then fail every read, which is the worst shape a
	// default can have.
	//
	// Classic and granular cannot be mixed on one app, so overriding this
	// means overriding all of it. search:confluence is separate from the read
	// scopes and easy to miss: a token without it reads pages perfectly well
	// and fails every live lookup, which looks like a broken feature rather
	// than a missing permission.
	scopes := splitScopes(envOr(getenv, "ATLASSIAN_SCOPES",
		"read:page:confluence read:space:confluence read:content-details:confluence "+
			"search:confluence offline_access"))
	hasOffline := false
	for _, s := range scopes {
		if s == "offline_access" {
			hasOffline = true
		}
	}
	if !hasOffline {
		scopes = append(scopes, "offline_access")
	}
	return &OAuthProviderConfig{
		Name:         "atlassian",
		Kind:         FlowAuthCode,
		ClientID:     clientID,
		ClientSecret: clientSecret,
		AuthorizeURL: "https://auth.atlassian.com/authorize",
		TokenURL:     "https://auth.atlassian.com/oauth/token",
		Scopes:       scopes,
		// Required by Atlassian 3LO; the authorize endpoint 400s without it.
		AuthorizeParams:     []Param{{"audience", "api.atlassian.com"}},
		RotatesRefreshToken: true,
		Identity:            &IdentityEndpoint{URL: "https://api.atlassian.com/me", Field: "account_id"},
	}
}

// googleConfig is Google, for per-user Drive reads (docs/adr/0040).
//
// drive.readonly deliberately, and deliberately not narrower: the probe's
// whole job is to ask what THIS user may open, so a scope narrower than their
// own view would make it answer a different question and withhold files they
// can see.
//
// access_type=offline with prompt=consent is what makes a refresh token
// arrive at all. Google issues one only on the first consent otherwise, so a
// user who has linked before would re-link into a credential that dies in an
// hour with nothing to renew it -- and the symptom is a knowledge base that
// works for one turn.
func googleConfig(getenv func(string) string) *OAuthProviderConfig {
	clientID, clientSecret := getenv("GOOGLE_CLIENT_ID"), getenv("GOOGLE_CLIENT_SECRET")
	if clientID == "" || clientSecret == "" {
		return nil
	}
	return &OAuthProviderConfig{
		Name:            "google",
		Kind:            FlowAuthCode,
		ClientID:        clientID,
		ClientSecret:    clientSecret,
		AuthorizeURL:    "https://accounts.google.com/o/oauth2/v2/auth",
		TokenURL:        "https://oauth2.googleapis.com/token",
		Scopes:          splitScopes(envOr(getenv, "GOOGLE_SCOPES", "https://www.googleapis.com/auth/drive.readonly")),
		AuthorizeParams: []Param{{"access_type", "offline"}, {"prompt", "consent"}},
		// Google does not rotate: the refresh token issued at consent stays
		// valid until revoked, unlike Atlassian's.
		RotatesRefreshToken: false,
		Identity:            &IdentityEndpoint{URL: "https://www.googleapis.com/oauth2/v3/userinfo", Field: "sub"},
	}
}

// slackConfig is Slack, for per-user channel reads (docs/adr/0038, 0040).
//
// Slack authorizes at the CHANNEL, so the probe's question is "is this user
// in the channel", answered by a USER token with search:read. Three things
// make Slack unlike the standard 3LO providers above, and each is carried as
// a config flag the generic linker honours rather than a Slack fork:
//
//   - the user scope is requested through user_scope, not scope;
//   - the token exchange is form-encoded (JSON is rejected) and reports
//     failure as ok:false at HTTP 200;
//   - the user token comes back under authed_user, not at the top level.
//
// Default Slack user tokens do not expire (token rotation is an opt-in app
// setting, deliberately out of scope here), so no refresh path is exercised --
// RotatesRefreshToken stays false and TokensDoNotExpire keeps a missing
// expires_in from being read as an immediate expiry.
func slackConfig(getenv func(string) string) *OAuthProviderConfig {
	clientID, clientSecret := getenv("SLACK_CLIENT_ID"), getenv("SLACK_CLIENT_SECRET")
	if clientID == "" || clientSecret == "" {
		return nil
	}
	return &OAuthProviderConfig{
		Name:         "slack",
		Kind:         FlowAuthCode,
		ClientID:     clientID,
		ClientSecret: clientSecret,
		AuthorizeURL: "https://slack.com/oauth/v2/authorize",
		TokenURL:     "https://slack.com/api/oauth.v2.access",
		// search:read is a USER scope and the only one the probe needs. A
		// narrower or bot-shaped scope would answer a different question than
		// "what may THIS user read", which is the whole point of the
		// delegated path.
		Scopes:                  splitScopes(envOr(getenv, "SLACK_SCOPES", "search:read")),
		ScopeParam:              "user_scope",
		TokenRequestEncoding:    TokenEncodingForm,
		ResultOkInBody:          true,
		UserTokenFromAuthedUser: true,
		RotatesRefreshToken:     false,
		TokensDoNotExpire:       true,
		Identity:                &IdentityEndpoint{URL: "https://slack.com/api/auth.test", Field: "user_id"},
	}
}

// fastmailConfig is Fastmail, for per-user mailbox reads and for sending mail
// as the user (JMAP, RFC 8620/8621; https://www.fastmail.com/dev/).
//
// Fastmail differs from the providers above in three ways, each a config flag
// rather than a fork:
//
//   - it registers PUBLIC clients: there is no client secret, so the code is
//     bound to this gateway by PKCE (S256) instead. FASTMAIL_CLIENT_SECRET is
//     honoured if Fastmail ever issues one, but it is not required;
//   - one endpoint, /oauth/refresh, serves both the code exchange and the
//     refresh, with standard form encoding;
//   - it ROTATES refresh tokens, and reusing a spent one revokes the whole
//     authorization, so the new token must be persisted, as for Atlassian.
//
// There is no user-info endpoint. The JMAP session object's `username` (the
// account's login address) is the closest thing, and the account id is read
// from it.
//
// The default scopes cover what the knowledge base and the send tool need:
// jmap:core (the session object, required with any other JMAP scope),
// jmap:mail (read and search mail) and jmap:submission (identities and
// sending). A deployment that only wants the knowledge base drops
// jmap:submission through FASTMAIL_SCOPES; jmap:core is always kept.
//
// Registering a client with an https redirect URI is not self-serve: it is
// requested from Fastmail (partnerships@fastmailteam.com), quoting the
// redirect URI this gateway logs at startup.
func fastmailConfig(getenv func(string) string) *OAuthProviderConfig {
	clientID := getenv("FASTMAIL_CLIENT_ID")
	if clientID == "" {
		return nil
	}
	scopes := splitScopes(envOr(getenv, "FASTMAIL_SCOPES",
		"urn:ietf:params:jmap:core urn:ietf:params:jmap:mail urn:ietf:params:jmap:submission"))
	hasCore := false
	for _, s := range scopes {
		if s == "urn:ietf:params:jmap:core" {
			hasCore = true
		}
	}
	if !hasCore {
		// Without it the session object, where every JMAP client starts, is
		// unreachable, and every other scope is useless.
		scopes = append([]string{"urn:ietf:params:jmap:core"}, scopes...)
	}
	origin := strings.TrimRight(envOr(getenv, "FASTMAIL_API_ORIGIN", "https://api.fastmail.com"), "/")
	return &OAuthProviderConfig{
		Name:                 "fastmail",
		Kind:                 FlowAuthCode,
		ClientID:             clientID,
		ClientSecret:         getenv("FASTMAIL_CLIENT_SECRET"),
		AuthorizeURL:         origin + "/oauth/authorize",
		TokenURL:             origin + "/oauth/refresh",
		Scopes:               scopes,
		PKCE:                 true,
		TokenRequestEncoding: TokenEncodingForm,
		RotatesRefreshToken:  true,
		Identity:             &IdentityEndpoint{URL: origin + "/jmap/session", Field: "username"},
	}
}

// LoadOAuthProviders builds the provider registry from the environment
// (getenv nil means os.Getenv), in registration order: github, atlassian,
// google, slack, fastmail.
//
// A provider whose credentials are absent is simply not registered, rather
// than registered-and-broken: an unconfigured provider then 400s at the
// route the way an unknown one always has, instead of failing deep inside a
// token exchange with a confusing error.
func LoadOAuthProviders(getenv func(string) string) []OAuthProviderConfig {
	if getenv == nil {
		getenv = os.Getenv
	}
	var out []OAuthProviderConfig
	for _, build := range []func(func(string) string) *OAuthProviderConfig{githubConfig, atlassianConfig, googleConfig, slackConfig, fastmailConfig} {
		if cfg := build(getenv); cfg != nil {
			out = append(out, *cfg)
		}
	}
	return out
}

// FindProvider returns the named provider from a registry, or nil.
func FindProvider(providers []OAuthProviderConfig, name string) *OAuthProviderConfig {
	for i := range providers {
		if providers[i].Name == name {
			return &providers[i]
		}
	}
	return nil
}
