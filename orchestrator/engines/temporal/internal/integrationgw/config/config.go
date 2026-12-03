// Package config is integration-gateway's environment contract (generic
// EventSource ingestion, ADR 0048). The variable names and defaults are the
// chart's contract (orchestrator/charts/aktis/charts/integration-gateway) and
// must not drift from the TypeScript gateway this replaces.
//
// Like internal/facade's ConfigFromEnv, an empty variable reads as unset: the
// TS distinguished `??` (unset only) from `||` (unset or empty) for a few
// variables, but a getenv cannot tell the two apart and no deployment relies
// on setting one of them to "" to mean something other than its default.
package config

import (
	"errors"
	"fmt"
	"math"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/aktisai/orchestrator/engines/temporal/internal/githubapp"
)

// Config is everything integration-gateway reads from its environment.
type Config struct {
	// HTTPPort is the consumer-facing port (POST /webhooks/:source,
	// POST /events/:source/tick, ...). GATEWAY_HTTP_PORT, default 8090.
	HTTPPort int

	// CRDNamespace is where the EventSource CRs (and the Secrets their
	// verify.secretRef / a trigger's reply.http.secretRef name) live -- the
	// release namespace (docs/event-triggers.md §1). Required for the event
	// routes: unset, no source is ever loaded, so every /webhooks/:source and
	// /events/:source/tick 404s.
	CRDNamespace string
	CRDGroup     string // default core.aktis.ai
	CRDVersion   string // default v1alpha1

	// GitHub App credentials (ADR 0018), used to mint an installation token
	// for posting issue comments. GitHubAppPrivateKey is already PEM-normalized.
	GitHubAppID             string
	GitHubAppPrivateKey     string
	GitHubAppInstallationID string
	// GitHubToken is the fallback static PAT, used only if the App fields are unset.
	GitHubToken  string
	GitHubAPIURL string // default https://api.github.com
	// GitHubBaseURL is GitHub's web/OAuth host, where the device-flow and
	// authorization-code endpoints live. Distinct from GitHubAPIURL: on GitHub
	// Enterprise Server the REST API is at https://<host>/api/v3 while these
	// OAuth routes stay on https://<host>, so one value cannot serve both.
	// Never inferred from GitHubAPIURL. Default https://github.com.
	GitHubBaseURL string

	// SenderAssertionSecret signs the sender assertion sent to
	// agent-orchestrator (docs/adr/0030 §6); must match its
	// AGENT_SENDER_ASSERTION_SECRET. Empty disables signing.
	SenderAssertionSecret string
	// GitHubBotLogin is the App/bot's own login; events it authored are
	// ignored (loop prevention).
	GitHubBotLogin string

	// OrchestratorURL is agent-orchestrator's invoke API (ADR 0006).
	OrchestratorURL string
	// OrchestratorToken is a static bearer token for /invoke, used only when
	// the OIDC client_credentials fields below are not configured. Prefer
	// OIDC: a static token must be re-minted by hand whenever it expires.
	OrchestratorToken string
	// OIDC client_credentials grant, set together to enable automatic token
	// refresh instead of the static OrchestratorToken. OrchestratorOIDCResource
	// is the RFC 8707 `resource` (the audience: agent-orchestrator's own URL).
	OrchestratorOIDCTokenEndpoint string
	OrchestratorOIDCClientID      string
	OrchestratorOIDCClientSecret  string
	OrchestratorOIDCResource      string

	// GitHubIdentities is a JSON map {"<login>": {"subject", "roles"}} --
	// dev/test-grade fallback (see package identity).
	GitHubIdentities string
	// GitHubTeamRoles is a JSON map {"<org>/<team-slug>": ["role", ...]}.
	GitHubTeamRoles string
	// GitHubCollaboratorRoles is a JSON map {"<permission>": ["role", ...]}.
	GitHubCollaboratorRoles string

	// PollInterval is the wait between GET /invoke/:id polls.
	PollInterval time.Duration
	// PollTimeout bounds the total time polling one turn.
	PollTimeout time.Duration
	// ResumeWait bounds how long a PARKED turn waits for the user to finish
	// linking. Separate from, and much longer than, PollTimeout because it is
	// bounded by human reaction time (it matches the link flow's ~10-minute
	// expiry). Configurable because each parked turn holds a relay for the
	// whole window -- an occupancy decision an operator should own.
	ResumeWait time.Duration

	// ClaudeCredentialRefreshEnabled turns off refreshing a stored Remote
	// Control (`login`) credential before serving it only when the variable
	// is exactly "false".
	ClaudeCredentialRefreshEnabled bool
	ClaudeCredentialRefreshMargin  time.Duration
	// ClaudeCredentialSweepInterval is how often the background sweep renews
	// stored credentials nothing is reading -- the only thing that keeps an
	// UNUSED link alive.
	ClaudeCredentialSweepInterval time.Duration
	ClaudeCredentialSweepMargin   time.Duration

	// GitHubAppClientID is the public client id that starts Device Flow links.
	GitHubAppClientID string
	// IdentityLinkEncryptionKey is the base64 (or hex) 32-byte AES-256-GCM key
	// encrypting stored credentials at rest (see credstore.ParseKey).
	IdentityLinkEncryptionKey string
	// IdentityLinkToken is the bearer agent-orchestrator presents to this
	// gateway's /identity-link/* API.
	IdentityLinkToken string
	// CredentialNamespace holds the credential Secrets (docs/adr/0034):
	// GATEWAY_CREDENTIAL_NAMESPACE, else POD_NAMESPACE, else "default".
	CredentialNamespace string
	// RedisURL (AGENT_REDIS_URL) backs only cache-shaped state now. It used
	// to back credentials, and a Redis restart (persistence disabled, on an
	// emptyDir) deleted every link in the cluster -- those live in Secrets now.
	RedisURL string
	// DeviceFlowScope is the OAuth scope requested by a device-flow link.
	DeviceFlowScope string
	// Only required when the authcode identity-link flow is used.
	GitHubAppClientSecret   string
	IdentityLinkStateSecret string
	GitHubOAuthRedirectURI  string

	// PublicURL is where this gateway is reachable, used to build session-page
	// links (issue #81). Empty disables the session-page feature entirely.
	PublicURL string
	// SessionPageRedisURL backs the session-page store; falls back to RedisURL,
	// then to an in-memory store.
	SessionPageRedisURL string

	// ClaudeAuthEnabled opts in to the per-user Claude setup-token flow
	// (docs/adr/0027); only exactly "true" enables it, since it also needs
	// the `claude` CLI in the image.
	ClaudeAuthEnabled bool

	// The Connections page's OIDC sign-in (docs/adr/0046). Enabled only when
	// issuer, client id and secret are all set.
	ConnectionsOIDCIssuer       string
	ConnectionsOIDCClientID     string
	ConnectionsOIDCClientSecret string
	// ConnectionsOIDCScopes is space-separated; must include openid and email.
	ConnectionsOIDCScopes string
	// ConnectionsAllowUnverifiedEmail: leave off -- the email decides whose
	// credentials the page manages.
	ConnectionsAllowUnverifiedEmail bool
	ConnectionsSessionTTL           time.Duration

	// RunEventMaxDepth is the global cap on a run-event chain's depth
	// (docs/adr/0052 §1) -- the backstop no trigger config can raise.
	RunEventMaxDepth int
	// RunEventMaxSegments is the global cap on a chain's segments.
	RunEventMaxSegments int

	// HeldEventStateCheckInterval is how often a held waitUntilClosed event
	// re-reads its issues (docs/adr/0055 §2). Nil means the gateway's default.
	HeldEventStateCheckInterval *time.Duration
	// ChecksPollInterval is how often a completion held by waitForChecks
	// re-reads its PR's checks. Nil means the gateway's default.
	ChecksPollInterval *time.Duration

	// The Temporal frontend the gateway's run workflows live on (docs/adr/0057).
	TemporalAddress   string // required
	TemporalNamespace string // default "default"
	TemporalTaskQueue string // default "integration-gateway"
}

// num mirrors the TS num(): a missing, unparsable or non-positive value falls
// back to the default rather than failing.
func num(raw string, fallback float64) float64 {
	v, ok := parseNumber(raw)
	if !ok || v <= 0 {
		return fallback
	}
	return v
}

// numOrNil is num without a fallback, so a downstream default can apply. Zero
// is honoured (e.g. a zero grace in tests).
func numOrNil(raw string) *float64 {
	v, ok := parseNumber(raw)
	if !ok || v < 0 {
		return nil
	}
	return &v
}

// positiveInt is a positive integer, else fallback -- a cap of 2.5 or
// "twelve" is a typo, not a wish for no cap.
func positiveInt(raw string, fallback int) int {
	v, ok := parseNumber(raw)
	if !ok || v <= 0 || v != math.Trunc(v) || v > 1<<53-1 {
		return fallback
	}
	return int(v)
}

// parseNumber is JS Number() for the inputs that matter here: surrounding
// whitespace ignored, empty is "unset", Inf/NaN rejected.
func parseNumber(raw string) (float64, bool) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return 0, false
	}
	v, err := strconv.ParseFloat(raw, 64)
	if err != nil || math.IsInf(v, 0) || math.IsNaN(v) {
		return 0, false
	}
	return v, true
}

func millis(ms float64) time.Duration { return time.Duration(ms * float64(time.Millisecond)) }

// FromEnv reads Config with the same defaults the TS gateway used. A nil
// getenv reads the process environment.
func FromEnv(getenv func(string) string) Config {
	if getenv == nil {
		getenv = os.Getenv
	}
	orDefault := func(key, fallback string) string {
		if v := getenv(key); v != "" {
			return v
		}
		return fallback
	}
	ms := func(key string, fallback float64) time.Duration { return millis(num(getenv(key), fallback)) }
	optionalMs := func(key string) *time.Duration {
		v := numOrNil(getenv(key))
		if v == nil {
			return nil
		}
		d := millis(*v)
		return &d
	}

	return Config{
		HTTPPort:                        int(num(getenv("GATEWAY_HTTP_PORT"), 8090)),
		CRDNamespace:                    getenv("CRD_NAMESPACE"),
		CRDGroup:                        orDefault("CRD_GROUP", "core.aktis.ai"),
		CRDVersion:                      orDefault("CRD_VERSION", "v1alpha1"),
		GitHubAppID:                     getenv("GITHUB_APP_ID"),
		GitHubAppPrivateKey:             githubapp.NormalizePem(getenv("GITHUB_APP_PRIVATE_KEY")),
		GitHubAppInstallationID:         getenv("GITHUB_APP_INSTALLATION_ID"),
		GitHubToken:                     getenv("GITHUB_TOKEN"),
		GitHubAPIURL:                    orDefault("GITHUB_API_URL", "https://api.github.com"),
		GitHubBaseURL:                   orDefault("GITHUB_BASE_URL", "https://github.com"),
		SenderAssertionSecret:           getenv("GATEWAY_SENDER_ASSERTION_SECRET"),
		GitHubBotLogin:                  getenv("GATEWAY_GITHUB_BOT_LOGIN"),
		OrchestratorURL:                 orDefault("GATEWAY_ORCHESTRATOR_URL", "http://agent-orchestrator:8081"),
		OrchestratorToken:               getenv("GATEWAY_ORCHESTRATOR_TOKEN"),
		OrchestratorOIDCTokenEndpoint:   getenv("GATEWAY_ORCHESTRATOR_OIDC_TOKEN_ENDPOINT"),
		OrchestratorOIDCClientID:        getenv("GATEWAY_ORCHESTRATOR_OIDC_CLIENT_ID"),
		OrchestratorOIDCClientSecret:    getenv("GATEWAY_ORCHESTRATOR_OIDC_CLIENT_SECRET"),
		OrchestratorOIDCResource:        getenv("GATEWAY_ORCHESTRATOR_OIDC_RESOURCE"),
		GitHubIdentities:                getenv("GATEWAY_GITHUB_IDENTITIES"),
		GitHubTeamRoles:                 getenv("GATEWAY_GITHUB_TEAM_ROLES"),
		GitHubCollaboratorRoles:         getenv("GATEWAY_GITHUB_COLLABORATOR_ROLES"),
		PollInterval:                    ms("GATEWAY_POLL_INTERVAL_MS", 3_000),
		PollTimeout:                     ms("GATEWAY_POLL_TIMEOUT_MS", 15*60*1000),
		ResumeWait:                      ms("GATEWAY_RESUME_WAIT_MS", 10*60*1000),
		ClaudeCredentialRefreshEnabled:  getenv("GATEWAY_CLAUDE_CREDENTIAL_REFRESH") != "false",
		ClaudeCredentialRefreshMargin:   ms("GATEWAY_CLAUDE_CREDENTIAL_REFRESH_MARGIN_MS", 30*60*1000),
		ClaudeCredentialSweepInterval:   ms("GATEWAY_CLAUDE_CREDENTIAL_SWEEP_INTERVAL_MS", 60*60*1000),
		ClaudeCredentialSweepMargin:     ms("GATEWAY_CLAUDE_CREDENTIAL_SWEEP_MARGIN_MS", 4*60*60*1000),
		GitHubAppClientID:               getenv("GITHUB_APP_CLIENT_ID"),
		IdentityLinkEncryptionKey:       getenv("IDENTITY_LINK_ENCRYPTION_KEY"),
		IdentityLinkToken:               getenv("GATEWAY_IDENTITY_LINK_TOKEN"),
		CredentialNamespace:             orDefault("GATEWAY_CREDENTIAL_NAMESPACE", orDefault("POD_NAMESPACE", "default")),
		RedisURL:                        getenv("AGENT_REDIS_URL"),
		DeviceFlowScope:                 orDefault("GITHUB_DEVICE_FLOW_SCOPE", "repo"),
		GitHubAppClientSecret:           getenv("GITHUB_APP_CLIENT_SECRET"),
		IdentityLinkStateSecret:         getenv("IDENTITY_LINK_STATE_SECRET"),
		GitHubOAuthRedirectURI:          getenv("GITHUB_OAUTH_REDIRECT_URI"),
		PublicURL:                       getenv("GATEWAY_PUBLIC_URL"),
		SessionPageRedisURL:             getenv("SESSION_PAGE_REDIS_URL"),
		ClaudeAuthEnabled:               getenv("GATEWAY_CLAUDE_AUTH_ENABLED") == "true",
		ConnectionsOIDCIssuer:           getenv("GATEWAY_CONNECTIONS_OIDC_ISSUER"),
		ConnectionsOIDCClientID:         getenv("GATEWAY_CONNECTIONS_OIDC_CLIENT_ID"),
		ConnectionsOIDCClientSecret:     getenv("GATEWAY_CONNECTIONS_OIDC_CLIENT_SECRET"),
		ConnectionsOIDCScopes:           orDefault("GATEWAY_CONNECTIONS_OIDC_SCOPES", "openid email profile"),
		ConnectionsAllowUnverifiedEmail: getenv("GATEWAY_CONNECTIONS_ALLOW_UNVERIFIED_EMAIL") == "true",
		ConnectionsSessionTTL:           time.Duration(num(getenv("GATEWAY_CONNECTIONS_SESSION_TTL_SECONDS"), 8*60*60) * float64(time.Second)),
		RunEventMaxDepth:                positiveInt(getenv("RUN_EVENT_MAX_DEPTH"), 12),
		RunEventMaxSegments:             positiveInt(getenv("RUN_EVENT_MAX_SEGMENTS"), 8),
		HeldEventStateCheckInterval:     optionalMs("GATEWAY_HELD_EVENT_STATE_CHECK_INTERVAL_MS"),
		ChecksPollInterval:              optionalMs("GATEWAY_CHECKS_POLL_INTERVAL_MS"),
		TemporalAddress:                 getenv("TEMPORAL_ADDRESS"),
		TemporalNamespace:               orDefault("TEMPORAL_NAMESPACE", "default"),
		TemporalTaskQueue:               orDefault("TEMPORAL_TASK_QUEUE", "integration-gateway"),
	}
}

// OrchestratorAuth reports how the gateway authenticates to
// agent-orchestrator: oidc is true when all four GATEWAY_ORCHESTRATOR_OIDC_*
// fields are set. A PARTIAL OIDC configuration fails closed (a typo'd
// Secret/values file is far likelier than an intentional partial setup), as
// does neither OIDC nor a static GATEWAY_ORCHESTRATOR_TOKEN.
func (c Config) OrchestratorAuth() (oidc bool, err error) {
	fields := []struct{ name, value string }{
		{"GATEWAY_ORCHESTRATOR_OIDC_TOKEN_ENDPOINT", c.OrchestratorOIDCTokenEndpoint},
		{"GATEWAY_ORCHESTRATOR_OIDC_CLIENT_ID", c.OrchestratorOIDCClientID},
		{"GATEWAY_ORCHESTRATOR_OIDC_CLIENT_SECRET", c.OrchestratorOIDCClientSecret},
		{"GATEWAY_ORCHESTRATOR_OIDC_RESOURCE", c.OrchestratorOIDCResource},
	}
	var missing []string
	for _, f := range fields {
		if f.value == "" {
			missing = append(missing, f.name)
		}
	}
	if len(missing) > 0 && len(missing) < len(fields) {
		return false, fmt.Errorf("partial orchestrator OIDC configuration -- missing: %s", strings.Join(missing, ", "))
	}
	if len(missing) == 0 {
		return true, nil
	}
	if c.OrchestratorToken == "" {
		return false, errors.New("GATEWAY_ORCHESTRATOR_TOKEN is required (or the four GATEWAY_ORCHESTRATOR_OIDC_* fields, for automatic token refresh)")
	}
	return false, nil
}

// EffectiveSessionPageRedisURL is SessionPageRedisURL, falling back to
// RedisURL; empty means use an in-memory store.
func (c Config) EffectiveSessionPageRedisURL() string {
	if c.SessionPageRedisURL != "" {
		return c.SessionPageRedisURL
	}
	return c.RedisURL
}
