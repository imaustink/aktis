package main

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/aktisai/orchestrator/engines/temporal/internal/integrationgw/config"
)

// base is the smallest configuration that starts: Temporal and a namespace.
func base() map[string]string {
	return map[string]string{
		"TEMPORAL_ADDRESS":                "temporal:7233",
		"GATEWAY_ORCHESTRATOR_TOKEN":      "tok",
		"CRD_NAMESPACE":                   "aktis",
		"GATEWAY_SENDER_ASSERTION_SECRET": "s",
	}
}

func identityLink(env map[string]string) map[string]string {
	env["GATEWAY_IDENTITY_LINK_TOKEN"] = "t"
	env["GITHUB_APP_CLIENT_ID"] = "cid"
	env["IDENTITY_LINK_ENCRYPTION_KEY"] = "k"
	return env
}

func planFor(t *testing.T, env map[string]string) (features, error) {
	t.Helper()
	getenv := func(k string) string { return env[k] }
	return plan(config.FromEnv(getenv), getenv)
}

func hasWarning(f features, sub string) bool {
	for _, w := range f.warnings {
		if strings.Contains(w, sub) {
			return true
		}
	}
	return false
}

func TestPlanMinimalConfigEnablesNothingOptional(t *testing.T) {
	f, err := planFor(t, base())
	require.NoError(t, err)
	require.False(t, f.identityLink || f.sessionPage || f.claudeAuth || f.connections || f.orchestratorOIDC)
	require.Empty(t, f.warnings)
}

func TestPlanRequiresTemporal(t *testing.T) {
	env := base()
	delete(env, "TEMPORAL_ADDRESS")
	_, err := planFor(t, env)
	require.ErrorContains(t, err, "TEMPORAL_ADDRESS is not set")
}

func TestPlanWarnsWithoutSenderAssertionOrNamespace(t *testing.T) {
	env := base()
	delete(env, "GATEWAY_SENDER_ASSERTION_SECRET")
	delete(env, "CRD_NAMESPACE")
	f, err := planFor(t, env)
	require.NoError(t, err)
	require.True(t, hasWarning(f, "GATEWAY_SENDER_ASSERTION_SECRET is not set"))
	require.True(t, hasWarning(f, "CRD_NAMESPACE is not set"))
}

func TestPlanPartialOrchestratorOIDCFails(t *testing.T) {
	env := base()
	env["GATEWAY_ORCHESTRATOR_OIDC_CLIENT_ID"] = "x"
	_, err := planFor(t, env)
	require.Error(t, err)
}

func TestIdentityLinkAllNoneOrPartial(t *testing.T) {
	on, err := identityLinkEnabled(config.FromEnv(func(k string) string { return identityLink(map[string]string{})[k] }))
	require.NoError(t, err)
	require.True(t, on)

	on, err = identityLinkEnabled(config.FromEnv(func(string) string { return "" }))
	require.NoError(t, err)
	require.False(t, on)

	_, err = identityLinkEnabled(config.FromEnv(func(k string) string {
		return map[string]string{"GITHUB_APP_CLIENT_ID": "cid"}[k]
	}))
	require.EqualError(t, err, "partial identity-link configuration -- missing: GATEWAY_IDENTITY_LINK_TOKEN, IDENTITY_LINK_ENCRYPTION_KEY")
}

func TestPlanSessionPageFollowsThePublicURL(t *testing.T) {
	env := base()
	env["GATEWAY_PUBLIC_URL"] = "https://gw.example/"
	f, err := planFor(t, env)
	require.NoError(t, err)
	require.True(t, f.sessionPage)
}

func TestPlanClaudeAuthNeedsIdentityLinkAndPublicURL(t *testing.T) {
	env := base()
	env["GATEWAY_CLAUDE_AUTH_ENABLED"] = "true"
	_, err := planFor(t, env)
	require.ErrorContains(t, err, "GATEWAY_CLAUDE_AUTH_ENABLED=true requires identity-link")

	env = identityLink(env)
	_, err = planFor(t, env)
	require.Error(t, err, "still needs GATEWAY_PUBLIC_URL")

	env["GATEWAY_PUBLIC_URL"] = "https://gw.example"
	f, err := planFor(t, env)
	require.NoError(t, err)
	require.True(t, f.claudeAuth)
}

func TestPlanAuthCodeProvidersOnlyWithAPublicURL(t *testing.T) {
	env := identityLink(base())
	env["SLACK_CLIENT_ID"] = "sid"
	env["SLACK_CLIENT_SECRET"] = "ssecret"
	env["GITHUB_OAUTH_CLIENT_ID"] = "ghid" // a device-flow provider: never an auth-code linker
	f, err := planFor(t, env)
	require.NoError(t, err)
	require.Empty(t, f.authCodeProviders)
	require.True(t, hasWarning(f, "GATEWAY_PUBLIC_URL is unset"))

	env["GATEWAY_PUBLIC_URL"] = "https://gw.example"
	f, err = planFor(t, env)
	require.NoError(t, err)
	require.Len(t, f.authCodeProviders, 1)
	require.False(t, hasWarning(f, "GATEWAY_PUBLIC_URL is unset"))
}

func TestPlanConnections(t *testing.T) {
	oidc := func(env map[string]string) map[string]string {
		env["GATEWAY_CONNECTIONS_OIDC_ISSUER"] = "https://idp"
		env["GATEWAY_CONNECTIONS_OIDC_CLIENT_ID"] = "c"
		env["GATEWAY_CONNECTIONS_OIDC_CLIENT_SECRET"] = "s"
		return env
	}

	partial := base()
	partial["GATEWAY_CONNECTIONS_OIDC_ISSUER"] = "https://idp"
	f, err := planFor(t, partial)
	require.NoError(t, err)
	require.False(t, f.connections)
	require.True(t, hasWarning(f, "partially configured"))

	f, err = planFor(t, oidc(base()))
	require.NoError(t, err)
	require.False(t, f.connections)
	require.True(t, hasWarning(f, "the page is disabled"))

	full := oidc(identityLink(base()))
	full["GATEWAY_PUBLIC_URL"] = "https://gw.example"
	full["IDENTITY_LINK_STATE_SECRET"] = "state"
	full["GATEWAY_CONNECTIONS_ALLOW_UNVERIFIED_EMAIL"] = "true"
	f, err = planFor(t, full)
	require.NoError(t, err)
	require.True(t, f.connections)
	require.True(t, hasWarning(f, "UNVERIFIED"))
}
