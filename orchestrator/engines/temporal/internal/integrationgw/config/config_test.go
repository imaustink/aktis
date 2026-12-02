package config

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func envOf(m map[string]string) func(string) string {
	return func(k string) string { return m[k] }
}

func load(m map[string]string) Config { return FromEnv(envOf(m)) }

func TestEventSourceCRDDefaults(t *testing.T) {
	c := load(nil)
	assert.Equal(t, "", c.CRDNamespace)
	assert.Equal(t, "core.aktis.ai", c.CRDGroup)
	assert.Equal(t, "v1alpha1", c.CRDVersion)

	c = load(map[string]string{"CRD_NAMESPACE": "agents", "CRD_GROUP": "core.aktis.ai", "CRD_VERSION": "v1beta1"})
	assert.Equal(t, []string{"agents", "core.aktis.ai", "v1beta1"}, []string{c.CRDNamespace, c.CRDGroup, c.CRDVersion})
}

func TestRunEventMaxSegments(t *testing.T) {
	assert.Equal(t, 8, load(nil).RunEventMaxSegments)
	assert.Equal(t, 3, load(map[string]string{"RUN_EVENT_MAX_SEGMENTS": "3"}).RunEventMaxSegments)
	for _, raw := range []string{"0", "-1", "x", ""} {
		assert.Equal(t, 8, load(map[string]string{"RUN_EVENT_MAX_SEGMENTS": raw}).RunEventMaxSegments, raw)
	}
}

func TestRunEventMaxDepthFallsBackRatherThanDisablingTheCap(t *testing.T) {
	assert.Equal(t, 12, load(nil).RunEventMaxDepth)
	assert.Equal(t, 5, load(map[string]string{"RUN_EVENT_MAX_DEPTH": "5"}).RunEventMaxDepth)
	for _, raw := range []string{"0", "-3", "2.5", "twelve", "", "Infinity"} {
		assert.Equal(t, 12, load(map[string]string{"RUN_EVENT_MAX_DEPTH": raw}).RunEventMaxDepth, raw)
	}
}

func TestGitHubHostResolution(t *testing.T) {
	c := load(nil)
	assert.Equal(t, "https://github.com", c.GitHubBaseURL)
	assert.Equal(t, "https://api.github.com", c.GitHubAPIURL)

	// GHES splits these: the REST API lives under /api/v3 while the OAuth
	// routes stay on the bare host.
	c = load(map[string]string{"GITHUB_API_URL": "https://ghe.example.com/api/v3", "GITHUB_BASE_URL": "https://ghe.example.com"})
	assert.Equal(t, "https://ghe.example.com/api/v3", c.GitHubAPIURL)
	assert.Equal(t, "https://ghe.example.com", c.GitHubBaseURL)

	// Never inferred from the API URL: guessing would send a GHES
	// deployment's users to a host nobody configured.
	c = load(map[string]string{"GITHUB_API_URL": "https://ghe.example.com/api/v3"})
	assert.Equal(t, "https://github.com", c.GitHubBaseURL)
}

func TestChecksPollInterval(t *testing.T) {
	assert.Nil(t, load(nil).ChecksPollInterval)
	c := load(map[string]string{"GATEWAY_CHECKS_POLL_INTERVAL_MS": "30000"})
	require.NotNil(t, c.ChecksPollInterval)
	assert.Equal(t, 30*time.Second, *c.ChecksPollInterval)
	assert.Nil(t, load(map[string]string{"GATEWAY_CHECKS_POLL_INTERVAL_MS": "often"}).ChecksPollInterval)
}

func TestHeldEventStateCheckInterval(t *testing.T) {
	assert.Nil(t, load(nil).HeldEventStateCheckInterval)
	c := load(map[string]string{"GATEWAY_HELD_EVENT_STATE_CHECK_INTERVAL_MS": "60000"})
	require.NotNil(t, c.HeldEventStateCheckInterval)
	assert.Equal(t, time.Minute, *c.HeldEventStateCheckInterval)
	c = load(map[string]string{"GATEWAY_HELD_EVENT_STATE_CHECK_INTERVAL_MS": "0"})
	require.NotNil(t, c.HeldEventStateCheckInterval)
	assert.Equal(t, time.Duration(0), *c.HeldEventStateCheckInterval)
	assert.Nil(t, load(map[string]string{"GATEWAY_HELD_EVENT_STATE_CHECK_INTERVAL_MS": "soon"}).HeldEventStateCheckInterval)
	assert.Nil(t, load(map[string]string{"GATEWAY_HELD_EVENT_STATE_CHECK_INTERVAL_MS": "-1"}).HeldEventStateCheckInterval)
}

func TestDefaults(t *testing.T) {
	c := load(nil)
	assert.Equal(t, 8090, c.HTTPPort)
	assert.Equal(t, "http://agent-orchestrator:8081", c.OrchestratorURL)
	assert.Equal(t, 3*time.Second, c.PollInterval)
	assert.Equal(t, 15*time.Minute, c.PollTimeout)
	assert.Equal(t, 10*time.Minute, c.ResumeWait)
	assert.True(t, c.ClaudeCredentialRefreshEnabled)
	assert.Equal(t, 30*time.Minute, c.ClaudeCredentialRefreshMargin)
	assert.Equal(t, time.Hour, c.ClaudeCredentialSweepInterval)
	assert.Equal(t, 4*time.Hour, c.ClaudeCredentialSweepMargin)
	assert.Equal(t, "default", c.CredentialNamespace)
	assert.Equal(t, "repo", c.DeviceFlowScope)
	assert.False(t, c.ClaudeAuthEnabled)
	assert.Equal(t, "openid email profile", c.ConnectionsOIDCScopes)
	assert.False(t, c.ConnectionsAllowUnverifiedEmail)
	assert.Equal(t, 8*time.Hour, c.ConnectionsSessionTTL)
	assert.Equal(t, "default", c.TemporalNamespace)
	assert.Equal(t, "integration-gateway", c.TemporalTaskQueue)
}

func TestNumFallsBackForNonPositive(t *testing.T) {
	assert.Equal(t, 8090, load(map[string]string{"GATEWAY_HTTP_PORT": "0"}).HTTPPort)
	assert.Equal(t, 8090, load(map[string]string{"GATEWAY_HTTP_PORT": "nope"}).HTTPPort)
	assert.Equal(t, 9000, load(map[string]string{"GATEWAY_HTTP_PORT": " 9000 "}).HTTPPort)
	assert.Equal(t, 1500*time.Millisecond, load(map[string]string{"GATEWAY_POLL_INTERVAL_MS": "1500"}).PollInterval)
}

func TestFlags(t *testing.T) {
	assert.False(t, load(map[string]string{"GATEWAY_CLAUDE_CREDENTIAL_REFRESH": "false"}).ClaudeCredentialRefreshEnabled)
	assert.True(t, load(map[string]string{"GATEWAY_CLAUDE_CREDENTIAL_REFRESH": "no"}).ClaudeCredentialRefreshEnabled)
	assert.True(t, load(map[string]string{"GATEWAY_CLAUDE_AUTH_ENABLED": "true"}).ClaudeAuthEnabled)
	assert.False(t, load(map[string]string{"GATEWAY_CLAUDE_AUTH_ENABLED": "1"}).ClaudeAuthEnabled)
	assert.True(t, load(map[string]string{"GATEWAY_CONNECTIONS_ALLOW_UNVERIFIED_EMAIL": "true"}).ConnectionsAllowUnverifiedEmail)
}

func TestCredentialNamespacePrecedence(t *testing.T) {
	assert.Equal(t, "pod-ns", load(map[string]string{"POD_NAMESPACE": "pod-ns"}).CredentialNamespace)
	assert.Equal(t, "creds", load(map[string]string{"POD_NAMESPACE": "pod-ns", "GATEWAY_CREDENTIAL_NAMESPACE": "creds"}).CredentialNamespace)
}

func TestPrivateKeyIsNormalized(t *testing.T) {
	c := load(map[string]string{"GITHUB_APP_PRIVATE_KEY": `-----BEGIN KEY-----\nabc\n-----END KEY-----`})
	assert.Equal(t, "-----BEGIN KEY-----\nabc\n-----END KEY-----", c.GitHubAppPrivateKey)
}

func TestSessionPageRedisFallback(t *testing.T) {
	assert.Equal(t, "", load(nil).EffectiveSessionPageRedisURL())
	assert.Equal(t, "redis://a", load(map[string]string{"AGENT_REDIS_URL": "redis://a"}).EffectiveSessionPageRedisURL())
	assert.Equal(t, "redis://b", load(map[string]string{"AGENT_REDIS_URL": "redis://a", "SESSION_PAGE_REDIS_URL": "redis://b"}).EffectiveSessionPageRedisURL())
}

func TestOrchestratorAuth(t *testing.T) {
	oidc := map[string]string{
		"GATEWAY_ORCHESTRATOR_OIDC_TOKEN_ENDPOINT": "https://idp/token",
		"GATEWAY_ORCHESTRATOR_OIDC_CLIENT_ID":      "id",
		"GATEWAY_ORCHESTRATOR_OIDC_CLIENT_SECRET":  "secret",
		"GATEWAY_ORCHESTRATOR_OIDC_RESOURCE":       "http://agent-orchestrator:8081",
	}
	on, err := load(oidc).OrchestratorAuth()
	require.NoError(t, err)
	assert.True(t, on)

	delete(oidc, "GATEWAY_ORCHESTRATOR_OIDC_RESOURCE")
	oidc["GATEWAY_ORCHESTRATOR_TOKEN"] = "static" // a static token does not excuse a partial OIDC config
	_, err = load(oidc).OrchestratorAuth()
	require.ErrorContains(t, err, "missing: GATEWAY_ORCHESTRATOR_OIDC_RESOURCE")

	on, err = load(map[string]string{"GATEWAY_ORCHESTRATOR_TOKEN": "static"}).OrchestratorAuth()
	require.NoError(t, err)
	assert.False(t, on)

	_, err = load(nil).OrchestratorAuth()
	require.ErrorContains(t, err, "GATEWAY_ORCHESTRATOR_TOKEN is required")
}
