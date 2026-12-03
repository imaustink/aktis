package idlink

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func envOf(m map[string]string) func(string) string { return func(k string) string { return m[k] } }

var (
	githubEnv    = map[string]string{"GITHUB_OAUTH_CLIENT_ID": "gh-client"}
	atlassianEnv = map[string]string{"ATLASSIAN_CLIENT_ID": "atl-client", "ATLASSIAN_CLIENT_SECRET": "atl-secret"}
)

func merge(ms ...map[string]string) map[string]string {
	out := map[string]string{}
	for _, m := range ms {
		for k, v := range m {
			out[k] = v
		}
	}
	return out
}

func TestProvidersRegistersNothingWhenNothingIsConfigured(t *testing.T) {
	// An unconfigured provider 400s at the route the way an unknown one always
	// has, rather than failing deep inside a token exchange.
	assert.Empty(t, LoadOAuthProviders(envOf(nil)))
}

func TestProvidersKeepsGithubOnTheDeviceFlow(t *testing.T) {
	gh := FindProvider(LoadOAuthProviders(envOf(githubEnv)), "github")
	require.NotNil(t, gh)
	assert.Equal(t, FlowDevice, gh.Kind)
	assert.Empty(t, gh.ClientSecret)
	assert.False(t, gh.RotatesRefreshToken)
	assert.Equal(t, []string{"repo", "read:org"}, gh.Scopes)
}

func TestProvidersRegistersAtlassianAsARotatingAuthcodeProvider(t *testing.T) {
	atl := FindProvider(LoadOAuthProviders(envOf(atlassianEnv)), "atlassian")
	require.NotNil(t, atl)
	assert.Equal(t, FlowAuthCode, atl.Kind)
	assert.Equal(t, "atl-secret", atl.ClientSecret)
	// Load-bearing: a rotating provider's old refresh token dies the instant
	// new tokens are issued.
	assert.True(t, atl.RotatesRefreshToken)
	// Atlassian 3LO rejects the authorize request without the audience.
	assert.Equal(t, []Param{{"audience", "api.atlassian.com"}}, atl.AuthorizeParams)
}

func TestProvidersDoesNotRegisterAtlassianWithHalfItsCredentials(t *testing.T) {
	assert.Nil(t, FindProvider(LoadOAuthProviders(envOf(map[string]string{"ATLASSIAN_CLIENT_ID": "x"})), "atlassian"))
	assert.Nil(t, FindProvider(LoadOAuthProviders(envOf(map[string]string{"ATLASSIAN_CLIENT_SECRET": "x"})), "atlassian"))
}

func TestProvidersAtlassianScopes(t *testing.T) {
	def := FindProvider(LoadOAuthProviders(envOf(atlassianEnv)), "atlassian")
	// search:confluence is not implied by the read scopes.
	assert.Contains(t, def.Scopes, "search:confluence")
	assert.Contains(t, def.Scopes, "read:page:confluence")

	forced := FindProvider(LoadOAuthProviders(envOf(merge(atlassianEnv, map[string]string{"ATLASSIAN_SCOPES": "read:page:confluence"}))), "atlassian")
	// Without offline_access no refresh token is issued at all.
	assert.Equal(t, []string{"read:page:confluence", "offline_access"}, forced.Scopes)

	once := FindProvider(LoadOAuthProviders(envOf(merge(atlassianEnv, map[string]string{"ATLASSIAN_SCOPES": "a offline_access"}))), "atlassian")
	assert.Equal(t, []string{"a", "offline_access"}, once.Scopes)

	commas := FindProvider(LoadOAuthProviders(envOf(merge(atlassianEnv, map[string]string{"ATLASSIAN_SCOPES": "a, b"}))), "atlassian")
	assert.Equal(t, []string{"a", "b", "offline_access"}, commas.Scopes)
}

func TestProvidersRegistersBothSideBySideInOrder(t *testing.T) {
	var names []string
	for _, p := range LoadOAuthProviders(envOf(merge(githubEnv, atlassianEnv))) {
		names = append(names, p.Name)
	}
	assert.Equal(t, []string{"github", "atlassian"}, names)
}

func TestProvidersGoogle(t *testing.T) {
	g := FindProvider(LoadOAuthProviders(envOf(map[string]string{"GOOGLE_CLIENT_ID": "g", "GOOGLE_CLIENT_SECRET": "s"})), "google")
	require.NotNil(t, g)
	assert.Equal(t, FlowAuthCode, g.Kind)
	assert.Contains(t, g.Scopes, "https://www.googleapis.com/auth/drive.readonly")
	// A refresh token arrives only with offline access and forced consent.
	assert.Equal(t, []Param{{"access_type", "offline"}, {"prompt", "consent"}}, g.AuthorizeParams)
	assert.False(t, g.RotatesRefreshToken)
	assert.Nil(t, FindProvider(LoadOAuthProviders(envOf(nil)), "google"))
}

func TestProvidersSlack(t *testing.T) {
	s := FindProvider(LoadOAuthProviders(envOf(map[string]string{"SLACK_CLIENT_ID": "c", "SLACK_CLIENT_SECRET": "s"})), "slack")
	require.NotNil(t, s)
	assert.Equal(t, FlowAuthCode, s.Kind)
	assert.Contains(t, s.Scopes, "search:read")
	assert.Equal(t, "user_scope", s.ScopeParam)
	assert.Equal(t, TokenEncodingForm, s.TokenRequestEncoding)
	assert.True(t, s.UserTokenFromAuthedUser)
	assert.True(t, s.ResultOkInBody)
	assert.False(t, s.RotatesRefreshToken)
	assert.True(t, s.TokensDoNotExpire)
	assert.Nil(t, FindProvider(LoadOAuthProviders(envOf(nil)), "slack"))
}
