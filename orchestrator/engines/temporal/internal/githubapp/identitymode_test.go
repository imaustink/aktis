package githubapp

import (
	"errors"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestResolveIdentityMode(t *testing.T) {
	t.Run("honours a declared mode exactly", func(t *testing.T) {
		for in, want := range map[IdentityModeInputs]IdentityMode{
			{Declared: "agent", GithubToken: "gho_x", HasAppCredentials: true}:      IdentityModeAgent,
			{Declared: "delegated", GithubToken: "gho_x", HasAppCredentials: false}: IdentityModeDelegated,
			{Declared: "hybrid", GithubToken: "gho_x", HasAppCredentials: true}:     IdentityModeHybrid,
		} {
			got, err := ResolveIdentityMode(in)
			require.NoError(t, err)
			assert.Equal(t, want, got)
		}
	})

	t.Run("refuses a caller mode with no caller token rather than falling back to the App", func(t *testing.T) {
		for _, declared := range []string{"delegated", "hybrid"} {
			_, err := ResolveIdentityMode(IdentityModeInputs{Declared: declared, HasAppCredentials: true})
			var modeErr *IdentityModeError
			require.True(t, errors.As(err, &modeErr))
			assert.Contains(t, modeErr.Error(), "wider credential")
		}
	})

	t.Run("refuses hybrid with no App to write as", func(t *testing.T) {
		_, err := ResolveIdentityMode(IdentityModeInputs{Declared: "hybrid", GithubToken: "gho_x"})
		require.ErrorContains(t, err, "no GitHub App configuration")
	})

	t.Run("refuses an unknown mode", func(t *testing.T) {
		_, err := ResolveIdentityMode(IdentityModeInputs{Declared: "user", GithubToken: "gho_x", HasAppCredentials: true})
		require.ErrorContains(t, err, `AGENT_IDENTITY_MODE="user" is not one of agent, delegated, hybrid`)
	})

	// A run no pre-flight decided keeps the pre-0049 inference.
	t.Run("infers hybrid from a caller token plus App credentials when undeclared", func(t *testing.T) {
		for _, declared := range []string{"", "  "} {
			got, err := ResolveIdentityMode(IdentityModeInputs{Declared: declared, GithubToken: "gho_x", HasAppCredentials: true})
			require.NoError(t, err)
			assert.Equal(t, IdentityModeHybrid, got)
		}
	})

	t.Run("infers agent otherwise", func(t *testing.T) {
		for _, in := range []IdentityModeInputs{
			{GithubToken: "ghp_static"},
			{HasAppCredentials: true},
			{},
		} {
			got, err := ResolveIdentityMode(in)
			require.NoError(t, err)
			assert.Equal(t, IdentityModeAgent, got)
		}
	})
}

func TestReadsAsCaller(t *testing.T) {
	assert.True(t, ReadsAsCaller(IdentityModeDelegated))
	assert.True(t, ReadsAsCaller(IdentityModeHybrid))
	assert.False(t, ReadsAsCaller(IdentityModeAgent))
}
