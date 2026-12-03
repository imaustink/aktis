package server

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

var authConfig = AuthConfig{
	OrchestratorToken: "orchestrator-secret",
	SyncTokens: map[string]string{
		"globex-confluence": "globex-sync-secret",
		"acme-confluence":   "acme-sync-secret",
	},
}

func TestAuthenticate(t *testing.T) {
	t.Run("identifies the orchestrator", func(t *testing.T) {
		c, err := Authenticate(authConfig, "Bearer orchestrator-secret")
		require.NoError(t, err)
		assert.Equal(t, Caller{Kind: CallerOrchestrator}, c)
	})

	t.Run("identifies a sync worker by the corpus its token was issued for", func(t *testing.T) {
		c, err := Authenticate(authConfig, "Bearer globex-sync-secret")
		require.NoError(t, err)
		assert.Equal(t, Caller{Kind: CallerSync, Corpus: "globex-confluence"}, c)
	})

	t.Run("accepts the scheme case-insensitively, and a bare token", func(t *testing.T) {
		c, err := Authenticate(authConfig, "bearer   orchestrator-secret ")
		require.NoError(t, err)
		assert.Equal(t, CallerOrchestrator, c.Kind)
		c, err = Authenticate(authConfig, "acme-sync-secret")
		require.NoError(t, err)
		assert.Equal(t, "acme-confluence", c.Corpus)
	})

	t.Run("fails closed on a missing or unknown token", func(t *testing.T) {
		// An unrecognized caller is never an anonymous one with reduced
		// powers — reduced powers here still means "can spend somebody's
		// credential".
		for _, header := range []string{"", "Bearer nope", "Bearer "} {
			_, err := Authenticate(authConfig, header)
			var ue *UnauthorizedError
			assert.ErrorAs(t, err, &ue, header)
		}
	})

	t.Run("never matches an empty orchestrator token", func(t *testing.T) {
		_, err := Authenticate(AuthConfig{}, "Bearer x")
		var ue *UnauthorizedError
		assert.ErrorAs(t, err, &ue)
	})
}

func TestAuthorize(t *testing.T) {
	orchestrator := Caller{Kind: CallerOrchestrator}
	globexSync := Caller{Kind: CallerSync, Corpus: "globex-confluence"}

	t.Run("lets the orchestrator probe with a delegated token", func(t *testing.T) {
		cred, err := Authorize(orchestrator, OpProbe, "globex-confluence", "user-token")
		require.NoError(t, err)
		assert.Equal(t, CredentialDelegated, cred)
	})

	t.Run("refuses to let the orchestrator spend the service credential", func(t *testing.T) {
		// The whole point: a compromised or confused orchestrator would
		// otherwise read every client's entire corpus with the ingestion
		// credential.
		_, err := Authorize(orchestrator, OpFetch, "globex-confluence", "")
		var fe *ForbiddenError
		assert.ErrorAs(t, err, &fe)
	})

	t.Run("refuses to let the orchestrator list", func(t *testing.T) {
		_, err := Authorize(orchestrator, OpList, "globex-confluence", "user-token")
		assert.ErrorContains(t, err, "may not list")
	})

	t.Run("scopes a sync worker to its own corpus", func(t *testing.T) {
		cred, err := Authorize(globexSync, OpList, "globex-confluence", "")
		require.NoError(t, err)
		assert.Equal(t, CredentialService, cred)
		// A leaked sync credential must reach one client's source, not every one.
		_, err = Authorize(globexSync, OpList, "acme-confluence", "")
		var fe *ForbiddenError
		assert.ErrorAs(t, err, &fe)
	})

	t.Run("refuses to let a sync worker probe", func(t *testing.T) {
		// A probe answers "may this USER read it", and a sync worker has no user.
		_, err := Authorize(globexSync, OpProbe, "globex-confluence", "somehow-a-token")
		assert.ErrorContains(t, err, "cannot probe on behalf of a user")
	})

	t.Run("does not let a delegated token upgrade a sync caller", func(t *testing.T) {
		// Supplying a user token must not change which credential a sync
		// caller spends, or the two classes would collapse into one.
		cred, err := Authorize(globexSync, OpFetch, "globex-confluence", "user-token")
		require.NoError(t, err)
		assert.Equal(t, CredentialService, cred)
	})
}
