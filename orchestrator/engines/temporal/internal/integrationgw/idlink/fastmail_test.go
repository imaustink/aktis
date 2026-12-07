package idlink

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"net/url"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

var fastmailEnv = map[string]string{"FASTMAIL_CLIENT_ID": "fm-client"}

func TestProvidersFastmail(t *testing.T) {
	f := FindProvider(LoadOAuthProviders(envOf(fastmailEnv)), "fastmail")
	require.NotNil(t, f, "a public client registers with a client id alone")
	assert.Equal(t, FlowAuthCode, f.Kind)
	assert.Empty(t, f.ClientSecret)
	assert.True(t, f.PKCE)
	assert.Equal(t, "https://api.fastmail.com/oauth/authorize", f.AuthorizeURL)
	assert.Equal(t, "https://api.fastmail.com/oauth/refresh", f.TokenURL)
	assert.Equal(t, TokenEncodingForm, f.TokenRequestEncoding)
	assert.True(t, f.RotatesRefreshToken)
	assert.Equal(t, []string{"urn:ietf:params:jmap:core", "urn:ietf:params:jmap:mail", "urn:ietf:params:jmap:submission"}, f.Scopes)
	assert.Equal(t, &IdentityEndpoint{URL: "https://api.fastmail.com/jmap/session", Field: "username"}, f.Identity)
	assert.Nil(t, FindProvider(LoadOAuthProviders(envOf(nil)), "fastmail"))
}

func TestProvidersFastmailAlwaysKeepsJMAPCore(t *testing.T) {
	f := FindProvider(LoadOAuthProviders(envOf(map[string]string{
		"FASTMAIL_CLIENT_ID":  "fm",
		"FASTMAIL_SCOPES":     "urn:ietf:params:jmap:mail",
		"FASTMAIL_API_ORIGIN": "http://fake-fastmail:8080/",
	})), "fastmail")
	require.NotNil(t, f)
	assert.Equal(t, []string{"urn:ietf:params:jmap:core", "urn:ietf:params:jmap:mail"}, f.Scopes)
	assert.Equal(t, "http://fake-fastmail:8080/oauth/refresh", f.TokenURL)
}

func fastmailLinker(t *testing.T, q *queueTransport, store *memStore) *AuthCodeLinker {
	t.Helper()
	l, err := NewAuthCodeLinker(AuthCodeLinkerOptions{
		Config:      *FindProvider(LoadOAuthProviders(envOf(fastmailEnv)), "fastmail"),
		Store:       store,
		StateSecret: stateSecret,
		RedirectURI: "https://gw.example/identity-link/fastmail/callback",
		HTTPClient:  q.client(),
		Now:         func() time.Time { return authNow },
	})
	require.NoError(t, err)
	return l
}

func TestFastmailSendsAnS256ChallengeAndItsVerifier(t *testing.T) {
	q := newQueue(
		canned{status: 200, body: `{"access_token":"fm-at","refresh_token":"fm-rt","expires_in":3600,"token_type":"bearer"}`},
		canned{status: 200, body: `{"username":"ana@fastmail.com","apiUrl":"https://api.fastmail.com/jmap/api/"}`},
	)
	store := newMemStore()
	l := fastmailLinker(t, q, store)
	u, err := url.Parse(l.StartAuthCode("openwebui:42").AuthorizeURL)
	require.NoError(t, err)
	assert.Equal(t, "https://api.fastmail.com/oauth/authorize", u.Scheme+"://"+u.Host+u.Path)
	challenge := u.Query().Get("code_challenge")
	assert.Equal(t, "S256", u.Query().Get("code_challenge_method"))
	require.Len(t, challenge, 43)

	_, ok, err := l.CompleteAuthCode(context.Background(), u.Query().Get("state"), "the-code")
	require.NoError(t, err)
	require.True(t, ok)

	req := q.requests()[0]
	assert.Equal(t, "https://api.fastmail.com/oauth/refresh", req.URL)
	assert.Equal(t, "application/x-www-form-urlencoded", req.Header.Get("Content-Type"))
	form, err := url.ParseQuery(req.Body)
	require.NoError(t, err)
	// A public client: no client_secret parameter at all, not an empty one.
	_, hasSecret := form["client_secret"]
	assert.False(t, hasSecret, req.Body)
	verifier := form.Get("code_verifier")
	require.Len(t, verifier, 43)
	sum := sha256.Sum256([]byte(verifier))
	assert.Equal(t, challenge, base64.RawURLEncoding.EncodeToString(sum[:]), "the verifier must hash to the challenge that was sent")

	stored, _ := store.Get(context.Background(), "fastmail", "openwebui:42")
	require.NotNil(t, stored)
	assert.Equal(t, "fm-at", stored.Token)
	assert.Equal(t, "fm-rt", stored.RefreshToken)
	assert.Equal(t, "ana@fastmail.com", stored.AccountID)
	assert.Equal(t, "Bearer fm-at", q.requests()[1].Header.Get("Authorization"))
}

func TestFastmailVerifierIsBoundToTheStateAndTheSecret(t *testing.T) {
	l := fastmailLinker(t, newQueue(), newMemStore())
	a := l.codeVerifier("state-a")
	assert.NotEqual(t, a, l.codeVerifier("state-b"))
	assert.Equal(t, a, l.codeVerifier("state-a"), "the callback must recompute the same verifier")

	other, err := NewAuthCodeLinker(AuthCodeLinkerOptions{
		Config:      *FindProvider(LoadOAuthProviders(envOf(fastmailEnv)), "fastmail"),
		Store:       newMemStore(),
		StateSecret: "a-different-secret",
		RedirectURI: "https://r",
	})
	require.NoError(t, err)
	assert.NotEqual(t, a, other.codeVerifier("state-a"), "without the secret the verifier cannot be derived from a state")
}

func TestFastmailPersistsTheRotatedRefreshToken(t *testing.T) {
	store := newMemStore()
	require.NoError(t, store.Set(context.Background(), "fastmail", "s", LinkedCredential{
		AccountID: "ana@fastmail.com", Token: "old-at", ExpiresAt: "2026-09-19T11:00:00.000Z", RefreshToken: "old-rt",
	}))
	q := newQueue(canned{status: 200, body: `{"access_token":"new-at","refresh_token":"new-rt","expires_in":3600}`})
	l := fastmailLinker(t, q, store)
	tok, err := l.GetValidToken(context.Background(), "s")
	require.NoError(t, err)
	assert.Equal(t, "new-at", tok)
	stored, _ := store.Get(context.Background(), "fastmail", "s")
	assert.Equal(t, "new-rt", stored.RefreshToken)
	form, _ := url.ParseQuery(q.requests()[0].Body)
	assert.Equal(t, "refresh_token", form.Get("grant_type"))
	assert.Equal(t, "old-rt", form.Get("refresh_token"))
	_, hasVerifier := form["code_verifier"]
	assert.False(t, hasVerifier, "a refresh carries no PKCE verifier")
}

func TestNonPKCEProvidersSendNoChallenge(t *testing.T) {
	l, _ := atlassianLinker(t, newQueue(), newMemStore())
	u, _ := url.Parse(l.StartAuthCode("s").AuthorizeURL)
	_, has := u.Query()["code_challenge"]
	assert.False(t, has)
}
