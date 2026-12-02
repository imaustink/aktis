package idlink

import (
	"context"
	"errors"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/aktisai/orchestrator/engines/temporal/internal/githubapp"
)

const stateSecret = "state-secret"

var authNow = time.Date(2026, 9, 19, 12, 0, 0, 0, time.UTC)

func atlassianLinker(t *testing.T, q *queueTransport, store *memStore) (*AuthCodeLinker, *logSink) {
	t.Helper()
	sink := &logSink{}
	l, err := NewAuthCodeLinker(AuthCodeLinkerOptions{
		Config:      *FindProvider(LoadOAuthProviders(envOf(atlassianEnv)), "atlassian"),
		Store:       store,
		StateSecret: stateSecret,
		RedirectURI: "https://gw.example/identity-link/atlassian/callback",
		HTTPClient:  q.client(),
		Now:         func() time.Time { return authNow },
		Logf:        sink.logf,
	})
	require.NoError(t, err)
	return l, sink
}

func stateOf(t *testing.T, authorizeURL string) string {
	t.Helper()
	u, err := url.Parse(authorizeURL)
	require.NoError(t, err)
	return u.Query().Get("state")
}

func TestAuthCodeStartBuildsAnAuthorizeURL(t *testing.T) {
	l, _ := atlassianLinker(t, newQueue(), newMemStore())
	start := l.StartAuthCode("openwebui:42")
	u, err := url.Parse(start.AuthorizeURL)
	require.NoError(t, err)
	assert.Equal(t, "https://auth.atlassian.com/authorize", u.Scheme+"://"+u.Host+u.Path)
	q := u.Query()
	assert.Equal(t, "atl-client", q.Get("client_id"))
	assert.Equal(t, "code", q.Get("response_type"))
	assert.Contains(t, q.Get("scope"), "offline_access")
	assert.NotEmpty(t, q.Get("state"))
	// Without forced consent no refresh token is issued on a re-link.
	assert.Equal(t, "consent", q.Get("prompt"))
	// auth.atlassian.com/authorize 400s without the audience.
	assert.Equal(t, "api.atlassian.com", q.Get("audience"))
	assert.Equal(t, 600, start.ExpiresInSeconds)

	// URLSearchParams order and encoding, byte-for-byte.
	assert.True(t, strings.HasPrefix(start.AuthorizeURL,
		"https://auth.atlassian.com/authorize?client_id=atl-client&redirect_uri=https%3A%2F%2Fgw.example%2Fidentity-link%2Fatlassian%2Fcallback&state="))
	assert.True(t, strings.HasSuffix(start.AuthorizeURL,
		"&scope=read%3Apage%3Aconfluence+read%3Aspace%3Aconfluence+read%3Acontent-details%3Aconfluence+search%3Aconfluence+offline_access&response_type=code&prompt=consent&audience=api.atlassian.com"))
}

func TestAuthCodeStartSetReplacesAnExistingParamInPlace(t *testing.T) {
	// Google's authorizeParams carries prompt=consent again; URLSearchParams.set
	// keeps it at its first position rather than appending a duplicate.
	cfg := *FindProvider(LoadOAuthProviders(envOf(map[string]string{"GOOGLE_CLIENT_ID": "g", "GOOGLE_CLIENT_SECRET": "s"})), "google")
	l, err := NewAuthCodeLinker(AuthCodeLinkerOptions{Config: cfg, Store: newMemStore(), StateSecret: "x", RedirectURI: "https://r"})
	require.NoError(t, err)
	got := l.StartAuthCode("s").AuthorizeURL
	assert.Equal(t, 1, strings.Count(got, "prompt="))
	assert.True(t, strings.HasSuffix(got, "&response_type=code&prompt=consent&access_type=offline"), got)
}

func TestAuthCodeCompleteStoresTheCredentialAndAccountID(t *testing.T) {
	q := newQueue(
		canned{status: 200, body: `{"access_token":"at-1","refresh_token":"rt-1","expires_in":3600}`},
		canned{status: 200, body: `{"account_id":"acc-123"}`},
	)
	store := newMemStore()
	l, _ := atlassianLinker(t, q, store)
	subject, ok, err := l.CompleteAuthCode(context.Background(), stateOf(t, l.StartAuthCode("openwebui:42").AuthorizeURL), "the-code")
	require.NoError(t, err)
	require.True(t, ok)
	assert.Equal(t, "openwebui:42", subject)

	stored, _ := store.Get(context.Background(), "atlassian", "openwebui:42")
	require.NotNil(t, stored)
	assert.Equal(t, "at-1", stored.Token)
	assert.Equal(t, "rt-1", stored.RefreshToken)
	assert.Equal(t, "acc-123", stored.AccountID)
	assert.Equal(t, "2026-09-19T13:00:00.000Z", stored.ExpiresAt)

	reqs := q.requests()
	require.Len(t, reqs, 2)
	assert.Equal(t, "https://auth.atlassian.com/oauth/token", reqs[0].URL)
	assert.Equal(t, "application/json", reqs[0].Header.Get("Content-Type"))
	assert.Equal(t, `{"client_id":"atl-client","client_secret":"atl-secret","redirect_uri":"https://gw.example/identity-link/atlassian/callback","grant_type":"authorization_code","code":"the-code"}`, reqs[0].Body)
	assert.Equal(t, "Bearer at-1", reqs[1].Header.Get("Authorization"))
}

func TestAuthCodeRejectsAStateItDidNotSign(t *testing.T) {
	q := newQueue()
	l, _ := atlassianLinker(t, q, newMemStore())
	_, ok, err := l.CompleteAuthCode(context.Background(), "not-a-real-state", "code")
	assert.NoError(t, err)
	assert.False(t, ok)

	// A state signed with the right secret but for another provider.
	other := githubapp.SignState(githubapp.OAuthStatePayload{Provider: "google", Subject: "s"}, stateSecret, authNow)
	_, ok, err = l.CompleteAuthCode(context.Background(), other, "code")
	assert.NoError(t, err)
	assert.False(t, ok)

	// An expired state (signed > 10 minutes ago).
	stale := githubapp.SignState(githubapp.OAuthStatePayload{Provider: "atlassian", Subject: "s"}, stateSecret, authNow.Add(-11*time.Minute))
	_, ok, err = l.CompleteAuthCode(context.Background(), stale, "code")
	assert.NoError(t, err)
	assert.False(t, ok)
	assert.Empty(t, q.requests(), "no exchange is attempted on a bad state")
}

func TestAuthCodeProviderRejectingTheCodeIsNotAnError(t *testing.T) {
	l, _ := atlassianLinker(t, newQueue(canned{status: 400, body: `{}`}), newMemStore())
	_, ok, err := l.CompleteAuthCode(context.Background(), stateOf(t, l.StartAuthCode("s").AuthorizeURL), "used-already")
	assert.NoError(t, err)
	assert.False(t, ok)
}

func TestAuthCodeStillLinksWhenTheAccountIDLookupFails(t *testing.T) {
	q := newQueue(
		canned{status: 200, body: `{"access_token":"at","refresh_token":"rt","expires_in":3600}`},
		canned{err: errors.New("me endpoint down")},
	)
	store := newMemStore()
	l, _ := atlassianLinker(t, q, store)
	subject, ok, err := l.CompleteAuthCode(context.Background(), stateOf(t, l.StartAuthCode("s").AuthorizeURL), "code")
	require.NoError(t, err)
	assert.True(t, ok)
	assert.Equal(t, "s", subject)
	stored, _ := store.Get(context.Background(), "atlassian", "s")
	assert.Empty(t, stored.AccountID)
}

func linkedCred(mod func(*LinkedCredential)) LinkedCredential {
	c := LinkedCredential{AccountID: "acc-1", Token: "at-old", ExpiresAt: isoTime(authNow.Add(time.Hour)), RefreshToken: "rt-old"}
	if mod != nil {
		mod(&c)
	}
	return c
}

func TestAuthCodeGetValidToken(t *testing.T) {
	ctx := context.Background()
	refreshed := canned{status: 200, body: `{"access_token":"at-new","refresh_token":"rt-new","expires_in":3600}`}

	t.Run("nothing linked", func(t *testing.T) {
		l, _ := atlassianLinker(t, newQueue(), newMemStore())
		tok, err := l.GetValidToken(ctx, "nobody")
		assert.NoError(t, err)
		assert.Empty(t, tok)
	})

	t.Run("still fresh: no provider call", func(t *testing.T) {
		q, store := newQueue(), newMemStore()
		l, _ := atlassianLinker(t, q, store)
		_ = store.Set(ctx, "atlassian", "s", linkedCred(nil))
		tok, _ := l.GetValidToken(ctx, "s")
		assert.Equal(t, "at-old", tok)
		assert.Empty(t, q.requests())
	})

	t.Run("refreshes inside the skew", func(t *testing.T) {
		q, store := newQueue(refreshed), newMemStore()
		l, _ := atlassianLinker(t, q, store)
		// Expires in 30s: usable now, dead mid-request.
		_ = store.Set(ctx, "atlassian", "s", linkedCred(func(c *LinkedCredential) { c.ExpiresAt = isoTime(authNow.Add(30 * time.Second)) }))
		tok, _ := l.GetValidToken(ctx, "s")
		assert.Equal(t, "at-new", tok)
		assert.Equal(t, `{"client_id":"atl-client","client_secret":"atl-secret","redirect_uri":"https://gw.example/identity-link/atlassian/callback","grant_type":"refresh_token","refresh_token":"rt-old"}`, q.requests()[0].Body)
	})

	t.Run("persists the ROTATED refresh token", func(t *testing.T) {
		store := newMemStore()
		l, _ := atlassianLinker(t, newQueue(refreshed), store)
		_ = store.Set(ctx, "atlassian", "s", linkedCred(func(c *LinkedCredential) { c.ExpiresAt = isoTime(authNow.Add(-time.Second)) }))
		_, _ = l.GetValidToken(ctx, "s")
		stored, _ := store.Get(ctx, "atlassian", "s")
		// Storing the spent token instead is exactly what produced the
		// claude-remote re-authorization loop.
		assert.Equal(t, "rt-new", stored.RefreshToken)
		assert.Equal(t, "at-new", stored.Token)
		assert.Equal(t, "acc-1", stored.AccountID)
	})

	t.Run("a rotating provider that omits the refresh token keeps none", func(t *testing.T) {
		store := newMemStore()
		l, _ := atlassianLinker(t, newQueue(canned{status: 200, body: `{"access_token":"at-new","expires_in":3600}`}), store)
		_ = store.Set(ctx, "atlassian", "s", linkedCred(func(c *LinkedCredential) { c.ExpiresAt = isoTime(authNow.Add(-time.Second)) }))
		_, _ = l.GetValidToken(ctx, "s")
		stored, _ := store.Get(ctx, "atlassian", "s")
		assert.Empty(t, stored.RefreshToken, "the old token is spent on a rotating provider")
	})

	t.Run("backfills a missing accountId", func(t *testing.T) {
		store := newMemStore()
		l, _ := atlassianLinker(t, newQueue(refreshed, canned{status: 200, body: `{"account_id":"acc-backfilled"}`}), store)
		_ = store.Set(ctx, "atlassian", "s", linkedCred(func(c *LinkedCredential) {
			c.AccountID = ""
			c.ExpiresAt = isoTime(authNow.Add(-time.Second))
		}))
		_, _ = l.GetValidToken(ctx, "s")
		stored, _ := store.Get(ctx, "atlassian", "s")
		assert.Equal(t, "acc-backfilled", stored.AccountID)
	})

	t.Run("persistence failure still returns the working token, loudly", func(t *testing.T) {
		store := newMemStore()
		l, sink := atlassianLinker(t, newQueue(refreshed), store)
		_ = store.Set(ctx, "atlassian", "s", linkedCred(func(c *LinkedCredential) { c.ExpiresAt = isoTime(authNow.Add(-time.Second)) }))
		store.failWrites = true
		tok, err := l.GetValidToken(ctx, "s")
		require.NoError(t, err)
		assert.Equal(t, "at-new", tok)
		require.Len(t, sink.all(), 1)
		assert.Contains(t, sink.all()[0], "CRITICAL")
		assert.NotContains(t, sink.all()[0], "at-new", "no token material in logs")
		assert.NotContains(t, sink.all()[0], "rt-new", "no token material in logs")
	})

	t.Run("a failed refresh leaves the stored credential untouched", func(t *testing.T) {
		store := newMemStore()
		l, _ := atlassianLinker(t, newQueue(canned{status: 503, body: `{}`}), store)
		_ = store.Set(ctx, "atlassian", "s", linkedCred(func(c *LinkedCredential) { c.ExpiresAt = isoTime(authNow.Add(-time.Second)) }))
		tok, _ := l.GetValidToken(ctx, "s")
		assert.Empty(t, tok)
		stored, _ := store.Get(ctx, "atlassian", "s")
		assert.Equal(t, "rt-old", stored.RefreshToken)
	})

	t.Run("expired with no refresh token gives up", func(t *testing.T) {
		q, store := newQueue(), newMemStore()
		l, _ := atlassianLinker(t, q, store)
		_ = store.Set(ctx, "atlassian", "s", linkedCred(func(c *LinkedCredential) {
			c.ExpiresAt = isoTime(authNow.Add(-time.Second))
			c.RefreshToken = ""
		}))
		tok, _ := l.GetValidToken(ctx, "s")
		assert.Empty(t, tok)
		assert.Empty(t, q.requests())
	})

	t.Run("a missing expires_in reads as already expired", func(t *testing.T) {
		store := newMemStore()
		l, _ := atlassianLinker(t, newQueue(canned{status: 200, body: `{"access_token":"at","refresh_token":"rt"}`}, canned{status: 500}), store)
		_, ok, err := l.CompleteAuthCode(ctx, stateOf(t, l.StartAuthCode("s").AuthorizeURL), "code")
		require.NoError(t, err)
		require.True(t, ok)
		stored, _ := store.Get(ctx, "atlassian", "s")
		exp, parsed := parseISO(stored.ExpiresAt)
		require.True(t, parsed)
		assert.False(t, exp.After(authNow))
	})
}

func slackLinker(t *testing.T, q *queueTransport, store *memStore) *AuthCodeLinker {
	t.Helper()
	l, err := NewAuthCodeLinker(AuthCodeLinkerOptions{
		Config:      *FindProvider(LoadOAuthProviders(envOf(map[string]string{"SLACK_CLIENT_ID": "slk-client", "SLACK_CLIENT_SECRET": "slk-secret"})), "slack"),
		Store:       store,
		StateSecret: stateSecret,
		RedirectURI: "https://gw.example/identity-link/slack/callback",
		HTTPClient:  q.client(),
		Now:         func() time.Time { return authNow },
	})
	require.NoError(t, err)
	return l
}

func TestSlackRequestsTheUserScopeThroughUserScope(t *testing.T) {
	l := slackLinker(t, newQueue(), newMemStore())
	u, _ := url.Parse(l.StartAuthCode("openwebui:42").AuthorizeURL)
	assert.Equal(t, "https://slack.com/oauth/v2/authorize", u.Scheme+"://"+u.Host+u.Path)
	assert.Equal(t, "search:read", u.Query().Get("user_scope"))
	_, hasScope := u.Query()["scope"]
	assert.False(t, hasScope)
}

func TestSlackFormEncodesAndStoresTheAuthedUserToken(t *testing.T) {
	q := newQueue(
		canned{status: 200, body: `{"ok":true,"access_token":"xoxb-bot","authed_user":{"access_token":"xoxp-user"}}`},
		canned{status: 200, body: `{"ok":true,"user_id":"U123"}`},
	)
	store := newMemStore()
	l := slackLinker(t, q, store)
	subject, ok, err := l.CompleteAuthCode(context.Background(), stateOf(t, l.StartAuthCode("openwebui:42").AuthorizeURL), "the-code")
	require.NoError(t, err)
	require.True(t, ok)
	assert.Equal(t, "openwebui:42", subject)
	req := q.requests()[0]
	assert.Equal(t, "application/x-www-form-urlencoded", req.Header.Get("Content-Type"))
	assert.Equal(t, "client_id=slk-client&client_secret=slk-secret&redirect_uri=https%3A%2F%2Fgw.example%2Fidentity-link%2Fslack%2Fcallback&grant_type=authorization_code&code=the-code", req.Body)
	stored, _ := store.Get(context.Background(), "slack", "openwebui:42")
	// The USER token, never the bot token at the top level.
	assert.Equal(t, "xoxp-user", stored.Token)
	assert.Equal(t, "U123", stored.AccountID)
}

func TestSlackOkFalseAtHTTP200IsAFailedExchange(t *testing.T) {
	l := slackLinker(t, newQueue(canned{status: 200, body: `{"ok":false,"error":"invalid_code"}`}), newMemStore())
	_, ok, err := l.CompleteAuthCode(context.Background(), stateOf(t, l.StartAuthCode("s").AuthorizeURL), "bad")
	assert.NoError(t, err)
	assert.False(t, ok)
}

func TestSlackKeepsANonExpiringTokenFresh(t *testing.T) {
	q := newQueue(
		canned{status: 200, body: `{"ok":true,"authed_user":{"access_token":"xoxp-user"}}`},
		canned{status: 200, body: `{"ok":true,"user_id":"U1"}`},
	)
	store := newMemStore()
	l := slackLinker(t, q, store)
	_, ok, _ := l.CompleteAuthCode(context.Background(), stateOf(t, l.StartAuthCode("s").AuthorizeURL), "code")
	require.True(t, ok)
	tok, _ := l.GetValidToken(context.Background(), "s")
	assert.Equal(t, "xoxp-user", tok)
	stored, _ := store.Get(context.Background(), "slack", "s")
	exp, _ := parseISO(stored.ExpiresAt)
	assert.True(t, exp.After(authNow))
}

func TestAuthCodeLinkerRefusesADeviceFlowProvider(t *testing.T) {
	_, err := NewAuthCodeLinker(AuthCodeLinkerOptions{
		Config:      *FindProvider(LoadOAuthProviders(envOf(githubEnv)), "github"),
		Store:       newMemStore(),
		StateSecret: stateSecret,
		RedirectURI: "https://gw.example/cb",
	})
	assert.ErrorContains(t, err, "not an authorization-code provider")
}
