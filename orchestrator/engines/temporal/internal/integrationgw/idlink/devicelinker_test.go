package idlink

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// fakeGitHub serves GitHub's OAuth (/login/...) and REST (/user) endpoints
// from one address, as e2e's fake-github does. accessToken answers
// /login/oauth/access_token (device poll, code exchange and refresh alike).
type fakeGitHub struct {
	*httptest.Server
	mu          sync.Mutex
	accessToken []string
	user        string
	userStatus  int
	forms       []url.Values
	userAuth    []string
}

func newFakeGitHub(t *testing.T) *fakeGitHub {
	f := &fakeGitHub{user: `{"login":"octocat","id":4242}`, userStatus: 200}
	f.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		f.mu.Lock()
		defer f.mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/login/device/code":
			_ = r.ParseForm()
			f.forms = append(f.forms, r.PostForm)
			_, _ = io.WriteString(w, `{"device_code":"dc-1","user_code":"ABCD-1234","verification_uri":"https://github.com/login/device","expires_in":900,"interval":5}`)
		case "/login/oauth/access_token":
			_ = r.ParseForm()
			f.forms = append(f.forms, r.PostForm)
			body := `{"error":"authorization_pending"}`
			if len(f.accessToken) > 0 {
				body = f.accessToken[0]
				if len(f.accessToken) > 1 {
					f.accessToken = f.accessToken[1:]
				}
			}
			if strings.HasPrefix(body, "HTTP") {
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			_, _ = io.WriteString(w, body)
		case "/user":
			f.userAuth = append(f.userAuth, r.Header.Get("Authorization"))
			w.WriteHeader(f.userStatus)
			_, _ = io.WriteString(w, f.user)
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	t.Cleanup(f.Close)
	return f
}

func (f *fakeGitHub) respond(bodies ...string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.accessToken = bodies
}

func (f *fakeGitHub) lastForm() url.Values {
	f.mu.Lock()
	defer f.mu.Unlock()
	if len(f.forms) == 0 {
		return nil
	}
	return f.forms[len(f.forms)-1]
}

func (f *fakeGitHub) userCalls() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]string(nil), f.userAuth...)
}

var devNow = time.UnixMilli(1_700_000_000_000)

func githubLinker(gh *fakeGitHub, store Store, mod func(*GithubLinkerOptions)) (*GithubLinker, *logSink) {
	sink := &logSink{}
	o := GithubLinkerOptions{
		ClientID:      "client-1",
		Store:         store,
		GithubBaseURL: gh.URL,
		APIBaseURL:    gh.URL,
		Now:           func() time.Time { return devNow },
		Logf:          sink.logf,
	}
	if mod != nil {
		mod(&o)
	}
	return NewGithubLinker(o), sink
}

func TestGithubLinkerStartPassesThroughTheDeviceFlow(t *testing.T) {
	gh := newFakeGitHub(t)
	l, _ := githubLinker(gh, newMemStore(), func(o *GithubLinkerOptions) { o.Scope = "repo" })
	got, err := l.Start(context.Background(), "user-1")
	require.NoError(t, err)
	assert.Equal(t, DeviceFlowStart{
		VerificationURI:     "https://github.com/login/device",
		UserCode:            "ABCD-1234",
		DeviceCode:          "dc-1",
		ExpiresInSeconds:    900,
		PollIntervalSeconds: 5,
	}, got)
	assert.Equal(t, "repo", gh.lastForm().Get("scope"))
	assert.Equal(t, "client-1", gh.lastForm().Get("client_id"))
}

func TestGithubLinkerPoll(t *testing.T) {
	ctx := context.Background()
	for body, want := range map[string]PollStatus{
		`{"error":"authorization_pending"}`:   PollPending,
		`{"error":"slow_down","interval":10}`: PollPending, // slow_down reads as still pending
		`{"error":"expired_token"}`:           PollExpired,
		`{"error":"access_denied"}`:           PollDenied,
	} {
		gh := newFakeGitHub(t)
		gh.respond(body)
		store := newMemStore()
		l, _ := githubLinker(gh, store, nil)
		got, err := l.Poll(ctx, "user-1", "dc-1")
		require.NoError(t, err, body)
		assert.Equal(t, want, got, body)
		assert.Empty(t, store.records, body)
	}
}

func TestGithubLinkerPollCompleteLooksUpTheLoginAndPersists(t *testing.T) {
	gh := newFakeGitHub(t)
	gh.respond(`{"access_token":"gho_abc","refresh_token":"ghr_def","expires_in":28800,"refresh_token_expires_in":15897600}`)
	store := newMemStore()
	l, _ := githubLinker(gh, store, nil)
	got, err := l.Poll(context.Background(), "user-1", "dc-1")
	require.NoError(t, err)
	assert.Equal(t, PollComplete, got)
	assert.Equal(t, []string{"Bearer gho_abc"}, gh.userCalls())
	stored, _ := store.Get(context.Background(), "github", "user-1")
	require.NotNil(t, stored)
	assert.Equal(t, LinkedCredential{
		GithubLogin: "octocat",
		// The immutable id a webhook sender is resolved by (docs/adr/0049 §5).
		AccountID:        "4242",
		Token:            "gho_abc",
		ExpiresAt:        "2023-11-15T06:13:20.000Z",
		RefreshToken:     "ghr_def",
		RefreshExpiresAt: "2024-05-16T22:13:20.000Z",
	}, *stored)
}

func authCodeOpts(o *GithubLinkerOptions) {
	o.Scope = "repo"
	o.StateSecret = "state-secret"
	o.RedirectURI = "https://gateway.example/identity-link/github/callback"
	o.ClientSecret = "secret-1"
}

func TestGithubLinkerStartAuthCode(t *testing.T) {
	gh := newFakeGitHub(t)
	l, _ := githubLinker(gh, newMemStore(), authCodeOpts)
	got, err := l.StartAuthCode(context.Background(), "user-1")
	require.NoError(t, err)
	assert.Equal(t, "authcode", got.Flow)
	assert.Equal(t, 600, got.ExpiresInSeconds)
	u, err := url.Parse(got.AuthorizeURL)
	require.NoError(t, err)
	assert.Equal(t, gh.URL+"/login/oauth/authorize", u.Scheme+"://"+u.Host+u.Path)
	assert.Equal(t, "client-1", u.Query().Get("client_id"))
	assert.Equal(t, "https://gateway.example/identity-link/github/callback", u.Query().Get("redirect_uri"))
	assert.Equal(t, "repo", u.Query().Get("scope"))
	assert.NotEmpty(t, u.Query().Get("state"))

	for _, mod := range []func(*GithubLinkerOptions){
		func(o *GithubLinkerOptions) { o.StateSecret = "" },
		func(o *GithubLinkerOptions) { o.RedirectURI = "" },
	} {
		l, _ := githubLinker(gh, newMemStore(), func(o *GithubLinkerOptions) { authCodeOpts(o); mod(o) })
		_, err := l.StartAuthCode(context.Background(), "user-1")
		assert.Error(t, err)
	}
}

func TestGithubLinkerCompleteAuthCode(t *testing.T) {
	ctx := context.Background()
	gh := newFakeGitHub(t)
	store := newMemStore()
	l, _ := githubLinker(gh, store, authCodeOpts)
	start, _ := l.StartAuthCode(ctx, "user-1")
	u, _ := url.Parse(start.AuthorizeURL)
	state := u.Query().Get("state")

	gh.respond(`{"access_token":"gho_abc","refresh_token":"ghr_def","expires_in":28800}`)
	subject, ok, err := l.CompleteAuthCode(ctx, state, "the-code")
	require.NoError(t, err)
	require.True(t, ok)
	assert.Equal(t, "user-1", subject)
	form := gh.lastForm()
	assert.Equal(t, "the-code", form.Get("code"))
	assert.Equal(t, "secret-1", form.Get("client_secret"))
	stored, _ := store.Get(ctx, "github", "user-1")
	assert.Equal(t, "octocat", stored.GithubLogin)
	assert.Equal(t, "4242", stored.AccountID)
	assert.Equal(t, "gho_abc", stored.Token)

	// Invalid state: no error, no exchange.
	_, ok, err = l.CompleteAuthCode(ctx, "garbage", "the-code")
	assert.NoError(t, err)
	assert.False(t, ok)

	// GitHub rejecting the code: no error either.
	gh.respond(`{"error":"bad_verification_code"}`)
	_, ok, err = l.CompleteAuthCode(ctx, state, "used")
	assert.NoError(t, err)
	assert.False(t, ok)

	// Misconfiguration is an error.
	bad, _ := githubLinker(gh, store, func(o *GithubLinkerOptions) { authCodeOpts(o); o.ClientSecret = "" })
	_, _, err = bad.CompleteAuthCode(ctx, state, "c")
	assert.Error(t, err)
}

func storeWith(cred LinkedCredential) *memStore {
	s := newMemStore()
	_ = s.Set(context.Background(), "github", "user-1", cred)
	return s
}

func TestGithubLinkerGetLinkedLogin(t *testing.T) {
	// The identity question, kept separate from the credential one
	// (docs/adr/0031): the same record must answer "who is this?" even when
	// it cannot answer "can I use this token?".
	gh := newFakeGitHub(t)
	store := storeWith(LinkedCredential{GithubLogin: "octocat", Token: "gho_dead", ExpiresAt: isoTime(devNow.Add(-time.Minute))})
	l, _ := githubLinker(gh, store, nil)
	tok, err := l.GetValidToken(context.Background(), "user-1")
	assert.NoError(t, err)
	assert.Nil(t, tok)
	login, _ := l.GetLinkedLogin(context.Background(), "user-1")
	assert.Equal(t, "octocat", login)

	empty, _ := githubLinker(gh, newMemStore(), nil)
	login, _ = empty.GetLinkedLogin(context.Background(), "user-1")
	assert.Empty(t, login)
}

func TestGithubLinkerGetValidToken(t *testing.T) {
	ctx := context.Background()
	stale := LinkedCredential{GithubLogin: "octocat", Token: "gho_stale", ExpiresAt: isoTime(devNow.Add(-time.Second)), RefreshToken: "ghr_old"}

	t.Run("no clientSecret: no refresh attempt, logged", func(t *testing.T) {
		gh := newFakeGitHub(t)
		l, sink := githubLinker(gh, storeWith(stale), nil)
		tok, err := l.GetValidToken(ctx, "user-1")
		assert.NoError(t, err)
		assert.Nil(t, tok)
		assert.Nil(t, gh.lastForm(), "GitHub was never called")
		require.Len(t, sink.all(), 1)
		assert.Contains(t, sink.all()[0], "GITHUB_APP_CLIENT_SECRET")
	})

	t.Run("no stored link", func(t *testing.T) {
		l, _ := githubLinker(newFakeGitHub(t), newMemStore(), nil)
		tok, _ := l.GetValidToken(ctx, "user-1")
		assert.Nil(t, tok)
	})

	t.Run("fresh token as-is", func(t *testing.T) {
		gh := newFakeGitHub(t)
		l, _ := githubLinker(gh, storeWith(LinkedCredential{GithubLogin: "octocat", Token: "gho_fresh", ExpiresAt: isoTime(devNow.Add(time.Hour)), RefreshToken: "ghr"}), nil)
		tok, _ := l.GetValidToken(ctx, "user-1")
		assert.Equal(t, &GithubToken{Token: "gho_fresh", GithubLogin: "octocat"}, tok)
		assert.Nil(t, gh.lastForm())
	})

	t.Run("refreshes and persists, sending the client secret", func(t *testing.T) {
		gh := newFakeGitHub(t)
		gh.respond(`{"access_token":"gho_new","refresh_token":"ghr_new","expires_in":3600}`)
		store := storeWith(stale)
		l, _ := githubLinker(gh, store, func(o *GithubLinkerOptions) { o.ClientSecret = "secret-1" })
		tok, err := l.GetValidToken(ctx, "user-1")
		require.NoError(t, err)
		assert.Equal(t, &GithubToken{Token: "gho_new", GithubLogin: "octocat"}, tok)
		// The secret must reach GitHub (docs/adr/0031).
		form := gh.lastForm()
		assert.Equal(t, "secret-1", form.Get("client_secret"))
		assert.Equal(t, "ghr_old", form.Get("refresh_token"))
		assert.Equal(t, "refresh_token", form.Get("grant_type"))
		stored, _ := store.Get(ctx, "github", "user-1")
		assert.Equal(t, "gho_new", stored.Token)
		assert.Equal(t, "ghr_new", stored.RefreshToken)
	})

	t.Run("keeps an existing account id, and backfills a missing one", func(t *testing.T) {
		for _, existing := range []string{"999", ""} {
			gh := newFakeGitHub(t)
			gh.respond(`{"access_token":"gho_new","refresh_token":"ghr_new","expires_in":3600}`)
			cred := stale
			cred.AccountID = existing
			store := storeWith(cred)
			l, _ := githubLinker(gh, store, func(o *GithubLinkerOptions) { o.ClientSecret = "s" })
			_, _ = l.GetValidToken(ctx, "user-1")
			stored, _ := store.Get(ctx, "github", "user-1")
			want := existing
			if want == "" {
				want = "4242"
			}
			assert.Equal(t, want, stored.AccountID)
			if existing != "" {
				assert.Empty(t, gh.userCalls())
			}
		}
	})

	t.Run("stale without a refresh token", func(t *testing.T) {
		cred := stale
		cred.RefreshToken = ""
		l, _ := githubLinker(newFakeGitHub(t), storeWith(cred), func(o *GithubLinkerOptions) { o.ClientSecret = "s" })
		tok, _ := l.GetValidToken(ctx, "user-1")
		assert.Nil(t, tok)
	})

	t.Run("a failed refresh is nil, not an error", func(t *testing.T) {
		gh := newFakeGitHub(t)
		gh.respond(`{"error":"bad_refresh_token"}`)
		store := storeWith(stale)
		l, sink := githubLinker(gh, store, func(o *GithubLinkerOptions) { o.ClientSecret = "s" })
		tok, err := l.GetValidToken(ctx, "user-1")
		assert.NoError(t, err)
		assert.Nil(t, tok)
		assert.NotEmpty(t, sink.all())
		stored, _ := store.Get(ctx, "github", "user-1")
		assert.Equal(t, "ghr_old", stored.RefreshToken, "untouched")
	})
}

func TestGithubLinkerWaitForCompletion(t *testing.T) {
	l, _ := githubLinker(newFakeGitHub(t), storeWith(LinkedCredential{GithubLogin: "octocat", Token: "gho"}), nil)
	got, err := l.WaitForCompletion(context.Background(), "user-1", time.Second)
	require.NoError(t, err)
	assert.Equal(t, &GithubToken{Token: "gho", GithubLogin: "octocat"}, got)
	got, _ = l.WaitForCompletion(context.Background(), "nobody", time.Second)
	assert.Nil(t, got)
}
