package connections

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"regexp"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/aktisai/orchestrator/engines/temporal/internal/integrationgw/credstore/credstoretest"
)

// The Connections page over real HTTP: sign-in, the email -> chat-subject
// mapping, CSRF, and the round trip through a provider back to the page.

const internalToken = "internal-token"

type memDirectory struct {
	mu sync.Mutex
	m  map[string]string
}

func (d *memDirectory) Record(_ context.Context, email, subject string) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.m[strings.ToLower(email)] = subject
	return nil
}
func (d *memDirectory) Lookup(_ context.Context, email string) (string, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.m[strings.ToLower(email)], nil
}

type fakeProv struct {
	mu          sync.Mutex
	id, label   string
	state       ConnectionStatus
	statusCalls []string
	connects    []string
	disconnects []string
	connectRes  *ConnectStart
	connectErr  error
}

func (p *fakeProv) set(s ConnectionStatus) { p.mu.Lock(); p.state = s; p.mu.Unlock() }
func (p *fakeProv) connectCalls() []string {
	p.mu.Lock()
	defer p.mu.Unlock()
	return append([]string(nil), p.connects...)
}

func (p *fakeProv) provider() ConnectionProvider {
	return ConnectionProvider{
		ID: p.id, Label: p.label, Description: p.label + " things",
		Status: func(_ context.Context, s string) (ConnectionStatus, error) {
			p.mu.Lock()
			defer p.mu.Unlock()
			p.statusCalls = append(p.statusCalls, s)
			return p.state, nil
		},
		Connect: func(_ context.Context, s string) (ConnectStart, error) {
			p.mu.Lock()
			defer p.mu.Unlock()
			p.connects = append(p.connects, s)
			if p.connectErr != nil {
				return ConnectStart{}, p.connectErr
			}
			if p.connectRes != nil {
				return *p.connectRes, nil
			}
			return ConnectStart{Redirect: "https://" + p.id + ".test/authorize"}, nil
		},
		Disconnect: func(_ context.Context, s string) error {
			p.mu.Lock()
			defer p.mu.Unlock()
			p.disconnects = append(p.disconnects, s)
			return nil
		},
	}
}

type fakeOIDC struct {
	mu        sync.Mutex
	result    LoginResult
	completes []PendingLogin
	codes     []string
}

func (o *fakeOIDC) Begin(context.Context) (string, PendingLogin, error) {
	return "https://idp.test/authorize?state=st-1", PendingLogin{State: "st-1", Nonce: "n-1", CodeVerifier: "v-1"}, nil
}
func (o *fakeOIDC) Complete(_ context.Context, code string, p PendingLogin) (LoginResult, error) {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.codes = append(o.codes, code)
	o.completes = append(o.completes, p)
	return o.result, nil
}

// jar collects Set-Cookie values into a Cookie header, the way a browser
// would.
type jar struct{ cookies map[string]string }

func (j *jar) take(res *http.Response) {
	for _, raw := range res.Header.Values("Set-Cookie") {
		pair, _, _ := strings.Cut(raw, ";")
		name, value, _ := strings.Cut(pair, "=")
		if strings.Contains(raw, "Max-Age=0") || value == "" {
			delete(j.cookies, name)
		} else {
			j.cookies[name] = value
		}
	}
}

func (j *jar) header() string {
	var parts []string
	for k, v := range j.cookies {
		parts = append(parts, k+"="+v)
	}
	return strings.Join(parts, "; ")
}

func (j *jar) has(name string) bool { _, ok := j.cookies[name]; return ok }

type cxHarness struct {
	t                     *testing.T
	srv                   *httptest.Server
	api                   *API
	dir                   *memDirectory
	github, google, claud *fakeProv
	oidc                  *fakeOIDC
	jar                   *jar
	client                *http.Client
}

func newCX(t *testing.T) *cxHarness {
	h := &cxHarness{
		t:      t,
		dir:    &memDirectory{m: map[string]string{}},
		github: &fakeProv{id: "github", label: "GitHub", state: ConnectionStatus{State: StateNotConnected}},
		google: &fakeProv{id: "google", label: "Google Drive", state: ConnectionStatus{State: StateNotConnected}},
		claud:  &fakeProv{id: "claude", label: "Claude", state: ConnectionStatus{State: StateNotConnected}},
		oidc:   &fakeOIDC{result: LoginResult{Email: "ada@example.com", IDPSubject: "idp-1"}},
		jar:    &jar{cookies: map[string]string{}},
		client: &http.Client{CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }},
	}
	h.api = NewAPI(APIOptions{
		Providers:     []ConnectionProvider{h.github.provider(), h.google.provider(), h.claud.provider()},
		Directory:     h.dir,
		OIDC:          h.oidc,
		CookieKey:     DeriveKey("secret", "connections-cookie"),
		InternalToken: internalToken,
		PublicBaseURL: "http://gw.test",
		SessionTTL:    time.Hour,
		Logf:          func(string, ...any) {},
	})
	h.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// Mirrors how the gateway consults the hook from a provider callback.
		if r.URL.Path == "/fake-provider-callback" {
			provider := r.URL.Query().Get("provider")
			var back string
			// `error` is how a provider reports the user declining.
			if r.URL.Query().Has("error") {
				back = h.api.CancelRedirect(w, r, provider)
			} else {
				back = h.api.CompletionRedirect(w, r, provider)
			}
			if back != "" {
				w.Header().Set("Location", back)
				w.WriteHeader(303)
			} else {
				w.WriteHeader(200)
			}
			_, _ = io.WriteString(w, "linked")
			return
		}
		h.api.ServeHTTP(w, r)
	}))
	t.Cleanup(h.srv.Close)
	return h
}

func (h *cxHarness) send(method, path, contentType, body string, hdr map[string]string) *http.Response {
	h.t.Helper()
	req, err := http.NewRequest(method, h.srv.URL+path, strings.NewReader(body))
	require.NoError(h.t, err)
	req.Header.Set("Cookie", h.jar.header())
	if contentType != "" {
		req.Header.Set("Content-Type", contentType)
	}
	for k, v := range hdr {
		req.Header.Set(k, v)
	}
	res, err := h.client.Do(req)
	require.NoError(h.t, err)
	h.jar.take(res)
	return res
}

func (h *cxHarness) get(path string) *http.Response { return h.send("GET", path, "", "", nil) }

func (h *cxHarness) post(path string, form url.Values) *http.Response {
	return h.send("POST", path, "application/x-www-form-urlencoded", form.Encode(), nil)
}

func text(res *http.Response) string {
	b, _ := io.ReadAll(res.Body)
	_ = res.Body.Close()
	return string(b)
}

func (h *cxHarness) recordPrincipal(email, subject, token string) *http.Response {
	return h.send("PUT", "/connections/api/principals", "application/json", `{"email":"`+email+`","subject":"`+subject+`"}`, map[string]string{"Authorization": "Bearer " + token})
}

func (h *cxHarness) signIn(next string) {
	h.t.Helper()
	toLogin := h.get(next)
	require.Equal(h.t, 302, toLogin.StatusCode)
	toIdp := h.get(toLogin.Header.Get("Location"))
	require.Equal(h.t, "https://idp.test/authorize?state=st-1", toIdp.Header.Get("Location"))
	back := h.get("/connections/callback?state=st-1&code=c-1")
	require.Equal(h.t, 302, back.StatusCode)
	require.Equal(h.t, next, back.Header.Get("Location"))
}

var csrfRe = regexp.MustCompile(`name="csrf" value="([^"]+)"`)

func (h *cxHarness) csrf(path string) string {
	h.t.Helper()
	m := csrfRe.FindStringSubmatch(text(h.get(path)))
	require.NotNil(h.t, m)
	return m[1]
}

func TestCXSignedOutVisitorSignsInAndComesBack(t *testing.T) {
	h := newCX(t)
	h.recordPrincipal("ada@example.com", "openwebui:1", internalToken)
	toLogin := h.get("/connections?need=google")
	assert.Equal(t, "/connections/login?next=%2Fconnections%3Fneed%3Dgoogle", toLogin.Header.Get("Location"))
	assert.Equal(t, "no-store", toLogin.Header.Get("Cache-Control"))
	toIdp := h.get(toLogin.Header.Get("Location"))
	cookie := toIdp.Header.Get("Set-Cookie")
	assert.Regexp(t, `^cx_login=[^;]+; Path=/connections; Max-Age=600; HttpOnly; SameSite=Lax$`, cookie, "no Secure on an http base URL")
	back := h.get("/connections/callback?state=st-1&code=c-1")
	assert.Equal(t, "/connections?need=google", back.Header.Get("Location"))
	assert.Equal(t, []PendingLogin{{State: "st-1", Nonce: "n-1", CodeVerifier: "v-1"}}, h.oidc.completes)
	assert.Equal(t, []string{"c-1"}, h.oidc.codes)
	assert.True(t, h.jar.has("cx_session"))
	assert.False(t, h.jar.has("cx_login"), "consumed")
}

func TestCXCookiesAreSecureOnAnHTTPSBase(t *testing.T) {
	a := NewAPI(APIOptions{PublicBaseURL: "https://gw.test", OIDC: &fakeOIDC{}, CookieKey: []byte("k")})
	rec := httptest.NewRecorder()
	a.ServeHTTP(rec, httptest.NewRequest("GET", "/connections/login", nil))
	assert.True(t, strings.HasSuffix(rec.Header().Get("Set-Cookie"), "; HttpOnly; SameSite=Lax; Secure"))
}

func TestCXRefusesAMismatchedOrMissingLogin(t *testing.T) {
	h := newCX(t)
	h.get("/connections/login")
	res := h.get("/connections/callback?state=forged&code=c-1")
	assert.Equal(t, 400, res.StatusCode)
	assert.Empty(t, h.oidc.completes)
	assert.False(t, h.jar.has("cx_session"))

	assert.Equal(t, 400, h.get("/connections/callback?state=st-1&code=c-1").StatusCode, "no login cookie at all")
	h.get("/connections/login")
	assert.Equal(t, 400, h.get("/connections/callback?state=st-1").StatusCode, "no code")
}

func TestCXExplainsAnUnverifiedEmail(t *testing.T) {
	h := newCX(t)
	h.oidc.result = LoginResult{Reason: LoginEmailUnverified}
	h.get("/connections/login")
	res := h.get("/connections/callback?state=st-1&code=c-1")
	assert.Equal(t, 403, res.StatusCode)
	assert.Contains(t, text(res), "isn&#39;t verified")
	assert.False(t, h.jar.has("cx_session"))
}

func TestCXNeverRedirectsOffSiteAfterSignIn(t *testing.T) {
	for _, next := range []string{"//evil.test/phish", "https://evil.test", "/elsewhere"} {
		h := newCX(t)
		h.get("/connections/login?next=" + url.QueryEscape(next))
		back := h.get("/connections/callback?state=st-1&code=c-1")
		assert.Equal(t, "/connections", back.Header.Get("Location"), next)
	}
}

func TestCXAsksAnUnseenUserToSendAMessageFirst(t *testing.T) {
	h := newCX(t)
	h.signIn("/connections")
	html := text(h.get("/connections"))
	assert.Contains(t, html, "Send a chat message first")
	assert.Contains(t, html, "You&#39;re signed in as ada@example.com")
	assert.Empty(t, h.github.statusCalls)
}

func TestCXListsEveryProvidersStatusForTheMappedSubject(t *testing.T) {
	h := newCX(t)
	h.recordPrincipal("ADA@example.com", "openwebui:1", internalToken)
	h.github.set(ConnectionStatus{State: StateConnected, Account: "octocat"})
	h.signIn("/connections")
	res := h.get("/connections")
	assert.Equal(t, "default-src 'none'; style-src 'unsafe-inline'; frame-ancestors 'none'; base-uri 'none'", res.Header.Get("Content-Security-Policy"))
	assert.Equal(t, "same-origin", res.Header.Get("Referrer-Policy"))
	html := text(res)
	assert.Equal(t, []string{"openwebui:1"}, h.github.statusCalls)
	assert.Contains(t, html, `Connected as <strong>octocat</strong>`)
	assert.Contains(t, html, "Google Drive")
	assert.Contains(t, html, "ada@example.com")
	// Provider order is configuration order.
	assert.Less(t, strings.Index(html, `id="github"`), strings.Index(html, `id="google"`))
	assert.Less(t, strings.Index(html, `id="google"`), strings.Index(html, `id="claude"`))
}

func TestCXHighlightsWhatChatIsWaitingOn(t *testing.T) {
	h := newCX(t)
	h.recordPrincipal("ada@example.com", "openwebui:1", internalToken)
	h.signIn("/connections")
	html := text(h.get("/connections?need=google,nonsense"))
	assert.Contains(t, html, "Your chat is waiting on <strong>Google Drive</strong>")
	assert.NotContains(t, html, "nonsense")
	assert.Contains(t, html, `<input type="hidden" name="need" value="google">`)
	assert.Contains(t, html, `<li class="card needed" id="google">`)
}

func TestCXFlashes(t *testing.T) {
	h := newCX(t)
	h.recordPrincipal("ada@example.com", "openwebui:1", internalToken)
	h.signIn("/connections")
	for q, want := range map[string]string{
		"connected=google":    `<div class="flash ok" role="status">Google Drive is connected.</div>`,
		"disconnected=github": `<div class="flash ok" role="status">GitHub is disconnected.</div>`,
		"cancelled=google":    `<div class="flash error" role="status">Google Drive wasn&#39;t connected, because the request was declined.</div>`,
		"blocked=claude":      `<div class="flash error" role="status">Claude can&#39;t be connected yet. Connect GitHub first.</div>`,
		"error=connect":       `<div class="flash error" role="status">Something went wrong. Please try again.</div>`,
	} {
		assert.Contains(t, text(h.get("/connections?"+q)), want, q)
	}
	assert.NotContains(t, text(h.get("/connections?connected=notion")), "role=\"status\"")
}

func TestCXEscapesWhatItRenders(t *testing.T) {
	h := newCX(t)
	h.recordPrincipal("ada@example.com", "openwebui:1", internalToken)
	h.github.set(ConnectionStatus{State: StateConnected, Account: "<script>alert(1)</script>"})
	h.signIn("/connections")
	assert.NotContains(t, text(h.get("/connections")), "<script>")
}

func TestCXConnectsThroughTheProviderAndComesBack(t *testing.T) {
	h := newCX(t)
	h.recordPrincipal("ada@example.com", "openwebui:1", internalToken)
	h.signIn("/connections")
	csrf := h.csrf("/connections?need=google")

	res := h.post("/connections/google/connect", url.Values{"csrf": {csrf}, "need": {"google"}})
	assert.Equal(t, 303, res.StatusCode)
	assert.Equal(t, "https://google.test/authorize", res.Header.Get("Location"))
	assert.Equal(t, []string{"openwebui:1"}, h.google.connectCalls())
	assert.Regexp(t, `^cx_return=[^;]+; Path=/; Max-Age=600; HttpOnly; SameSite=Lax$`, res.Header.Get("Set-Cookie"))

	// The provider's callback lands on the gateway with the return cookie.
	back := h.get("/fake-provider-callback?provider=google")
	assert.Equal(t, 303, back.StatusCode)
	assert.Equal(t, "/connections?connected=google&need=google", back.Header.Get("Location"))

	// Consumed: a later link from a chat prompt is not pulled back here.
	assert.Equal(t, 200, h.get("/fake-provider-callback?provider=google").StatusCode)
}

func TestCXDoesNotRedirectACallbackForADifferentProvider(t *testing.T) {
	h := newCX(t)
	h.recordPrincipal("ada@example.com", "openwebui:1", internalToken)
	h.signIn("/connections")
	h.post("/connections/google/connect", url.Values{"csrf": {h.csrf("/connections")}})
	assert.Equal(t, 200, h.get("/fake-provider-callback?provider=github").StatusCode)
}

func TestCXConnectOutcomes(t *testing.T) {
	h := newCX(t)
	h.recordPrincipal("ada@example.com", "openwebui:1", internalToken)
	h.signIn("/connections")
	csrf := h.csrf("/connections")
	h.claud.connectRes = &ConnectStart{Blocked: "Connect GitHub first."}
	res := h.post("/connections/claude/connect", url.Values{"csrf": {csrf}, "need": {"claude,google"}})
	assert.Equal(t, 303, res.StatusCode)
	assert.Equal(t, "/connections?blocked=claude&need=claude%2Cgoogle", res.Header.Get("Location"))
	h.google.connectErr = errors.New("boom")
	res = h.post("/connections/google/connect", url.Values{"csrf": {csrf}, "need": {"a b"}})
	assert.Equal(t, "/connections?error=connect&need=a%20b", res.Header.Get("Location"), "encodeURIComponent")
}

func TestCXRejectsAStateChangeWithoutTheCSRFToken(t *testing.T) {
	h := newCX(t)
	h.recordPrincipal("ada@example.com", "openwebui:1", internalToken)
	h.signIn("/connections")
	assert.Equal(t, 403, h.post("/connections/google/disconnect", url.Values{"csrf": {"wrong"}}).StatusCode)
	assert.Equal(t, 403, h.post("/connections/google/connect", url.Values{}).StatusCode)
	assert.Empty(t, h.google.disconnects)
	assert.Empty(t, h.google.connectCalls())
}

func TestCXDisconnectsForTheSignedInUserOnly(t *testing.T) {
	h := newCX(t)
	h.recordPrincipal("ada@example.com", "openwebui:1", internalToken)
	h.signIn("/connections")
	res := h.post("/connections/github/disconnect", url.Values{"csrf": {h.csrf("/connections")}})
	assert.Equal(t, 303, res.StatusCode)
	assert.Equal(t, "/connections?disconnected=github", res.Header.Get("Location"))
	assert.Equal(t, []string{"openwebui:1"}, h.github.disconnects)
}

func TestCX404sAnUnknownProvider(t *testing.T) {
	h := newCX(t)
	h.recordPrincipal("ada@example.com", "openwebui:1", internalToken)
	h.signIn("/connections")
	csrf := h.csrf("/connections")
	assert.Equal(t, 404, h.post("/connections/notion/connect", url.Values{"csrf": {csrf}}).StatusCode)
	assert.Equal(t, 404, h.post("/connections/GitHub/connect", url.Values{"csrf": {csrf}}).StatusCode)
}

func TestCXSendsASignedOutFormPostToSignIn(t *testing.T) {
	h := newCX(t)
	res := h.post("/connections/github/disconnect", url.Values{"csrf": {"x"}})
	assert.Equal(t, 303, res.StatusCode)
	assert.Equal(t, "/connections/login", res.Header.Get("Location"))
	assert.Empty(t, h.github.disconnects)
}

func TestCXSignsOut(t *testing.T) {
	h := newCX(t)
	h.recordPrincipal("ada@example.com", "openwebui:1", internalToken)
	h.signIn("/connections")
	csrf := h.csrf("/connections")
	assert.Equal(t, 403, h.post("/connections/logout", url.Values{"csrf": {"wrong"}}).StatusCode)
	res := h.post("/connections/logout", url.Values{"csrf": {csrf}})
	assert.Equal(t, 200, res.StatusCode)
	assert.Contains(t, text(res), "You&#39;ve signed out of Connections.")
	assert.False(t, h.jar.has("cx_session"))
	assert.Equal(t, 302, h.get("/connections").StatusCode)
}

func TestCXBodyLimit(t *testing.T) {
	h := newCX(t)
	res := h.send("POST", "/connections/logout", "application/x-www-form-urlencoded", "csrf="+strings.Repeat("a", MaxBodyBytes), nil)
	assert.Equal(t, 413, res.StatusCode)
}

func TestCXPrincipalRoute(t *testing.T) {
	h := newCX(t)
	assert.Equal(t, 401, h.recordPrincipal("ada@example.com", "openwebui:1", "wrong").StatusCode)
	assert.Empty(t, h.dir.m)
	assert.Equal(t, 400, h.recordPrincipal("not-an-email", "openwebui:1", internalToken).StatusCode)
	res := h.recordPrincipal("ada@example.com", "", internalToken)
	assert.Equal(t, 400, res.StatusCode)
	assert.Equal(t, "{\"error\":\"Body must be JSON with string `email` and `subject` fields\"}", text(res))
	assert.Equal(t, 204, h.recordPrincipal("ada@example.com", "openwebui:1", internalToken).StatusCode)
	assert.Equal(t, "openwebui:1", h.dir.m["ada@example.com"])
	assert.Equal(t, 404, h.send("GET", "/connections/api/principals", "", "", nil).StatusCode)
}

func TestCXUnknownRoutesAndOtherPaths(t *testing.T) {
	h := newCX(t)
	assert.Equal(t, 404, h.get("/connections/nope/deeper/still").StatusCode)
	assert.False(t, h.api.Handle(httptest.NewRecorder(), httptest.NewRequest("GET", "/identity-link/github/callback", nil)))
	assert.False(t, h.api.Handle(httptest.NewRecorder(), httptest.NewRequest("GET", "/connectionsx", nil)))
}

// ---- one-click deep link -------------------------------------------------

// linked is a provider's callback: it lands the credential, then asks where
// to send the browser.
func (h *cxHarness) linked(p *fakeProv) *http.Response {
	p.set(ConnectionStatus{State: StateConnected})
	return h.get("/fake-provider-callback?provider=" + p.id)
}

func TestCXLinkSignsInOnTheWayAndGoesToTheFirstMissingProvider(t *testing.T) {
	h := newCX(t)
	h.recordPrincipal("ada@example.com", "openwebui:1", internalToken)
	// GitHub first whatever order chat asked in: Claude is keyed on its
	// principal.
	h.signIn("/connections/link?need=claude,google,github")
	res := h.get("/connections/link?need=claude,google,github")
	assert.Equal(t, 302, res.StatusCode)
	assert.Equal(t, "https://github.test/authorize", res.Header.Get("Location"))
	assert.Equal(t, []string{"openwebui:1"}, h.github.connectCalls())
	assert.Empty(t, h.google.connectCalls())
}

func TestCXLinkSkipsWhatIsConnectedWalksTheRestThenSaysItsDone(t *testing.T) {
	h := newCX(t)
	h.recordPrincipal("ada@example.com", "openwebui:1", internalToken)
	h.github.set(ConnectionStatus{State: StateConnected, Account: "octocat"})
	h.signIn("/connections")

	// Redirect providers before Claude's paste-the-code page.
	first := h.get("/connections/link?need=claude,github,google")
	assert.Equal(t, "https://google.test/authorize", first.Header.Get("Location"))
	assert.Empty(t, h.github.connectCalls())

	back := h.linked(h.google)
	assert.Equal(t, 303, back.StatusCode)
	assert.Equal(t, "/connections/link/next", back.Header.Get("Location"))
	second := h.get("/connections/link/next")
	assert.Equal(t, "https://claude.test/authorize", second.Header.Get("Location"))

	assert.Equal(t, "/connections/link/next", h.linked(h.claud).Header.Get("Location"))
	done := h.get("/connections/link/next")
	assert.Equal(t, 200, done.StatusCode)
	assert.Contains(t, text(done), "You&#39;re all set")
}

func TestCXLinkStopsWhenTheUserDeclines(t *testing.T) {
	h := newCX(t)
	h.recordPrincipal("ada@example.com", "openwebui:1", internalToken)
	h.signIn("/connections")
	h.get("/connections/link?need=google,claude")

	back := h.get("/fake-provider-callback?provider=google&error=access_denied")
	assert.Equal(t, 303, back.StatusCode)
	assert.Equal(t, "/connections?cancelled=google&need=google%2Cclaude", back.Header.Get("Location"))
	assert.Empty(t, h.claud.connectCalls())
	// The chain is gone, so nothing carries on from here.
	assert.Equal(t, "/connections", h.get("/connections/link/next").Header.Get("Location"))
	assert.Contains(t, text(h.get("/connections?cancelled=google&need=google,claude")), "Google Drive wasn&#39;t connected")
}

func TestCXLinkNeverSendsTheUserThroughTheSameProviderTwice(t *testing.T) {
	h := newCX(t)
	h.recordPrincipal("ada@example.com", "openwebui:1", internalToken)
	h.signIn("/connections")
	h.get("/connections/link?need=google,claude")
	// The callback reported success, but nothing persisted.
	assert.Equal(t, "/connections/link/next", h.get("/fake-provider-callback?provider=google").Header.Get("Location"))
	next := h.get("/connections/link/next")
	assert.Equal(t, "/connections?error=connect&need=google%2Cclaude", next.Header.Get("Location"))
	assert.Len(t, h.google.connectCalls(), 1)
	assert.Empty(t, h.claud.connectCalls())
}

func TestCXLinkStopsWhenAProviderIsBlocked(t *testing.T) {
	h := newCX(t)
	h.recordPrincipal("ada@example.com", "openwebui:1", internalToken)
	h.claud.connectRes = &ConnectStart{Blocked: "Connect GitHub first."}
	h.signIn("/connections")
	res := h.get("/connections/link?need=claude")
	assert.Equal(t, "/connections?blocked=claude&need=claude", res.Header.Get("Location"))
	assert.False(t, h.jar.has("cx_return"))
}

func TestCXLinkStopsWhenAProvidersFlowWontStart(t *testing.T) {
	h := newCX(t)
	h.recordPrincipal("ada@example.com", "openwebui:1", internalToken)
	h.google.connectErr = errors.New("boom")
	h.signIn("/connections")
	assert.Equal(t, "/connections?error=connect&need=google", h.get("/connections/link?need=google").Header.Get("Location"))
}

func TestCXLinkGoesToThePageWhenThereIsNothingToLink(t *testing.T) {
	h := newCX(t)
	h.recordPrincipal("ada@example.com", "openwebui:1", internalToken)
	h.signIn("/connections")
	assert.Equal(t, "/connections", h.get("/connections/link?need=notion").Header.Get("Location"))
	assert.Equal(t, "/connections", h.get("/connections/link/next").Header.Get("Location"))
}

func TestCXLinkAsksAnUnseenUserToSendAMessageFirst(t *testing.T) {
	h := newCX(t)
	h.signIn("/connections")
	assert.Contains(t, text(h.get("/connections/link?need=google")), "Send a chat message first")
	assert.Empty(t, h.google.connectCalls())
}

// A page-started (non-chain) link's cookie at /link/next is ignored.
func TestCXLinkDoesNotLetAProvidersReturnTokenStandInForAChainStep(t *testing.T) {
	h := newCX(t)
	h.recordPrincipal("ada@example.com", "openwebui:1", internalToken)
	h.signIn("/connections")
	h.post("/connections/google/connect", url.Values{"csrf": {h.csrf("/connections")}})
	assert.Equal(t, "/connections", h.get("/connections/link/next").Header.Get("Location"))
	assert.Len(t, h.google.connectCalls(), 1)
}

func TestCXSendsSecurityHeadersOnItsPages(t *testing.T) {
	h := newCX(t)
	res := h.get("/connections/callback?state=x&code=y")
	assert.Contains(t, res.Header.Get("Content-Security-Policy"), "default-src 'none'")
	assert.Equal(t, "no-store", res.Header.Get("Cache-Control"))
}

func TestReadCookie(t *testing.T) {
	r := httptest.NewRequest("GET", "/", nil)
	r.Header.Add("Cookie", "a=1; cx_session= tok.en ; cx_session=second")
	r.Header.Add("Cookie", "b=2")
	assert.Equal(t, "tok.en", ReadCookie(r, "cx_session"))
	assert.Equal(t, "2", ReadCookie(r, "b"))
	assert.Equal(t, "", ReadCookie(r, "nope"))
}

func TestPrincipalDirectory(t *testing.T) {
	ctx := context.Background()
	f := credstoretest.New()
	d := NewK8sSecretPrincipalDirectory(f.Client(), "ns")
	got, err := d.Lookup(ctx, "ada@example.com")
	require.NoError(t, err)
	assert.Empty(t, got)

	require.NoError(t, d.Record(ctx, " Ada@Example.com ", "openwebui:1"))
	got, _ = d.Lookup(ctx, "ADA@example.com")
	assert.Equal(t, "openwebui:1", got)
	secrets := f.All("ns")
	require.Len(t, secrets, 1)
	assert.Regexp(t, `^connections-principal-[0-9a-f]{16}$`, secrets[0].Name)
	assert.Equal(t, "connections-principal", secrets[0].Labels["aktis.ai/credential"])
	assert.Equal(t, "openwebui:1", string(secrets[0].Data["subject"]))
	updatedAt := string(secrets[0].Data["updatedAt"])

	// Unchanged: no write.
	d.now = func() time.Time { return time.Date(2030, 1, 1, 0, 0, 0, 0, time.UTC) }
	require.NoError(t, d.Record(ctx, "ada@example.com", "openwebui:1"))
	assert.Equal(t, updatedAt, string(f.All("ns")[0].Data["updatedAt"]))
	// Latest write wins.
	require.NoError(t, d.Record(ctx, "ada@example.com", "openwebui:2"))
	got, _ = d.Lookup(ctx, "ada@example.com")
	assert.Equal(t, "openwebui:2", got)
	assert.Equal(t, "2030-01-01T00:00:00.000Z", string(f.All("ns")[0].Data["updatedAt"]))

	f.FailNext("get", credstoretest.Forbidden(""))
	_, err = d.Lookup(ctx, "ada@example.com")
	assert.Error(t, err, "a failed read is not a miss")
}
