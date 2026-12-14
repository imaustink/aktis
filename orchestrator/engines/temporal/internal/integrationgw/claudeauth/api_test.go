package claudeauth

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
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

const (
	bearer        = "test-bearer-token"
	publicBaseURL = "https://gateway.example.com"
)

// fakeFlows matches the shape both SetupTokenFlows and LoginFlows expose.
type fakeFlows struct {
	mu       sync.Mutex
	subjects map[string]string
	starts   []string
	startErr error
}

func newFakeFlows() *fakeFlows { return &fakeFlows{subjects: map[string]string{}} }

func (f *fakeFlows) Start(_ context.Context, subject string) (FlowStart, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.starts = append(f.starts, subject)
	if f.startErr != nil {
		return FlowStart{}, f.startErr
	}
	id := fmt.Sprintf("flow-%d", len(f.subjects)+1)
	f.subjects[id] = subject
	return FlowStart{FlowID: id, AuthorizeURL: "https://claude.ai/oauth/authorize?flow=" + id}, nil
}

func (f *fakeFlows) GetSubject(id string) (string, bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	s, ok := f.subjects[id]
	return s, ok
}

func (f *fakeFlows) SubmitCode(_ string, code string) SubmitResult {
	switch code {
	case "bad-code":
		return SubmitResult{Status: "error", Message: "OAuth error: Invalid code"}
	case "code-400":
		return SubmitResult{Status: "error", Message: "OAuth error: Request failed with status code 400"}
	}
	return SubmitResult{Status: "complete", Token: "resolved-for-" + code}
}

func (f *fakeFlows) startCalls() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]string(nil), f.starts...)
}

// memStore is a kind-aware in-memory Store.
type memStore struct {
	mu        sync.Mutex
	records   map[string]Record
	grants    map[string]string
	dropSets  bool
	createErr error
}

func newMemStore() *memStore {
	return &memStore{records: map[string]Record{}, grants: map[string]string{}}
}

func key(subject string, kind Kind) string {
	if kind == "" {
		kind = KindSetupToken
	}
	return string(kind) + ":" + subject
}

func (s *memStore) Get(_ context.Context, subject string, kind Kind) (*Record, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	r, ok := s.records[key(subject, kind)]
	if !ok {
		return nil, nil
	}
	return &r, nil
}
func (s *memStore) Set(_ context.Context, subject string, r Record) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.dropSets {
		s.records[key(subject, r.Kind)] = r
	}
	return nil
}
func (s *memStore) WaitForCompletion(ctx context.Context, subject string, _ time.Duration, kind Kind) (*Record, error) {
	return s.Get(ctx, subject, kind)
}
func (s *memStore) Delete(_ context.Context, subject string, kind Kind) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.records, key(subject, kind))
	return nil
}
func (s *memStore) Rekey(_ context.Context, from, to string, kind Kind) (RekeyResult, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if from == to {
		return RekeyOccupied, nil
	}
	r, ok := s.records[key(from, kind)]
	if !ok {
		return RekeyNotFound, nil
	}
	if _, taken := s.records[key(to, kind)]; taken {
		return RekeyOccupied, nil
	}
	s.records[key(to, kind)] = r
	delete(s.records, key(from, kind))
	return RekeyMoved, nil
}
func (s *memStore) CreateWritebackToken(_ context.Context, subject string, _ time.Duration) (string, string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.createErr != nil {
		return "", "", s.createErr
	}
	token := fmt.Sprintf("grant-%d", len(s.grants)+1)
	s.grants[token] = subject
	return token, fmt.Sprintf("claude-writeback-grant-%d", len(s.grants)), nil
}
func (s *memStore) ResolveWritebackToken(_ context.Context, token string) (string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.grants[token], nil
}

type apiHarness struct {
	api          *API
	setup, login *fakeFlows
	store        *memStore
}

func newAPIHarness(withLogin bool) *apiHarness {
	h := &apiHarness{setup: newFakeFlows(), login: newFakeFlows(), store: newMemStore()}
	o := APIOptions{SetupToken: h.setup, Store: h.store, BearerToken: bearer, PublicBaseURL: publicBaseURL, Logf: quiet}
	if withLogin {
		o.Login = h.login
	}
	h.api = NewAPI(o)
	return h
}

type req struct {
	method, path, body, auth, contentType string
}

func (h *apiHarness) do(t *testing.T, rq req) *httptest.ResponseRecorder {
	t.Helper()
	r := httptest.NewRequest(rq.method, rq.path, strings.NewReader(rq.body))
	if rq.auth != "" {
		r.Header.Set("Authorization", rq.auth)
	}
	if rq.contentType != "" {
		r.Header.Set("Content-Type", rq.contentType)
	}
	rec := httptest.NewRecorder()
	h.api.ServeHTTP(rec, r)
	return rec
}

func (h *apiHarness) call(t *testing.T, method, path string, body any) *httptest.ResponseRecorder {
	t.Helper()
	b := ""
	if body != nil {
		raw, _ := json.Marshal(body)
		b = string(raw)
	}
	return h.do(t, req{method: method, path: path, body: b, auth: "Bearer " + bearer, contentType: "application/json"})
}

func jsonOf(t *testing.T, rec *httptest.ResponseRecorder) map[string]any {
	t.Helper()
	var m map[string]any
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &m), rec.Body.String())
	return m
}

func (h *apiHarness) get(subject string, kind Kind) *Record {
	r, _ := h.store.Get(context.Background(), subject, kind)
	return r
}

func (h *apiHarness) put(subject string, r Record) { _ = h.store.Set(context.Background(), subject, r) }

func TestAPIStartWithNoModeUsesSetupTokenFlows(t *testing.T) {
	h := newAPIHarness(true)
	rec := h.call(t, "POST", "/claude-auth/api/start", map[string]any{"subject": "user-1"})
	require.Equal(t, 200, rec.Code)
	assert.Equal(t, "application/json", rec.Header().Get("Content-Type"))
	assert.Equal(t, []string{"user-1"}, h.setup.startCalls())
	assert.Empty(t, h.login.startCalls())
	// Exact wire shape: key order, unescaped `&`, URLSearchParams encoding.
	assert.Equal(t, `{"flowId":"flow-1","pageUrl":"https://gateway.example.com/claude-auth/flow-1?u=https%3A%2F%2Fclaude.ai%2Foauth%2Fauthorize%3Fflow%3Dflow-1"}`, rec.Body.String())
}

func TestAPIStartFailureIs502(t *testing.T) {
	h := newAPIHarness(true)
	h.setup.startErr = errors.New("claude setup-token did not print an authorize URL in time")
	rec := h.call(t, "POST", "/claude-auth/api/start", map[string]any{"subject": "u"})
	assert.Equal(t, 502, rec.Code)
	assert.Equal(t, `{"error":"claude setup-token did not print an authorize URL in time"}`, rec.Body.String())
}

func TestAPIStartRequiresAStringSubject(t *testing.T) {
	h := newAPIHarness(true)
	for _, body := range []string{``, `nope`, `[]`, `{"subject":1}`, `"x"`} {
		rec := h.do(t, req{method: "POST", path: "/claude-auth/api/start", body: body, auth: "Bearer " + bearer})
		assert.Equal(t, 400, rec.Code, body)
		assert.Equal(t, "{\"error\":\"Request body must be JSON with a string `subject` field\"}", rec.Body.String())
	}
}

func TestAPISubmittingACodeStoresASetupTokenRecord(t *testing.T) {
	h := newAPIHarness(true)
	flowID := jsonOf(t, h.call(t, "POST", "/claude-auth/api/start", map[string]any{"subject": "user-2"}))["flowId"].(string)
	rec := h.do(t, req{method: "POST", path: "/claude-auth/" + flowID + "/submit", body: url.Values{"code": {" good-code "}}.Encode(), contentType: "application/x-www-form-urlencoded"})
	require.Equal(t, 200, rec.Code)
	assert.Equal(t, "text/html; charset=utf-8", rec.Header().Get("Content-Type"))
	assert.Contains(t, rec.Body.String(), "Your Claude account is now linked.")
	got := h.get("user-2", KindSetupToken)
	require.NotNil(t, got)
	assert.Equal(t, KindSetupToken, got.Kind)
	assert.Equal(t, "resolved-for-good-code", got.Token)
	assert.Regexp(t, `^\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d\.\d{3}Z$`, got.CreatedAt)
}

func TestAPISubmitErrors(t *testing.T) {
	h := newAPIHarness(true)
	flowID := jsonOf(t, h.call(t, "POST", "/claude-auth/api/start", map[string]any{"subject": "u"}))["flowId"].(string)

	rec := h.do(t, req{method: "POST", path: "/claude-auth/" + flowID + "/submit", body: "code=bad-code"})
	assert.Equal(t, 200, rec.Code)
	assert.Contains(t, rec.Body.String(), "<h1>Linking failed</h1>\n<p>OAuth error: Invalid code</p>")
	assert.NotContains(t, rec.Body.String(), "usually means")

	rec = h.do(t, req{method: "POST", path: "/claude-auth/" + flowID + "/submit", body: "code=code-400"})
	assert.Contains(t, rec.Body.String(), "status code 400 This usually means the code expired, was already used, or came from an older link.")

	for _, c := range []struct{ path, body string }{
		{"/claude-auth/" + flowID + "/submit", "code=%20%20"},
		{"/claude-auth/" + flowID + "/submit", ""},
		{"/claude-auth/unknown/submit", "code=x"},
		{"/claude-auth/" + flowID + "/submit?mode=login", "code=x"}, // a setup-token flow is not a login flow
	} {
		rec = h.do(t, req{method: "POST", path: c.path, body: c.body})
		assert.Equal(t, 400, rec.Code, c)
		assert.Contains(t, rec.Body.String(), "This authorization link has expired, or no code was submitted.")
	}
	assert.Nil(t, h.get("u", KindSetupToken))
}

func TestAPISubmitRedirectsWhenTheConnectionsPageAsks(t *testing.T) {
	h := newAPIHarness(true)
	var providers []string
	h.api.CompletionRedirect = func(w http.ResponseWriter, _ *http.Request, provider string) string {
		providers = append(providers, provider)
		return "/connections?linked=" + provider
	}
	id := jsonOf(t, h.call(t, "POST", "/claude-auth/api/start", map[string]any{"subject": "u"}))["flowId"].(string)
	rec := h.do(t, req{method: "POST", path: "/claude-auth/" + id + "/submit", body: "code=c"})
	assert.Equal(t, 303, rec.Code)
	assert.Equal(t, "/connections?linked=claude", rec.Header().Get("Location"))

	id = jsonOf(t, h.call(t, "POST", "/claude-auth/api/start", map[string]any{"subject": "u", "mode": "login"}))["flowId"].(string)
	rec = h.do(t, req{method: "POST", path: "/claude-auth/" + id + "/submit?mode=login", body: "code=c"})
	assert.Equal(t, 303, rec.Code)
	assert.Equal(t, []string{"claude", "claude-remote"}, providers)
}

func TestAPIPage(t *testing.T) {
	h := newAPIHarness(true)
	pageURL := jsonOf(t, h.call(t, "POST", "/claude-auth/api/start", map[string]any{"subject": "u"}))["pageUrl"].(string)
	u, _ := url.Parse(pageURL)
	rec := h.do(t, req{method: "GET", path: u.RequestURI()})
	require.Equal(t, 200, rec.Code)
	assert.Contains(t, rec.Body.String(), `<a class="button" href="https://claude.ai/oauth/authorize?flow=flow-1" target="_blank" rel="noopener">`)
	assert.Contains(t, rec.Body.String(), `<form method="post" action="/claude-auth/flow-1/submit">`)

	loginURL := jsonOf(t, h.call(t, "POST", "/claude-auth/api/start", map[string]any{"subject": "u", "mode": "login"}))["pageUrl"].(string)
	assert.True(t, strings.HasSuffix(loginURL, "&mode=login"), loginURL)
	u, _ = url.Parse(loginURL)
	rec = h.do(t, req{method: "GET", path: u.RequestURI()})
	assert.Contains(t, rec.Body.String(), `action="/claude-auth/flow-1/submit?mode=login"`)
}

func TestAPIPageEscapesAndRefusesANonHTTPSLink(t *testing.T) {
	h := newAPIHarness(true)
	_ = h.call(t, "POST", "/claude-auth/api/start", map[string]any{"subject": "u"})
	rec := h.do(t, req{method: "GET", path: "/claude-auth/flow-1?u=" + url.QueryEscape(`https://x/"><script>'`)})
	assert.Contains(t, rec.Body.String(), `href="https://x/&quot;&gt;&lt;script&gt;&#39;"`)
	rec = h.do(t, req{method: "GET", path: "/claude-auth/flow-1?u=" + url.QueryEscape(`javascript:alert(1)`)})
	assert.NotContains(t, rec.Body.String(), "javascript")
	assert.Contains(t, rec.Body.String(), `href=""`)
}

func TestAPITokenAndWaitWithNoMode(t *testing.T) {
	h := newAPIHarness(true)
	h.put("user-3", Record{Kind: KindSetupToken, Token: "sk-ant-oat01-abc", CreatedAt: "2026-01-01T00:00:00Z"})
	rec := h.do(t, req{method: "GET", path: "/claude-auth/api/token?subject=user-3", auth: "Bearer " + bearer})
	assert.Equal(t, 200, rec.Code)
	assert.Equal(t, `{"token":"sk-ant-oat01-abc"}`, rec.Body.String())

	rec = h.call(t, "POST", "/claude-auth/api/wait", map[string]any{"subject": "user-3"})
	assert.Equal(t, `{"status":"complete","token":"sk-ant-oat01-abc"}`, rec.Body.String())

	rec = h.call(t, "POST", "/claude-auth/api/wait", map[string]any{"subject": "nobody", "timeoutMs": 5})
	assert.Equal(t, `{"status":"timeout"}`, rec.Body.String())

	rec = h.do(t, req{method: "GET", path: "/claude-auth/api/token?subject=nobody", auth: "Bearer " + bearer})
	assert.Equal(t, 404, rec.Code)
	assert.Empty(t, rec.Body.String())
	rec = h.do(t, req{method: "GET", path: "/claude-auth/api/token", auth: "Bearer " + bearer})
	assert.Equal(t, 400, rec.Code)
	assert.Equal(t, "{\"error\":\"Query parameter `subject` is required\"}", rec.Body.String())
}

// The Connections page's entry point (docs/adr/0046) must produce exactly
// what the bearer start route does for Remote Control.
func TestAPIStartPageFlowLogin(t *testing.T) {
	h := newAPIHarness(true)
	pageURL, err := h.api.StartPageFlow(context.Background(), "github:octocat", KindLogin)
	require.NoError(t, err)
	assert.Equal(t, []string{"github:octocat"}, h.login.startCalls())
	assert.Empty(t, h.setup.startCalls())
	u, _ := url.Parse(pageURL)
	assert.Equal(t, "login", u.Query().Get("mode"))

	_, err = newAPIHarness(false).api.StartPageFlow(context.Background(), "x", KindLogin)
	assert.EqualError(t, err, `claude-auth mode "login" is not configured on this gateway`)
}

func TestAPILoginMode(t *testing.T) {
	h := newAPIHarness(true)
	rec := h.call(t, "POST", "/claude-auth/api/start", map[string]any{"subject": "user-login-2", "mode": "login"})
	require.Equal(t, 200, rec.Code)
	assert.Equal(t, []string{"user-login-2"}, h.login.startCalls())
	assert.Empty(t, h.setup.startCalls())
	body := jsonOf(t, rec)
	assert.Contains(t, body["pageUrl"], "mode=login")

	rec = h.do(t, req{method: "POST", path: "/claude-auth/" + body["flowId"].(string) + "/submit?mode=login", body: "code=login-code"})
	assert.Equal(t, 200, rec.Code)
	assert.Contains(t, rec.Body.String(), "Your Claude account is now linked (full login).")
	got := h.get("user-login-2", KindLogin)
	require.NotNil(t, got)
	assert.Equal(t, "resolved-for-login-code", got.CredentialsJSON)
	assert.Empty(t, got.Token)
	assert.Nil(t, h.get("user-login-2", KindSetupToken), "the setup-token record is untouched")

	h.put("user-login-3", Record{Kind: KindLogin, CredentialsJSON: `{"accessToken":"abc"}`, CreatedAt: "2026-01-01T00:00:00Z"})
	rec = h.do(t, req{method: "GET", path: "/claude-auth/api/token?subject=user-login-3&mode=login", auth: "Bearer " + bearer})
	assert.Equal(t, `{"credentialsJson":"{\"accessToken\":\"abc\"}"}`, rec.Body.String())
	rec = h.call(t, "POST", "/claude-auth/api/wait", map[string]any{"subject": "user-login-3", "mode": "login"})
	assert.Equal(t, `{"status":"complete","credentialsJson":"{\"accessToken\":\"abc\"}"}`, rec.Body.String())
}

type stubRefresher struct {
	blob string
	err  error
}

func (s stubRefresher) EnsureFresh(context.Context, string) (string, error) { return s.blob, s.err }

// forcingRefresher records what each read asked for.
type forcingRefresher struct{ rejected []string }

func (f *forcingRefresher) EnsureFresh(context.Context, string) (string, error) {
	f.rejected = append(f.rejected, "")
	return `{"accessToken":"at"}`, nil
}

func (f *forcingRefresher) ForceFresh(_ context.Context, _, rejected string) (string, error) {
	f.rejected = append(f.rejected, rejected)
	return `{"accessToken":"at"}`, nil
}

func TestAPILoginReadsGoThroughTheRefresherAndFallBack(t *testing.T) {
	h := newAPIHarness(true)
	h.put("u", Record{Kind: KindLogin, CredentialsJSON: `{"old":1}`})
	h.api.o.Refresher = stubRefresher{blob: `{"fresh":1}`}
	rec := h.do(t, req{method: "GET", path: "/claude-auth/api/token?subject=u&mode=login", auth: "Bearer " + bearer})
	assert.Equal(t, `{"credentialsJson":"{\"fresh\":1}"}`, rec.Body.String())

	// A refresher fault can never turn an existing link into a 404.
	h.api.o.Refresher = stubRefresher{err: errors.New("boom")}
	rec = h.call(t, "POST", "/claude-auth/api/wait", map[string]any{"subject": "u", "mode": "login"})
	assert.Equal(t, `{"status":"complete","credentialsJson":"{\"old\":1}"}`, rec.Body.String())

	// Never on the setup-token path.
	h.put("u", Record{Kind: KindSetupToken, Token: "t"})
	h.api.o.Refresher = stubRefresher{blob: `{"fresh":1}`}
	rec = h.do(t, req{method: "GET", path: "/claude-auth/api/token?subject=u", auth: "Bearer " + bearer})
	assert.Equal(t, `{"token":"t"}`, rec.Body.String())
}

func TestAPIInvalidateWithModeLoginDeletesOnlyTheLoginRecord(t *testing.T) {
	h := newAPIHarness(true)
	keep := Record{Kind: KindSetupToken, Token: "sk-ant-oat01-keep", CreatedAt: "2026-01-01T00:00:00Z"}
	h.put("user-login-5", keep)
	h.put("user-login-5", Record{Kind: KindLogin, CredentialsJSON: `{"accessToken":"drop"}`})
	rec := h.call(t, "POST", "/claude-auth/api/invalidate", map[string]any{"subject": "user-login-5", "mode": "login"})
	assert.Equal(t, 200, rec.Code)
	assert.Equal(t, `{"status":"ok"}`, rec.Body.String())
	assert.Nil(t, h.get("user-login-5", KindLogin))
	assert.Equal(t, &keep, h.get("user-login-5", KindSetupToken))
}

func TestAPIRekey(t *testing.T) {
	t.Run("moves and reports it", func(t *testing.T) {
		// ADR 0031's whole point: this spares an existing user a login for a
		// credential the gateway already holds.
		h := newAPIHarness(true)
		r := Record{Kind: KindSetupToken, Token: "sk-ant-oat01-x", CreatedAt: "2026-01-01T00:00:00Z"}
		h.put("openwebui:42", r)
		rec := h.call(t, "POST", "/claude-auth/api/rekey", map[string]any{"from": "openwebui:42", "to": "github:alice"})
		assert.Equal(t, 200, rec.Code)
		assert.Equal(t, `{"status":"moved"}`, rec.Body.String())
		assert.Equal(t, &r, h.get("github:alice", KindSetupToken))
		assert.Nil(t, h.get("openwebui:42", KindSetupToken))
	})

	t.Run("routes mode=login to the login record", func(t *testing.T) {
		h := newAPIHarness(true)
		setup := Record{Kind: KindSetupToken, Token: "sk-ant-oat01-keep"}
		h.put("openwebui:43", setup)
		h.put("openwebui:43", Record{Kind: KindLogin, CredentialsJSON: "{}"})
		rec := h.call(t, "POST", "/claude-auth/api/rekey", map[string]any{"from": "openwebui:43", "to": "github:bob", "mode": "login"})
		assert.Equal(t, `{"status":"moved"}`, rec.Body.String())
		assert.NotNil(t, h.get("github:bob", KindLogin))
		assert.Equal(t, &setup, h.get("openwebui:43", KindSetupToken))
		assert.Nil(t, h.get("github:bob", KindSetupToken))
	})

	t.Run("reports not-found", func(t *testing.T) {
		rec := newAPIHarness(true).call(t, "POST", "/claude-auth/api/rekey", map[string]any{"from": "openwebui:nobody", "to": "github:alice"})
		assert.Equal(t, 200, rec.Code)
		assert.Equal(t, `{"status":"not-found"}`, rec.Body.String())
	})

	t.Run("400s on a missing or non-string subject", func(t *testing.T) {
		h := newAPIHarness(true)
		for _, body := range []map[string]any{{"from": "openwebui:42"}, {"to": "github:alice"}, {"from": "", "to": "github:alice"}, {"from": " ", "to": "x"}, {"from": 1, "to": 2}} {
			assert.Equal(t, 400, h.call(t, "POST", "/claude-auth/api/rekey", body).Code, body)
		}
	})

	t.Run("401s without the master bearer", func(t *testing.T) {
		h := newAPIHarness(true)
		h.put("openwebui:42", Record{Kind: KindSetupToken, Token: "x"})
		rec := h.do(t, req{method: "POST", path: "/claude-auth/api/rekey", body: `{"from":"openwebui:42","to":"github:attacker"}`})
		assert.Equal(t, 401, rec.Code)
		assert.Nil(t, h.get("github:attacker", KindSetupToken))
		assert.NotNil(t, h.get("openwebui:42", KindSetupToken))
	})
}

func TestAPILoginWithoutLoginFlowsIs501(t *testing.T) {
	h := newAPIHarness(false)
	rec := h.call(t, "POST", "/claude-auth/api/start", map[string]any{"subject": "user-x", "mode": "login"})
	assert.Equal(t, 501, rec.Code)
	assert.Equal(t, `{"error":"claude-auth mode \"login\" is not configured on this gateway"}`, rec.Body.String())
	assert.Empty(t, h.setup.startCalls())
	assert.Equal(t, 404, h.do(t, req{method: "GET", path: "/claude-auth/flow-1?mode=login"}).Code)
}

// A Remote Control run's login is held by the egress proxy, never the pod;
// the proxy reads a renewed copy with the run's grant from this route.
func TestAPICredentialGrant(t *testing.T) {
	mint := func(t *testing.T, h *apiHarness, subject string) string {
		rec := h.call(t, "POST", "/claude-auth/api/writeback-token", map[string]any{"subject": subject})
		require.Equal(t, 200, rec.Code)
		return jsonOf(t, rec)["token"].(string)
	}
	credential := func(h *apiHarness, token, body string) *httptest.ResponseRecorder {
		return h.do(t, req{method: "POST", path: "/claude-auth/api/credential", body: body, auth: "Bearer " + token, contentType: "application/json"})
	}

	t.Run("mints a grant whose url points at the credential route, in TS field order", func(t *testing.T) {
		h := newAPIHarness(true)
		rec := h.call(t, "POST", "/claude-auth/api/writeback-token", map[string]any{"subject": "user-wb-1"})
		assert.Equal(t, `{"token":"grant-1","url":"https://gateway.example.com/claude-auth/api/credential","ttlSeconds":3600,"secretName":"claude-writeback-grant-1"}`, rec.Body.String())
	})

	t.Run("caps and defaults the ttl", func(t *testing.T) {
		h := newAPIHarness(true)
		for in, want := range map[any]float64{99999: 21600, 120: 120, 0: 3600, -5: 3600, "60": 3600, 1.5: 1.5} {
			got := jsonOf(t, h.call(t, "POST", "/claude-auth/api/writeback-token", map[string]any{"subject": "s", "ttlSeconds": in}))
			assert.Equal(t, want, got["ttlSeconds"], in)
		}
	})

	t.Run("a store failure is a 502", func(t *testing.T) {
		h := newAPIHarness(true)
		h.store.createErr = errors.New("secrets is forbidden")
		rec := h.call(t, "POST", "/claude-auth/api/writeback-token", map[string]any{"subject": "s"})
		assert.Equal(t, 502, rec.Code)
		assert.Equal(t, `{"error":"secrets is forbidden"}`, rec.Body.String())
	})

	t.Run("refuses to mint without the master bearer", func(t *testing.T) {
		rec := newAPIHarness(true).do(t, req{method: "POST", path: "/claude-auth/api/writeback-token", body: `{"subject":"user-wb-2"}`})
		assert.Equal(t, 401, rec.Code)
	})

	t.Run("the master bearer is not a grant", func(t *testing.T) {
		assert.Equal(t, 401, credential(newAPIHarness(true), bearer, `{}`).Code)
	})

	t.Run("answers the grant's subject's login, refreshed through the refresher", func(t *testing.T) {
		h := newAPIHarness(true)
		h.put("user-wb-3", Record{Kind: KindLogin, CredentialsJSON: `{"claudeAiOauth":{"accessToken":"old"}}`})
		tok := mint(t, h, "user-wb-3")
		rec := credential(h, tok, `{}`)
		assert.Equal(t, 200, rec.Code)
		assert.Equal(t, `{"credentialsJson":"{\"claudeAiOauth\":{\"accessToken\":\"old\"}}"}`, rec.Body.String())
		h.api.o.Refresher = stubRefresher{blob: `{"fresh":1}`}
		assert.Equal(t, `{"credentialsJson":"{\"fresh\":1}"}`, credential(h, tok, `{}`).Body.String())
	})

	t.Run("never answers the refresh token, keeping every other field", func(t *testing.T) {
		h := newAPIHarness(true)
		h.put("user-wb-7", Record{Kind: KindLogin, CredentialsJSON: `{"claudeAiOauth":{"accessToken":"at","refreshToken":"sk-ant-ort-SECRET","expiresAt":4102444800000,"scopes":["user:inference"],"subscriptionType":"max"},"other":1}`})
		tok := mint(t, h, "user-wb-7")
		rec := credential(h, tok, `{}`)
		assert.Equal(t, 200, rec.Code)
		assert.Equal(t, `{"credentialsJson":"{\"claudeAiOauth\":{\"accessToken\":\"at\",\"expiresAt\":4102444800000,\"scopes\":[\"user:inference\"],\"subscriptionType\":\"max\"},\"other\":1}"}`, rec.Body.String())

		// A flat blob, and a freshly refreshed one, likewise.
		h.api.o.Refresher = stubRefresher{blob: `{"accessToken":"new","refreshToken":"sk-ant-ort-ROTATED","expiresAt":4102444800001}`}
		rec = credential(h, tok, `{}`)
		assert.NotContains(t, rec.Body.String(), "sk-ant-ort")
		assert.Equal(t, `{"credentialsJson":"{\"accessToken\":\"new\",\"expiresAt\":4102444800001}"}`, rec.Body.String())
	})

	t.Run("passes a refused access token on to the refresher", func(t *testing.T) {
		h := newAPIHarness(true)
		h.put("user-wb-10", Record{Kind: KindLogin, CredentialsJSON: `{"claudeAiOauth":{"accessToken":"at-old","refreshToken":"rt","expiresAt":4102444800000}}`})
		tok := mint(t, h, "user-wb-10")
		fr := &forcingRefresher{}
		h.api.o.Refresher = fr
		credential(h, tok, `{}`)
		credential(h, tok, `{"rejectedAccessToken":"at-old"}`)
		assert.Equal(t, []string{"", "at-old"}, fr.rejected)
	})

	t.Run("an expired login it could not renew is a 503, never a stale 200", func(t *testing.T) {
		h := newAPIHarness(true)
		expired := `{"claudeAiOauth":{"accessToken":"sk-ant-oat-EXPIRED","refreshToken":"rt","expiresAt":1000}}`
		h.put("user-wb-8", Record{Kind: KindLogin, CredentialsJSON: expired})
		tok := mint(t, h, "user-wb-8")
		// No refresher (GATEWAY_CLAUDE_CREDENTIAL_REFRESH=false), and one
		// that fails: both fall back to the stored, expired blob.
		rec := credential(h, tok, `{}`)
		assert.Equal(t, 503, rec.Code)
		assert.NotContains(t, rec.Body.String(), "sk-ant")
		h.api.o.Refresher = stubRefresher{blob: ""}
		assert.Equal(t, 503, credential(h, tok, `{}`).Code)
		// A login with no stated expiry is served as it is.
		h.put("user-wb-9", Record{Kind: KindLogin, CredentialsJSON: `{"claudeAiOauth":{"accessToken":"at"}}`})
		assert.Equal(t, 200, credential(h, mint(t, h, "user-wb-9"), `{}`).Code)
	})

	t.Run("takes the subject from the grant, never from the body", func(t *testing.T) {
		h := newAPIHarness(true)
		h.put("victim", Record{Kind: KindLogin, CredentialsJSON: `{"claudeAiOauth":"victim-blob"}`})
		h.put("user-wb-4", Record{Kind: KindLogin, CredentialsJSON: `{"claudeAiOauth":"own-blob"}`})
		rec := credential(h, mint(t, h, "user-wb-4"), `{"subject":"victim"}`)
		assert.Equal(t, `{"credentialsJson":"{\"claudeAiOauth\":\"own-blob\"}"}`, rec.Body.String())
	})

	t.Run("401s an unknown or missing grant; 404s a subject with no login", func(t *testing.T) {
		h := newAPIHarness(true)
		assert.Equal(t, 401, credential(h, "not-a-real-grant", `{}`).Code)
		assert.Equal(t, 401, h.do(t, req{method: "POST", path: "/claude-auth/api/credential", body: `{}`}).Code)
		h.put("user-wb-5", Record{Kind: KindSetupToken, Token: "sk-ant-oat01-setup"})
		rec := credential(h, mint(t, h, "user-wb-5"), `{}`)
		assert.Equal(t, 404, rec.Code)
		assert.NotContains(t, rec.Body.String(), "sk-ant")
	})

	t.Run("the legacy write route is gone unless accepted", func(t *testing.T) {
		h := newAPIHarness(true)
		h.put("user-wb-6", Record{Kind: KindLogin, CredentialsJSON: `{"claudeAiOauth":{"accessToken":"keep"}}`})
		tok := mint(t, h, "user-wb-6")
		rec := h.do(t, req{method: "POST", path: "/claude-auth/api/refresh", body: `{"credentialsJson":"{}"}`, auth: "Bearer " + tok, contentType: "application/json"})
		assert.Equal(t, 401, rec.Code)
		assert.Equal(t, `{"claudeAiOauth":{"accessToken":"keep"}}`, h.get("user-wb-6", KindLogin).CredentialsJSON)
	})

	t.Run("a write-back POSTed to /credential is refused, not answered as a read, unless accepted", func(t *testing.T) {
		h := newAPIHarness(true)
		h.put("user-wb-7", Record{Kind: KindLogin, CredentialsJSON: `{"claudeAiOauth":{"accessToken":"keep"}}`})
		rec := credential(h, mint(t, h, "user-wb-7"), `{"credentialsJson":"{\"claudeAiOauth\":{\"accessToken\":\"new\"}}"}`)
		assert.Equal(t, 410, rec.Code)
		assert.NotContains(t, rec.Body.String(), "keep")
		assert.Equal(t, `{"claudeAiOauth":{"accessToken":"keep"}}`, h.get("user-wb-7", KindLogin).CredentialsJSON)
	})
}

// Runs launched before the upgrade still POST their in-pod refreshed login
// to /claude-auth/api/refresh, the URL in their grant, while
// AcceptLegacyRefresh is on.
func TestAPILegacyRefresh(t *testing.T) {
	harness := func() *apiHarness {
		h := newAPIHarness(true)
		h.api.o.AcceptLegacyRefresh = true
		return h
	}
	mint := func(t *testing.T, h *apiHarness, subject string) string {
		rec := h.call(t, "POST", "/claude-auth/api/writeback-token", map[string]any{"subject": subject})
		require.Equal(t, 200, rec.Code)
		return jsonOf(t, rec)["token"].(string)
	}
	refresh := func(h *apiHarness, token, body string) *httptest.ResponseRecorder {
		return h.do(t, req{method: "POST", path: "/claude-auth/api/refresh", body: body, auth: "Bearer " + token, contentType: "application/json"})
	}

	t.Run("stores the refreshed blob against the grant's subject", func(t *testing.T) {
		h := harness()
		h.put("user-lr-1", Record{Kind: KindLogin, CredentialsJSON: `{"claudeAiOauth":{"accessToken":"old"}}`})
		refreshed := `{"claudeAiOauth":{"accessToken":"new","refreshToken":"rotated"}}`
		b, _ := json.Marshal(map[string]string{"credentialsJson": refreshed})
		rec := refresh(h, mint(t, h, "user-lr-1"), string(b))
		assert.Equal(t, 200, rec.Code)
		assert.Equal(t, `{"status":"ok"}`, rec.Body.String())
		assert.Equal(t, refreshed, h.get("user-lr-1", KindLogin).CredentialsJSON)
	})

	t.Run("takes the subject from the grant, never from the body", func(t *testing.T) {
		h := harness()
		h.put("victim", Record{Kind: KindLogin, CredentialsJSON: `{"claudeAiOauth":"victim-blob"}`})
		rec := refresh(h, mint(t, h, "user-lr-2"), `{"subject":"victim","credentialsJson":"{\"claudeAiOauth\":\"attacker-blob\"}"}`)
		assert.Equal(t, 200, rec.Code)
		assert.Equal(t, `{"claudeAiOauth":"victim-blob"}`, h.get("victim", KindLogin).CredentialsJSON)
		assert.Equal(t, `{"claudeAiOauth":"attacker-blob"}`, h.get("user-lr-2", KindLogin).CredentialsJSON)
	})

	t.Run("an older runtime's write-back to the /credential URL in its grant is stored too", func(t *testing.T) {
		h := harness()
		h.put("user-lr-5", Record{Kind: KindLogin, CredentialsJSON: `{"claudeAiOauth":{"accessToken":"old"}}`})
		refreshed := `{"claudeAiOauth":{"accessToken":"new","refreshToken":"rotated"}}`
		b, _ := json.Marshal(map[string]string{"credentialsJson": refreshed})
		rec := h.do(t, req{method: "POST", path: "/claude-auth/api/credential", body: string(b), auth: "Bearer " + mint(t, h, "user-lr-5"), contentType: "application/json"})
		assert.Equal(t, 200, rec.Code)
		assert.Equal(t, `{"status":"ok"}`, rec.Body.String())
		assert.Equal(t, refreshed, h.get("user-lr-5", KindLogin).CredentialsJSON)
	})

	t.Run("401s the master bearer and an unknown or missing grant", func(t *testing.T) {
		h := harness()
		assert.Equal(t, 401, refresh(h, bearer, `{"credentialsJson":"{}"}`).Code)
		assert.Equal(t, 401, refresh(h, "not-a-real-grant", `{"credentialsJson":"{}"}`).Code)
		assert.Equal(t, 401, h.do(t, req{method: "POST", path: "/claude-auth/api/refresh", body: `{"credentialsJson":"{}"}`}).Code)
	})

	t.Run("rejects a body that isn't a credentials file", func(t *testing.T) {
		h := harness()
		existing := `{"claudeAiOauth":{"accessToken":"keep-me"}}`
		h.put("user-lr-3", Record{Kind: KindLogin, CredentialsJSON: existing})
		tok := mint(t, h, "user-lr-3")
		for _, body := range []string{`{"credentialsJson":"{\"claudeAiOauth\": {\"accessTo"}`, `{"credentialsJson":"  "}`, `{"credentialsJson":5}`, `nope`} {
			assert.Equal(t, 400, refresh(h, tok, body).Code, body)
		}
		assert.Equal(t, existing, h.get("user-lr-3", KindLogin).CredentialsJSON)
	})

	t.Run("502 when the store silently drops the write", func(t *testing.T) {
		h := harness()
		tok := mint(t, h, "user-lr-4")
		h.store.dropSets = true
		rec := refresh(h, tok, `{"credentialsJson":"{\"claudeAiOauth\":{\"accessToken\":\"new\"}}"}`)
		assert.Equal(t, 502, rec.Code)
	})
}

func TestAPIBearerAndUnknownRoutes(t *testing.T) {
	h := newAPIHarness(true)
	assert.Equal(t, 401, h.do(t, req{method: "POST", path: "/claude-auth/api/start", body: `{"subject":"user-5"}`}).Code)
	assert.Equal(t, 401, h.do(t, req{method: "POST", path: "/claude-auth/api/start", body: `{"subject":"user-5"}`, auth: "Bearer wrong"}).Code)
	assert.Equal(t, 404, h.do(t, req{method: "GET", path: "/claude-auth/does-not-exist"}).Code)
	assert.Equal(t, 404, h.do(t, req{method: "GET", path: "/claude-auth/api/nope", auth: "Bearer " + bearer}).Code)
	assert.Equal(t, 404, h.do(t, req{method: "GET", path: "/claude-auth/api/start", auth: "Bearer " + bearer}).Code, "wrong method")
	// Not this API's shape at all.
	assert.False(t, h.api.Handle(httptest.NewRecorder(), httptest.NewRequest("GET", "/claude-auth/a/b/c", nil)))
}
