package idlink

import (
	"context"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const apiToken = "test-identity-link-token"

// fakeGithubFlows is a scripted GithubFlows that records its calls.
type fakeGithubFlows struct {
	mu       sync.Mutex
	calls    []string
	complete func(state, code string) (string, bool, error)
	token    *GithubToken
	login    string
	waited   time.Duration
	waitTok  *GithubToken
	pollStat PollStatus
}

func (f *fakeGithubFlows) record(c string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls = append(f.calls, c)
}

func (f *fakeGithubFlows) Start(context.Context, string) (DeviceFlowStart, error) {
	f.record("start")
	return DeviceFlowStart{VerificationURI: "https://github.com/login/device", UserCode: "ABCD-1234", DeviceCode: "dc-1", ExpiresInSeconds: 900, PollIntervalSeconds: 5}, nil
}

func (f *fakeGithubFlows) Poll(_ context.Context, subject, deviceCode string) (PollStatus, error) {
	f.record("poll:" + subject + ":" + deviceCode)
	return f.pollStat, nil
}

func (f *fakeGithubFlows) StartAuthCode(_ context.Context, subject string) (AuthCodeStart, error) {
	f.record("startAuthCode:" + subject)
	return AuthCodeStart{Flow: "authcode", AuthorizeURL: "https://github.com/login/oauth/authorize?client_id=client-1&state=xyz", ExpiresInSeconds: 600}, nil
}

func (f *fakeGithubFlows) CompleteAuthCode(_ context.Context, state, code string) (string, bool, error) {
	f.record("complete:" + state + ":" + code)
	if f.complete != nil {
		return f.complete(state, code)
	}
	return "user-1", true, nil
}

func (f *fakeGithubFlows) WaitForCompletion(_ context.Context, subject string, timeout time.Duration) (*GithubToken, error) {
	f.mu.Lock()
	f.waited = timeout
	f.mu.Unlock()
	f.record("wait:" + subject)
	return f.waitTok, nil
}

func (f *fakeGithubFlows) GetValidToken(context.Context, string) (*GithubToken, error) {
	f.record("token")
	return f.token, nil
}

func (f *fakeGithubFlows) GetLinkedLogin(context.Context, string) (string, error) {
	f.record("identity")
	return f.login, nil
}

func (f *fakeGithubFlows) called(prefix string) bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, c := range f.calls {
		if strings.HasPrefix(c, prefix) {
			return true
		}
	}
	return false
}

type fakeProviderFlows struct {
	name      string
	mu        sync.Mutex
	calls     []string
	completed bool
	token     string
	accountID string
	waitTok   string
}

func (f *fakeProviderFlows) record(c string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls = append(f.calls, c)
}
func (f *fakeProviderFlows) Provider() string { return f.name }
func (f *fakeProviderFlows) StartAuthCode(subject string) AuthCodeStart {
	f.record("start:" + subject)
	return AuthCodeStart{Flow: "authcode", AuthorizeURL: "https://auth.atlassian.com/authorize?x=1", ExpiresInSeconds: 600}
}
func (f *fakeProviderFlows) CompleteAuthCode(_ context.Context, state, code string) (string, bool, error) {
	f.record("complete:" + state + ":" + code)
	return "openwebui:42", f.completed, nil
}
func (f *fakeProviderFlows) GetValidToken(context.Context, string) (string, error) {
	return f.token, nil
}
func (f *fakeProviderFlows) WaitForCompletion(context.Context, string, time.Duration) (string, error) {
	return f.waitTok, nil
}
func (f *fakeProviderFlows) GetLinkedAccountID(context.Context, string) (string, error) {
	return f.accountID, nil
}
func (f *fakeProviderFlows) called(prefix string) bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, c := range f.calls {
		if strings.HasPrefix(c, prefix) {
			return true
		}
	}
	return false
}

func newGithubFake() *fakeGithubFlows {
	return &fakeGithubFlows{
		token:    &GithubToken{Token: "gho_abc", GithubLogin: "octocat"},
		login:    "octocat",
		waitTok:  &GithubToken{Token: "gho_abc", GithubLogin: "octocat"},
		pollStat: PollComplete,
	}
}

func newAtlassianFake() *fakeProviderFlows {
	return &fakeProviderFlows{name: "atlassian", completed: true, token: "atl-token", accountID: "acc-123", waitTok: "atl-token"}
}

type apiCase struct {
	method, path, body string
	auth               string
}

func do(t *testing.T, h http.Handler, c apiCase) *httptest.ResponseRecorder {
	t.Helper()
	var body io.Reader
	if c.body != "" {
		body = strings.NewReader(c.body)
	}
	req := httptest.NewRequest(c.method, c.path, body)
	if c.auth != "" {
		req.Header.Set("Authorization", c.auth)
	}
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	return rec
}

func authed(method, path, body string) apiCase {
	return apiCase{method: method, path: path, body: body, auth: "Bearer " + apiToken}
}

func TestAPIBearerGate(t *testing.T) {
	api := NewAPI(newGithubFake(), apiToken, nil)
	assert.Equal(t, 401, do(t, api, apiCase{method: "POST", path: "/identity-link/github/start", body: `{"subject":"user-1"}`}).Code)
	assert.Equal(t, 401, do(t, api, apiCase{method: "POST", path: "/identity-link/github/start", body: `{"subject":"user-1"}`, auth: "Bearer wrong-token"}).Code)
	assert.Equal(t, 401, do(t, api, apiCase{method: "POST", path: "/identity-link/github/start", body: `{"subject":"user-1"}`, auth: "bearer " + apiToken}).Code, "scheme is case-sensitive, as in the TS")
	assert.Equal(t, 401, do(t, api, apiCase{method: "GET", path: "/identity-link/github/identity?subject=u"}).Code, "identity is gated like every other internal route")
	// An empty configured token never matches, even an empty presented one.
	assert.Equal(t, 401, do(t, NewAPI(newGithubFake(), "", nil), apiCase{method: "GET", path: "/identity-link/github/token?subject=u", auth: "Bearer "}).Code)
	// Unknown action, authenticated: 404.
	assert.Equal(t, 404, do(t, api, authed("GET", "/identity-link/github/nope", "")).Code)
	// Not this API at all.
	rec := httptest.NewRecorder()
	assert.False(t, api.Handle(rec, httptest.NewRequest("GET", "/identity-link/github", nil)))
}

func TestAPIStartValidation(t *testing.T) {
	api := NewAPI(newGithubFake(), apiToken, nil)
	for name, c := range map[string]apiCase{
		"unsupported provider": authed("POST", "/identity-link/bitbucket/start", `{"subject":"user-1"}`),
		"missing subject":      authed("POST", "/identity-link/github/start", `{}`),
		"non-string subject":   authed("POST", "/identity-link/github/start", `{"subject":1}`),
		"malformed JSON":       authed("POST", "/identity-link/github/start", `not json`),
		"JSON array":           authed("POST", "/identity-link/github/start", `[{"subject":"x"}]`),
		"invalid flow":         authed("POST", "/identity-link/github/start", `{"subject":"user-1","flow":"magic"}`),
		"null flow":            authed("POST", "/identity-link/github/start", `{"subject":"user-1","flow":null}`),
	} {
		assert.Equal(t, 400, do(t, api, c).Code, name)
	}
	rec := do(t, api, authed("POST", "/identity-link/bitbucket/start", `{"subject":"user-1"}`))
	assert.JSONEq(t, `{"error":"Unsupported identity provider: bitbucket"}`, rec.Body.String())
}

func TestAPIStartsADeviceFlowLink(t *testing.T) {
	gh := newGithubFake()
	rec := do(t, NewAPI(gh, apiToken, nil), authed("POST", "/identity-link/github/start", `{"subject":"user-1"}`))
	require.Equal(t, 200, rec.Code)
	assert.Equal(t, "application/json", rec.Header().Get("Content-Type"))
	// Exact bytes: field order as JSON.stringify wrote it.
	assert.Equal(t, `{"flow":"device","verificationUri":"https://github.com/login/device","userCode":"ABCD-1234","deviceCode":"dc-1","expiresInSeconds":900,"pollIntervalSeconds":5}`, rec.Body.String())
}

func TestAPIStartsAnAuthcodeFlowLink(t *testing.T) {
	gh := newGithubFake()
	rec := do(t, NewAPI(gh, apiToken, nil), authed("POST", "/identity-link/github/start", `{"subject":"user-1","flow":"authcode"}`))
	require.Equal(t, 200, rec.Code)
	// & is not escaped to &, as JSON.stringify would not.
	assert.Equal(t, `{"flow":"authcode","authorizeUrl":"https://github.com/login/oauth/authorize?client_id=client-1&state=xyz","expiresInSeconds":600}`, rec.Body.String())
	assert.True(t, gh.called("startAuthCode:user-1"))
	assert.False(t, gh.called("start:"))
}

func TestAPIPoll(t *testing.T) {
	gh := newGithubFake()
	api := NewAPI(gh, apiToken, nil)
	rec := do(t, api, authed("POST", "/identity-link/github/poll", `{"subject":"user-1","deviceCode":"dc-1"}`))
	require.Equal(t, 200, rec.Code)
	assert.Equal(t, `{"status":"complete"}`, rec.Body.String())
	assert.True(t, gh.called("poll:user-1:dc-1"))
	assert.Equal(t, 400, do(t, api, authed("POST", "/identity-link/github/poll", `{"subject":"user-1"}`)).Code)
}

func TestAPIToken(t *testing.T) {
	gh := newGithubFake()
	api := NewAPI(gh, apiToken, nil)
	rec := do(t, api, authed("GET", "/identity-link/github/token?subject=user-1", ""))
	require.Equal(t, 200, rec.Code)
	assert.Equal(t, `{"token":"gho_abc","githubLogin":"octocat"}`, rec.Body.String())

	gh.token = nil
	assert.Equal(t, 404, do(t, api, authed("GET", "/identity-link/github/token?subject=user-1", "")).Code)
	assert.Equal(t, 400, do(t, api, authed("GET", "/identity-link/github/token", "")).Code)
}

func TestAPIIdentityAnswersWithoutConsultingTheToken(t *testing.T) {
	gh := newGithubFake()
	gh.token = nil // the token is dead...
	api := NewAPI(gh, apiToken, nil)
	rec := do(t, api, authed("GET", "/identity-link/github/identity?subject=user-1", ""))
	require.Equal(t, 200, rec.Code)
	// ...but the identity question is still answered, and no token leaks.
	assert.Equal(t, `{"githubLogin":"octocat"}`, rec.Body.String())
	assert.False(t, gh.called("token"))

	gh.login = ""
	assert.Equal(t, 404, do(t, api, authed("GET", "/identity-link/github/identity?subject=user-1", "")).Code)
	assert.Equal(t, 400, do(t, api, authed("GET", "/identity-link/github/identity", "")).Code)
}

func TestAPIWait(t *testing.T) {
	gh := newGithubFake()
	api := NewAPI(gh, apiToken, nil)
	rec := do(t, api, authed("POST", "/identity-link/github/wait", `{"subject":"user-1","timeoutMs":5000}`))
	require.Equal(t, 200, rec.Code)
	assert.Equal(t, `{"status":"complete","token":{"token":"gho_abc","githubLogin":"octocat"}}`, rec.Body.String())
	assert.Equal(t, 5*time.Second, gh.waited)

	gh.waitTok = nil
	rec = do(t, api, authed("POST", "/identity-link/github/wait", `{"subject":"user-1","timeoutMs":5}`))
	assert.Equal(t, `{"status":"timeout"}`, rec.Body.String())

	// Capped at the 10-minute ceiling.
	do(t, api, authed("POST", "/identity-link/github/wait", `{"subject":"user-1","timeoutMs":99999999}`))
	assert.Equal(t, 10*time.Minute, gh.waited)
	// Absent, zero or non-numeric: the ceiling.
	do(t, api, authed("POST", "/identity-link/github/wait", `{"subject":"user-1","timeoutMs":"5"}`))
	assert.Equal(t, 10*time.Minute, gh.waited)

	assert.Equal(t, 400, do(t, api, authed("POST", "/identity-link/github/wait", `{}`)).Code)
}

func TestAPICallback(t *testing.T) {
	gh := newGithubFake()
	api := NewAPI(gh, apiToken, nil)

	rec := do(t, api, apiCase{method: "GET", path: "/identity-link/github/callback?code=the-code&state=the-state"})
	assert.Equal(t, 200, rec.Code, "no bearer required")
	assert.Contains(t, rec.Header().Get("Content-Type"), "text/html")
	assert.Contains(t, rec.Body.String(), "GitHub account linked")
	assert.True(t, gh.called("complete:the-state:the-code"))

	gh = newGithubFake()
	api = NewAPI(gh, apiToken, nil)
	rec = do(t, api, apiCase{method: "GET", path: "/identity-link/github/callback?code=the-code"})
	assert.Equal(t, 400, rec.Code)
	assert.Contains(t, rec.Header().Get("Content-Type"), "text/html")

	rec = do(t, api, apiCase{method: "GET", path: "/identity-link/github/callback?error=access_denied&state=the-state"})
	assert.Equal(t, 200, rec.Code)
	assert.Contains(t, rec.Body.String(), "declined")

	assert.Equal(t, 400, do(t, api, apiCase{method: "GET", path: "/identity-link/github/callback?state=the-state"}).Code)
	assert.Equal(t, 400, do(t, api, apiCase{method: "GET", path: "/identity-link/bitbucket/callback?code=c&state=s"}).Code)
	assert.False(t, gh.called("complete"))

	gh.complete = func(string, string) (string, bool, error) { return "", false, nil }
	rec = do(t, api, apiCase{method: "GET", path: "/identity-link/github/callback?code=c&state=s"})
	assert.Equal(t, 400, rec.Code)
	assert.Contains(t, rec.Body.String(), "expired")
}

func TestAPICallbackEscapesTheProviderInThePage(t *testing.T) {
	// A provider name only reaches the page once it is registered, but the
	// page still escapes it.
	evil := &fakeProviderFlows{name: `x<script>`, completed: true}
	rec := do(t, NewAPI(newGithubFake(), apiToken, []ProviderFlows{evil}), apiCase{method: "GET", path: "/identity-link/x%3Cscript%3E/callback?code=c&state=s"})
	assert.NotContains(t, rec.Body.String(), "<script>")
}

func authcodeAPI() (*API, *fakeGithubFlows, *fakeProviderFlows) {
	gh, atl := newGithubFake(), newAtlassianFake()
	return NewAPI(gh, apiToken, []ProviderFlows{atl}), gh, atl
}

func TestAPIAuthcodeProvider(t *testing.T) {
	api, gh, atl := authcodeAPI()

	assert.Equal(t, 400, do(t, api, authed("POST", "/identity-link/notion/start", `{"subject":"s"}`)).Code, "still rejects an unconfigured provider")

	rec := do(t, api, authed("POST", "/identity-link/atlassian/start", `{"subject":"openwebui:42"}`))
	require.Equal(t, 200, rec.Code)
	// The flow discriminator a strict client requires.
	assert.Equal(t, `{"flow":"authcode","authorizeUrl":"https://auth.atlassian.com/authorize?x=1","expiresInSeconds":600}`, rec.Body.String())
	assert.True(t, atl.called("start:openwebui:42"))
	assert.False(t, gh.called("startAuthCode"))

	rec = do(t, api, authed("POST", "/identity-link/atlassian/start", `{"subject":"s","flow":"device"}`))
	assert.Equal(t, 400, rec.Code, "an explicit device request is refused, not reinterpreted")
	assert.JSONEq(t, `{"error":"atlassian supports the authcode flow only"}`, rec.Body.String())

	rec = do(t, api, authed("POST", "/identity-link/atlassian/poll", `{"subject":"s","deviceCode":"d"}`))
	assert.Equal(t, 400, rec.Code)
	assert.Contains(t, rec.Body.String(), "does not use the device flow")

	rec = do(t, api, authed("GET", "/identity-link/atlassian/token?subject=s", ""))
	assert.Equal(t, `{"token":"atl-token"}`, rec.Body.String())

	rec = do(t, api, authed("GET", "/identity-link/atlassian/identity?subject=s", ""))
	assert.Equal(t, `{"accountId":"acc-123"}`, rec.Body.String())
	atl.accountID = ""
	assert.Equal(t, 404, do(t, api, authed("GET", "/identity-link/atlassian/identity?subject=s", "")).Code)

	rec = do(t, api, authed("POST", "/identity-link/atlassian/wait", `{"subject":"s"}`))
	assert.Equal(t, `{"status":"complete","token":{"token":"atl-token"}}`, rec.Body.String())
	atl.waitTok = ""
	rec = do(t, api, authed("POST", "/identity-link/atlassian/wait", `{"subject":"s"}`))
	assert.Equal(t, `{"status":"timeout"}`, rec.Body.String())

	assert.Equal(t, 401, do(t, api, apiCase{method: "GET", path: "/identity-link/atlassian/token?subject=s"}).Code)
}

func TestAPIAuthcodeCallback(t *testing.T) {
	api, _, atl := authcodeAPI()
	rec := do(t, api, apiCase{method: "GET", path: "/identity-link/atlassian/callback?state=st&code=cd"})
	assert.Equal(t, 200, rec.Code)
	assert.True(t, atl.called("complete:st:cd"))
	assert.Contains(t, rec.Body.String(), "Atlassian account linked")
	assert.NotContains(t, rec.Body.String(), "GitHub")

	rec = do(t, api, apiCase{method: "GET", path: "/identity-link/atlassian/callback?state=st&error=access_denied"})
	assert.Equal(t, 200, rec.Code)
	assert.Contains(t, rec.Body.String(), "Atlassian link cancelled")
	assert.NotContains(t, rec.Body.String(), "GitHub")
}

func TestAPICallbackRedirectsBackToConnections(t *testing.T) {
	api, _, atl := authcodeAPI()
	var completionFor, cancelFor []string
	api.CompletionRedirect = func(_ http.ResponseWriter, _ *http.Request, p string) string {
		completionFor = append(completionFor, p)
		return "/connections?connected=atlassian"
	}
	rec := do(t, api, apiCase{method: "GET", path: "/identity-link/atlassian/callback?state=st&code=cd"})
	assert.Equal(t, 303, rec.Code)
	assert.Equal(t, "/connections?connected=atlassian", rec.Header().Get("Location"))
	assert.Equal(t, []string{"atlassian"}, completionFor)

	// Declined: the cancel redirect, never the completion one.
	completionFor = nil
	api.CancelRedirect = func(_ http.ResponseWriter, _ *http.Request, p string) string {
		cancelFor = append(cancelFor, p)
		return "/connections?cancelled=atlassian"
	}
	atl.calls = nil
	rec = do(t, api, apiCase{method: "GET", path: "/identity-link/atlassian/callback?state=st&error=access_denied"})
	assert.Equal(t, 303, rec.Code)
	assert.Equal(t, "/connections?cancelled=atlassian", rec.Header().Get("Location"))
	assert.Equal(t, []string{"atlassian"}, cancelFor)
	assert.Empty(t, completionFor)
	assert.False(t, atl.called("complete"))

	// A declined link the page didn't start keeps the cancelled page.
	api.CancelRedirect = func(http.ResponseWriter, *http.Request, string) string { return "" }
	rec = do(t, api, apiCase{method: "GET", path: "/identity-link/atlassian/callback?state=st&error=access_denied"})
	assert.Equal(t, 200, rec.Code)
	assert.Contains(t, rec.Body.String(), "link cancelled")

	// A link that failed to complete is never redirected.
	atl.completed = false
	rec = do(t, api, apiCase{method: "GET", path: "/identity-link/atlassian/callback?state=st&code=cd"})
	assert.Equal(t, 400, rec.Code)
	assert.Empty(t, completionFor)
}

// A refusal sent while the client is still writing its body, on a
// `connection: close` socket, makes the server's kernel answer the late body
// with an RST -- which can discard the 400 before the client reads it. So the
// body is read first.
func TestAPIReadsTheWholeBodyBeforeRefusingAnUnknownProvider(t *testing.T) {
	api, _, _ := authcodeAPI()
	srv := httptest.NewServer(api)
	defer srv.Close()
	for _, action := range []string{"start", "poll", "wait"} {
		body := `{"subject":"s"}`
		conn, err := net.Dial("tcp", srv.Listener.Addr().String())
		require.NoError(t, err)
		_, err = io.WriteString(conn, "POST /identity-link/notion/"+action+" HTTP/1.1\r\nhost: x\r\nauthorization: Bearer "+apiToken+
			"\r\ncontent-type: application/json\r\ncontent-length: "+strconv.Itoa(len(body))+"\r\nconnection: close\r\n\r\n")
		require.NoError(t, err)
		_ = conn.SetReadDeadline(time.Now().Add(100 * time.Millisecond))
		buf := make([]byte, 1)
		n, _ := conn.Read(buf)
		assert.Zero(t, n, "answered before the body arrived (%s)", action)
		_ = conn.SetReadDeadline(time.Now().Add(5 * time.Second))
		_, err = io.WriteString(conn, body)
		require.NoError(t, err)
		received, _ := io.ReadAll(conn)
		_ = conn.Close()
		assert.True(t, strings.HasPrefix(string(received), "HTTP/1.1 400 "), action)
		assert.Contains(t, string(received), "Unsupported identity provider: notion")
	}
}
