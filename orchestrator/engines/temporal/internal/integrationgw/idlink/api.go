package idlink

import (
	"context"
	"log"
	"math"
	"net/http"
	"strings"
	"time"
	"unicode/utf8"
)

// deviceFlowProvider is served by the GitHub linker; every other provider
// comes from the authcode linkers the API was constructed with
// (docs/adr/0040 needs Atlassian). An unknown :provider segment is still a
// 400 rather than a 404, since the route itself matched.
const deviceFlowProvider = "github"

// providerDisplayNames are human-facing provider names for the callback
// result pages. The :provider path segment is lowercase (the CR name, e.g.
// `atlassian`), which title-cases cleanly for every provider except github's
// brand capitalisation. Anything not listed falls back to title-casing the
// segment, so a newly registered provider still renders a reasonable name
// without a code change here.
var providerDisplayNames = map[string]string{"github": "GitHub"}

func providerDisplayName(provider string) string {
	if name, ok := providerDisplayNames[provider]; ok {
		return name
	}
	return UpperFirst(provider)
}

// UpperFirst is JS's s.charAt(0).toUpperCase() + s.slice(1).
func UpperFirst(s string) string {
	r, size := utf8.DecodeRuneInString(s)
	if size == 0 {
		return s
	}
	return strings.ToUpper(string(r)) + s[size:]
}

// MaxWait is the hard ceiling on /wait's timeoutMs, matching the authcode
// state TTL -- a caller can't hold this route open longer than a link attempt
// could possibly still be valid for.
const MaxWait = 10 * time.Minute

// WaitTimeout reads a body's timeoutMs: positive numbers are capped at max,
// anything else is max.
func WaitTimeout(body map[string]any, max time.Duration) time.Duration {
	if ms, ok := NumberField(body, "timeoutMs"); ok && ms > 0 {
		return time.Duration(math.Min(ms, float64(max.Milliseconds())) * float64(time.Millisecond))
	}
	return max
}

// escapeHTML is the TS identity-link page's escaper (&, <, >, ").
func escapeHTML(raw string) string {
	return strings.NewReplacer("&", "&amp;", "<", "&lt;", ">", "&gt;", `"`, "&quot;").Replace(raw)
}

func htmlPage(title, message string) string {
	title = escapeHTML(title)
	message = escapeHTML(message)
	return `<!doctype html>
<html>
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>` + title + `</title>
<style>
  body { font-family: system-ui, sans-serif; max-width: 32rem; margin: 4rem auto; padding: 0 1rem; color: #1a1a1a; }
  h1 { font-size: 1.25rem; }
</style>
</head>
<body>
<h1>` + title + `</h1>
<p>` + message + `</p>
</body>
</html>`
}

// GithubFlows is what the API needs of the GitHub linker (*GithubLinker).
type GithubFlows interface {
	Start(ctx context.Context, subject string) (DeviceFlowStart, error)
	Poll(ctx context.Context, subject, deviceCode string) (PollStatus, error)
	StartAuthCode(ctx context.Context, subject string) (AuthCodeStart, error)
	CompleteAuthCode(ctx context.Context, state, code string) (subject string, ok bool, err error)
	WaitForCompletion(ctx context.Context, subject string, timeout time.Duration) (*GithubToken, error)
	GetValidToken(ctx context.Context, subject string) (*GithubToken, error)
	GetLinkedLogin(ctx context.Context, subject string) (string, error)
}

// ProviderFlows is what the API needs of an authorization-code linker
// (*AuthCodeLinker).
type ProviderFlows interface {
	Provider() string
	StartAuthCode(subject string) AuthCodeStart
	CompleteAuthCode(ctx context.Context, state, code string) (subject string, ok bool, err error)
	GetValidToken(ctx context.Context, subject string) (string, error)
	WaitForCompletion(ctx context.Context, subject string, timeout time.Duration) (string, error)
	GetLinkedAccountID(ctx context.Context, subject string) (string, error)
}

var (
	_ GithubFlows   = (*GithubLinker)(nil)
	_ ProviderFlows = (*AuthCodeLinker)(nil)
)

// RedirectFunc answers where to send the browser after a callback, or "" to
// keep the result page. It may set cookies on w.
type RedirectFunc func(w http.ResponseWriter, r *http.Request, provider string) string

// API is the internal API (agent-orchestrator -> this gateway) for linking
// and using a chat user's own external identities, plus the browser-facing
// authorization-code callback.
//
// # Auth
//
// The handler applies all of its own auth; the server applies none:
//
//   - GET /identity-link/:provider/callback is UNAUTHENTICATED: it is hit by
//     the end user's browser via the provider's redirect, which cannot carry
//     the internal bearer. The signed `state` is its authorization.
//   - every other /identity-link/:provider/:action route requires
//     `Authorization: Bearer <GATEWAY_IDENTITY_LINK_TOKEN>` and 401s
//     without it -- a separate token from the orchestrator token, which flows
//     the opposite direction (gateway -> orchestrator).
//
// The server must dispatch HandleCallback BEFORE the claude-auth routes and
// Handle after them (server.ts order: connections, identity-link callback,
// claude-auth page, claude-auth api, identity-link api), since Handle claims
// every 3-segment /identity-link path and 401s it.
type API struct {
	linker   GithubFlows
	token    string
	authCode map[string]ProviderFlows

	// CompletionRedirect is set by the Connections page (docs/adr/0046):
	// where to send the browser once a link it started completes. nil, or
	// "" from it, keeps the result page.
	CompletionRedirect RedirectFunc
	// CancelRedirect is the same, for a link the user declined at the
	// provider.
	CancelRedirect RedirectFunc

	logf func(format string, args ...any)
}

// NewAPI builds the identity-link API. linker serves github; authCode are
// the authorization-code providers (empty in a deployment that links only
// GitHub). token is GATEWAY_IDENTITY_LINK_TOKEN.
func NewAPI(linker GithubFlows, token string, authCode []ProviderFlows) *API {
	m := make(map[string]ProviderFlows, len(authCode))
	for _, l := range authCode {
		m[l.Provider()] = l
	}
	return &API{linker: linker, token: token, authCode: m, logf: log.Printf}
}

func (a *API) supports(provider string) bool {
	_, ok := a.authCode[provider]
	return provider == deviceFlowProvider || ok
}

func (a *API) unsupported(w http.ResponseWriter, provider string) {
	WriteJSON(w, http.StatusBadRequest, ErrorBody{"Unsupported identity provider: " + provider})
}

func (a *API) fail(w http.ResponseWriter, what string, err error) {
	// The TS server answered an uncaught handler error with a bare 500.
	a.logf("[identity-link] %s failed: %v", what, err)
	w.WriteHeader(http.StatusInternalServerError)
}

// ServeHTTP implements http.Handler: the callback first, then the
// bearer-gated routes, 404 for anything else.
func (a *API) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if a.HandleCallback(w, r) || a.Handle(w, r) {
		return
	}
	w.WriteHeader(http.StatusNotFound)
}

// HandleCallback serves the unauthenticated
// GET /identity-link/:provider/callback redirect target for the OAuth
// authorization-code flow. It returns false if the path did not match.
func (a *API) HandleCallback(w http.ResponseWriter, r *http.Request) bool {
	segments := PathSegments(r.URL.EscapedPath())
	if r.Method != http.MethodGet || len(segments) != 3 || segments[0] != "identity-link" || segments[2] != "callback" {
		return false
	}
	provider := segments[1]
	if !a.supports(provider) {
		w.Header().Set("Content-Type", "text/plain")
		w.WriteHeader(http.StatusBadRequest)
		_, _ = w.Write([]byte("Unsupported identity provider: " + provider))
		return true
	}
	displayName := providerDisplayName(provider)
	malformed := htmlPage("Link request malformed", "This link is missing required information. Please try again from chat.")

	q := r.URL.Query()
	state := q.Get("state")
	if state == "" {
		WriteHTML(w, http.StatusBadRequest, malformed)
		return true
	}
	if q.Get("error") != "" {
		// The provider's denial redirect (e.g. the user clicked "Cancel").
		// This is a completed-but-declined flow, not really an error
		// condition, so 200.
		//
		// A link the Connections page started goes back to the page instead
		// -- and, mid-way through a one-click chain, stops the chain there
		// rather than moving on to the next provider (docs/adr/0046).
		if a.CancelRedirect != nil {
			if back := a.CancelRedirect(w, r, provider); back != "" {
				w.Header().Set("Location", back)
				w.WriteHeader(http.StatusSeeOther)
				return true
			}
		}
		WriteHTML(w, http.StatusOK, htmlPage(displayName+" link cancelled", "You declined the request. You can try again whenever you're ready."))
		return true
	}
	code := q.Get("code")
	if code == "" {
		WriteHTML(w, http.StatusBadRequest, malformed)
		return true
	}

	var ok bool
	var err error
	if l, isAuthCode := a.authCode[provider]; isAuthCode {
		_, ok, err = l.CompleteAuthCode(r.Context(), state, code)
	} else {
		_, ok, err = a.linker.CompleteAuthCode(r.Context(), state, code)
	}
	if err != nil {
		a.fail(w, "callback", err)
		return true
	}
	if !ok {
		WriteHTML(w, http.StatusBadRequest, htmlPage("Link expired", "This link may have expired or already been used -- please try again from chat."))
		return true
	}
	if a.CompletionRedirect != nil {
		if back := a.CompletionRedirect(w, r, provider); back != "" {
			w.Header().Set("Location", back)
			w.WriteHeader(http.StatusSeeOther)
			return true
		}
	}
	WriteHTML(w, http.StatusOK, htmlPage(displayName+" account linked", "You can close this tab and return to your chat."))
	return true
}

// Handle serves a request whose path is /identity-link/:provider/:action,
// bearer-gated. It returns false if the path did not match this API at all.
func (a *API) Handle(w http.ResponseWriter, r *http.Request) bool {
	segments := PathSegments(r.URL.EscapedPath())
	if len(segments) != 3 || segments[0] != "identity-link" {
		return false
	}
	provider, action := segments[1], segments[2]
	if !CheckBearer(r, a.token) {
		w.WriteHeader(http.StatusUnauthorized)
		return true
	}
	switch {
	case r.Method == http.MethodPost && action == "start":
		a.handleStart(w, r, provider)
	case r.Method == http.MethodPost && action == "poll":
		a.handlePoll(w, r, provider)
	case r.Method == http.MethodGet && action == "identity":
		a.handleIdentity(w, r, provider)
	case r.Method == http.MethodGet && action == "token":
		a.handleToken(w, r, provider)
	case r.Method == http.MethodPost && action == "wait":
		a.handleWait(w, r, provider)
	default:
		w.WriteHeader(http.StatusNotFound)
	}
	return true
}

// readJSON reads the whole body before any answer, even a refusal: replying
// first and closing a socket the client is still writing to makes the kernel
// send an RST, which can discard the reply before the client reads it.
func readJSON(r *http.Request) map[string]any {
	raw, tooLarge := ReadBody(r)
	if tooLarge {
		return nil
	}
	return ParseJSONObject(raw)
}

func (a *API) handleStart(w http.ResponseWriter, r *http.Request, provider string) {
	body := readJSON(r)
	if !a.supports(provider) {
		a.unsupported(w, provider)
		return
	}
	subject, ok := StringField(body, "subject")
	if body == nil || !ok {
		WriteJSON(w, http.StatusBadRequest, ErrorBody{"Request body must be JSON with a string `subject` field"})
		return
	}
	rawFlow, hasFlow := body["flow"]
	flow := "device"
	if hasFlow {
		s, isString := rawFlow.(string)
		if !isString || (s != "device" && s != "authcode") {
			WriteJSON(w, http.StatusBadRequest, ErrorBody{"`flow` must be \"device\" or \"authcode\" if present"})
			return
		}
		// This API-layer default ("device") is intentionally independent of
		// whatever default agent-orchestrator itself applies -- this API has
		// no opinion about caller context.
		flow = s
	}

	if l, isAuthCode := a.authCode[provider]; isAuthCode {
		// An authcode provider has exactly one flow, so an explicit `device`
		// request is a caller error rather than something to silently
		// reinterpret as the flow it happens to support.
		if hasFlow && flow == "device" {
			WriteJSON(w, http.StatusBadRequest, ErrorBody{provider + " supports the authcode flow only"})
			return
		}
		// Carries the `flow` discriminator, like the device branch below: a
		// strict client (the Temporal engine's Go client) rejects a start
		// response without it -- which once silently broke KB
		// account-linking on that engine.
		WriteJSON(w, http.StatusOK, l.StartAuthCode(subject))
		return
	}

	if flow == "authcode" {
		started, err := a.linker.StartAuthCode(r.Context(), subject)
		if err != nil {
			a.fail(w, "start", err)
			return
		}
		WriteJSON(w, http.StatusOK, started)
		return
	}
	started, err := a.linker.Start(r.Context(), subject)
	if err != nil {
		a.fail(w, "start", err)
		return
	}
	WriteJSON(w, http.StatusOK, struct {
		Flow string `json:"flow"`
		DeviceFlowStart
	}{"device", started})
}

func (a *API) handlePoll(w http.ResponseWriter, r *http.Request, provider string) {
	body := readJSON(r)
	if !a.supports(provider) {
		a.unsupported(w, provider)
		return
	}
	subject, ok1 := StringField(body, "subject")
	deviceCode, ok2 := StringField(body, "deviceCode")
	if body == nil || !ok1 || !ok2 {
		WriteJSON(w, http.StatusBadRequest, ErrorBody{"Request body must be JSON with string `subject` and `deviceCode` fields"})
		return
	}
	if _, isAuthCode := a.authCode[provider]; isAuthCode {
		// Polling is the device flow's mechanism. An authcode link completes
		// at the callback and is awaited through `wait`.
		WriteJSON(w, http.StatusBadRequest, ErrorBody{provider + " does not use the device flow; poll does not apply"})
		return
	}
	status, err := a.linker.Poll(r.Context(), subject, deviceCode)
	if err != nil {
		a.fail(w, "poll", err)
		return
	}
	WriteJSON(w, http.StatusOK, struct {
		Status PollStatus `json:"status"`
	}{status})
}

type waitTimeout struct {
	Status string `json:"status"`
}

// handleWait is the long-held route: it blocks (up to timeoutMs, capped at
// MaxWait) until a token lands for subject, letting agent-orchestrator hold a
// streaming chat turn open across the OAuth browser round-trip instead of
// requiring the caller to send a follow-up chat message.
func (a *API) handleWait(w http.ResponseWriter, r *http.Request, provider string) {
	body := readJSON(r)
	if !a.supports(provider) {
		a.unsupported(w, provider)
		return
	}
	subject, ok := StringField(body, "subject")
	if body == nil || !ok {
		WriteJSON(w, http.StatusBadRequest, ErrorBody{"Request body must be JSON with a string `subject` field"})
		return
	}
	timeout := WaitTimeout(body, MaxWait)

	if l, isAuthCode := a.authCode[provider]; isAuthCode {
		token, err := l.WaitForCompletion(r.Context(), subject, timeout)
		if err != nil {
			a.fail(w, "wait", err)
			return
		}
		if token == "" {
			WriteJSON(w, http.StatusOK, waitTimeout{"timeout"})
			return
		}
		WriteJSON(w, http.StatusOK, struct {
			Status string `json:"status"`
			Token  struct {
				Token string `json:"token"`
			} `json:"token"`
		}{Status: "complete", Token: struct {
			Token string `json:"token"`
		}{token}})
		return
	}

	token, err := a.linker.WaitForCompletion(r.Context(), subject, timeout)
	if err != nil {
		a.fail(w, "wait", err)
		return
	}
	if token == nil {
		WriteJSON(w, http.StatusOK, waitTimeout{"timeout"})
		return
	}
	WriteJSON(w, http.StatusOK, struct {
		Status string      `json:"status"`
		Token  GithubToken `json:"token"`
	}{"complete", *token})
}

// handleIdentity answers WHO a subject has linked, without requiring that
// link's access token to still be usable -- the login only, never a
// credential.
//
// Distinct from `token` because the questions are distinct (docs/adr/0031):
// the orchestrator resolves a caller's principal from the account they
// proved control of, and an access token that expired overnight does not
// unprove it.
//
// 404 means "nothing linked", the same shape `token` uses for it.
func (a *API) handleIdentity(w http.ResponseWriter, r *http.Request, provider string) {
	if !a.supports(provider) {
		a.unsupported(w, provider)
		return
	}
	subject := r.URL.Query().Get("subject")
	if subject == "" {
		WriteJSON(w, http.StatusBadRequest, ErrorBody{"Query parameter `subject` is required"})
		return
	}
	if l, isAuthCode := a.authCode[provider]; isAuthCode {
		// A non-GitHub provider has no login to report; its own account id is
		// the equivalent answer, and is provenance only -- nothing keys on it
		// (docs/adr/0029).
		accountID, err := l.GetLinkedAccountID(r.Context(), subject)
		if err != nil {
			a.fail(w, "identity", err)
			return
		}
		if accountID == "" {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		WriteJSON(w, http.StatusOK, struct {
			AccountID string `json:"accountId"`
		}{accountID})
		return
	}
	login, err := a.linker.GetLinkedLogin(r.Context(), subject)
	if err != nil {
		a.fail(w, "identity", err)
		return
	}
	if login == "" {
		w.WriteHeader(http.StatusNotFound)
		return
	}
	WriteJSON(w, http.StatusOK, struct {
		GithubLogin string `json:"githubLogin"`
	}{login})
}

func (a *API) handleToken(w http.ResponseWriter, r *http.Request, provider string) {
	if !a.supports(provider) {
		a.unsupported(w, provider)
		return
	}
	subject := r.URL.Query().Get("subject")
	if subject == "" {
		WriteJSON(w, http.StatusBadRequest, ErrorBody{"Query parameter `subject` is required"})
		return
	}
	if l, isAuthCode := a.authCode[provider]; isAuthCode {
		token, err := l.GetValidToken(r.Context(), subject)
		if err != nil {
			a.fail(w, "token", err)
			return
		}
		if token == "" {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		WriteJSON(w, http.StatusOK, struct {
			Token string `json:"token"`
		}{token})
		return
	}
	token, err := a.linker.GetValidToken(r.Context(), subject)
	if err != nil {
		a.fail(w, "token", err)
		return
	}
	if token == nil {
		w.WriteHeader(http.StatusNotFound)
		return
	}
	WriteJSON(w, http.StatusOK, token)
}
