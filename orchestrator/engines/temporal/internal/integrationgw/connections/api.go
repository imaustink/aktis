package connections

import (
	"context"
	"crypto/rand"
	"crypto/subtle"
	"encoding/base64"
	"fmt"
	"io"
	"log"
	"math"
	"net/http"
	"regexp"
	"strings"
	"sync"
	"time"

	"github.com/aktisai/orchestrator/engines/temporal/internal/integrationgw/idlink"
)

// Browser state is two signed cookies, so the gateway stays stateless across
// replicas: cx_session (who is signed in) and, during a link, cx_return (so
// the provider's callback can bring the user back here instead of stranding
// them on a "you can close this tab" page). cx_login carries an OIDC sign-in
// in flight.
const (
	sessionCookie = "cx_session"
	loginCookie   = "cx_login"
	returnCookie  = "cx_return"
	loginTTL      = 10 * time.Minute
	// returnTTL matches the identity-link `state` lifetime: a link that
	// outlives it fails anyway.
	returnTTL = 10 * time.Minute
	// chainPurpose signs the cx_return cookie between two steps of a
	// one-click chain. A different purpose from a provider's return token, so
	// neither can stand in for the other.
	chainPurpose = "cx_chain"
	// MaxBodyBytes bounds a request body: these are tiny forms and one small
	// JSON body; anything large is not ours.
	MaxBodyBytes = 64 * 1024

	// The CSP has no `form-action`: Chrome applies it to the redirect a form
	// post answers with, and Connect's answer is a redirect to the provider.
	pageCSP = "default-src 'none'; style-src 'unsafe-inline'; frame-ancestors 'none'; base-uri 'none'"
)

var providerIDRe = regexp.MustCompile(`^[a-z0-9-]{1,40}$`)

// OIDCLogin is what the API needs of *OIDCLoginClient.
type OIDCLogin interface {
	Begin(ctx context.Context) (authorizeURL string, pending PendingLogin, err error)
	Complete(ctx context.Context, code string, pending PendingLogin) (LoginResult, error)
}

var _ OIDCLogin = (*OIDCLoginClient)(nil)

// chain is a one-click link in progress: what chat asked for, and what this
// chain already sent the user through.
type chain struct {
	need, attempted []string
}

func stringList(v any) ([]string, bool) {
	arr, ok := v.([]any)
	if !ok {
		return nil, false
	}
	out := make([]string, 0, len(arr))
	for _, x := range arr {
		s, ok := x.(string)
		if !ok {
			return nil, false
		}
		out = append(out, s)
	}
	return out, true
}

func readChain(payload map[string]any) *chain {
	if payload == nil {
		return nil
	}
	need, ok1 := stringList(payload["chainNeed"])
	attempted, ok2 := stringList(payload["attempted"])
	if !ok1 || !ok2 {
		return nil
	}
	return &chain{need: need, attempted: attempted}
}

// chainOrder is the order a chain links providers in. GitHub first, because
// Claude's credentials are filed under the principal a GitHub link
// establishes (docs/adr/0031). The redirect-based providers next. Claude and
// then Remote Control last: theirs are paste-the-code pages rather than a
// consent screen that bounces straight back, so they are where a user is
// most likely to stop.
func chainOrder(ids []string) []string {
	rank := func(id string) int {
		switch id {
		case "github":
			return 0
		case "claude":
			return 2
		case "claude-remote":
			return 3
		}
		return 1
	}
	out := append([]string(nil), ids...)
	// Stable insertion sort: the lists are a handful long.
	for i := 1; i < len(out); i++ {
		for j := i; j > 0 && rank(out[j]) < rank(out[j-1]); j-- {
			out[j], out[j-1] = out[j-1], out[j]
		}
	}
	return out
}

// APIOptions configures API.
type APIOptions struct {
	Providers []ConnectionProvider
	Directory PrincipalDirectory
	OIDC      OIDCLogin
	// CookieKey signs this page's cookies. Derived, not configured -- see
	// DeriveKey.
	CookieKey []byte
	// InternalToken is the bearer for the orchestrator-only principal route:
	// GATEWAY_IDENTITY_LINK_TOKEN.
	InternalToken string
	// PublicBaseURL decides the cookies' Secure flag.
	PublicBaseURL string
	SessionTTL    time.Duration
	Now           func() time.Time
	Logf          func(format string, args ...any)
}

// API is the Connections page (docs/adr/0046).
//
// Who you are comes from a real sign-in against the deployment's OIDC
// provider, not a capability URL, so the page can be bookmarked and opened
// cold. The verified email from that sign-in is mapped to the chat subject
// every credential is stored under through PrincipalDirectory.
//
// # Auth
//
// The handler applies all of its own auth; the server applies none, and must
// dispatch Handle FIRST (server.ts order: connections, identity-link
// callback, claude-auth page, claude-auth api, identity-link api), since it
// claims every /connections path:
//
//   - PUT /connections/api/principals requires
//     `Authorization: Bearer <GATEWAY_IDENTITY_LINK_TOKEN>`.
//   - GET /connections/login and /connections/callback are the OIDC sign-in
//     (the callback is bound to the signed cx_login cookie and its state).
//   - every other route requires the signed cx_session cookie; the
//     state-changing POSTs also require the session's CSRF token (on top of
//     SameSite=Lax).
//
// CompletionRedirect and CancelRedirect are for the identity-link and
// claude-auth APIs' fields of the same names.
type API struct {
	o         APIOptions
	providers map[string]ConnectionProvider
	order     []string
	secure    bool
}

// NewAPI builds the Connections API.
func NewAPI(o APIOptions) *API {
	if o.Now == nil {
		o.Now = time.Now
	}
	if o.Logf == nil {
		o.Logf = log.Printf
	}
	a := &API{o: o, providers: map[string]ConnectionProvider{}, secure: strings.HasPrefix(o.PublicBaseURL, "https://")}
	for _, p := range o.Providers {
		if _, dup := a.providers[p.ID]; !dup {
			a.order = append(a.order, p.ID)
		}
		a.providers[p.ID] = p
	}
	return a
}

// ServeHTTP implements http.Handler.
func (a *API) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if !a.Handle(w, r) {
		w.WriteHeader(http.StatusNotFound)
	}
}

// Handle handles any /connections route. It returns false when the path is
// not this API's.
func (a *API) Handle(w http.ResponseWriter, r *http.Request) bool {
	segments := idlink.PathSegments(r.URL.EscapedPath())
	if len(segments) == 0 || segments[0] != "connections" {
		return false
	}
	seg := func(i int) string {
		if i < len(segments) {
			return segments[i]
		}
		return ""
	}
	if seg(1) == "api" {
		if r.Method == http.MethodPut && seg(2) == "principals" && len(segments) == 3 {
			a.handleRecordPrincipal(w, r)
		} else {
			w.WriteHeader(http.StatusNotFound)
		}
		return true
	}
	get, post := r.Method == http.MethodGet, r.Method == http.MethodPost
	switch {
	case get && len(segments) == 1:
		a.handlePage(w, r)
	case get && seg(1) == "link" && len(segments) == 2:
		a.handleLink(w, r)
	case get && seg(1) == "link" && seg(2) == "next" && len(segments) == 3:
		a.handleLinkNext(w, r)
	case get && seg(1) == "login" && len(segments) == 2:
		a.handleLogin(w, r)
	case get && seg(1) == "callback" && len(segments) == 2:
		a.handleCallback(w, r)
	case post && seg(1) == "logout" && len(segments) == 2:
		a.handleLogout(w, r)
	case post && len(segments) == 3 && seg(2) == "connect":
		a.handleConnect(w, r, seg(1))
	case post && len(segments) == 3 && seg(2) == "disconnect":
		a.handleDisconnect(w, r, seg(1))
	default:
		w.WriteHeader(http.StatusNotFound)
	}
	return true
}

func (a *API) fail(w http.ResponseWriter, what string, err error) {
	// The TS server answered an uncaught handler error with a bare 500.
	a.o.Logf("connections: %s failed: %v", what, err)
	w.WriteHeader(http.StatusInternalServerError)
}

// CompletionRedirect is where a provider's OAuth callback should send the
// browser once a link completes, if this page started that link -- otherwise
// "", and the caller shows its own result page as before (a link started
// from a chat prompt has no page to come back to).
//
// It consumes the return cookie, so a later link started from chat is not
// redirected here by a stale one.
func (a *API) CompletionRedirect(w http.ResponseWriter, r *http.Request, provider string) string {
	payload := a.takeReturn(w, r, provider)
	if payload == nil {
		return ""
	}
	// Mid-way through a one-click chain: on to the next provider, carrying
	// the chain forward in a fresh signed cookie rather than in the URL.
	if c := readChain(payload); c != nil {
		token := SignToken(map[string]any{"chainNeed": c.need, "attempted": c.attempted}, chainPurpose, a.o.CookieKey, a.o.Now().Add(returnTTL))
		a.setCookie(w, returnCookie, token, "/", returnTTL)
		return "/connections/link/next"
	}
	params := []idlink.Param{{Key: "connected", Value: provider}}
	if need, _ := payload["need"].(string); need != "" {
		params = append(params, idlink.Param{Key: "need", Value: need})
	}
	return "/connections?" + idlink.FormBody(params...)
}

// CancelRedirect is where a provider's callback should send the browser
// when the user DECLINED a link this page started: back to the page, which
// still highlights what chat needs. A one-click chain stops here -- the user
// said no, so moving on to the next provider's consent would be the wrong
// answer. Whatever the chain already connected stays connected.
func (a *API) CancelRedirect(w http.ResponseWriter, r *http.Request, provider string) string {
	payload := a.takeReturn(w, r, provider)
	if payload == nil {
		return ""
	}
	need := ""
	if c := readChain(payload); c != nil {
		need = strings.Join(c.need, ",")
	} else if s, ok := payload["need"].(string); ok {
		need = s
	}
	params := []idlink.Param{{Key: "cancelled", Value: provider}}
	if need != "" {
		params = append(params, idlink.Param{Key: "need", Value: need})
	}
	return "/connections?" + idlink.FormBody(params...)
}

// takeReturn consumes the return cookie; its payload only if it was issued
// for provider.
func (a *API) takeReturn(w http.ResponseWriter, r *http.Request, provider string) map[string]any {
	raw := ReadCookie(r, returnCookie)
	if raw == "" {
		return nil
	}
	a.setCookie(w, returnCookie, "", "/", 0)
	payload := VerifyToken(raw, returnCookie, a.o.CookieKey, a.o.Now())
	if p, _ := payload["provider"].(string); payload == nil || p != provider {
		return nil
	}
	return payload
}

// ---- internal ---------------------------------------------------------

// handleRecordPrincipal records which chat subject an email belongs to.
// Called by agent-orchestrator after it verifies Open WebUI's signed per-user
// JWT, which carries both -- so this mapping is only ever as good as that
// signature, and never comes from the browser.
func (a *API) handleRecordPrincipal(w http.ResponseWriter, r *http.Request) {
	if !idlink.CheckBearer(r, a.o.InternalToken) {
		w.WriteHeader(http.StatusUnauthorized)
		return
	}
	raw, ok := readBody(w, r)
	if !ok {
		return
	}
	body := idlink.ParseJSONObject(raw)
	email, okE := idlink.StringField(body, "email")
	subject, okS := idlink.StringField(body, "subject")
	if !okE || !strings.Contains(email, "@") || !okS || subject == "" {
		idlink.WriteJSON(w, http.StatusBadRequest, idlink.ErrorBody{Error: "Body must be JSON with string `email` and `subject` fields"})
		return
	}
	if err := a.o.Directory.Record(r.Context(), email, subject); err != nil {
		a.fail(w, "record principal", err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

// ---- browser routes ----------------------------------------------------

// pathAndSearch is url.pathname + url.search.
func pathAndSearch(r *http.Request) string {
	if r.URL.RawQuery == "" {
		return r.URL.EscapedPath()
	}
	return r.URL.EscapedPath() + "?" + r.URL.RawQuery
}

func (a *API) toLogin(w http.ResponseWriter, next string) {
	redirect(w, "/connections/login?"+idlink.FormBody(idlink.Param{Key: "next", Value: next}), http.StatusFound)
}

func query(r *http.Request, key string) string {
	v, _ := idlink.SearchParam(r.URL.RawQuery, key)
	return v
}

func (a *API) handlePage(w http.ResponseWriter, r *http.Request) {
	session := a.session(r)
	if session == nil {
		a.toLogin(w, pathAndSearch(r))
		return
	}
	subject, err := a.o.Directory.Lookup(r.Context(), session.email)
	if err != nil {
		a.fail(w, "lookup", err)
		return
	}
	if subject == "" {
		a.sendUnknownSubject(w, r, session)
		return
	}
	rows := make([]ConnectionRow, len(a.order))
	var wg sync.WaitGroup
	for i, id := range a.order {
		wg.Add(1)
		go func(i int, p ConnectionProvider) {
			defer wg.Done()
			rows[i] = ConnectionRow{Provider: p, Status: a.statusOf(r.Context(), p, subject)}
		}(i, a.providers[id])
	}
	wg.Wait()
	a.sendPage(w, http.StatusOK, RenderConnectionsPage(PageModel{
		Email:  session.email,
		Rows:   rows,
		Needed: a.knownProviders(query(r, "need")),
		CSRF:   session.csrf,
		Flash:  a.flashFor(r),
	}))
}

func (a *API) flashFor(r *http.Request) *Flash {
	label := func(key string) string {
		if p, ok := a.providers[query(r, key)]; ok {
			return p.Label
		}
		return ""
	}
	if l := label("connected"); l != "" {
		return &Flash{"ok", l + " is connected."}
	}
	if l := label("disconnected"); l != "" {
		return &Flash{"ok", l + " is disconnected."}
	}
	if l := label("cancelled"); l != "" {
		return &Flash{"error", l + " wasn't connected, because the request was declined."}
	}
	if l := label("blocked"); l != "" {
		return &Flash{"error", l + " can't be connected yet. Connect GitHub first."}
	}
	if query(r, "error") != "" {
		return &Flash{"error", "Something went wrong. Please try again."}
	}
	return nil
}

// handleLink is GET /connections/link?need=a,b: the one link a chat prompt
// carries. It connects everything `need` names that isn't connected yet, one
// provider after another, without stopping on this page in between.
//
// Sign-in goes through the ordinary login with `next` pointing back here, so
// a user with a live IdP session never sees it. Then each step re-reads
// status, skips what is connected, and redirects straight to the next
// provider's own consent; its callback brings the browser back through
// /connections/link/next.
//
// A GET that starts a link is safe here because it can only ever act for the
// signed-in user's OWN subject, and the provider still asks that user for
// consent: a forged navigation can at worst show someone a consent screen for
// their own account. Nothing is disconnected, and the POST routes keep their
// CSRF token.
func (a *API) handleLink(w http.ResponseWriter, r *http.Request) {
	session := a.session(r)
	if session == nil {
		a.toLogin(w, pathAndSearch(r))
		return
	}
	subject, err := a.o.Directory.Lookup(r.Context(), session.email)
	if err != nil {
		a.fail(w, "lookup", err)
		return
	}
	if subject == "" {
		a.sendUnknownSubject(w, r, session)
		return
	}
	need := chainOrder(a.knownProviders(query(r, "need")))
	if len(need) == 0 {
		redirect(w, "/connections", http.StatusFound)
		return
	}
	a.advanceChain(w, r, subject, chain{need: need, attempted: []string{}})
}

// handleLinkNext is where a provider's callback lands mid-chain; see
// CompletionRedirect.
func (a *API) handleLinkNext(w http.ResponseWriter, r *http.Request) {
	session := a.session(r)
	if session == nil {
		a.toLogin(w, r.URL.EscapedPath())
		return
	}
	raw := ReadCookie(r, returnCookie)
	a.setCookie(w, returnCookie, "", "/", 0)
	var c *chain
	if raw != "" {
		c = readChain(VerifyToken(raw, chainPurpose, a.o.CookieKey, a.o.Now()))
	}
	subject, err := a.o.Directory.Lookup(r.Context(), session.email)
	if err != nil {
		a.fail(w, "lookup", err)
		return
	}
	if c == nil || subject == "" {
		redirect(w, "/connections", http.StatusFound)
		return
	}
	// Signed by us, but a provider can be configured away mid-chain.
	known := []string{}
	for _, id := range c.need {
		if _, ok := a.providers[id]; ok {
			known = append(known, id)
		}
	}
	a.advanceChain(w, r, subject, chain{need: known, attempted: c.attempted})
}

func contains(list []string, s string) bool {
	for _, x := range list {
		if x == s {
			return true
		}
	}
	return false
}

// advanceChain is one step of a chain: re-read every needed provider's
// status, then either finish, stop on the page, or send the browser to the
// next provider.
//
// A provider is tried at most once per chain. If one this chain already sent
// the user through still isn't connected -- its link reported success but
// nothing persisted -- the chain stops on the page rather than offering it
// again, which would otherwise loop forever.
func (a *API) advanceChain(w http.ResponseWriter, r *http.Request, subject string, c chain) {
	ctx := r.Context()
	var missing []string
	for _, id := range c.need {
		if a.statusOf(ctx, a.providers[id], subject).State != StateConnected {
			missing = append(missing, id)
		}
	}
	if len(missing) == 0 {
		a.sendPage(w, http.StatusOK, RenderMessagePage("You're all set", "Everything your chat needed is connected. Go back to your chat to carry on.",
			&PageAction{Href: "/connections", Label: "Manage your connections"}))
		return
	}
	missingList := strings.Join(missing, ",")
	stop := func(flash string) { redirect(w, withNeed("/connections?"+flash, missingList), http.StatusFound) }
	next := missing[0]
	if contains(c.attempted, next) {
		a.o.Logf("connections: %s still isn't connected after this chain linked it; stopping on the page", next)
		stop("error=connect")
		return
	}
	started, err := a.providers[next].Connect(ctx, subject)
	if err != nil {
		a.o.Logf("connections: connect %s failed: %v", next, err)
		stop("error=connect")
		return
	}
	if started.Blocked != "" {
		stop("blocked=" + encodeURIComponent(next))
		return
	}
	attempted := append(append([]string{}, c.attempted...), next)
	token := SignToken(map[string]any{"provider": next, "need": missingList, "chainNeed": c.need, "attempted": attempted},
		returnCookie, a.o.CookieKey, a.o.Now().Add(returnTTL))
	a.setCookie(w, returnCookie, token, "/", returnTTL)
	redirect(w, started.Redirect, http.StatusFound)
}

func (a *API) statusOf(ctx context.Context, p ConnectionProvider, subject string) ConnectionStatus {
	s, err := p.Status(ctx, subject)
	if err != nil {
		a.o.Logf("connections: status for %s failed: %v", p.ID, err)
		return ConnectionStatus{State: StateNotConnected}
	}
	return s
}

// knownProviders is the providers a `need` list names that this gateway can
// link, de-duplicated, in the order given.
func (a *API) knownProviders(need string) []string {
	out := []string{}
	seen := map[string]bool{}
	for _, id := range strings.Split(need, ",") {
		id = strings.TrimSpace(id)
		if _, ok := a.providers[id]; ok && !seen[id] {
			seen[id] = true
			out = append(out, id)
		}
	}
	return out
}

func (a *API) sendUnknownSubject(w http.ResponseWriter, r *http.Request, s *session) {
	a.sendPage(w, http.StatusOK, RenderMessagePage(
		"Send a chat message first",
		fmt.Sprintf("You're signed in as %s, but we haven't seen that account in chat yet. Send any message in chat, then reload this page.", s.email),
		&PageAction{Href: pathAndSearch(r), Label: "Reload"},
	))
}

func (a *API) handleLogin(w http.ResponseWriter, r *http.Request) {
	authorizeURL, pending, err := a.o.OIDC.Begin(r.Context())
	if err != nil {
		a.o.Logf("connections: OIDC login could not start: %v", err)
		a.sendPage(w, http.StatusBadGateway, RenderMessagePage("Sign-in is unavailable", "We couldn't reach the sign-in provider. Please try again shortly.", nil))
		return
	}
	next := safeNext(query(r, "next"))
	token := SignToken(map[string]any{"state": pending.State, "nonce": pending.Nonce, "codeVerifier": pending.CodeVerifier, "next": next},
		loginCookie, a.o.CookieKey, a.o.Now().Add(loginTTL))
	a.setCookie(w, loginCookie, token, "/connections", loginTTL)
	redirect(w, authorizeURL, http.StatusFound)
}

func (a *API) handleCallback(w http.ResponseWriter, r *http.Request) {
	raw := ReadCookie(r, loginCookie)
	a.setCookie(w, loginCookie, "", "/connections", 0)
	var login map[string]any
	if raw != "" {
		login = VerifyToken(raw, loginCookie, a.o.CookieKey, a.o.Now())
	}
	retry := &PageAction{Href: "/connections", Label: "Try again"}
	state, okState := login["state"].(string)
	nonce, okNonce := login["nonce"].(string)
	verifier, okVerifier := login["codeVerifier"].(string)
	gotState, hasState := idlink.SearchParam(r.URL.RawQuery, "state")
	code := query(r, "code")
	if login == nil || !okState || !okNonce || !okVerifier || !hasState || state != gotState || code == "" {
		a.sendPage(w, http.StatusBadRequest, RenderMessagePage("Sign-in expired", "That sign-in attempt expired or didn't match. Please sign in again.", retry))
		return
	}
	result, err := a.o.OIDC.Complete(r.Context(), code, PendingLogin{State: state, Nonce: nonce, CodeVerifier: verifier})
	if err != nil {
		a.fail(w, "OIDC callback", err)
		return
	}
	if !result.OK() {
		var message string
		switch result.Reason {
		case LoginEmailUnverified:
			message = "Your sign-in account's email address isn't verified. Verify it with your identity provider, then try again."
		case LoginNoEmail:
			message = "Your sign-in account has no email address, which this page needs to find your chat account."
		default:
			message = "Sign-in didn't complete. Please try again."
		}
		a.o.Logf("connections: OIDC login failed: %s", result.Reason)
		a.sendPage(w, http.StatusForbidden, RenderMessagePage("Couldn't sign you in", message, retry))
		return
	}
	csrf := make([]byte, 16)
	_, _ = rand.Read(csrf)
	token := SignToken(map[string]any{"email": result.Email, "csrf": base64.RawURLEncoding.EncodeToString(csrf)},
		sessionCookie, a.o.CookieKey, a.o.Now().Add(a.o.SessionTTL))
	a.setCookie(w, sessionCookie, token, "/connections", a.o.SessionTTL)
	next, _ := login["next"].(string)
	redirect(w, safeNext(next), http.StatusFound)
}

func csrfMatches(form string, s *session) bool {
	got, ok := idlink.SearchParam(form, "csrf")
	return ok && subtle.ConstantTimeCompare([]byte(got), []byte(s.csrf)) == 1
}

func (a *API) handleLogout(w http.ResponseWriter, r *http.Request) {
	form, ok := readBody(w, r)
	if !ok {
		return
	}
	s := a.session(r)
	if s != nil && !csrfMatches(string(form), s) {
		w.WriteHeader(http.StatusForbidden)
		return
	}
	a.setCookie(w, sessionCookie, "", "/connections", 0)
	a.sendPage(w, http.StatusOK, RenderMessagePage("Signed out", "You've signed out of Connections.", &PageAction{Href: "/connections", Label: "Sign in again"}))
}

func (a *API) handleConnect(w http.ResponseWriter, r *http.Request, id string) {
	c := a.authorizedForm(w, r, id)
	if c == nil {
		return
	}
	need, _ := idlink.SearchParam(c.form, "need")
	started, err := c.provider.Connect(r.Context(), c.subject)
	if err != nil {
		a.o.Logf("connections: connect %s failed: %v", id, err)
		redirect(w, withNeed("/connections?error=connect", need), http.StatusSeeOther)
		return
	}
	if started.Blocked != "" {
		redirect(w, withNeed("/connections?blocked="+encodeURIComponent(id), need), http.StatusSeeOther)
		return
	}
	token := SignToken(map[string]any{"provider": id, "need": need}, returnCookie, a.o.CookieKey, a.o.Now().Add(returnTTL))
	a.setCookie(w, returnCookie, token, "/", returnTTL)
	redirect(w, started.Redirect, http.StatusSeeOther)
}

func (a *API) handleDisconnect(w http.ResponseWriter, r *http.Request, id string) {
	c := a.authorizedForm(w, r, id)
	if c == nil {
		return
	}
	if err := c.provider.Disconnect(r.Context(), c.subject); err != nil {
		a.o.Logf("connections: disconnect %s failed: %v", id, err)
		redirect(w, "/connections?error=disconnect", http.StatusSeeOther)
		return
	}
	redirect(w, "/connections?disconnected="+encodeURIComponent(id), http.StatusSeeOther)
}

type formContext struct {
	provider ConnectionProvider
	subject  string
	form     string
}

// authorizedForm runs the checks every state-changing route shares: a
// signed-in session, a matching CSRF token (on top of the cookie's
// SameSite=Lax), a known provider, and a chat subject to act on. nil means
// it already answered.
func (a *API) authorizedForm(w http.ResponseWriter, r *http.Request, id string) *formContext {
	form, ok := readBody(w, r)
	if !ok {
		return nil
	}
	s := a.session(r)
	if s == nil {
		redirect(w, "/connections/login", http.StatusSeeOther)
		return nil
	}
	if !csrfMatches(string(form), s) {
		w.WriteHeader(http.StatusForbidden)
		return nil
	}
	p, known := a.providers[id]
	if !providerIDRe.MatchString(id) || !known {
		w.WriteHeader(http.StatusNotFound)
		return nil
	}
	subject, err := a.o.Directory.Lookup(r.Context(), s.email)
	if err != nil {
		a.fail(w, "lookup", err)
		return nil
	}
	if subject == "" {
		redirect(w, "/connections", http.StatusSeeOther)
		return nil
	}
	return &formContext{provider: p, subject: subject, form: string(form)}
}

type session struct {
	email, csrf string
}

func (a *API) session(r *http.Request) *session {
	raw := ReadCookie(r, sessionCookie)
	if raw == "" {
		return nil
	}
	payload := VerifyToken(raw, sessionCookie, a.o.CookieKey, a.o.Now())
	email, ok1 := payload["email"].(string)
	csrf, ok2 := payload["csrf"].(string)
	if payload == nil || !ok1 || !ok2 {
		return nil
	}
	return &session{email: email, csrf: csrf}
}

// setCookie appends one Set-Cookie header, in the TS's exact attribute
// order. A zero maxAge clears the cookie.
func (a *API) setCookie(w http.ResponseWriter, name, value, path string, maxAge time.Duration) {
	parts := []string{
		name + "=" + value,
		"Path=" + path,
		fmt.Sprintf("Max-Age=%d", int64(math.Floor(maxAge.Seconds()))),
		"HttpOnly",
		"SameSite=Lax",
	}
	if a.secure {
		parts = append(parts, "Secure")
	}
	w.Header().Add("Set-Cookie", strings.Join(parts, "; "))
}

func (a *API) sendPage(w http.ResponseWriter, status int, html string) {
	h := w.Header()
	h.Set("Content-Type", "text/html; charset=utf-8")
	h.Set("Cache-Control", "no-store")
	h.Set("Content-Security-Policy", pageCSP)
	h.Set("Referrer-Policy", "same-origin")
	w.WriteHeader(status)
	_, _ = io.WriteString(w, html)
}

// safeNext keeps only same-site paths under /connections: anything else is
// an open redirect.
func safeNext(next string) string {
	if next == "" || !strings.HasPrefix(next, "/connections") || strings.HasPrefix(next, "//") {
		return "/connections"
	}
	return next
}

func withNeed(path, need string) string {
	if need == "" {
		return path
	}
	return path + "&need=" + encodeURIComponent(need)
}

func redirect(w http.ResponseWriter, location string, status int) {
	w.Header().Set("Location", location)
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(status)
}

// readBody reads at most MaxBodyBytes; over that it answers 413 and reports
// false (the TS errored into a bare 500).
func readBody(w http.ResponseWriter, r *http.Request) ([]byte, bool) {
	if r.Body == nil {
		return nil, true
	}
	b, err := io.ReadAll(io.LimitReader(r.Body, MaxBodyBytes+1))
	if err != nil {
		w.WriteHeader(http.StatusBadRequest)
		return nil, false
	}
	if len(b) > MaxBodyBytes {
		w.WriteHeader(http.StatusRequestEntityTooLarge)
		return nil, false
	}
	return b, true
}

// ReadCookie is the first cookie named name, trimmed, undecoded; "" when
// absent or empty.
func ReadCookie(r *http.Request, name string) string {
	for _, header := range r.Header.Values("Cookie") {
		for _, part := range strings.Split(header, ";") {
			eq := strings.IndexByte(part, '=')
			if eq > 0 && strings.TrimSpace(part[:eq]) == name {
				return strings.TrimSpace(part[eq+1:])
			}
		}
	}
	return ""
}
