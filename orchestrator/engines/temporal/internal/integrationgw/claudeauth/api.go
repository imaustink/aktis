package claudeauth

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"math"
	"net/http"
	"net/url"
	"regexp"
	"strings"
	"time"

	"github.com/aktisai/orchestrator/engines/temporal/internal/integrationgw/idlink"
)

// DefaultWritebackTTLSeconds is a write-back grant's lifetime when the caller
// doesn't ask for one. A grant only has to outlive the AgentRun it was minted
// for (the CLI refreshes at some unpredictable point during the turn), so the
// default matches the generous end of a long coding run rather than a chat
// turn.
const DefaultWritebackTTLSeconds = 60 * 60

// MaxWritebackTTLSeconds caps a requested grant lifetime -- a grant that
// outlives its run is just a spare key lying around.
const MaxWritebackTTLSeconds = 6 * 60 * 60

var (
	pagePath   = regexp.MustCompile(`^/claude-auth/([^/]+)$`)
	submitPath = regexp.MustCompile(`^/claude-auth/([^/]+)/submit$`)
	status400  = regexp.MustCompile(`status code 400`)
)

// mode is the request-level selector -- "setup-token" everywhere it's read
// unless it is exactly "login", so every caller that never mentions `mode`
// gets the original behaviour.
func normalizeMode(raw any) Kind {
	if s, ok := raw.(string); ok && s == "login" {
		return KindLogin
	}
	return KindSetupToken
}

// FreshBlobSource is the read-path refresher (*Refresher).
type FreshBlobSource interface {
	EnsureFresh(ctx context.Context, subject string) (string, error)
}

// forcedBlobSource is a FreshBlobSource that can also refresh a login whose
// access token was refused before it is due (*Refresher).
type forcedBlobSource interface {
	ForceFresh(ctx context.Context, subject, rejected string) (string, error)
}

// APIOptions configures API.
type APIOptions struct {
	// SetupToken serves the default mode. Required.
	SetupToken Flows
	// Login serves mode=login (full login, for Remote Control -- docs/adr/0027
	// follow-up). Optional: mode=login is a hard 501 wherever this is nil,
	// never a silent fallback to setup-token.
	Login Flows
	Store Store
	// BearerToken is GATEWAY_IDENTITY_LINK_TOKEN.
	BearerToken string
	// PublicBaseURL is the gateway's public origin (GATEWAY_PUBLIC_URL).
	PublicBaseURL string
	// Refresher refreshes a stored `login` credential at or near expiry
	// before it is handed out. Optional: nil serves the stored blob verbatim.
	Refresher FreshBlobSource
	// AcceptLegacyRefresh keeps POST /claude-auth/api/refresh for one
	// release (GATEWAY_CLAUDE_ACCEPT_LEGACY_REFRESH): Remote Control runs
	// launched before the egress proxy held their login still refresh it
	// in-pod and write the rotated file back there, with the grant they were
	// given. Turn it off once those runs have finished.
	AcceptLegacyRefresh bool
	Now                 func() time.Time
	Logf                func(format string, args ...any)
}

// API is the two-layer HTTP API for the per-user Claude Code OAuth flows
// (docs/adr/0027).
//
// # Auth
//
// The handler applies all of its own auth; the server applies none:
//
//   - HandlePage (GET /claude-auth/:flowId, POST /claude-auth/:flowId/submit)
//     is browser-facing and capability-gated by the server-generated flowId
//     -- no bearer token, the URL itself is the authorization. The server
//     must dispatch it BEFORE Handle.
//   - Handle (/claude-auth/api/:action) requires
//     `Authorization: Bearer <GATEWAY_IDENTITY_LINK_TOKEN>` and 401s
//     without it, EXCEPT POST /claude-auth/api/credential, which
//     authenticates with the narrow, expiring grant minted for one AgentRun's
//     subject (read by the egress proxy, never by the pod) and 401s on a bad
//     one. The master bearer could read and mint credentials for every
//     subject and therefore never enters a run's environment.
//
// server.ts order: connections, identity-link callback, HandlePage, Handle,
// identity-link API.
type API struct {
	o APIOptions

	// CompletionRedirect is set by the Connections page (docs/adr/0046):
	// where to send the browser once a link it started completes, instead of
	// the "return to your chat" result page. Called with provider "claude"
	// (setup-token) or "claude-remote" (login); nil, or "", keeps that page.
	CompletionRedirect idlink.RedirectFunc
}

// NewAPI builds the claude-auth API.
func NewAPI(o APIOptions) *API {
	if o.Now == nil {
		o.Now = time.Now
	}
	if o.Logf == nil {
		o.Logf = log.Printf
	}
	return &API{o: o}
}

// flowsFor picks the flows engine for mode, or nil if that mode isn't wired
// up.
func (a *API) flowsFor(mode Kind) Flows {
	if mode == KindLogin {
		return a.o.Login
	}
	return a.o.SetupToken
}

// freshLoginBlob is the `login` blob to serve for subject -- refreshed first
// when a refresher is configured. Only ever called on the `login` path: a
// setup-token is a long-lived API token with no refresh grant. Falls back to
// the stored value if the refresher yields nothing, so a refresher fault can
// never turn an existing link into a 404.
func (a *API) freshLoginBlob(ctx context.Context, subject, stored string) string {
	return a.freshLoginBlobFor(ctx, subject, stored, "")
}

// freshLoginBlobFor is freshLoginBlob for a caller whose access token
// rejected was refused upstream: when the stored login still holds it, it is
// refreshed even though it isn't due.
func (a *API) freshLoginBlobFor(ctx context.Context, subject, stored, rejected string) string {
	if a.o.Refresher == nil {
		return stored
	}
	var blob string
	var err error
	if f, ok := a.o.Refresher.(forcedBlobSource); ok && rejected != "" {
		blob, err = f.ForceFresh(ctx, subject, rejected)
	} else {
		blob, err = a.o.Refresher.EnsureFresh(ctx, subject)
	}
	if err != nil || blob == "" {
		return stored
	}
	return blob
}

func (a *API) fail(w http.ResponseWriter, what string, err error) {
	// The TS server answered an uncaught handler error with a bare 500.
	a.o.Logf("[claude-auth] %s failed: %v", what, err)
	w.WriteHeader(http.StatusInternalServerError)
}

// ServeHTTP implements http.Handler: the page routes, then the API routes,
// 404 for anything else.
func (a *API) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if a.HandlePage(w, r) || a.Handle(w, r) {
		return
	}
	w.WriteHeader(http.StatusNotFound)
}

// publicURL resolves an absolute path against PublicBaseURL, the way
// `new URL(path, base)` does.
func (a *API) publicURL(path string) string {
	base, err := url.Parse(a.o.PublicBaseURL)
	if err != nil {
		return path
	}
	return base.ResolveReference(&url.URL{Path: path}).String()
}

// buildPageURL is the page URL handed back from start, embedding the
// authorize URL (and, for non-default modes, `mode`) so the page GET doesn't
// need to re-derive either. `mode` is only appended for non-default modes,
// keeping the URL byte-for-byte identical for every setup-token caller.
func (a *API) buildPageURL(flowID, authorizeURL string, mode Kind) string {
	q := "u=" + idlink.FormEscape(authorizeURL)
	if mode != KindSetupToken {
		q += "&mode=" + idlink.FormEscape(string(mode))
	}
	return a.publicURL("/claude-auth/"+flowID) + "?" + q
}

// StartPageFlow starts a flow for subject and returns its paste-the-code page
// URL -- what POST /claude-auth/api/start answers, for an in-process caller
// (the Connections page) that has no bearer token to present.
func (a *API) StartPageFlow(ctx context.Context, subject string, kind Kind) (string, error) {
	mode := normalizeMode(string(kind))
	flows := a.flowsFor(mode)
	if flows == nil {
		return "", fmt.Errorf("claude-auth mode %q is not configured on this gateway", string(mode))
	}
	start, err := flows.Start(ctx, subject)
	if err != nil {
		return "", err
	}
	return a.buildPageURL(start.FlowID, start.AuthorizeURL, mode), nil
}

// HandlePage serves the browser-facing, flowId-capability routes. It returns
// false if the request did not match.
func (a *API) HandlePage(w http.ResponseWriter, r *http.Request) bool {
	path := r.URL.EscapedPath()
	rawQuery := r.URL.RawQuery
	if r.Method == http.MethodGet {
		if m := pagePath.FindStringSubmatch(path); m != nil {
			flowID := m[1]
			modeRaw, _ := idlink.SearchParam(rawQuery, "mode")
			mode := normalizeMode(modeRaw)
			flows := a.flowsFor(mode)
			if flows == nil {
				idlink.WriteHTML(w, http.StatusNotFound, RenderResultPage(false, "This authorization link has expired or was already used."))
				return true
			}
			if _, ok := flows.GetSubject(flowID); !ok {
				idlink.WriteHTML(w, http.StatusNotFound, RenderResultPage(false, "This authorization link has expired or was already used."))
				return true
			}
			// The authorize URL was already captured at Start time; this
			// route simply re-renders the page shell from the query param set
			// when the link was first built (see buildPageURL). It is caller-
			// controlled, so only an https link is ever rendered as one.
			authorizeURL, _ := idlink.SearchParam(rawQuery, "u")
			if !strings.HasPrefix(strings.ToLower(authorizeURL), "https://") {
				authorizeURL = ""
			}
			submitAction := "/claude-auth/" + flowID + "/submit"
			if mode == KindLogin {
				submitAction += "?mode=login"
			}
			idlink.WriteHTML(w, http.StatusOK, RenderPage(authorizeURL, submitAction))
			return true
		}
	}
	if r.Method != http.MethodPost {
		return false
	}
	m := submitPath.FindStringSubmatch(path)
	if m == nil {
		return false
	}
	flowID := m[1]
	modeRaw, _ := idlink.SearchParam(rawQuery, "mode")
	mode := normalizeMode(modeRaw)
	flows := a.flowsFor(mode)
	subject := ""
	if flows != nil {
		subject, _ = flows.GetSubject(flowID)
	}
	raw, _ := idlink.ReadBody(r)
	code, _ := idlink.SearchParam(string(raw), "code")
	code = strings.TrimSpace(code)
	if flows == nil || subject == "" || code == "" {
		idlink.WriteHTML(w, http.StatusBadRequest, RenderResultPage(false, "This authorization link has expired, or no code was submitted."))
		return true
	}
	result := flows.SubmitCode(flowID, code)
	if result.Status == "error" {
		// A 400 from the token exchange (now that code truncation is fixed)
		// almost always means the authorization code was expired, already
		// used, or generated from an older link -- guide the user toward a
		// clean single attempt instead of leaving them to guess.
		hint := ""
		if status400.MatchString(result.Message) {
			hint = " This usually means the code expired, was already used, or came from an older link. Start the link again from chat and complete it in one go without reusing a previous code."
		}
		idlink.WriteHTML(w, http.StatusOK, RenderResultPage(false, result.Message+hint))
		return true
	}
	record := Record{Kind: mode, CreatedAt: isoTime(a.o.Now())}
	if mode == KindLogin {
		record.CredentialsJSON = result.Token
	} else {
		record.Token = result.Token
	}
	// The credential now exists only here: store it even if the browser has
	// gone away meanwhile.
	if err := a.o.Store.Set(context.WithoutCancel(r.Context()), subject, record); err != nil {
		a.fail(w, "submit", err)
		return true
	}
	if a.CompletionRedirect != nil {
		provider := "claude"
		if mode == KindLogin {
			provider = "claude-remote"
		}
		if back := a.CompletionRedirect(w, r, provider); back != "" {
			w.Header().Set("Location", back)
			w.WriteHeader(http.StatusSeeOther)
			return true
		}
	}
	msg := "Your Claude account is now linked."
	if mode == KindLogin {
		msg = "Your Claude account is now linked (full login)."
	}
	idlink.WriteHTML(w, http.StatusOK, RenderResultPage(true, msg))
	return true
}

// Handle serves the internal routes, which live under /claude-auth/api/...
// (3 segments) -- a distinct shape from the browser-facing
// /claude-auth/:flowId(/submit) routes HandlePage matches, where the 2nd
// segment is a server-generated UUID, never the literal `api`. This prevents
// GET /claude-auth/api/token (bearer-gated) from ever colliding with GET
// /claude-auth/:flowId (capability-gated). It returns false if the path did
// not match.
func (a *API) Handle(w http.ResponseWriter, r *http.Request) bool {
	segments := idlink.PathSegments(r.URL.EscapedPath())
	if len(segments) != 3 || segments[0] != "claude-auth" || segments[1] != "api" {
		return false
	}
	action := segments[2]

	// Dispatched BEFORE the master-bearer gate: this is the one route called
	// on behalf of an individual AgentRun (by the egress proxy), and it
	// authenticates with the narrow, expiring grant minted for that run's
	// subject. handleCredential itself 401s on a bad grant.
	if r.Method == http.MethodPost && action == "credential" {
		// A runtime image from before the egress proxy was given this URL as
		// its write-back URL and POSTs the login it refreshed in-pod here,
		// having already spent the stored refresh token. Answering that with
		// a read would drop the rotated login and ask the human to link
		// again, so route it to the legacy write-back (or refuse it out loud
		// once that is off). The proxy's own reads send `{}`.
		raw, tooLarge := idlink.ReadBody(r)
		if tooLarge {
			w.WriteHeader(http.StatusRequestEntityTooLarge)
			return true
		}
		if _, isWriteback := idlink.ParseJSONObject(raw)["credentialsJson"]; isWriteback {
			if !a.o.AcceptLegacyRefresh {
				idlink.WriteJSON(w, http.StatusGone, idlink.ErrorBody{Error: "Writing a refreshed login back is no longer accepted: the gateway renews linked logins itself"})
				return true
			}
			r.Body = io.NopCloser(bytes.NewReader(raw))
			a.handleLegacyRefresh(w, r)
			return true
		}
		a.handleCredential(w, r, raw)
		return true
	}
	// Likewise grant-authenticated, and only while AcceptLegacyRefresh is on.
	if r.Method == http.MethodPost && action == "refresh" && a.o.AcceptLegacyRefresh {
		a.handleLegacyRefresh(w, r)
		return true
	}

	if !idlink.CheckBearer(r, a.o.BearerToken) {
		w.WriteHeader(http.StatusUnauthorized)
		return true
	}
	switch {
	case r.Method == http.MethodPost && action == "start":
		a.handleStart(w, r)
	case r.Method == http.MethodPost && action == "wait":
		a.handleWait(w, r)
	case r.Method == http.MethodGet && action == "token":
		a.handleToken(w, r)
	case r.Method == http.MethodPost && action == "invalidate":
		a.handleInvalidate(w, r)
	case r.Method == http.MethodPost && action == "rekey":
		a.handleRekey(w, r)
	case r.Method == http.MethodPost && action == "writeback-token":
		a.handleWritebackToken(w, r)
	default:
		w.WriteHeader(http.StatusNotFound)
	}
	return true
}

func readJSON(r *http.Request) map[string]any {
	raw, tooLarge := idlink.ReadBody(r)
	if tooLarge {
		return nil
	}
	return idlink.ParseJSONObject(raw)
}

var errSubjectRequired = idlink.ErrorBody{Error: "Request body must be JSON with a string `subject` field"}

// handleWritebackToken mints a write-back grant for one subject
// (bearer-gated -- called by agent-orchestrator at AgentRun launch time,
// never by a run itself). See Store.CreateWritebackToken for why this is a
// separate, narrowly-scoped token rather than the gateway bearer.
func (a *API) handleWritebackToken(w http.ResponseWriter, r *http.Request) {
	body := readJSON(r)
	subject, ok := idlink.StringField(body, "subject")
	if !ok {
		idlink.WriteJSON(w, http.StatusBadRequest, errSubjectRequired)
		return
	}
	ttlSeconds := float64(DefaultWritebackTTLSeconds)
	if raw, ok := idlink.NumberField(body, "ttlSeconds"); ok && raw > 0 {
		ttlSeconds = math.Min(raw, MaxWritebackTTLSeconds)
	}
	token, secretName, err := a.o.Store.CreateWritebackToken(r.Context(), subject, time.Duration(ttlSeconds*float64(time.Second)))
	if err != nil {
		idlink.WriteJSON(w, http.StatusBadGateway, idlink.ErrorBody{Error: err.Error()})
		return
	}
	idlink.WriteJSON(w, http.StatusOK, struct {
		Token      string  `json:"token"`
		URL        string  `json:"url"`
		TTLSeconds float64 `json:"ttlSeconds"`
		// The object backing this grant, so the orchestrator can make the
		// AgentRun it is minting for the grant's OWNER -- Kubernetes then
		// reclaims it with the run (docs/adr/0034). Informational: a caller
		// that ignores it still gets a working grant, just one that lingers
		// as an object until it is swept, having already stopped authorizing
		// anything at expiresAt.
		SecretName string `json:"secretName"`
	}{token, a.publicURL("/claude-auth/api/credential"), ttlSeconds, secretName})
}

// handleLegacyRefresh persists a credentialsJson blob that a pre-upgrade
// Remote Control run's own CLI refreshed in-pod, replacing the stored `login`
// record for the subject the presented grant was minted for. Anthropic
// rotates the refresh token when the CLI refreshes, so dropping this write
// would leave the stored login dead and ask the human to link again.
//
// The subject comes from the grant, NEVER from the request body: a run can
// only ever overwrite its own subject's credential.
func (a *API) handleLegacyRefresh(w http.ResponseWriter, r *http.Request) {
	presented, _ := idlink.BearerToken(r)
	presented = strings.TrimSpace(presented)
	subject := ""
	if presented != "" {
		var err error
		if subject, err = a.o.Store.ResolveWritebackToken(r.Context(), presented); err != nil {
			a.fail(w, "refresh", err)
			return
		}
	}
	if subject == "" {
		w.WriteHeader(http.StatusUnauthorized)
		return
	}
	body := readJSON(r)
	credentialsJSON, ok := idlink.StringField(body, "credentialsJson")
	if !ok || strings.TrimSpace(credentialsJSON) == "" {
		idlink.WriteJSON(w, http.StatusBadRequest, idlink.ErrorBody{Error: "Request body must be JSON with a non-empty string `credentialsJson` field"})
		return
	}
	// A credentials FILE only: junk would replace a working link.
	if !json.Valid([]byte(credentialsJSON)) {
		idlink.WriteJSON(w, http.StatusBadRequest, idlink.ErrorBody{Error: "`credentialsJson` must be the JSON contents of a ~/.claude/.credentials.json file"})
		return
	}
	ctx := r.Context()
	if err := a.o.Store.Set(ctx, subject, Record{Kind: KindLogin, CredentialsJSON: credentialsJSON, CreatedAt: isoTime(a.o.Now())}); err != nil {
		a.fail(w, "refresh", err)
		return
	}
	// Set swallows its own storage errors: read back so a dropped write is
	// not reported as stored.
	stored, err := a.o.Store.Get(ctx, subject, KindLogin)
	if err != nil {
		a.fail(w, "refresh", err)
		return
	}
	if stored == nil || stored.CredentialsJSON != credentialsJSON {
		idlink.WriteJSON(w, http.StatusBadGateway, idlink.ErrorBody{Error: "The refreshed credentials could not be persisted"})
		return
	}
	a.o.Logf("[claude-auth] stored a login written back by a pre-upgrade run (legacy /refresh). Set GATEWAY_CLAUDE_ACCEPT_LEGACY_REFRESH=false once none remain")
	idlink.WriteJSON(w, http.StatusOK, statusBody{"ok"})
}

// handleCredential answers the freshest `login` blob for the subject the
// presented grant was minted for: `{"credentialsJson": ...}`, refreshed
// first when it is at or near expiry (freshLoginBlob, serialized per subject
// by the claudeCredentialRefresh workflow).
//
// Its caller is the egress proxy (docs/adr/0065 §5), which holds a Remote
// Control run's login so the agent pod never does, and asks here for a
// renewed copy when the one the run started with nears expiry. The gateway
// stays the only party that ever spends the stored refresh token: neither
// the proxy nor the pod refreshes a linked login itself, so the rotation race
// a pod-side refresh had (two runs spending one token) cannot happen. The
// answer therefore carries no refreshToken: the proxy needs only the access
// token, its expiry and scopes, and whoever holds a grant can't spend it.
//
// The body may name `rejectedAccessToken`, the access token Anthropic just
// refused (the proxy sends it after a 401). When the stored login still
// holds that token it is refreshed even though it isn't due; otherwise
// (another run's ask already replaced it, or the caller doesn't know the
// stored token) it changes nothing.
//
// The subject comes from the grant, NEVER from the request: a grant reads
// exactly one subject's login, and only until it expires (the run's timeout
// plus a margin).
func (a *API) handleCredential(w http.ResponseWriter, r *http.Request, body []byte) {
	presented, _ := idlink.BearerToken(r)
	presented = strings.TrimSpace(presented)
	subject := ""
	if presented != "" {
		var err error
		if subject, err = a.o.Store.ResolveWritebackToken(r.Context(), presented); err != nil {
			a.fail(w, "credential", err)
			return
		}
	}
	if subject == "" {
		w.WriteHeader(http.StatusUnauthorized)
		return
	}
	ctx := r.Context()
	record, err := a.o.Store.Get(ctx, subject, KindLogin)
	if err != nil {
		a.fail(w, "credential", err)
		return
	}
	if record == nil || record.CredentialsJSON == "" {
		w.WriteHeader(http.StatusNotFound)
		return
	}
	rejected, _ := idlink.StringField(idlink.ParseJSONObject(body), "rejectedAccessToken")
	fresh := a.freshLoginBlobFor(ctx, subject, record.CredentialsJSON, rejected)
	// The gateway is the only thing that renews a linked login (the proxy
	// and the pod never do), so one it could not renew is a failure, said
	// out loud here and counted by the proxy, not a stale 200.
	if HasExpired(fresh, a.o.Now()) {
		why := "the refresh failed"
		if a.o.Refresher == nil {
			why = "no refresher is wired"
		}
		a.o.Logf("[claude-auth] credential: the stored login has expired and %s; the run's Remote Control requests will fail until the human links again (or GATEWAY_CLAUDE_CREDENTIAL_REFRESH is turned back on)", why)
		idlink.WriteJSON(w, http.StatusServiceUnavailable, idlink.ErrorBody{Error: "The stored login has expired and could not be refreshed"})
		return
	}
	blob := withoutRefreshToken(fresh)
	if blob == "" {
		a.fail(w, "credential", errors.New("stored login is not a credentials file"))
		return
	}
	idlink.WriteJSON(w, http.StatusOK, struct {
		CredentialsJSON string `json:"credentialsJson"`
	}{blob})
}

type statusBody struct {
	Status string `json:"status"`
}

// handleRekey moves one subject's stored credential to another subject
// (bearer-gated -- called by agent-orchestrator's authorization pre-flight,
// never by a run).
//
// Why the gateway exposes this at all: agent-orchestrator changed which
// subject it keys these records by, from the entry point's own subject to the
// caller's principal (docs/adr/0029, 0031). This is what makes the credential
// a human already authorized actually BE at that key, instead of every
// existing user paying a fresh login.
//
// Who is allowed to ask: the orchestrator, and only because it is the
// component that established both subjects belong to the same human. This
// route cannot re-derive that, so it does not pretend to: it is gated on the
// master bearer token, exactly like `token` (which already hands out any
// subject's credential) and `invalidate` (which already destroys any
// subject's). It grants no authority over the keyspace that those two do not.
// What it will NOT do is overwrite a record at the destination, so a stale
// source can never displace a current credential.
func (a *API) handleRekey(w http.ResponseWriter, r *http.Request) {
	body := readJSON(r)
	from, fromOK := idlink.StringField(body, "from")
	to, toOK := idlink.StringField(body, "to")
	if !fromOK || strings.TrimSpace(from) == "" || !toOK || strings.TrimSpace(to) == "" {
		idlink.WriteJSON(w, http.StatusBadRequest, idlink.ErrorBody{Error: "Request body must be JSON with non-empty string `from` and `to` fields"})
		return
	}
	status, err := a.o.Store.Rekey(r.Context(), from, to, normalizeMode(body["mode"]))
	if err != nil {
		idlink.WriteJSON(w, http.StatusBadGateway, idlink.ErrorBody{Error: err.Error()})
		return
	}
	idlink.WriteJSON(w, http.StatusOK, statusBody{string(status)})
}

func (a *API) handleInvalidate(w http.ResponseWriter, r *http.Request) {
	body := readJSON(r)
	subject, ok := idlink.StringField(body, "subject")
	if !ok {
		idlink.WriteJSON(w, http.StatusBadRequest, errSubjectRequired)
		return
	}
	if err := a.o.Store.Delete(r.Context(), subject, normalizeMode(body["mode"])); err != nil {
		a.fail(w, "invalidate", err)
		return
	}
	idlink.WriteJSON(w, http.StatusOK, statusBody{"ok"})
}

func (a *API) handleStart(w http.ResponseWriter, r *http.Request) {
	body := readJSON(r)
	subject, ok := idlink.StringField(body, "subject")
	if !ok {
		idlink.WriteJSON(w, http.StatusBadRequest, errSubjectRequired)
		return
	}
	mode := normalizeMode(body["mode"])
	flows := a.flowsFor(mode)
	if flows == nil {
		idlink.WriteJSON(w, http.StatusNotImplemented, idlink.ErrorBody{Error: fmt.Sprintf("claude-auth mode %q is not configured on this gateway", string(mode))})
		return
	}
	start, err := flows.Start(r.Context(), subject)
	if err != nil {
		idlink.WriteJSON(w, http.StatusBadGateway, idlink.ErrorBody{Error: err.Error()})
		return
	}
	idlink.WriteJSON(w, http.StatusOK, struct {
		FlowID  string `json:"flowId"`
		PageURL string `json:"pageUrl"`
	}{start.FlowID, a.buildPageURL(start.FlowID, start.AuthorizeURL, mode)})
}

func optional(s string) *string {
	if s == "" {
		return nil
	}
	return &s
}

func (a *API) handleWait(w http.ResponseWriter, r *http.Request) {
	body := readJSON(r)
	subject, ok := idlink.StringField(body, "subject")
	if !ok {
		idlink.WriteJSON(w, http.StatusBadRequest, errSubjectRequired)
		return
	}
	mode := normalizeMode(body["mode"])
	timeout := idlink.WaitTimeout(body, idlink.MaxWait)
	ctx := r.Context()
	record, err := a.o.Store.WaitForCompletion(ctx, subject, timeout, mode)
	if err != nil {
		a.fail(w, "wait", err)
		return
	}
	if record == nil {
		idlink.WriteJSON(w, http.StatusOK, statusBody{"timeout"})
		return
	}
	if mode == KindLogin {
		idlink.WriteJSON(w, http.StatusOK, struct {
			Status          string  `json:"status"`
			CredentialsJSON *string `json:"credentialsJson,omitempty"`
		}{"complete", optional(a.freshLoginBlob(ctx, subject, record.CredentialsJSON))})
		return
	}
	idlink.WriteJSON(w, http.StatusOK, struct {
		Status string  `json:"status"`
		Token  *string `json:"token,omitempty"`
	}{"complete", optional(record.Token)})
}

func (a *API) handleToken(w http.ResponseWriter, r *http.Request) {
	subject, _ := idlink.SearchParam(r.URL.RawQuery, "subject")
	if subject == "" {
		idlink.WriteJSON(w, http.StatusBadRequest, idlink.ErrorBody{Error: "Query parameter `subject` is required"})
		return
	}
	modeRaw, _ := idlink.SearchParam(r.URL.RawQuery, "mode")
	mode := normalizeMode(modeRaw)
	ctx := r.Context()
	record, err := a.o.Store.Get(ctx, subject, mode)
	if err != nil {
		a.fail(w, "token", err)
		return
	}
	if record == nil {
		w.WriteHeader(http.StatusNotFound)
		return
	}
	if mode == KindLogin {
		idlink.WriteJSON(w, http.StatusOK, struct {
			CredentialsJSON *string `json:"credentialsJson,omitempty"`
		}{optional(a.freshLoginBlob(ctx, subject, record.CredentialsJSON))})
		return
	}
	idlink.WriteJSON(w, http.StatusOK, struct {
		Token *string `json:"token,omitempty"`
	}{optional(record.Token)})
}
