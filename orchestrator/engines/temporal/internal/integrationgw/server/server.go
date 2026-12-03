// Package server is integration-gateway's HTTP surface (port of the
// TypeScript gateway's server.ts). Its event half (ADR 0048,
// docs/event-triggers.md §7) is generic: `POST /webhooks/:source` verifies a
// request against its EventSource BEFORE parsing it, normalizes it into the
// envelope, optionally verifies who sent it, and relays it to the
// orchestrator's `/invoke`; `POST /events/:source/tick` does the same for a
// cron source's CronJob. The gateway does no filtering of its own -- whether
// an event does anything is decided by the orchestrator's EventTriggers --
// and the only side effects it runs are the ones the matched trigger's
// `reply` declares, inside the run's workflow (package runs).
//
// The rest is the session pages (issue #81, ADR 0026's live tunnel) and the
// identity-link, claude-auth and Connections APIs, which apply their own auth
// and are dispatched in server.ts's order: connections, identity-link
// callback, claude-auth page, claude-auth API, identity-link API, then 404.
package server

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"time"

	"go.opentelemetry.io/otel/trace"

	"github.com/aktisai/orchestrator/engines/temporal/internal/catalog"
	"github.com/aktisai/orchestrator/engines/temporal/internal/integrationgw/claudeauth"
	"github.com/aktisai/orchestrator/engines/temporal/internal/integrationgw/connections"
	"github.com/aktisai/orchestrator/engines/temporal/internal/integrationgw/eventsources"
	"github.com/aktisai/orchestrator/engines/temporal/internal/integrationgw/identity"
	"github.com/aktisai/orchestrator/engines/temporal/internal/integrationgw/idlink"
	"github.com/aktisai/orchestrator/engines/temporal/internal/integrationgw/orchestrator"
	"github.com/aktisai/orchestrator/engines/temporal/internal/integrationgw/runs"
	"github.com/aktisai/orchestrator/engines/temporal/internal/integrationgw/sessionpage"
	"github.com/aktisai/orchestrator/engines/temporal/internal/integrationgw/webhooks"
)

const (
	// MaxWebhookBodyBytes bounds a webhook body, buffered in full BEFORE
	// verification (the signature covers the raw bytes). Matches GitHub's own
	// 25 MB payload cap; an unauthenticated sender can't make the gateway
	// buffer more than this.
	MaxWebhookBodyBytes = 25 * 1024 * 1024
	// maxCachedSenderExpressions bounds the sender-CEL compile cache; real
	// deployments have a handful of distinct expressions.
	maxCachedSenderExpressions = 1000
	// SenderCompileNegativeTTL is how long a "does not compile" verdict is
	// trusted before the orchestrator is asked again. A verdict depends on
	// the orchestrator's CEL environment, not only on the expression, so
	// during a rollout across versions with different functions or variables
	// a negative answer may stop being true.
	SenderCompileNegativeTTL = 60 * time.Second
	// SenderCompileFailureBackoff is how long, after /events/compile could
	// not be answered, the source is served without asking again. Bounds the
	// orchestrator round trips (and their retry sleeps) that unauthenticated
	// POSTs can cause before signature verification.
	SenderCompileFailureBackoff = 10 * time.Second
)

var (
	sessionPagePath       = regexp.MustCompile(`^/sessions/([^/]+)$`)
	sessionPromptPath     = regexp.MustCompile(`^/sessions/([^/]+)/prompts$`)
	sessionLiveEventsPath = regexp.MustCompile(`^/sessions/([^/]+)/live-events$`)
	sessionLivePromptPath = regexp.MustCompile(`^/sessions/([^/]+)/live-prompt$`)
	webhookPath           = regexp.MustCompile(`^/webhooks/([^/]+)$`)
	tickPath              = regexp.MustCompile(`^/events/([^/]+)/tick$`)
	// sourceName is a Kubernetes object name (DNS subdomain) -- anything else
	// cannot name an EventSource, so it is a 404 without a lookup.
	sourceName = regexp.MustCompile(`^[a-z0-9]([-a-z0-9.]{0,251}[a-z0-9])?$`)
	// bearerJWT is a bearer that could be a Kubernetes JWT; anything else is
	// refused without being verified.
	bearerJWT = regexp.MustCompile(`^Bearer ([A-Za-z0-9_-]+\.[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+)$`)
)

// Orchestrator is the slice of *orchestrator.Client the server uses: the run
// effects' calls plus the pre-relay CEL questions, the session page's
// follow-up turns and the live tunnel.
type Orchestrator interface {
	runs.Orchestrator
	Compile(ctx context.Context, expressions []string) (map[string]string, error)
	Prefilter(ctx context.Context, envelope catalog.Envelope, sender *orchestrator.SenderExpressions) (orchestrator.PrefilterResult, error)
	Invoke(ctx context.Context, request, sessionID, identityLinkFlow string, hooks orchestrator.PollHooks) orchestrator.InvokeResult
	CheckLive(ctx context.Context, sessionID string) orchestrator.LiveStatus
	OpenEventStream(ctx context.Context, runID, sessionID string) (*http.Response, error)
	ForwardOpencode(ctx context.Context, runID, sessionID string, r orchestrator.OpencodeRequest) (orchestrator.OpencodeForwardResult, error)
}

var _ Orchestrator = (*orchestrator.Client)(nil)

// ConnectionsOptions configures the Connections page (docs/adr/0046).
type ConnectionsOptions struct {
	// Store is the identity-link store.
	Store     connections.CredentialStore
	Directory connections.PrincipalDirectory
	OIDC      connections.OIDCLogin
	CookieKey []byte
	// SessionTTL is the page's sign-in lifetime.
	SessionTTL time.Duration
	// GithubAuthCode is whether GitHub's authcode flow is configured -- the
	// page cannot run the device flow.
	GithubAuthCode bool
}

// Options configures a Server. Optional fields may be left zero.
type Options struct {
	// EventSources is the EventSource table (ADR 0048): which
	// /webhooks/:source and /events/:source/tick routes exist and how each is
	// verified. nil: no sources, every event route 404s.
	EventSources eventsources.Lookup
	// Secrets reads the Secrets verify.secretRef and a trigger's
	// reply.http.secretRef name. nil: every lookup is missing, so
	// verification fails closed (401) and signed HTTP replies are not sent.
	Secrets eventsources.SecretLookup
	// TickAuthenticator reviews a cron tick's ServiceAccount token. nil (or
	// no TickNamespace): every tick is 401.
	TickAuthenticator eventsources.TokenAuthenticator
	// TickNamespace is the namespace the cron sources' ServiceAccounts live
	// in -- the CRD namespace.
	TickNamespace string
	// IdentityResolver maps a source's sender login to an identity; only a
	// login it resolves is ever forwarded. Required.
	IdentityResolver identity.Resolver
	// SenderSubjects resolves a verified sender's account id to the
	// subject(s) their links live under (docs/adr/0049 §5). nil: no sender
	// ever resolves to a subject ("unavailable"), which fails closed.
	SenderSubjects runs.SenderSubjects
	Orchestrator   Orchestrator
	GitHub         runs.GitHub
	// ReplyClient sends `reply.http` deliveries (must not follow redirects).
	ReplyClient *http.Client

	// IdentityLinkLinker and IdentityLinkToken together enable
	// /identity-link/*.
	IdentityLinkLinker idlink.GithubFlows
	IdentityLinkToken  string
	// IdentityLinkAuthCodeLinkers are the authorization-code providers beyond
	// GitHub (docs/adr/0040), in configuration order.
	IdentityLinkAuthCodeLinkers []idlink.ProviderFlows

	// ClaudeAuthFlows and ClaudeAuthStore, with IdentityLinkToken and
	// PublicBaseURL, enable /claude-auth/* (docs/adr/0027).
	ClaudeAuthFlows claudeauth.Flows
	ClaudeAuthStore claudeauth.Store
	// ClaudeLoginFlows serves mode=login (Remote Control); nil 501s it.
	ClaudeLoginFlows claudeauth.Flows
	// ClaudeCredentialRefreshDisabled turns off refresh-on-read of stored
	// `login` credentials (GATEWAY_CLAUDE_CREDENTIAL_REFRESH=false).
	ClaudeCredentialRefreshDisabled bool
	ClaudeCredentialRefreshMargin   time.Duration
	// ClaudeCredentialRefreshes runs a due refresh as the subject's one
	// Temporal workflow. nil: stored credentials are served as they are; a
	// refresh is never run unserialized.
	ClaudeCredentialRefreshes claudeauth.RefreshSerializer

	// SessionPages and PublicBaseURL together enable the session pages
	// (issue #81).
	SessionPages  sessionpage.Store
	PublicBaseURL string

	// Connections enables the Connections page. Requires identity-link and
	// PublicBaseURL; ignored without them.
	Connections *ConnectionsOptions

	// ResumeWait bounds how long a parked turn waits for a link.
	ResumeWait          time.Duration
	RunEventMaxDepth    int
	RunEventMaxSegments int
	// Runs starts the workflow each accepted event's run lives in
	// (docs/adr/0057). Required.
	Runs runs.RunStarter

	// Logf receives operational log lines; never given secrets. Default
	// log.Print.
	Logf func(line string)
	// Report receives background errors. Default log.Print.
	Report func(err error)
	// Now is the clock (Slack timestamp window, envelope time, caches).
	Now func() time.Time
	// NewID makes random ids (delivery ids, cron suffixes). Default UUIDv4.
	NewID func() string
}

// Server is the gateway's HTTP handler.
type Server struct {
	o            Options
	effects      *runs.RunEffects
	identityLink *idlink.API
	claudeAuth   *claudeauth.API
	connections  *connections.API

	mu sync.Mutex
	// compiled: sender CEL the orchestrator has compiled; error "" when it
	// compiles, at is when a negative verdict was recorded so it can expire.
	compiled map[string]compileVerdict
	// compileBackoff: expression sets whose /events/compile call failed, to
	// when they may be asked again.
	compileBackoff map[string]time.Time

	background sync.WaitGroup
	httpServer *http.Server
}

type compileVerdict struct {
	err string
	at  time.Time
}

// New builds a Server, wiring the optional APIs the way server.ts did.
func New(o Options) *Server {
	if o.EventSources == nil {
		o.EventSources = eventsources.NewStaticRegistry(nil, func(string) {})
	}
	if o.Logf == nil {
		o.Logf = func(line string) { log.Print(line) }
	}
	if o.Report == nil {
		o.Report = func(err error) { log.Print(err) }
	}
	if o.Now == nil {
		o.Now = time.Now
	}
	if o.NewID == nil {
		o.NewID = newUUID
	}
	s := &Server{
		o:              o,
		compiled:       map[string]compileVerdict{},
		compileBackoff: map[string]time.Time{},
	}
	s.effects = runs.NewRunEffects(runs.EffectsOptions{
		EventSources:        o.EventSources,
		Secrets:             o.Secrets,
		IdentityResolver:    o.IdentityResolver,
		SenderSubjects:      o.SenderSubjects,
		Orchestrator:        o.Orchestrator,
		GitHub:              o.GitHub,
		ReplyClient:         o.ReplyClient,
		SessionPages:        o.SessionPages,
		PublicBaseURL:       o.PublicBaseURL,
		ClaudeAuthStore:     o.ClaudeAuthStore,
		ResumeWait:          o.ResumeWait,
		RunEventMaxDepth:    o.RunEventMaxDepth,
		RunEventMaxSegments: o.RunEventMaxSegments,
		Runs:                o.Runs,
		Logf:                o.Logf,
		Report:              o.Report,
		Now:                 o.Now,
	})

	if o.IdentityLinkLinker != nil && o.IdentityLinkToken != "" {
		s.identityLink = idlink.NewAPI(o.IdentityLinkLinker, o.IdentityLinkToken, o.IdentityLinkAuthCodeLinkers)
	}

	if o.ClaudeAuthFlows != nil && o.ClaudeAuthStore != nil && o.IdentityLinkToken != "" && o.PublicBaseURL != "" {
		// Refresh a near-expiry `login` credential before handing it to a
		// run, serialized per subject across every replica (the subject's
		// Temporal workflow). Otherwise the only thing that ever refreshed
		// was a run's own in-pod CLI, which made the stored copy depend on
		// that pod reporting back.
		var refresher claudeauth.FreshBlobSource
		if o.ClaudeCredentialRefreshes != nil {
			refresher = claudeauth.NewRefresher(claudeauth.RefresherOptions{
				Store:      o.ClaudeAuthStore,
				Serializer: o.ClaudeCredentialRefreshes,
				Disabled:   o.ClaudeCredentialRefreshDisabled,
				Margin:     o.ClaudeCredentialRefreshMargin,
			})
		}
		s.claudeAuth = claudeauth.NewAPI(claudeauth.APIOptions{
			SetupToken:    o.ClaudeAuthFlows,
			Login:         o.ClaudeLoginFlows,
			Store:         o.ClaudeAuthStore,
			BearerToken:   o.IdentityLinkToken,
			PublicBaseURL: o.PublicBaseURL,
			Refresher:     refresher,
		})
	}

	if c := o.Connections; c != nil && s.identityLink != nil && o.PublicBaseURL != "" {
		build := connections.BuildProvidersOptions{Store: c.Store}
		if c.GithubAuthCode {
			build.GithubLinker = o.IdentityLinkLinker
		}
		for _, l := range o.IdentityLinkAuthCodeLinkers {
			build.AuthCodeLinkers = append(build.AuthCodeLinkers, l)
		}
		if s.claudeAuth != nil {
			build.Claude = &connections.ClaudeProviders{
				Store:        o.ClaudeAuthStore,
				Start:        s.claudeAuth.StartPageFlow,
				LoginEnabled: o.ClaudeLoginFlows != nil,
			}
		}
		s.connections = connections.NewAPI(connections.APIOptions{
			Providers:     connections.BuildConnectionProviders(build),
			Directory:     c.Directory,
			OIDC:          c.OIDC,
			CookieKey:     c.CookieKey,
			InternalToken: o.IdentityLinkToken,
			PublicBaseURL: o.PublicBaseURL,
			SessionTTL:    c.SessionTTL,
		})
		s.identityLink.CompletionRedirect = s.connections.CompletionRedirect
		s.identityLink.CancelRedirect = s.connections.CancelRedirect
		if s.claudeAuth != nil {
			s.claudeAuth.CompletionRedirect = s.connections.CompletionRedirect
		}
	}
	return s
}

// Effects is every side effect of a run, shared with the run activities.
func (s *Server) Effects() *runs.RunEffects { return s.effects }

// Serve serves on l until Shutdown.
func (s *Server) Serve(l net.Listener) error {
	s.mu.Lock()
	if s.httpServer == nil {
		s.httpServer = &http.Server{Handler: s, ReadHeaderTimeout: 30 * time.Second}
	}
	hs := s.httpServer
	s.mu.Unlock()
	err := hs.Serve(l)
	if errors.Is(err, http.ErrServerClosed) {
		return nil
	}
	return err
}

// ListenAndServe listens on :port and serves until Shutdown.
func (s *Server) ListenAndServe(port int) error {
	l, err := net.Listen("tcp", ":"+strconv.Itoa(port))
	if err != nil {
		return err
	}
	return s.Serve(l)
}

// Shutdown stops accepting requests, waits for in-flight ones, then for the
// work each left running after its response (a run's start, a follow-up
// turn), until ctx ends.
func (s *Server) Shutdown(ctx context.Context) error {
	s.mu.Lock()
	hs := s.httpServer
	s.mu.Unlock()
	var err error
	if hs != nil {
		err = hs.Shutdown(ctx)
	}
	done := make(chan struct{})
	go func() { s.background.Wait(); close(done) }()
	select {
	case <-done:
	case <-ctx.Done():
		if err == nil {
			err = ctx.Err()
		}
	}
	return err
}

// goBackground runs fn after the response, reporting its error. The work
// outlives the request, so it gets a context that is not cancelled with it.
func (s *Server) goBackground(ctx context.Context, fn func(ctx context.Context) error) {
	s.background.Add(1)
	go func() {
		defer s.background.Done()
		if err := fn(context.WithoutCancel(ctx)); err != nil {
			s.o.Report(err)
		}
	}()
}

func (s *Server) logf(format string, args ...any) { s.o.Logf(fmt.Sprintf(format, args...)) }

// ServeHTTP implements http.Handler.
func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	defer func() {
		if rec := recover(); rec != nil {
			if rec == http.ErrAbortHandler {
				panic(rec)
			}
			log.Printf("integration-gateway: %s %s: %v", r.Method, r.URL.Path, rec)
			w.WriteHeader(http.StatusInternalServerError)
		}
	}()
	path := r.URL.EscapedPath()
	if r.Method == http.MethodGet && path == "/healthz" {
		writeText(w, http.StatusOK, "ok")
		return
	}
	if r.Method == http.MethodPost {
		if m := webhookPath.FindStringSubmatch(path); m != nil {
			s.handleWebhook(w, r, m[1])
			return
		}
		if m := tickPath.FindStringSubmatch(path); m != nil {
			s.handleTick(w, r, m[1])
			return
		}
	}
	if s.o.SessionPages != nil {
		switch r.Method {
		case http.MethodGet:
			if m := sessionLiveEventsPath.FindStringSubmatch(path); m != nil {
				s.handleSessionLiveEvents(w, r, m[1])
				return
			}
			if m := sessionPagePath.FindStringSubmatch(path); m != nil {
				s.handleSessionPage(w, r, m[1])
				return
			}
		case http.MethodPost:
			if m := sessionLivePromptPath.FindStringSubmatch(path); m != nil {
				s.handleSessionLivePrompt(w, r, m[1])
				return
			}
			if m := sessionPromptPath.FindStringSubmatch(path); m != nil {
				s.handleSessionPrompt(w, r, m[1])
				return
			}
		}
	}
	if s.connections != nil && s.connections.Handle(w, r) {
		return
	}
	// The authcode callback is dispatched BEFORE the bearer-gated routes: it
	// is hit by the end user's browser (via the provider's redirect), which
	// cannot carry our internal bearer token.
	if s.identityLink != nil && s.identityLink.HandleCallback(w, r) {
		return
	}
	// Same reasoning: the claude-auth page/submit routes are hit by the
	// human's browser (capability via the flowId in the URL), so they go
	// before the claude-auth API's bearer check.
	if s.claudeAuth != nil && s.claudeAuth.HandlePage(w, r) {
		return
	}
	if s.claudeAuth != nil && s.claudeAuth.Handle(w, r) {
		return
	}
	if s.identityLink != nil && s.identityLink.Handle(w, r) {
		return
	}
	w.WriteHeader(http.StatusNotFound)
}

// writeText writes a plain body with no content-type, as Node's
// res.end("...") did.
func writeText(w http.ResponseWriter, status int, body string) {
	w.Header()["Content-Type"] = nil
	w.WriteHeader(status)
	_, _ = io.WriteString(w, body)
}

func writeJSON(w http.ResponseWriter, status int, body any) {
	raw, err := json.Marshal(body)
	if err != nil {
		w.WriteHeader(http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_, _ = w.Write(raw)
}

// senderCompiles reports whether every sender expression of sourceName
// compiles, asked of the orchestrator (the one CEL compiler) once per
// distinct expression and then cached. A positive verdict is kept (an edited
// expression is a new cache key); a negative one is re-asked after
// SenderCompileNegativeTTL, because it depends on the orchestrator's CEL
// environment too, which can differ across versions mid-rollout. A source
// with a broken expression 404s.
//
// When the orchestrator can't answer, the source is served: each delivery's
// /events/prefilter then evaluates (and fails closed on) the same
// expressions, so serving it never lets an unevaluated sender through. That
// failure is remembered for SenderCompileFailureBackoff, so repeated
// (possibly unauthenticated) POSTs during an outage don't each make
// orchestrator round trips before signature verification.
func (s *Server) senderCompiles(ctx context.Context, name string, e orchestrator.SenderExpressions) bool {
	var all []string
	for _, expr := range []string{e.LoginFrom, e.IsBotFrom, e.RepositoryFrom, e.AccountIDFrom} {
		if expr != "" {
			all = append(all, expr)
		}
	}
	now := s.o.Now()
	s.mu.Lock()
	var unknown []string
	for _, expr := range all {
		v, ok := s.compiled[expr]
		if !ok || (v.err != "" && now.Sub(v.at) >= SenderCompileNegativeTTL) {
			unknown = append(unknown, expr)
		}
	}
	backoffKey := strings.Join(unknown, "\n")
	ask := len(unknown) > 0
	if ask {
		// During a backoff the orchestrator isn't asked again, but the
		// verdicts already known still decide below.
		if until, ok := s.compileBackoff[backoffKey]; ok && now.Before(until) {
			ask = false
		}
	}
	s.mu.Unlock()

	if ask {
		errs, err := s.o.Orchestrator.Compile(ctx, unknown)
		s.mu.Lock()
		if err != nil {
			s.mu.Unlock()
			s.logf("webhook %s: could not check its sender CEL (%v); serving it, each delivery is still evaluated", name, err)
			s.mu.Lock()
			if len(s.compileBackoff) >= maxCachedSenderExpressions {
				clear(s.compileBackoff)
			}
			s.compileBackoff[backoffKey] = now.Add(SenderCompileFailureBackoff)
			s.mu.Unlock()
			return s.noFreshNegative(all, now)
		}
		delete(s.compileBackoff, backoffKey)
		if len(s.compiled)+len(unknown) > maxCachedSenderExpressions {
			clear(s.compiled)
		}
		var broken []string
		for _, expr := range unknown {
			msg, bad := errs[expr]
			s.compiled[expr] = compileVerdict{err: msg, at: now}
			if bad {
				if msg == "" {
					// An empty message must still read as "does not compile".
					s.compiled[expr] = compileVerdict{err: "does not compile", at: now}
					msg = "does not compile"
				}
				broken = append(broken, msg)
			}
		}
		s.mu.Unlock()
		for _, msg := range broken {
			s.logf("webhook %s: sender expression does not compile, routes 404 (%s)", name, msg)
		}
	}
	return s.noFreshNegative(all, now)
}

// noFreshNegative reports whether none of exprs has a fresh "does not
// compile" verdict. A stale negative was re-asked above (or is in backoff);
// when that went unanswered the source is served, so only a fresh or
// just-confirmed negative 404s.
func (s *Server) noFreshNegative(exprs []string, now time.Time) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, expr := range exprs {
		if v, ok := s.compiled[expr]; ok && v.err != "" && now.Sub(v.at) < SenderCompileNegativeTTL {
			return false
		}
	}
	return true
}

// lookupSource is the source a route names, or nil (-> 404) for an unknown,
// unusable or wrongly-kinded one.
func (s *Server) lookupSource(rawName string, kind eventsources.SourceKind) *eventsources.Source {
	name, ok := decodeURIComponent(rawName)
	if !ok || !sourceName.MatchString(name) {
		return nil
	}
	source, found := s.o.EventSources.Get(name)
	if !found || source == nil || source.Kind != kind {
		return nil
	}
	return source
}

func webhookVerify(v eventsources.WebhookVerify) webhooks.WebhookVerify {
	return webhooks.WebhookVerify{
		Scheme:    webhooks.WebhookVerifyScheme(v.Scheme),
		Header:    v.Header,
		Prefix:    v.Prefix,
		SecretRef: webhooks.SecretKeySelector{Name: v.SecretRef.Name, Key: v.SecretRef.Key},
	}
}

// handleWebhook is `POST /webhooks/:source` (docs/event-triggers.md §7).
// Order matters and is the security argument for this handler:
//
//  1. 404 for an unknown or non-webhook source, before reading anything.
//  2. Buffer the raw bytes (bounded) and VERIFY them -- 401 on failure.
//     Nothing has been parsed, no CEL has run, nothing has been relayed.
//  3. Only then parse, answer Slack's url_verification handshake inline, and
//     answer once the relay's accept is known -- never the run.
func (s *Server) handleWebhook(w http.ResponseWriter, r *http.Request, rawName string) {
	ctx := r.Context()
	source := s.lookupSource(rawName, eventsources.KindWebhook)
	if source == nil || source.Webhook == nil {
		w.WriteHeader(http.StatusNotFound)
		return
	}
	if source.Sender != nil && !s.senderCompiles(ctx, source.Name, source.Sender.Expressions) {
		// An unusable source, exactly like an unknown one: its sender CEL can
		// never be evaluated, so no delivery to it could ever be relayed.
		w.WriteHeader(http.StatusNotFound)
		return
	}

	rawBody, err := io.ReadAll(http.MaxBytesReader(w, r.Body, MaxWebhookBodyBytes))
	if err != nil {
		var tooLarge *http.MaxBytesError
		if errors.As(err, &tooLarge) {
			w.Header().Set("Connection", "close")
			w.WriteHeader(http.StatusRequestEntityTooLarge)
			return
		}
		panic(err)
	}

	verify := webhookVerify(source.Webhook.Verify)
	ref := source.Webhook.Verify.SecretRef
	receivedAt := s.o.Now()
	verdict := webhooks.VerifyRequest(verify, s.effects.ReadSecret(ctx, ref.Name, ref.Key, false), r.Header, rawBody, receivedAt)
	if !verdict.OK {
		// One forced re-read before rejecting, so a just-rotated Secret is
		// honoured without waiting out the cache TTL. The reader rate-limits
		// forced re-reads, so a flood of bad signatures can't become a flood
		// of API calls.
		verdict = webhooks.VerifyRequest(verify, s.effects.ReadSecret(ctx, ref.Name, ref.Key, true), r.Header, rawBody, receivedAt)
	}
	if !verdict.OK {
		s.logf("webhook %s: rejected, verification failed (%s)", source.Name, verdict.Reason)
		w.WriteHeader(http.StatusUnauthorized)
		return
	}

	body := ParseBody(rawBody, r.Header.Get("Content-Type"))

	if verify.Scheme == webhooks.SchemeSlackV0 {
		// Slack's endpoint handshake is answered synchronously and is not an
		// event -- nothing is relayed. It is still verified first: Slack signs
		// it like any other request.
		if challenge, ok := webhooks.SlackURLVerificationChallenge(body); ok {
			writeJSON(w, http.StatusOK, map[string]string{"challenge": challenge})
			return
		}
	}

	// The verify header never reaches the envelope (authorization and cookie
	// are always dropped too): a signature or shared secret has no business
	// in CEL, the orchestrator, or an agent's prompt.
	headers := NormalizeHeaders(r.Header, r.Host, webhooks.VerifyHeaderName(verify))
	id := ""
	if h := strings.ToLower(source.Webhook.DeliveryIDHeader); h != "" {
		id = headers[h]
	}
	if id == "" {
		id = s.o.NewID()
	}

	// The answer waits for the relay's ACCEPT (never for the run): a sender
	// whose agent must act as them but who has no usable linked account gets
	// a synchronous 403 they can act on (docs/adr/0049 §6). Everything else
	// is 202 -- a dropped or unmatched event is not the sender's error, and a
	// non-2xx would only make them retry the same drop. One trace per
	// delivery (docs/adr/0050 §4), continuing the sender's own traceparent.
	span := runs.StartSpan("webhook delivery", r.Header.Get("Traceparent"), trace.SpanKindServer, map[string]any{
		"http.request.method": "POST",
		"http.route":          "/webhooks/:source",
		"aktis.event_source":  source.Name,
		"aktis.event_id":      id,
	})
	relayCtx := context.WithoutCancel(ctx)
	outcome, err := s.ingestWebhook(relayCtx, source, id, headers, body, receivedAt, span)
	if err != nil {
		s.o.Report(err)
		span.Fail("internal_error")
		outcome = runs.WebhookOutcome{Status: http.StatusAccepted}
	}
	span.Set(map[string]any{"http.response.status_code": outcome.Status})
	span.End()
	if outcome.Body != nil {
		writeJSON(w, outcome.Status, outcome.Body)
	} else {
		w.WriteHeader(outcome.Status)
	}
	if outcome.After != nil {
		s.goBackground(relayCtx, outcome.After)
	}
}

func (s *Server) ingestWebhook(ctx context.Context, source *eventsources.Source, id string, headers map[string]string, body any, receivedAt time.Time, span runs.Span) (runs.WebhookOutcome, error) {
	var claims *orchestrator.SenderClaims
	var sender map[string]any
	repository := ""
	if source.Sender != nil {
		preliminary := BuildWebhookEnvelope(source.Name, id, headers, body, nil, "", receivedAt)
		// One orchestrator round trip answers both pre-sender questions in
		// CEL (docs/event-triggers.md §8): could any trigger fire, and what do
		// this source's sender expressions say. Resolving a sender costs
		// GitHub API calls; most deliveries can't fire any trigger, so they
		// stop here. Only ever drops.
		expressions := source.Sender.Expressions
		prefilter, err := s.o.Orchestrator.Prefilter(ctx, preliminary, &expressions)
		if err != nil {
			s.logf("webhook %s event %s: dropped (%v)", source.Name, id, err)
			span.Set(map[string]any{"aktis.event.outcome": "dropped"})
			return runs.WebhookOutcome{Status: http.StatusAccepted}, nil
		}
		if !prefilter.CouldMatch {
			s.logf("webhook %s event %s: no trigger could match (ignored before sender lookup)", source.Name, id)
			span.Set(map[string]any{"aktis.event.outcome": "ignored"})
			return runs.WebhookOutcome{Status: http.StatusAccepted}, nil
		}
		resolved, reason := s.resolveSender(ctx, source.Sender, prefilter.Sender)
		if resolved == nil {
			s.logf("webhook %s event %s: dropped (%s)", source.Name, id, reason)
			span.Set(map[string]any{"aktis.event.outcome": "dropped"})
			return runs.WebhookOutcome{Status: http.StatusAccepted}, nil
		}
		c := s.effects.SenderClaims(ctx, source.Name, resolved.login, resolved.accountID)
		claims = &c
		sender = map[string]any{"login": resolved.login, "isBot": resolved.isBot}
		repository = resolved.repository
	}
	// A source without `sender` forwards NO login: the run has no per-user
	// principal and acts as the gateway's own service identity.
	envelope := BuildWebhookEnvelope(source.Name, id, headers, body, sender, repository, receivedAt)
	return s.effects.RelayEvent(ctx, envelope, claims, span, nil)
}

type resolvedSender struct {
	login      string
	isBot      bool
	repository string
	accountID  string
}

// resolveSender reads the source's sender expressions, as the orchestrator
// evaluated them over the preliminary envelope (sender {} / repository ""),
// and has the provider VERIFY the login. Every failure -- an expression
// error, a wrong type, a bot, a login the provider doesn't recognize -- drops
// the event: what comes out of here selects whose credentials a run gets, so
// "couldn't tell" never means "let it through".
func (s *Server) resolveSender(ctx context.Context, sender *eventsources.CompiledSender, results map[string]orchestrator.CelResult) (*resolvedSender, string) {
	result := func(field string) orchestrator.CelResult {
		if r, ok := results[field]; ok {
			return r
		}
		return orchestrator.CelResult{Error: "not evaluated"}
	}

	r := result("loginFrom")
	if !r.OK {
		return nil, "sender.loginFrom failed: " + r.Error
	}
	login, isString := r.Value.(string)
	if r.Type != "string" || !isString || login == "" {
		return nil, "sender.loginFrom is not a non-empty string"
	}

	isBot := false
	if sender.Expressions.IsBotFrom != "" {
		r := result("isBotFrom")
		if !r.OK {
			return nil, "sender.isBotFrom failed: " + r.Error
		}
		v, isBool := r.Value.(bool)
		if r.Type != "bool" || !isBool {
			return nil, "sender.isBotFrom is not a bool"
		}
		isBot = v
	}

	repository := ""
	if sender.Expressions.RepositoryFrom != "" {
		r := result("repositoryFrom")
		if !r.OK {
			return nil, "sender.repositoryFrom failed: " + r.Error
		}
		v, isString := r.Value.(string)
		if r.Type != "string" || !isString {
			return nil, "sender.repositoryFrom is not a string"
		}
		repository = v
	}

	// The immutable account id (docs/adr/0049 §5). A number in GitHub's
	// payload, so a bare `body.sender.id` is accepted as well as string(...);
	// an int arrives as its decimal string.
	accountID := ""
	if sender.Expressions.AccountIDFrom != "" {
		r := result("accountIdFrom")
		if !r.OK {
			return nil, "sender.accountIdFrom failed: " + r.Error
		}
		v, isString := r.Value.(string)
		if (r.Type != "string" && r.Type != "int") || !isString || v == "" {
			return nil, "sender.accountIdFrom is not a non-empty string or integer"
		}
		accountID = v
	}

	// Self-trigger guard: the agent's own comments/labels come from a bot.
	if isBot && sender.DropBots {
		return nil, fmt.Sprintf("sender %s is a bot", login)
	}

	var repo *identity.RepoContext
	if m := runs.Repository.FindStringSubmatch(repository); m != nil {
		repo = &identity.RepoContext{Owner: m[1], Repo: m[2]}
	}
	if s.o.IdentityResolver == nil || s.o.IdentityResolver.Resolve(ctx, login, isBot, repo) == nil {
		return nil, fmt.Sprintf("sender %s not verified by provider %s", login, sender.Provider)
	}
	return &resolvedSender{login: login, isBot: isBot, repository: repository, accountID: accountID}, ""
}

// handleTick is `POST /events/:source/tick` -- a cron source's CronJob
// (docs/event-triggers.md §8). Authenticated FIRST (so an unauthenticated
// caller can't probe which sources exist): the bearer must review as THIS
// source's ServiceAccount, so one source's identity can never tick another.
// Then 404 unless the source is cron. The payload comes from the CR, never
// from the tick: the token proves "it's time", not "here is what to do".
func (s *Server) handleTick(w http.ResponseWriter, r *http.Request, rawName string) {
	if !s.tickAuthorized(r, rawName) {
		s.logf("event tick rejected: bearer is not this source's ServiceAccount")
		w.WriteHeader(http.StatusUnauthorized)
		return
	}
	source := s.lookupSource(rawName, eventsources.KindCron)
	if source == nil || source.Cron == nil {
		w.WriteHeader(http.StatusNotFound)
		return
	}
	envelope := BuildCronEnvelope(source.Name, source.Cron.Payload, s.o.Now(), s.o.NewID())
	w.WriteHeader(http.StatusAccepted)
	s.goBackground(r.Context(), func(ctx context.Context) error {
		span := runs.StartSpan("cron tick", "", trace.SpanKindServer, map[string]any{
			"http.request.method": "POST",
			"http.route":          "/events/:source/tick",
			"aktis.event_source":  source.Name,
		})
		outcome, err := s.effects.RelayEvent(ctx, envelope, nil, span, nil)
		if err != nil {
			span.Fail("internal_error")
		}
		span.End()
		if err != nil {
			return err
		}
		if outcome.After != nil {
			return outcome.After(ctx)
		}
		return nil
	})
}

func (s *Server) tickAuthorized(r *http.Request, rawName string) bool {
	if s.o.TickAuthenticator == nil || s.o.TickNamespace == "" {
		return false
	}
	name, ok := decodeURIComponent(rawName)
	if !ok {
		return false
	}
	// Shape checks first, so junk never costs an API round trip.
	bearer := bearerJWT.FindStringSubmatch(r.Header.Get("Authorization"))
	if bearer == nil || !sourceName.MatchString(name) {
		return false
	}
	username, ok := s.o.TickAuthenticator.Authenticate(r.Context(), bearer[1])
	return ok && username == eventsources.TickUsername(s.o.TickNamespace, name)
}

// --- session pages ---------------------------------------------------------

// readPrompt reads a bounded urlencoded body and returns its trimmed `prompt`.
// ok is false when it has already answered: an oversized body gets a 413
// with `Connection: close`, as handleWebhook answers one, rather than reading
// as a crash.
func readPrompt(w http.ResponseWriter, r *http.Request) (prompt string, ok bool) {
	raw, err := io.ReadAll(http.MaxBytesReader(w, r.Body, MaxWebhookBodyBytes))
	if err != nil {
		var tooLarge *http.MaxBytesError
		if errors.As(err, &tooLarge) {
			w.Header().Set("Connection", "close")
			w.WriteHeader(http.StatusRequestEntityTooLarge)
			return "", false
		}
		panic(err)
	}
	prompt, _ = searchParam(string(raw), "prompt")
	return strings.TrimSpace(prompt), true
}

func (s *Server) handleSessionPage(w http.ResponseWriter, r *http.Request, token string) {
	ctx := r.Context()
	entry, ok := s.o.SessionPages.GetByToken(ctx, token)
	if !ok {
		writeText(w, http.StatusNotFound, "Not found")
		return
	}
	// Real-time liveness check (ADR 0026) -- refreshed on every page load
	// rather than trusted from a stale cache, since the underlying Pod could
	// have exited since the last check.
	live := s.o.Orchestrator.CheckLive(ctx, entry.SessionID)
	if live.Live && live.AgentRunID != "" {
		if entry.Live == nil || entry.Live.AgentRunID != live.AgentRunID {
			l := &sessionpage.Live{AgentRunID: live.AgentRunID}
			s.o.SessionPages.SetLive(ctx, entry.SessionID, l)
			entry.Live = l
		}
	} else if entry.Live != nil {
		s.o.SessionPages.SetLive(ctx, entry.SessionID, nil)
		entry.Live = nil
	}
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	w.WriteHeader(http.StatusOK)
	_, _ = io.WriteString(w, sessionpage.Render(entry, sessionpage.RenderOptions{Live: live.Live}))
}

// handleSessionLiveEvents is `GET /sessions/:token/live-events` (ADR 0026):
// proxies agent-orchestrator's `GET /agent-runs/:runId/events` SSE stream
// straight through to the browser's EventSource -- piped, not buffered.
func (s *Server) handleSessionLiveEvents(w http.ResponseWriter, r *http.Request, token string) {
	ctx := r.Context()
	entry, ok := s.o.SessionPages.GetByToken(ctx, token)
	if !ok || entry.Live == nil || entry.Live.AgentRunID == "" {
		writeText(w, http.StatusNotFound, "Not found")
		return
	}
	upstream, err := s.o.Orchestrator.OpenEventStream(ctx, entry.Live.AgentRunID, entry.SessionID)
	if err != nil || upstream == nil || upstream.StatusCode < 200 || upstream.StatusCode > 299 || upstream.Body == nil {
		if upstream != nil && upstream.Body != nil {
			_ = upstream.Body.Close()
		}
		writeText(w, http.StatusBadGateway, "Live session unavailable")
		return
	}
	defer func() { _ = upstream.Body.Close() }()
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("Connection", "keep-alive")
	w.WriteHeader(http.StatusOK)
	rc := http.NewResponseController(w)
	_ = rc.Flush()
	buf := make([]byte, 32*1024)
	for {
		n, err := upstream.Body.Read(buf)
		if n > 0 {
			if _, werr := w.Write(buf[:n]); werr != nil {
				return // client disconnected
			}
			_ = rc.Flush()
		}
		if err != nil {
			return // upstream ended or dropped -- nothing to recover
		}
	}
}

// handleSessionLivePrompt is `POST /sessions/:token/live-prompt` (ADR 0026):
// submits a prompt directly into the live opencode session (fire-and-forget
// via `prompt_async` -- the response streams back through the SSE view),
// discovering and caching the underlying opencode session id on first use.
func (s *Server) handleSessionLivePrompt(w http.ResponseWriter, r *http.Request, token string) {
	entry, ok := s.o.SessionPages.GetByToken(r.Context(), token)
	if !ok || entry.Live == nil || entry.Live.AgentRunID == "" {
		writeText(w, http.StatusNotFound, "Not found")
		return
	}
	prompt, ok := readPrompt(w, r)
	if !ok {
		return
	}
	if prompt != "" {
		live := *entry.Live
		s.goBackground(r.Context(), func(ctx context.Context) error {
			return s.submitLivePrompt(ctx, entry.SessionID, live.AgentRunID, live.OpencodeSessionID, prompt)
		})
	}
	w.Header().Set("Location", "/sessions/"+token)
	w.WriteHeader(http.StatusSeeOther)
}

func (s *Server) submitLivePrompt(ctx context.Context, sessionID, agentRunID, opencodeSessionID, prompt string) error {
	if opencodeSessionID == "" {
		listed, err := s.o.Orchestrator.ForwardOpencode(ctx, agentRunID, sessionID, orchestrator.OpencodeRequest{Method: http.MethodGet, Path: "/session"})
		if err != nil {
			return err
		}
		var sessions []any
		_ = json.Unmarshal(listed.Body, &sessions)
		for _, item := range sessions {
			if m, ok := item.(map[string]any); ok {
				if id, ok := m["id"].(string); ok {
					opencodeSessionID = id
					break
				}
			}
		}
		if opencodeSessionID == "" {
			return errors.New("could not discover the live opencode session id")
		}
		s.o.SessionPages.SetLive(ctx, sessionID, &sessionpage.Live{AgentRunID: agentRunID, OpencodeSessionID: opencodeSessionID})
	}
	_, err := s.o.Orchestrator.ForwardOpencode(ctx, agentRunID, sessionID, orchestrator.OpencodeRequest{
		Method: http.MethodPost,
		Path:   "/session/" + opencodeSessionID + "/prompt_async",
		Body:   map[string]any{"parts": []any{map[string]any{"type": "text", "text": prompt}}},
	})
	return err
}

func (s *Server) handleSessionPrompt(w http.ResponseWriter, r *http.Request, token string) {
	entry, ok := s.o.SessionPages.GetByToken(r.Context(), token)
	if !ok {
		writeText(w, http.StatusNotFound, "Not found")
		return
	}
	prompt, ok := readPrompt(w, r)
	if !ok {
		return
	}
	if prompt != "" {
		s.goBackground(r.Context(), func(ctx context.Context) error {
			return s.runSessionTurn(ctx, entry.Owner, entry.Repo, entry.IssueNumber, entry.SessionID, prompt)
		})
	}
	// Redirect back to the page immediately -- the new turn shows as
	// "pending" there (meta-refreshing) rather than blocking this response
	// on the orchestrator's full turn, same async posture as the event path.
	w.Header().Set("Location", "/sessions/"+token)
	w.WriteHeader(http.StatusSeeOther)
}

// runSessionTurn is a follow-up prompt from the session page: an ordinary
// conversational turn on the SAME session id (no event), whose result is
// posted to the issue stored on the page entry.
func (s *Server) runSessionTurn(ctx context.Context, owner, repo string, issueNumber int, sessionID, request string) error {
	// This relay has no browser -- always force device flow explicitly rather
	// than relying on agent-orchestrator's own default ("authcode", intended
	// for browser-based callers).
	invokeOnce := func() orchestrator.InvokeResult {
		return s.o.Orchestrator.Invoke(ctx, request, sessionID, "device", orchestrator.PollHooks{})
	}
	finishTurn := func(tracked *runs.TrackedTurn, result orchestrator.InvokeResult) error {
		s.effects.CompleteTurn(ctx, sessionID, tracked, runs.TurnOutcomeOf(result))
		reply := result.Result
		if result.Status != orchestrator.StatusSucceeded {
			msg := result.Error
			if msg == "" {
				msg = "unknown error"
			}
			reply = "Something went wrong processing this: " + msg
		}
		_, err := s.o.GitHub.PostIssueComment(ctx, owner, repo, issueNumber, reply)
		return err
	}

	tracked := s.effects.TrackTurn(ctx, sessionID, request)
	result := invokeOnce()

	// Unauthenticated turn: post the link prompt, then -- for a provider
	// whose token store this gateway owns -- wait for the link and resume the
	// SAME request automatically.
	if result.Status == orchestrator.StatusSucceeded && result.IdentityLinkPending && result.IdentityLink != nil {
		if err := finishTurn(tracked, result); err != nil {
			return err
		}
		linked, err := s.effects.WaitForLink(ctx, *result.IdentityLink)
		if err != nil {
			return err
		}
		if linked {
			resumed := invokeOnce()
			return finishTurn(s.effects.TrackTurn(ctx, sessionID, request), resumed)
		}
		return nil
	}
	return finishTurn(tracked, result)
}
