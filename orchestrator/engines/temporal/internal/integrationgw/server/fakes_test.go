package server

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"regexp"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/aktisai/orchestrator/engines/temporal/internal/catalog"
	"github.com/aktisai/orchestrator/engines/temporal/internal/integrationgw/claudeauth"
	"github.com/aktisai/orchestrator/engines/temporal/internal/integrationgw/eventsources"
	"github.com/aktisai/orchestrator/engines/temporal/internal/integrationgw/identity"
	"github.com/aktisai/orchestrator/engines/temporal/internal/integrationgw/orchestrator"
	"github.com/aktisai/orchestrator/engines/temporal/internal/integrationgw/runs"
	"github.com/aktisai/orchestrator/engines/temporal/internal/integrationgw/sessionpage"
)

// Port of server.test.ts's harness. The run's own steps (ack, poll, result,
// label, run events) happen in its workflow and are tested in package runs;
// here the run starter is a recorder, and the tests are about the HTTP
// surface: routing, verification, status codes, what is relayed and what
// is answered.

func ptr[T any](v T) *T { return &v }

var testSecrets = map[string]string{
	"gh/secret":       "gh-secret",
	"slack/secret":    "slack-secret",
	"ci/token":        "ci-token",
	"callback/secret": "callback-secret",
}

// Tokens the fake authenticator recognises, and who each one is.
const (
	nightlyToken = "aaa.nightly.sig"
	otherToken   = "aaa.other.sig"
)

var tickIdentities = map[string]string{
	nightlyToken:      "system:serviceaccount:agents:eventsource-nightly",
	otherToken:        "system:serviceaccount:agents:eventsource-other",
	"aaa.wrongns.sig": "system:serviceaccount:elsewhere:eventsource-nightly",
	"aaa.github.sig":  "system:serviceaccount:agents:eventsource-github",
	"aaa.runs.sig":    "system:serviceaccount:agents:eventsource-runs",
}

func githubVerify() eventsources.WebhookVerify {
	return eventsources.WebhookVerify{Scheme: eventsources.VerifyHMACSHA256, Header: "x-hub-signature-256", Prefix: "sha256=", SecretRef: eventsources.SecretKeySelector{Name: "gh", Key: "secret"}}
}

func testSources() []eventsources.EventSource {
	src := func(name string, spec eventsources.Spec) eventsources.EventSource {
		return eventsources.EventSource{Metadata: eventsources.ObjectMeta{Name: name}, Spec: spec}
	}
	return []eventsources.EventSource{
		src("github", eventsources.Spec{
			Webhook: &eventsources.WebhookSource{Verify: githubVerify(), DeliveryIDHeader: "x-github-delivery"},
			Sender: &eventsources.EventSender{
				Provider:       ptr("github"),
				LoginFrom:      ptr("body.sender.login"),
				IsBotFrom:      ptr(`body.sender.type == "Bot"`),
				RepositoryFrom: ptr("body.repository.full_name"),
			},
		}),
		// docs/adr/0049 §5: a source that also extracts the immutable account id.
		src("github-ids", eventsources.Spec{
			Webhook: &eventsources.WebhookSource{Verify: githubVerify(), DeliveryIDHeader: "x-github-delivery"},
			Sender: &eventsources.EventSender{
				Provider:       ptr("github"),
				LoginFrom:      ptr("body.sender.login"),
				IsBotFrom:      ptr(`body.sender.type == "Bot"`),
				RepositoryFrom: ptr("body.repository.full_name"),
				AccountIDFrom:  ptr("body.sender.id"),
			},
		}),
		src("plain", eventsources.Spec{Webhook: &eventsources.WebhookSource{Verify: eventsources.WebhookVerify{
			Scheme: eventsources.VerifyHMACSHA256, Header: "x-sig", SecretRef: eventsources.SecretKeySelector{Name: "gh", Key: "secret"}}}}),
		src("nokey", eventsources.Spec{Webhook: &eventsources.WebhookSource{Verify: eventsources.WebhookVerify{
			Scheme: eventsources.VerifyHMACSHA256, Header: "x-sig", SecretRef: eventsources.SecretKeySelector{Name: "absent", Key: "secret"}}}}),
		src("slack", eventsources.Spec{Webhook: &eventsources.WebhookSource{Verify: eventsources.WebhookVerify{
			Scheme: eventsources.VerifySlackV0, SecretRef: eventsources.SecretKeySelector{Name: "slack", Key: "secret"}}}}),
		src("ci", eventsources.Spec{Webhook: &eventsources.WebhookSource{Verify: eventsources.WebhookVerify{
			Scheme: eventsources.VerifyBearer, SecretRef: eventsources.SecretKeySelector{Name: "ci", Key: "token"}}}}),
		src("ci-custom", eventsources.Spec{Webhook: &eventsources.WebhookSource{Verify: eventsources.WebhookVerify{
			Scheme: eventsources.VerifyBearer, Header: "x-ci-token", SecretRef: eventsources.SecretKeySelector{Name: "ci", Key: "token"}}}}),
		src("nightly", eventsources.Spec{Cron: &eventsources.CronSource{Schedule: "0 7 * * *", Payload: map[string]any{"repo": "acme/widgets", "n": float64(3)}}}),
		// docs/adr/0052 §1: receives the gateway's own run-completion events.
		src("runs", eventsources.Spec{Run: &eventsources.RunSource{}}),
		src("pr-conflicts", eventsources.Spec{Conflicts: &eventsources.ConflictsSource{Author: ptr("app/k5s-bot"), SkipLabels: []string{"ai-triage"}}}),
	}
}

func defaultTrigger() *orchestrator.AcceptedTrigger {
	return &orchestrator.AcceptedTrigger{
		Name:      "github-review",
		SessionID: "github:acme/widgets#7",
		Reply: &catalog.RenderedReply{
			GitHub: &catalog.RenderedGitHubReply{
				Repository: "acme/widgets", IssueNumber: 7, Ack: "Starting a review…", SessionPage: true, Result: true, RemoveLabel: "ai-review",
			},
		},
	}
}

// fakeCel stands in for the orchestrator's CEL (/events/prefilter), which is
// tested in Go elsewhere (internal/catalog, internal/facade). It understands
// exactly the expression shapes the test sources use -- a body path, or a
// body path == "literal" -- with CEL's semantics for them: a missing key is an
// evaluation error, and a JSON integer is an `int`, sent as its decimal
// string.
func fakeCel(expr string, envelope catalog.Envelope) orchestrator.CelResult {
	read := func(path string) (any, bool) {
		var v any = map[string]any{"body": envelope.Body}
		for _, key := range strings.Split(path, ".") {
			m, ok := v.(map[string]any)
			if !ok {
				return nil, false
			}
			if v, ok = m[key]; !ok {
				return nil, false
			}
		}
		return v, true
	}
	missing := func(path string) orchestrator.CelResult {
		return orchestrator.CelResult{Error: "no such key: " + path}
	}
	if m := regexp.MustCompile(`^(body(?:\.\w+)+) == "(.*)"$`).FindStringSubmatch(expr); m != nil {
		v, ok := read(m[1])
		if !ok {
			return missing(m[1])
		}
		return orchestrator.CelResult{OK: true, Type: "bool", Value: v == m[2]}
	}
	m := regexp.MustCompile(`^(body(?:\.\w+)+)$`).FindStringSubmatch(expr)
	if m == nil {
		panic("fakeCel does not understand " + expr)
	}
	v, ok := read(m[1])
	if !ok {
		return missing(m[1])
	}
	switch value := v.(type) {
	case string:
		return orchestrator.CelResult{OK: true, Type: "string", Value: value}
	case bool:
		return orchestrator.CelResult{OK: true, Type: "bool", Value: value}
	case float64:
		if value == float64(int64(value)) {
			return orchestrator.CelResult{OK: true, Type: "int", Value: fmt.Sprintf("%d", int64(value))}
		}
	}
	return orchestrator.CelResult{OK: true, Type: "dyn", Value: v}
}

func fakePrefilter(envelope catalog.Envelope, sender *orchestrator.SenderExpressions) orchestrator.PrefilterResult {
	results := map[string]orchestrator.CelResult{}
	if sender != nil {
		for field, expr := range map[string]string{
			"loginFrom": sender.LoginFrom, "isBotFrom": sender.IsBotFrom,
			"repositoryFrom": sender.RepositoryFrom, "accountIdFrom": sender.AccountIDFrom,
		} {
			if expr != "" {
				results[field] = fakeCel(expr, envelope)
			}
		}
	}
	return orchestrator.PrefilterResult{CouldMatch: true, Sender: results}
}

type submitCall struct {
	envelope    catalog.Envelope
	sender      *orchestrator.SenderClaims
	traceparent string
}

type prefilterCall struct {
	envelope catalog.Envelope
	sender   orchestrator.SenderExpressions
}

type invokeCall struct{ request, sessionID, flow string }

type forwardCall struct {
	runID, sessionID string
	req              orchestrator.OpencodeRequest
}

// fakeOrchestrator is the orchestrator client. Each behaviour is a field a
// test may replace; every call is recorded.
type fakeOrchestrator struct {
	mu         sync.Mutex
	submits    []submitCall
	prefilters []prefilterCall
	compiles   [][]string
	invokes    []invokeCall
	forwards   []forwardCall
	streams    [][2]string

	submit          func(catalog.Envelope) (orchestrator.EventSubmitResult, error)
	prefilter       func(catalog.Envelope, *orchestrator.SenderExpressions) (orchestrator.PrefilterResult, error)
	compile         func([]string) (map[string]string, error)
	invoke          func(request string) orchestrator.InvokeResult
	checkLive       func(sessionID string) orchestrator.LiveStatus
	openEventStream func(runID, sessionID string) (*http.Response, error)
	forwardOpencode func(req orchestrator.OpencodeRequest) (orchestrator.OpencodeForwardResult, error)
}

func newFakeOrchestrator() *fakeOrchestrator {
	return &fakeOrchestrator{
		submit: func(catalog.Envelope) (orchestrator.EventSubmitResult, error) {
			return orchestrator.EventSubmitResult{Kind: orchestrator.SubmitAccepted, ID: "inv-1", Trigger: defaultTrigger()}, nil
		},
		prefilter: func(e catalog.Envelope, s *orchestrator.SenderExpressions) (orchestrator.PrefilterResult, error) {
			return fakePrefilter(e, s), nil
		},
		// Everything the test sources use compiles unless a test says otherwise.
		compile: func([]string) (map[string]string, error) { return map[string]string{}, nil },
		invoke: func(string) orchestrator.InvokeResult {
			return orchestrator.InvokeResult{Status: orchestrator.StatusSucceeded, Result: "Follow-up done."}
		},
		checkLive: func(string) orchestrator.LiveStatus { return orchestrator.LiveStatus{} },
	}
}

func (f *fakeOrchestrator) SubmitEvent(_ context.Context, event catalog.Envelope, sender *orchestrator.SenderClaims, traceparent string) (orchestrator.EventSubmitResult, error) {
	f.mu.Lock()
	f.submits = append(f.submits, submitCall{event, sender, traceparent})
	fn := f.submit
	f.mu.Unlock()
	return fn(event)
}

func (f *fakeOrchestrator) Poll(context.Context, string, orchestrator.PollHooks) orchestrator.InvokeResult {
	panic("the server never polls: a run's turn is polled by its workflow")
}

func (f *fakeOrchestrator) Compile(_ context.Context, expressions []string) (map[string]string, error) {
	f.mu.Lock()
	f.compiles = append(f.compiles, append([]string(nil), expressions...))
	fn := f.compile
	f.mu.Unlock()
	return fn(expressions)
}

func (f *fakeOrchestrator) Prefilter(_ context.Context, envelope catalog.Envelope, sender *orchestrator.SenderExpressions) (orchestrator.PrefilterResult, error) {
	f.mu.Lock()
	f.prefilters = append(f.prefilters, prefilterCall{envelope, *sender})
	fn := f.prefilter
	f.mu.Unlock()
	return fn(envelope, sender)
}

func (f *fakeOrchestrator) Invoke(_ context.Context, request, sessionID, flow string, _ orchestrator.PollHooks) orchestrator.InvokeResult {
	f.mu.Lock()
	f.invokes = append(f.invokes, invokeCall{request, sessionID, flow})
	fn := f.invoke
	f.mu.Unlock()
	return fn(request)
}

func (f *fakeOrchestrator) CheckLive(_ context.Context, sessionID string) orchestrator.LiveStatus {
	return f.checkLive(sessionID)
}

func (f *fakeOrchestrator) OpenEventStream(_ context.Context, runID, sessionID string) (*http.Response, error) {
	f.mu.Lock()
	f.streams = append(f.streams, [2]string{runID, sessionID})
	f.mu.Unlock()
	return f.openEventStream(runID, sessionID)
}

func (f *fakeOrchestrator) ForwardOpencode(_ context.Context, runID, sessionID string, r orchestrator.OpencodeRequest) (orchestrator.OpencodeForwardResult, error) {
	f.mu.Lock()
	f.forwards = append(f.forwards, forwardCall{runID, sessionID, r})
	f.mu.Unlock()
	return f.forwardOpencode(r)
}

func (f *fakeOrchestrator) submitted() []submitCall {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]submitCall(nil), f.submits...)
}

func (f *fakeOrchestrator) compileCalls() [][]string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([][]string(nil), f.compiles...)
}

type comment struct {
	owner, repo string
	number      int
	body        string
}

// fakeGitHub records comments; the rest of runs.GitHub is never reached from
// the HTTP surface.
type fakeGitHub struct {
	runs.GitHub
	mu       sync.Mutex
	comments []comment
}

func (g *fakeGitHub) PostIssueComment(_ context.Context, owner, repo string, number int, body string) (int64, error) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.comments = append(g.comments, comment{owner, repo, number, body})
	return int64(1000 + len(g.comments)), nil
}

func (g *fakeGitHub) posted() []comment {
	g.mu.Lock()
	defer g.mu.Unlock()
	return append([]comment(nil), g.comments...)
}

var _ runs.GitHub = (*fakeGitHub)(nil)

// fakeRuns records the runs started.
type fakeRuns struct {
	mu      sync.Mutex
	started []runs.EventRunInput
}

func (r *fakeRuns) StartEventRun(_ context.Context, in runs.EventRunInput) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.started = append(r.started, in)
	return nil
}

func (r *fakeRuns) ListHeld(context.Context) ([]runs.HeldMemo, error) { return nil, nil }

func (r *fakeRuns) all() []runs.EventRunInput {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]runs.EventRunInput(nil), r.started...)
}

type secretRead struct {
	name, key string
	refresh   bool
}

type fakeSecrets struct {
	mu     sync.Mutex
	values map[string]string
	reads  []secretRead
	get    func(name, key string, refresh bool) (string, bool)
}

func (s *fakeSecrets) Get(_ context.Context, name, key string, refresh bool) (string, bool) {
	s.mu.Lock()
	s.reads = append(s.reads, secretRead{name, key, refresh})
	get := s.get
	s.mu.Unlock()
	if get != nil {
		return get(name, key, refresh)
	}
	v, ok := s.values[name+"/"+key]
	return v, ok
}

func (s *fakeSecrets) readCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.reads)
}

type tickAuthFunc func(token string) (string, bool)

func (f tickAuthFunc) Authenticate(_ context.Context, token string) (string, bool) { return f(token) }

type resolveCall struct {
	login string
	isBot bool
	repo  *identity.RepoContext
}

// recordingResolver wraps the static allowlist, recording every lookup.
type recordingResolver struct {
	inner *identity.StaticResolver
	mu    sync.Mutex
	calls []resolveCall
}

func (r *recordingResolver) Resolve(ctx context.Context, login string, isBot bool, repo *identity.RepoContext) *identity.Identity {
	r.mu.Lock()
	r.calls = append(r.calls, resolveCall{login, isBot, repo})
	r.mu.Unlock()
	return r.inner.Resolve(ctx, login, isBot, repo)
}

func (r *recordingResolver) resolved() []resolveCall {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]resolveCall(nil), r.calls...)
}

type subjectsFunc func(provider, accountID string) ([]string, error)

func (f subjectsFunc) FindSubjectsByAccount(_ context.Context, provider, accountID string) ([]string, error) {
	return f(provider, accountID)
}

// fakeClaudeStore is a claudeauth.Store whose WaitForCompletion answers
// from `linked`.
type fakeClaudeStore struct {
	linked bool
}

func (s *fakeClaudeStore) Get(context.Context, string, claudeauth.Kind) (*claudeauth.Record, error) {
	return nil, nil
}
func (s *fakeClaudeStore) Set(context.Context, string, claudeauth.Record) error { return nil }
func (s *fakeClaudeStore) WaitForCompletion(_ context.Context, _ string, _ time.Duration, kind claudeauth.Kind) (*claudeauth.Record, error) {
	if !s.linked {
		return nil, nil
	}
	return &claudeauth.Record{Kind: kind, Token: "t"}, nil
}
func (s *fakeClaudeStore) Delete(context.Context, string, claudeauth.Kind) error { return nil }
func (s *fakeClaudeStore) Rekey(context.Context, string, string, claudeauth.Kind) (claudeauth.RekeyResult, error) {
	return claudeauth.RekeyMoved, nil
}
func (s *fakeClaudeStore) CreateWritebackToken(context.Context, string, time.Duration) (string, string, error) {
	return "", "", errors.New("unused")
}
func (s *fakeClaudeStore) ResolveWritebackToken(context.Context, string) (string, error) {
	return "", nil
}

// harness is one gateway behind an httptest server.
type harness struct {
	t        *testing.T
	srv      *Server
	http     *httptest.Server
	orch     *fakeOrchestrator
	gh       *fakeGitHub
	runs     *fakeRuns
	secrets  *fakeSecrets
	resolver *recordingResolver
	pages    *sessionpage.MemoryStore

	mu   sync.Mutex
	logs []string
}

func start(t *testing.T, override ...func(*Options)) *harness {
	t.Helper()
	h := &harness{
		t:       t,
		orch:    newFakeOrchestrator(),
		gh:      &fakeGitHub{},
		runs:    &fakeRuns{},
		secrets: &fakeSecrets{values: testSecrets},
		resolver: &recordingResolver{inner: identity.NewStaticResolver(
			map[string]identity.Identity{"alice": {Subject: "alice", Roles: []string{"reporter"}}}, "agent-controller[bot]")},
		pages: sessionpage.NewMemoryStore(),
	}
	opts := Options{
		EventSources:      eventsources.NewStaticRegistry(testSources(), func(string) {}),
		Secrets:           h.secrets,
		TickAuthenticator: tickAuthFunc(func(token string) (string, bool) { u, ok := tickIdentities[token]; return u, ok }),
		TickNamespace:     "agents",
		IdentityResolver:  h.resolver,
		Orchestrator:      h.orch,
		GitHub:            h.gh,
		SessionPages:      h.pages,
		PublicBaseURL:     "https://gateway.example.com",
		Runs:              h.runs,
		Logf: func(line string) {
			h.mu.Lock()
			h.logs = append(h.logs, line)
			h.mu.Unlock()
		},
		Report: func(err error) {
			h.mu.Lock()
			h.logs = append(h.logs, "background error: "+err.Error())
			h.mu.Unlock()
		},
	}
	for _, o := range override {
		o(&opts)
	}
	h.srv = New(opts)
	h.http = httptest.NewServer(h.srv)
	t.Cleanup(func() {
		h.http.Close()
		h.settle()
	})
	return h
}

// settle waits for the work requests left running after their response.
func (h *harness) settle() {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	require.NoError(h.t, h.srv.Shutdown(ctx))
}

func (h *harness) log() string {
	h.mu.Lock()
	defer h.mu.Unlock()
	return strings.Join(h.logs, "\n")
}

var noRedirects = &http.Client{CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}

func (h *harness) do(method, path string, headers map[string]string, body string) *http.Response {
	h.t.Helper()
	req, err := http.NewRequest(method, h.http.URL+path, strings.NewReader(body))
	require.NoError(h.t, err)
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	res, err := noRedirects.Do(req)
	require.NoError(h.t, err)
	h.t.Cleanup(func() { _ = res.Body.Close() })
	return res
}

func readAll(t *testing.T, res *http.Response) string {
	t.Helper()
	b, err := io.ReadAll(res.Body)
	require.NoError(t, err)
	return string(b)
}

func hmacHex(secret, data string) string {
	mac := hmac.New(sha256.New, []byte(secret))
	mac.Write([]byte(data))
	return hex.EncodeToString(mac.Sum(nil))
}

func githubPayload() map[string]any {
	return map[string]any{
		"action":       "labeled",
		"label":        map[string]any{"name": "ai-review"},
		"repository":   map[string]any{"full_name": "acme/widgets"},
		"sender":       map[string]any{"login": "alice", "type": "User"},
		"pull_request": map[string]any{"number": float64(7)},
	}
}

func mustJSON(v any) string {
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(v); err != nil {
		panic(err)
	}
	return strings.TrimSuffix(buf.String(), "\n")
}

type postOpts struct {
	source    string
	signature *string // nil: a valid one; "" (via noSignature): none
	headers   map[string]string
}

var noSignature = ptr("")

func (h *harness) postGithub(payload any, o postOpts) *http.Response {
	h.t.Helper()
	body := mustJSON(payload)
	headers := map[string]string{
		"content-type":      "application/json",
		"x-github-event":    "pull_request",
		"x-github-delivery": "delivery-123",
	}
	for k, v := range o.headers {
		headers[k] = v
	}
	switch {
	case o.signature == nil:
		headers["x-hub-signature-256"] = "sha256=" + hmacHex("gh-secret", body)
	case *o.signature != "":
		headers["x-hub-signature-256"] = *o.signature
	}
	source := o.source
	if source == "" {
		source = "github"
	}
	return h.do(http.MethodPost, "/webhooks/"+source, headers, body)
}
