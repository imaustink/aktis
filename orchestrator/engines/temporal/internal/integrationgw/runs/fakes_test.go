package runs

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"time"

	"github.com/aktisai/orchestrator/engines/temporal/internal/catalog"
	"github.com/aktisai/orchestrator/engines/temporal/internal/integrationgw/claudeauth"
	"github.com/aktisai/orchestrator/engines/temporal/internal/integrationgw/eventsources"
	"github.com/aktisai/orchestrator/engines/temporal/internal/integrationgw/github"
	"github.com/aktisai/orchestrator/engines/temporal/internal/integrationgw/identity"
	"github.com/aktisai/orchestrator/engines/temporal/internal/integrationgw/orchestrator"
	"github.com/aktisai/orchestrator/engines/temporal/internal/integrationgw/sessionpage"
)

// Fakes for the run effects' collaborators, shared by the effects tests and
// the dev-server tests (the port of server.test.ts's harness).

func strp(s string) *string { return &s }

// testSources is server.test.ts's SOURCES, the kinds the run effects read.
func testSources() []eventsources.EventSource {
	hmac := &eventsources.WebhookSource{Verify: eventsources.WebhookVerify{
		Scheme: eventsources.VerifyHMACSHA256, Header: "x-hub-signature-256", Prefix: "sha256=",
		SecretRef: eventsources.SecretKeySelector{Name: "gh", Key: "secret"},
	}}
	return []eventsources.EventSource{
		{Metadata: eventsources.ObjectMeta{Name: "github"}, Spec: eventsources.Spec{Webhook: hmac}},
		{Metadata: eventsources.ObjectMeta{Name: "nightly"}, Spec: eventsources.Spec{Cron: &eventsources.CronSource{Schedule: "0 7 * * *"}}},
		// docs/adr/0052 §1: receives the gateway's own run-completion events.
		{Metadata: eventsources.ObjectMeta{Name: "runs"}, Spec: eventsources.Spec{Run: &eventsources.RunSource{}}},
		{Metadata: eventsources.ObjectMeta{Name: "pr-conflicts"}, Spec: eventsources.Spec{Conflicts: &eventsources.ConflictsSource{
			Author: strp("app/k5s-bot"), SkipLabels: []string{"ai-triage"},
		}}},
	}
}

// fastSources serves testSources with pr-conflicts sweeping every
// `interval` instead of the 60s minimum a CR can ask for, and drops a source
// once gone() says so.
type fastSources struct {
	reg      *eventsources.StaticRegistry
	interval time.Duration
	mu       sync.Mutex
	gone     map[string]bool
}

func newFastSources(interval time.Duration) *fastSources {
	return &fastSources{reg: eventsources.NewStaticRegistry(testSources(), func(string) {}), interval: interval, gone: map[string]bool{}}
}

func (f *fastSources) remove(name string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.gone[name] = true
}

func (f *fastSources) Get(name string) (*eventsources.Source, bool) {
	f.mu.Lock()
	gone := f.gone[name]
	f.mu.Unlock()
	if gone {
		return nil, false
	}
	s, ok := f.reg.Get(name)
	if ok && s.Kind == eventsources.KindConflicts && f.interval > 0 {
		c := *s.Conflicts
		c.Interval = f.interval
		cp := *s
		cp.Conflicts = &c
		return &cp, true
	}
	return s, ok
}

func (f *fastSources) All() []*eventsources.Source { return f.reg.All() }

// recorder keeps an ordered log of side effects, as server.test.ts's `order`.
type recorder struct {
	mu    sync.Mutex
	order []string
	logs  []string
	errs  []error
}

func (r *recorder) add(s string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.order = append(r.order, s)
}

func (r *recorder) Order() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]string{}, r.order...)
}

func (r *recorder) logf(line string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.logs = append(r.logs, line)
}

func (r *recorder) report(err error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.errs = append(r.errs, err)
}

func (r *recorder) Logs() string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return strings.Join(r.logs, "\n")
}

func (r *recorder) Reported() []error {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]error{}, r.errs...)
}

type commentCall struct {
	Owner, Repo string
	Number      int
	Body        string
}

// fakeGitHub is GitHub with every call recorded; each behaviour is a field a
// test may replace.
type fakeGitHub struct {
	rec    *recorder
	mu     sync.Mutex
	nextID int64

	comments   []commentCall
	edits      []commentCall
	removed    []commentCall
	addLabels  [][]string
	assignees  [][]string
	stateCalls []IssueRef
	checkCalls []string
	prCalls    int
	searches   int
	actorCalls int
	workCalls  [][]string

	PostErr      func(n int) error // nth post (1-based); nil = ok
	UpdateErr    func() error
	RemoveErr    func(n int) error
	AddLabelsErr func() error
	IssueState   func(owner, repo string, number int) (github.IssueState, error)
	Search       func() ([]github.PullRequestRef, error)
	PullRequest  func(owner, repo string, number int) (*github.PullRequestState, error)
	Actors       func() (map[string]string, error)
	OpenWork     func() (github.OpenWork, error)
	Checks       func(sha string) (github.CommitChecks, error)
}

func newFakeGitHub(rec *recorder) *fakeGitHub { return &fakeGitHub{rec: rec, nextID: 1000} }

func firstLine(s string) string { return strings.SplitN(s, "\n", 2)[0] }

func (g *fakeGitHub) PostIssueComment(_ context.Context, owner, repo string, n int, body string) (int64, error) {
	g.mu.Lock()
	call := len(g.comments) + 1
	g.comments = append(g.comments, commentCall{owner, repo, n, body})
	fail := g.PostErr
	g.mu.Unlock()
	if fail != nil {
		if err := fail(call); err != nil {
			return 0, err
		}
	}
	g.rec.add("comment:" + firstLine(body))
	g.mu.Lock()
	defer g.mu.Unlock()
	g.nextID++
	return g.nextID - 1, nil
}

func (g *fakeGitHub) Comments() []commentCall {
	g.mu.Lock()
	defer g.mu.Unlock()
	return append([]commentCall{}, g.comments...)
}

func (g *fakeGitHub) Edits() []commentCall {
	g.mu.Lock()
	defer g.mu.Unlock()
	return append([]commentCall{}, g.edits...)
}

func (g *fakeGitHub) Removed() []commentCall {
	g.mu.Lock()
	defer g.mu.Unlock()
	return append([]commentCall{}, g.removed...)
}

func (g *fakeGitHub) UpdateIssueComment(_ context.Context, owner, repo string, id int64, body string) error {
	g.mu.Lock()
	g.edits = append(g.edits, commentCall{owner, repo, int(id), body})
	fail := g.UpdateErr
	g.mu.Unlock()
	if fail != nil {
		if err := fail(); err != nil {
			return err
		}
	}
	g.rec.add(fmt.Sprintf("edit:%d", id))
	return nil
}

func (g *fakeGitHub) RemoveIssueLabel(_ context.Context, owner, repo string, n int, label string) error {
	g.mu.Lock()
	g.removed = append(g.removed, commentCall{owner, repo, n, label})
	call := len(g.removed)
	fail := g.RemoveErr
	g.mu.Unlock()
	if fail != nil {
		if err := fail(call); err != nil {
			return err
		}
	}
	g.rec.add("removeLabel")
	return nil
}

func (g *fakeGitHub) AddIssueLabels(_ context.Context, _, _ string, _ int, labels []string) error {
	g.mu.Lock()
	g.addLabels = append(g.addLabels, labels)
	fail := g.AddLabelsErr
	g.mu.Unlock()
	if fail != nil {
		if err := fail(); err != nil {
			return err
		}
	}
	g.rec.add("addLabels:" + strings.Join(labels, ","))
	return nil
}

func (g *fakeGitHub) AddIssueAssignees(_ context.Context, _, _ string, _ int, logins []string) error {
	g.mu.Lock()
	g.assignees = append(g.assignees, logins)
	g.mu.Unlock()
	g.rec.add("assign:" + strings.Join(logins, ","))
	return nil
}

func (g *fakeGitHub) GetIssueState(_ context.Context, owner, repo string, n int) (github.IssueState, error) {
	g.mu.Lock()
	g.stateCalls = append(g.stateCalls, IssueRef{owner, repo, n})
	fn := g.IssueState
	g.mu.Unlock()
	if fn != nil {
		return fn(owner, repo, n)
	}
	return github.IssueOpen, nil
}

func (g *fakeGitHub) StateCalls() []IssueRef {
	g.mu.Lock()
	defer g.mu.Unlock()
	return append([]IssueRef{}, g.stateCalls...)
}

func (g *fakeGitHub) setIssueState(fn func(owner, repo string, n int) (github.IssueState, error)) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.IssueState = fn
}

// issueClosed: issue `closed` reads closed, every other one open.
func (g *fakeGitHub) issueClosed(closed int) {
	g.setIssueState(func(_, _ string, n int) (github.IssueState, error) {
		if n == closed {
			return github.IssueClosed, nil
		}
		return github.IssueOpen, nil
	})
}

func (g *fakeGitHub) SearchOpenPullRequests(context.Context, string) ([]github.PullRequestRef, error) {
	g.mu.Lock()
	g.searches++
	fn := g.Search
	g.mu.Unlock()
	if fn != nil {
		return fn()
	}
	return nil, nil
}

func (g *fakeGitHub) Searches() int {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.searches
}

func (g *fakeGitHub) GetPullRequest(_ context.Context, owner, repo string, n int) (*github.PullRequestState, error) {
	g.mu.Lock()
	g.prCalls++
	fn := g.PullRequest
	g.mu.Unlock()
	if fn != nil {
		return fn(owner, repo, n)
	}
	return nil, nil
}

func (g *fakeGitHub) setPullRequest(fn func(owner, repo string, n int) (*github.PullRequestState, error)) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.PullRequest = fn
}

func (g *fakeGitHub) PRCalls() int {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.prCalls
}

func (g *fakeGitHub) GetAssignmentActors(context.Context, string, string, int) (map[string]string, error) {
	g.mu.Lock()
	g.actorCalls++
	fn := g.Actors
	g.mu.Unlock()
	if fn != nil {
		return fn()
	}
	return map[string]string{}, nil
}

func (g *fakeGitHub) ListOpenWork(_ context.Context, _, _ string, labels []string) (github.OpenWork, error) {
	g.mu.Lock()
	g.workCalls = append(g.workCalls, labels)
	fn := g.OpenWork
	g.mu.Unlock()
	if fn != nil {
		return fn()
	}
	return github.OpenWork{PullRequests: []int{}, Issues: []int{}}, nil
}

func (g *fakeGitHub) GetCommitChecks(_ context.Context, _, _ string, sha string) (github.CommitChecks, error) {
	g.mu.Lock()
	g.checkCalls = append(g.checkCalls, sha)
	fn := g.Checks
	g.mu.Unlock()
	if fn != nil {
		return fn(sha)
	}
	return github.CommitChecks{}, nil
}

func (g *fakeGitHub) setChecks(fn func(sha string) (github.CommitChecks, error)) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.Checks = fn
}

func (g *fakeGitHub) CheckCalls() []string {
	g.mu.Lock()
	defer g.mu.Unlock()
	return append([]string{}, g.checkCalls...)
}

type submitCall struct {
	Envelope    catalog.Envelope
	Sender      *orchestrator.SenderClaims
	Traceparent string
}

// fakeOrchestrator is the orchestrator client: Submit answers each event,
// Poll each turn (both replaceable mid-test).
type fakeOrchestrator struct {
	rec     *recorder
	mu      sync.Mutex
	submits []submitCall
	polls   []string
	Submit  func(n int, e catalog.Envelope) (orchestrator.EventSubmitResult, error)
	PollFn  func(ctx context.Context, id string, hooks orchestrator.PollHooks) orchestrator.InvokeResult
}

func (o *fakeOrchestrator) SubmitEvent(_ context.Context, e catalog.Envelope, sender *orchestrator.SenderClaims, tp string) (orchestrator.EventSubmitResult, error) {
	o.mu.Lock()
	o.submits = append(o.submits, submitCall{e, sender, tp})
	n := len(o.submits)
	fn := o.Submit
	o.mu.Unlock()
	if fn == nil {
		return orchestrator.EventSubmitResult{Kind: orchestrator.SubmitIgnored}, nil
	}
	return fn(n, e)
}

func (o *fakeOrchestrator) setSubmit(fn func(n int, e catalog.Envelope) (orchestrator.EventSubmitResult, error)) {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.Submit = fn
}

func (o *fakeOrchestrator) setPoll(fn func(ctx context.Context, id string, hooks orchestrator.PollHooks) orchestrator.InvokeResult) {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.PollFn = fn
}

func (o *fakeOrchestrator) Submits() []submitCall {
	o.mu.Lock()
	defer o.mu.Unlock()
	return append([]submitCall{}, o.submits...)
}

// RunEvents are the submitted run events, in order.
func (o *fakeOrchestrator) RunEvents() []catalog.Envelope {
	var out []catalog.Envelope
	for _, s := range o.Submits() {
		if s.Envelope.Kind == "run" {
			out = append(out, s.Envelope)
		}
	}
	return out
}

func (o *fakeOrchestrator) Poll(ctx context.Context, id string, hooks orchestrator.PollHooks) orchestrator.InvokeResult {
	o.mu.Lock()
	o.polls = append(o.polls, id)
	fn := o.PollFn
	o.mu.Unlock()
	o.rec.add("poll")
	if fn != nil {
		return fn(ctx, id, hooks)
	}
	return orchestrator.InvokeResult{Status: orchestrator.StatusSucceeded, Result: "Looks good."}
}

func (o *fakeOrchestrator) Polls() []string {
	o.mu.Lock()
	defer o.mu.Unlock()
	return append([]string{}, o.polls...)
}

// accepting answers the first submits with these triggers (ids inv-1...),
// then "ignored": server.test.ts's chain().
func accepting(triggers ...orchestrator.AcceptedTrigger) func(n int, e catalog.Envelope) (orchestrator.EventSubmitResult, error) {
	return func(n int, _ catalog.Envelope) (orchestrator.EventSubmitResult, error) {
		if n > len(triggers) {
			return orchestrator.EventSubmitResult{Kind: orchestrator.SubmitIgnored}, nil
		}
		t := triggers[n-1]
		return orchestrator.EventSubmitResult{Kind: orchestrator.SubmitAccepted, ID: fmt.Sprintf("inv-%d", n), Trigger: &t}, nil
	}
}

// fakeResolver verifies the logins in `known`; Next, when set, answers the
// next calls first.
type fakeResolver struct {
	mu    sync.Mutex
	known map[string]bool
	next  []bool
	calls []string
	repos []*identity.RepoContext
}

func newFakeResolver(logins ...string) *fakeResolver {
	r := &fakeResolver{known: map[string]bool{}}
	for _, l := range logins {
		r.known[l] = true
	}
	return r
}

func (r *fakeResolver) Resolve(_ context.Context, login string, _ bool, repo *identity.RepoContext) *identity.Identity {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.calls = append(r.calls, login)
	r.repos = append(r.repos, repo)
	ok := r.known[login]
	if len(r.next) > 0 {
		ok, r.next = r.next[0], r.next[1:]
	}
	if !ok {
		return nil
	}
	return &identity.Identity{Subject: login, Roles: []string{"reporter"}}
}

func (r *fakeResolver) thenAnswer(answers ...bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.next = append(r.next, answers...)
}

func (r *fakeResolver) Calls() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]string{}, r.calls...)
}

type mapSecrets map[string]string

func (m mapSecrets) Get(_ context.Context, name, key string, _ bool) (string, bool) {
	v, ok := m[name+"/"+key]
	return v, ok && v != ""
}

type fakeSubjects struct {
	subjects []string
	err      error
	calls    [][2]string
}

func (f *fakeSubjects) FindSubjectsByAccount(_ context.Context, provider, accountID string) ([]string, error) {
	f.calls = append(f.calls, [2]string{provider, accountID})
	return f.subjects, f.err
}

// fakeClaudeStore implements claudeauth.Store; only WaitForCompletion does
// anything.
type fakeClaudeStore struct {
	mu     sync.Mutex
	record *claudeauth.Record
	waits  []string
}

func (s *fakeClaudeStore) Get(context.Context, string, claudeauth.Kind) (*claudeauth.Record, error) {
	return nil, nil
}
func (s *fakeClaudeStore) Set(context.Context, string, claudeauth.Record) error { return nil }
func (s *fakeClaudeStore) WaitForCompletion(_ context.Context, subject string, timeout time.Duration, kind claudeauth.Kind) (*claudeauth.Record, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.waits = append(s.waits, fmt.Sprintf("%s %s %s", subject, timeout, kind))
	return s.record, nil
}
func (s *fakeClaudeStore) Delete(context.Context, string, claudeauth.Kind) error { return nil }
func (s *fakeClaudeStore) Rekey(context.Context, string, string, claudeauth.Kind) (claudeauth.RekeyResult, error) {
	return claudeauth.RekeyNotFound, nil
}
func (s *fakeClaudeStore) CreateWritebackToken(context.Context, string, time.Duration) (string, string, error) {
	return "", "", errors.New("not implemented")
}
func (s *fakeClaudeStore) ResolveWritebackToken(context.Context, string) (string, error) {
	return "", nil
}

func (s *fakeClaudeStore) Waits() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]string{}, s.waits...)
}

// fakeStarter is a RunStarter that records starts (and may fail them).
type fakeStarter struct {
	mu     sync.Mutex
	starts []EventRunInput
	held   []HeldMemo
	err    error
}

func (s *fakeStarter) StartEventRun(_ context.Context, in EventRunInput) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.starts = append(s.starts, in)
	return s.err
}

func (s *fakeStarter) ListHeld(context.Context) ([]HeldMemo, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.held, nil
}

// replyServer captures `reply.http` callbacks.
type replyServer struct {
	*httptest.Server
	mu    sync.Mutex
	calls []replyCall
	rec   *recorder
}

type replyCall struct {
	Path    string
	Body    string
	Headers http.Header
}

func newReplyServer(rec *recorder) *replyServer {
	s := &replyServer{rec: rec}
	s.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		s.mu.Lock()
		s.calls = append(s.calls, replyCall{r.URL.Path, string(b), r.Header.Clone()})
		s.mu.Unlock()
		rec.add("http")
		w.WriteHeader(http.StatusNoContent)
	}))
	return s
}

func (s *replyServer) Calls() []replyCall {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]replyCall{}, s.calls...)
}

// effectsHarness is RunEffects over the fakes.
type effectsHarness struct {
	rec      *recorder
	gh       *fakeGitHub
	orch     *fakeOrchestrator
	resolver *fakeResolver
	pages    *sessionpage.MemoryStore
	starter  *fakeStarter
	reply    *replyServer
	sources  *fastSources
	claude   *fakeClaudeStore
	subjects *fakeSubjects
	opts     EffectsOptions
}

func newEffectsHarness(mod ...func(*EffectsOptions)) (*effectsHarness, *RunEffects) {
	rec := &recorder{}
	h := &effectsHarness{
		rec:      rec,
		gh:       newFakeGitHub(rec),
		orch:     &fakeOrchestrator{rec: rec},
		resolver: newFakeResolver("alice"),
		pages:    sessionpage.NewMemoryStore(),
		starter:  &fakeStarter{},
		reply:    newReplyServer(rec),
		sources:  newFastSources(0),
		claude:   &fakeClaudeStore{},
	}
	n := 0
	h.opts = EffectsOptions{
		EventSources:     h.sources,
		Secrets:          mapSecrets{"callback/secret": "callback-secret"},
		IdentityResolver: h.resolver,
		Orchestrator:     h.orch,
		GitHub:           h.gh,
		SessionPages:     h.pages,
		PublicBaseURL:    "https://gateway.example.com",
		Runs:             h.starter,
		Logf:             rec.logf,
		Report:           rec.report,
		Now:              func() time.Time { return time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC) },
		NewID: func() string {
			n++
			return fmt.Sprintf("00000000-0000-4000-8000-%012d", n)
		},
	}
	for _, m := range mod {
		m(&h.opts)
	}
	return h, NewRunEffects(h.opts)
}

// defaultTrigger is server.test.ts's DEFAULT_TRIGGER, its reply.http aimed
// at url.
func defaultTrigger(url string) orchestrator.AcceptedTrigger {
	return orchestrator.AcceptedTrigger{
		Name:      "github-review",
		SessionID: "github:acme/widgets#7",
		Reply: &catalog.RenderedReply{
			GitHub: &catalog.RenderedGitHubReply{
				Repository: "acme/widgets", IssueNumber: 7, Ack: "Starting a review…",
				SessionPage: true, Result: true, RemoveLabel: "ai-review",
			},
			HTTP: &catalog.EventHTTPReply{URL: url + "/results", SecretRef: &catalog.EventSecretKeySelector{Name: "callback", Key: "secret"}},
		},
	}
}

// webhookEnvelope is the delivery server.test.ts posts, as relayed.
func webhookEnvelope(id string) catalog.Envelope {
	return catalog.Envelope{
		Source: "github", Kind: "webhook", ID: id, Time: "2026-01-01T00:00:00.000Z",
		Headers:    map[string]string{"x-github-event": "pull_request"},
		Body:       map[string]any{"action": "labeled", "sender": map[string]any{"login": "alice"}},
		Sender:     map[string]any{"login": "alice", "isBot": false},
		Repository: "acme/widgets",
	}
}
