// Package sessionpage is the integration gateway's server-rendered "session
// page" (issue #81, extended by ADR 0026's live tunnel): a minimal page, scoped
// to one session, that a trigger's ack comment links to (when the trigger
// declares `reply.github.sessionPage`) so a caller can watch the run's turn
// history and send follow-up prompts without posting another GitHub comment.
//
// It holds the page store (in-memory or Redis, wire-compatible with the
// TypeScript gateway's `sessionPage:` key space) and the HTML renderer.
package sessionpage

import (
	"context"
	"crypto/rand"
	"encoding/base64"
	"sync"
	"time"
)

// TurnStatus is the lifecycle state of one turn.
type TurnStatus string

// Turn statuses, as stored in Redis.
const (
	TurnPending   TurnStatus = "pending"
	TurnSucceeded TurnStatus = "succeeded"
	TurnFailed    TurnStatus = "failed"
)

// Turn is one request/response pair within a session's history. Timestamps
// are RFC 3339 strings with millisecond precision in UTC (JavaScript's
// `Date.prototype.toISOString`), kept as strings so a stored entry round-trips
// byte-for-byte between the Go and TypeScript gateways.
type Turn struct {
	Request     string     `json:"request"`
	Status      TurnStatus `json:"status"`
	Result      string     `json:"result,omitempty"`
	Error       string     `json:"error,omitempty"`
	StartedAt   string     `json:"startedAt"`
	CompletedAt string     `json:"completedAt,omitempty"`
}

// Live is the cached live-session tunnel info (ADR 0026), so a repeat page
// load or prompt doesn't need to rediscover it. AgentRunID is refreshed on
// every page load from agent-orchestrator's own real-time liveness probe;
// OpencodeSessionID (opencode's OWN session id, e.g. "ses_abc123" -- unrelated
// to [Entry.SessionID]) is discovered lazily, once, the first time a prompt is
// actually submitted through the live tunnel.
type Live struct {
	AgentRunID        string `json:"agentRunId"`
	OpencodeSessionID string `json:"opencodeSessionId,omitempty"`
}

// IssueRef is the GitHub issue a session's follow-ups reply to.
type IssueRef struct {
	Owner       string
	Repo        string
	IssueNumber int
}

// Entry is one session's page.
//
// Token is the page's unguessable capability credential: anyone holding the
// URL can view the history and add prompts (the same trust model as a calendar
// ICS share link), so it must never be logged or embedded anywhere less
// private than the issue comment it's posted to.
//
// The GitHub issue is STORED on the entry (from the trigger's
// `reply.github`), never parsed back out of SessionID -- a session id is an
// operator-chosen template, not a GitHub address.
type Entry struct {
	Token       string `json:"token"`
	SessionID   string `json:"sessionId"`
	Owner       string `json:"owner"`
	Repo        string `json:"repo"`
	IssueNumber int    `json:"issueNumber"`
	Turns       []Turn `json:"turns"`
	Live        *Live  `json:"live,omitempty"`
}

// Outcome is how a turn completed.
type Outcome struct {
	Status TurnStatus // TurnSucceeded or TurnFailed
	Result string
	Error  string
}

// AddedTurn is the entry after a turn was appended, and that turn's index.
type AddedTurn struct {
	Entry     Entry
	TurnIndex int
}

// Store keeps session pages, keyed by session id (the accepted trigger's
// `trigger.sessionId`) for the event path and by token for the page's own
// routes.
//
// Methods never return errors: a backing-store failure degrades to "page/turn
// temporarily unavailable" (a miss, or a dropped write) and is logged, never
// an error that would take down the webhook-relay path this feature is
// layered on. Returned entries are copies; mutate through the Store.
type Store interface {
	// GetOrCreate creates the page the first time a session is seen and
	// returns the existing entry on every later call for the same sessionID.
	GetOrCreate(ctx context.Context, sessionID string, issue IssueRef) Entry
	// GetByToken looks an entry up by its capability token.
	GetByToken(ctx context.Context, token string) (Entry, bool)
	// AddTurn appends a pending turn to an EXISTING entry. It deliberately
	// does not create one: a session has a page only once a trigger declaring
	// `reply.github.sessionPage` has run on it, not just because a session id
	// happens to match.
	AddTurn(ctx context.Context, sessionID, request string) (AddedTurn, bool)
	// CompleteTurn records a turn's outcome; a no-op for an unknown session
	// or an out-of-range index.
	CompleteTurn(ctx context.Context, sessionID string, turnIndex int, outcome Outcome)
	// SetLive updates (or clears, with nil) the cached live-tunnel info of an
	// EXISTING entry; a no-op if the entry doesn't exist.
	SetLive(ctx context.Context, sessionID string, live *Live)
}

// generateToken returns 32 random bytes, base64url-encoded (43 chars, no
// padding) -- a bearer-capability token, not a lookup key, so it needs real
// entropy.
func generateToken() string {
	var b [32]byte
	_, _ = rand.Read(b[:]) // crypto/rand.Read never returns an error
	return base64.RawURLEncoding.EncodeToString(b[:])
}

// isoNow formats the current time like JavaScript's Date.toISOString().
func isoNow() string {
	return time.Now().UTC().Format("2006-01-02T15:04:05.000Z")
}

func newEntry(sessionID string, issue IssueRef) Entry {
	return Entry{
		Token:       generateToken(),
		SessionID:   sessionID,
		Owner:       issue.Owner,
		Repo:        issue.Repo,
		IssueNumber: issue.IssueNumber,
		Turns:       []Turn{},
	}
}

func (e Entry) clone() Entry {
	e.Turns = append([]Turn{}, e.Turns...)
	if e.Live != nil {
		l := *e.Live
		e.Live = &l
	}
	return e
}

func appendPending(e *Entry, request string) int {
	e.Turns = append(e.Turns, Turn{Request: request, Status: TurnPending, StartedAt: isoNow()})
	return len(e.Turns) - 1
}

func complete(e *Entry, turnIndex int, outcome Outcome) bool {
	if turnIndex < 0 || turnIndex >= len(e.Turns) {
		return false
	}
	t := &e.Turns[turnIndex]
	t.Status = outcome.Status
	if outcome.Result != "" {
		t.Result = outcome.Result
	}
	if outcome.Error != "" {
		t.Error = outcome.Error
	}
	t.CompletedAt = isoNow()
	return true
}

// MemoryStore is an in-memory [Store] -- fine for a single-replica/dev
// deployment; all pages and history are lost on restart.
type MemoryStore struct {
	mu          sync.Mutex
	bySessionID map[string]*Entry
	byToken     map[string]*Entry
}

// NewMemoryStore returns an empty in-memory store.
func NewMemoryStore() *MemoryStore {
	return &MemoryStore{bySessionID: map[string]*Entry{}, byToken: map[string]*Entry{}}
}

// GetOrCreate implements [Store].
func (s *MemoryStore) GetOrCreate(_ context.Context, sessionID string, issue IssueRef) Entry {
	s.mu.Lock()
	defer s.mu.Unlock()
	if e, ok := s.bySessionID[sessionID]; ok {
		return e.clone()
	}
	e := newEntry(sessionID, issue)
	s.bySessionID[sessionID] = &e
	s.byToken[e.Token] = &e
	return e.clone()
}

// GetByToken implements [Store].
func (s *MemoryStore) GetByToken(_ context.Context, token string) (Entry, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	e, ok := s.byToken[token]
	if !ok {
		return Entry{}, false
	}
	return e.clone(), true
}

// AddTurn implements [Store].
func (s *MemoryStore) AddTurn(_ context.Context, sessionID, request string) (AddedTurn, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	e, ok := s.bySessionID[sessionID]
	if !ok {
		return AddedTurn{}, false
	}
	i := appendPending(e, request)
	return AddedTurn{Entry: e.clone(), TurnIndex: i}, true
}

// CompleteTurn implements [Store].
func (s *MemoryStore) CompleteTurn(_ context.Context, sessionID string, turnIndex int, outcome Outcome) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if e, ok := s.bySessionID[sessionID]; ok {
		complete(e, turnIndex, outcome)
	}
}

// SetLive implements [Store].
func (s *MemoryStore) SetLive(_ context.Context, sessionID string, live *Live) {
	s.mu.Lock()
	defer s.mu.Unlock()
	e, ok := s.bySessionID[sessionID]
	if !ok {
		return
	}
	if live == nil {
		e.Live = nil
		return
	}
	l := *live
	e.Live = &l
}
