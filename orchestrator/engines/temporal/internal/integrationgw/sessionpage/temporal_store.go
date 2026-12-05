package sessionpage

import (
	"context"
	"crypto/subtle"
	"encoding/base64"
	"errors"
	"log"
	"strings"

	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/sdk/client"
)

// TemporalClient is the slice of client.Client the store needs.
type TemporalClient interface {
	SignalWithStartWorkflow(ctx context.Context, workflowID, signalName string, signalArg any, options client.StartWorkflowOptions, workflow any, args ...any) (client.WorkflowRun, error)
	SignalWorkflow(ctx context.Context, workflowID, runID, signalName string, arg any) error
	QueryWorkflowWithOptions(ctx context.Context, request *client.QueryWorkflowWithOptionsRequest) (*client.QueryWorkflowWithOptionsResponse, error)
	UpdateWorkflow(ctx context.Context, options client.UpdateWorkflowOptions) (client.WorkflowUpdateHandle, error)
}

// TemporalStore is the [Store] on Temporal (docs/adr/0064 §2): each page is a
// [Page] workflow, so pages survive restarts and are shared by every replica
// with no store of their own.
//
// A page's token is `<base64url session id>.<secret>`: the first half names
// the workflow, the second is 32 random bytes kept in its state and compared
// in constant time. Holding the URL is the credential, as before.
type TemporalStore struct {
	Client    TemporalClient
	TaskQueue string
	// Logf reports a failed read or write (the Store contract degrades them
	// to misses). Default log.Printf.
	Logf func(format string, args ...any)
}

// PageID is the workflow id of sessionID's page.
func PageID(taskQueue, sessionID string) string {
	return taskQueue + "/session-page:" + sessionID
}

func (s *TemporalStore) logf(format string, args ...any) {
	if s.Logf != nil {
		s.Logf(format, args...)
		return
	}
	log.Printf(format, args...)
}

// GetOrCreate implements [Store]. A page that already exists keeps its issue
// and token; the new secret in the start input is then never used.
func (s *TemporalStore) GetOrCreate(ctx context.Context, sessionID string, issue IssueRef) Entry {
	id := PageID(s.TaskQueue, sessionID)
	_, err := s.Client.SignalWithStartWorkflow(ctx, id, TouchSignal, nil, client.StartWorkflowOptions{
		ID:        id,
		TaskQueue: s.TaskQueue,
	}, PageWorkflow, PageInput{SessionID: sessionID, Issue: issue, Secret: generateToken()})
	if err != nil {
		s.logf("session page %q: create: %v", sessionID, err)
		return Entry{}
	}
	state, ok := s.query(ctx, sessionID)
	if !ok {
		return Entry{}
	}
	return entryOf(state)
}

// GetByToken implements [Store].
func (s *TemporalStore) GetByToken(ctx context.Context, token string) (Entry, bool) {
	encoded, secret, ok := strings.Cut(token, ".")
	if !ok || secret == "" {
		return Entry{}, false
	}
	raw, err := base64.RawURLEncoding.DecodeString(encoded)
	if err != nil || len(raw) == 0 {
		return Entry{}, false
	}
	state, ok := s.query(ctx, string(raw))
	if !ok || subtle.ConstantTimeCompare([]byte(state.Secret), []byte(secret)) != 1 {
		return Entry{}, false
	}
	return entryOf(state), true
}

// AddTurn implements [Store]. The update is refused (a miss) when the
// session has no page: updates never start a workflow.
func (s *TemporalStore) AddTurn(ctx context.Context, sessionID, request string) (AddedTurn, bool) {
	handle, err := s.Client.UpdateWorkflow(ctx, client.UpdateWorkflowOptions{
		WorkflowID:   PageID(s.TaskQueue, sessionID),
		UpdateName:   AddTurnUpdate,
		Args:         []any{AddTurnRequest{Request: request}},
		WaitForStage: client.WorkflowUpdateStageCompleted,
	})
	var result AddTurnResult
	if err == nil {
		err = handle.Get(ctx, &result)
	}
	if err != nil {
		if !isNotFound(err) {
			s.logf("session page %q: add turn: %v", sessionID, err)
		}
		return AddedTurn{}, false
	}
	return AddedTurn{Entry: entryOf(result.State), TurnIndex: result.TurnIndex}, true
}

// CompleteTurn implements [Store].
func (s *TemporalStore) CompleteTurn(ctx context.Context, sessionID string, turnIndex int, outcome Outcome) {
	err := s.Client.SignalWorkflow(ctx, PageID(s.TaskQueue, sessionID), "", CompleteTurnSignal, CompleteTurnRequest{TurnIndex: turnIndex, Outcome: outcome})
	if err != nil && !isNotFound(err) {
		s.logf("session page %q: complete turn %d: %v", sessionID, turnIndex, err)
	}
}

func (s *TemporalStore) query(ctx context.Context, sessionID string) (PageState, bool) {
	resp, err := s.Client.QueryWorkflowWithOptions(ctx, &client.QueryWorkflowWithOptionsRequest{
		WorkflowID:           PageID(s.TaskQueue, sessionID),
		QueryType:            PageQuery,
		QueryRejectCondition: enumspb.QUERY_REJECT_CONDITION_NOT_OPEN,
	})
	if err != nil {
		if !isNotFound(err) {
			s.logf("session page %q: read: %v", sessionID, err)
		}
		return PageState{}, false
	}
	if resp.QueryRejected != nil || resp.QueryResult == nil || !resp.QueryResult.HasValue() {
		return PageState{}, false
	}
	var state PageState
	if err := resp.QueryResult.Get(&state); err != nil {
		s.logf("session page %q: undecodable state: %v", sessionID, err)
		return PageState{}, false
	}
	return state, state.Secret != ""
}

func isNotFound(err error) bool {
	var notFound *serviceerror.NotFound
	return errors.As(err, &notFound)
}

// TokenFor is the page token of a session's page holding secret.
func TokenFor(sessionID, secret string) string {
	return base64.RawURLEncoding.EncodeToString([]byte(sessionID)) + "." + secret
}

func entryOf(p PageState) Entry {
	turns := append([]Turn{}, p.Turns...)
	return Entry{
		Token:       TokenFor(p.SessionID, p.Secret),
		SessionID:   p.SessionID,
		Owner:       p.Issue.Owner,
		Repo:        p.Issue.Repo,
		IssueNumber: p.Issue.IssueNumber,
		Turns:       turns,
		FirstTurn:   p.FirstTurn,
	}
}
