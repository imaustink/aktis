package gateway

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log"
	"net/http"
	"time"

	"github.com/gin-gonic/gin"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/sdk/client"

	"github.com/aktisai/orchestrator/engines/temporal/internal/agentrun"
	"github.com/aktisai/orchestrator/engines/temporal/internal/messaging"
)

// The agent channel (docs/adr/0064 §3): a pod agent and the workflow that
// launched it talk through this listener. An AgentRun's callback URL,
// <base>/callback/<workflowId>/<runId>, is also its channel:
//
//   - POST <callback>/up carries one up-message, signed like a tool event. It
//     is delivered as the workflow signal agentrun.UpSignalPrefix+<runId>, and
//     answered 202 only once Temporal has it -- the agent's runtime takes that
//     2xx as the acknowledgement of a concluding message (docs/adr/0033).
//   - POST <callback>/down, signed body {"after": <highest seq received>},
//     long-polls the workflow's outbox (the agentrun.DownQuery query) and
//     answers {"messages": [...]} as soon as there is anything after `after`,
//     or with an empty list after downWait. A 200 answer is signed like the
//     request (x-signature over its exact body), because it carries the
//     run's config -- its write gate among it (readOnly, identityMode) --
//     and the agent must not take that from anything that can answer for
//     this address on the pod network.
//
// Both answer 410 once the workflow is gone: the run is over, and the agent
// should stop. Nothing here holds state, so any replica serves any agent.

// DownQuerier is the slice of client.Client the down long poll needs.
type DownQuerier interface {
	QueryWorkflowWithOptions(ctx context.Context, request *client.QueryWorkflowWithOptionsRequest) (*client.QueryWorkflowWithOptionsResponse, error)
}

const (
	// maxDownRequestBody bounds a down poll's body, which is one small object.
	maxDownRequestBody = 4 << 10
	// defaultDownWait is how long a down poll is held when there is nothing to
	// send. Under the agent's own request timeout, and under common proxy idle
	// timeouts, though this listener is cluster-internal.
	defaultDownWait = 25 * time.Second
	// defaultDownPollInterval is how often a held poll re-queries the outbox.
	// Queries write no workflow history; each held poll costs two a second.
	defaultDownPollInterval = 500 * time.Millisecond
)

// downRequest is a down poll's body.
type downRequest struct {
	// After is the highest down seq the agent has received; 0 before any.
	After int `json:"after"`
}

// downResponse is a down poll's answer. Messages are wire JSON (the
// framework/protocol contract), never this engine's internal structs.
type downResponse struct {
	Messages []json.RawMessage `json:"messages"`
}

func (s *CallbackServer) handleAgentUp(c *gin.Context) {
	workflowID, runID := c.Param("workflowID"), c.Param("jobID")
	raw, ok := s.readSigned(c, workflowID, runID, maxCallbackBody)
	if !ok {
		return
	}
	msg, err := agentrun.DecodeUp(raw)
	if err != nil {
		// Not acknowledged: a real agent keeps re-offering a concluding
		// message, so a contract mismatch is loud rather than silently lost.
		log.Printf("[agent-channel] %s: dropped an up-message: %v", runID, err)
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}
	// Correlation is by URL path, as for tool events: the URL was minted by
	// the engine and carried through the CR; the body is agent-authored.
	if msg.AgentRunID != runID {
		log.Printf("[agent-channel] up-message agent_run_id %q != path run id %q (workflow %s); trusting path", msg.AgentRunID, runID, workflowID)
		msg.AgentRunID = runID
	}

	if err := s.signaler.SignalWorkflow(c.Request.Context(), workflowID, "", agentrun.UpSignalPrefix+runID, msg); err != nil {
		var notFound *serviceerror.NotFound
		if errors.As(err, &notFound) {
			c.JSON(http.StatusGone, gin.H{"error": "workflow no longer running"})
			return
		}
		// Not acknowledged, so the agent re-offers it.
		log.Printf("[agent-channel] %s: signal %s to workflow %s failed: %v", runID, msg.Type, workflowID, err)
		c.JSON(http.StatusBadGateway, gin.H{"error": "failed to deliver message"})
		return
	}
	c.JSON(http.StatusAccepted, gin.H{"delivered": msg.Type, "seq": msg.Seq})
}

func (s *CallbackServer) handleAgentDown(c *gin.Context) {
	workflowID, runID := c.Param("workflowID"), c.Param("jobID")
	if s.downs == nil {
		c.JSON(http.StatusNotImplemented, gin.H{"error": "this gateway cannot query workflows"})
		return
	}
	raw, ok := s.readSigned(c, workflowID, runID, maxDownRequestBody)
	if !ok {
		return
	}
	var req downRequest
	if err := json.Unmarshal(raw, &req); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "body must be {\"after\": <seq>}"})
		return
	}

	ctx := c.Request.Context()
	deadline := time.Now().Add(s.downWait)
	for {
		msgs, status, err := s.queryOutbox(ctx, workflowID, req.After)
		switch {
		case status != 0:
			c.JSON(status, gin.H{"error": err.Error()})
			return
		case len(msgs) > 0:
			resp := downResponse{Messages: make([]json.RawMessage, 0, len(msgs))}
			for _, m := range msgs {
				wire, err := agentrun.EncodeDown(m)
				if err != nil {
					log.Printf("[agent-channel] %s: cannot encode down-message seq %d: %v", runID, m.Seq, err)
					c.JSON(http.StatusInternalServerError, gin.H{"error": "cannot encode down-message"})
					return
				}
				resp.Messages = append(resp.Messages, wire)
			}
			s.writeSignedDown(c, workflowID, runID, resp)
			return
		}
		if time.Now().Add(s.downPollInterval).After(deadline) {
			s.writeSignedDown(c, workflowID, runID, downResponse{Messages: []json.RawMessage{}})
			return
		}
		select {
		case <-ctx.Done():
			return // the agent went away
		case <-time.After(s.downPollInterval):
		}
	}
}

// writeSignedDown answers a down poll 200 with resp, signed with the run's
// key (the only one its pod holds) over the exact body sent so the agent can
// verify it before use.
func (s *CallbackServer) writeSignedDown(c *gin.Context, workflowID, runID string, resp downResponse) {
	body, err := json.Marshal(resp)
	if err != nil {
		log.Printf("[agent-channel] %s: cannot encode down response: %v", runID, err)
		c.JSON(http.StatusInternalServerError, gin.H{"error": "cannot encode down response"})
		return
	}
	c.Header(messaging.SignatureHeader, messaging.Sign(messaging.DeriveRunKey(s.master, messaging.AgentRunKey, workflowID, runID), body))
	c.Data(http.StatusOK, "application/json; charset=utf-8", body)
}

// queryOutbox asks the workflow for its outbox after `after`. A non-zero
// status is the HTTP answer to give instead.
func (s *CallbackServer) queryOutbox(ctx context.Context, workflowID string, after int) ([]agentrun.DownMessage, int, error) {
	resp, err := s.downs.QueryWorkflowWithOptions(ctx, &client.QueryWorkflowWithOptionsRequest{
		WorkflowID:           workflowID,
		QueryType:            agentrun.DownQuery,
		Args:                 []any{after},
		QueryRejectCondition: enumspb.QUERY_REJECT_CONDITION_NOT_OPEN,
	})
	if err != nil {
		var notFound *serviceerror.NotFound
		if errors.As(err, &notFound) {
			return nil, http.StatusGone, errors.New("workflow no longer running")
		}
		log.Printf("[agent-channel] query %s on workflow %s failed: %v", agentrun.DownQuery, workflowID, err)
		return nil, http.StatusBadGateway, errors.New("failed to read the run's messages")
	}
	if resp.QueryRejected != nil {
		return nil, http.StatusGone, errors.New("workflow no longer running")
	}
	var msgs []agentrun.DownMessage
	if resp.QueryResult != nil && resp.QueryResult.HasValue() {
		if err := resp.QueryResult.Get(&msgs); err != nil {
			log.Printf("[agent-channel] undecodable outbox from workflow %s: %v", workflowID, err)
			return nil, http.StatusBadGateway, errors.New("failed to read the run's messages")
		}
	}
	return msgs, 0, nil
}

// readSigned reads a body of at most limit bytes and verifies its signature
// with the key of the agent run the path names, answering the request itself
// when either fails. The key binds the workflow ID too: the down poll reads
// that workflow's outbox, so one run's key must not open another workflow's.
func (s *CallbackServer) readSigned(c *gin.Context, workflowID, runID string, limit int64) ([]byte, bool) {
	raw, err := io.ReadAll(io.LimitReader(c.Request.Body, limit+1))
	if err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "read body: " + err.Error()})
		return nil, false
	}
	if int64(len(raw)) > limit {
		c.JSON(http.StatusRequestEntityTooLarge, gin.H{"error": "body too large"})
		return nil, false
	}
	// Signature over the exact raw body, before any parsing.
	key := messaging.DeriveRunKey(s.master, messaging.AgentRunKey, workflowID, runID)
	if err := messaging.Verify(key, raw, c.GetHeader(messaging.SignatureHeader)); err != nil {
		c.JSON(http.StatusUnauthorized, gin.H{"error": "signature verification failed"})
		return nil, false
	}
	return raw, true
}
