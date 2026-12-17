package gateway

import (
	"context"
	"errors"
	"io"
	"log"
	"net/http"
	"sync/atomic"
	"time"

	"github.com/gin-gonic/gin"
	"go.temporal.io/api/serviceerror"

	"github.com/aktisai/orchestrator/engines/temporal/internal/messaging"
	"github.com/aktisai/orchestrator/engines/temporal/internal/temporal/workflows"
)

// maxCallbackBody bounds event payloads well under Temporal's ~2MB payload
// limit (large results belong in artifacts, not inline).
const maxCallbackBody = 1 << 20

// WorkflowSignaler is the slice of client.Client the bridge needs.
type WorkflowSignaler interface {
	SignalWorkflow(ctx context.Context, workflowID, runID, signalName string, arg any) error
}

// CallbackServer translates tool-Job HMAC callbacks into workflow signals,
// and carries the pod-agent channel (agentchannel.go). It listens on its own
// port so operators can keep it cluster-internal while exposing the chat
// facade more broadly (Aktis ADR 0006's two-listener split, preserved).
//
// Every request is verified with the key of the run its path names
// (messaging.DeriveRunKey over the path's workflow and run IDs), never with
// the master key itself: a pod holds only its own run's key, so it cannot
// sign for any other run. A master-key signature verifies only while
// acceptMaster is on (WithMasterKeyFallback), for runs launched before the
// upgrade to run keys, whose pods hold the master key.
type CallbackServer struct {
	signaler WorkflowSignaler
	// master is the key run keys derive from. It stays in the engine.
	master string
	// acceptMaster lets a request signed with master itself through when its
	// run key fails; masterAccepted counts those, so operators can see when
	// the last pre-upgrade run is gone.
	acceptMaster   bool
	masterAccepted atomic.Int64

	// downs answers the agent channel's down poll; nil when the signaler
	// cannot query workflows (then the poll answers 501).
	downs            DownQuerier
	downWait         time.Duration
	downPollInterval time.Duration
}

// NewCallbackServer serves callbacks signed with run keys derived from
// master. When signaler can also query workflows (a client.Client can), the
// agent channel's down poll is served too.
func NewCallbackServer(signaler WorkflowSignaler, master string) *CallbackServer {
	s := &CallbackServer{
		signaler:         signaler,
		master:           master,
		downWait:         defaultDownWait,
		downPollInterval: defaultDownPollInterval,
	}
	if q, ok := signaler.(DownQuerier); ok {
		s.downs = q
	}
	return s
}

// WithDownTiming overrides how long a down poll is held and how often it
// re-queries (tests).
func (s *CallbackServer) WithDownTiming(wait, interval time.Duration) *CallbackServer {
	s.downWait, s.downPollInterval = wait, interval
	return s
}

// WithMasterKeyFallback, when on, also accepts a request signed with the
// master key (a run launched before run keys, whose pod still holds it),
// logging and counting each one. Turn it off once those runs have finished:
// while it is on, a pod that holds the master key can sign for any run.
func (s *CallbackServer) WithMasterKeyFallback(on bool) *CallbackServer {
	s.acceptMaster = on
	return s
}

// MasterKeyAcceptances is how many requests the master-key fallback let
// through since start.
func (s *CallbackServer) MasterKeyAcceptances() int64 { return s.masterAccepted.Load() }

// verifyRun checks raw's signature with the run key for (kind, workflowID,
// runID), then, with the fallback on, with the master key. It returns the
// key that verified, which signs anything sent back to that pod.
func (s *CallbackServer) verifyRun(kind messaging.RunKind, workflowID, runID string, raw []byte, sig string) (string, bool) {
	key := messaging.DeriveRunKey(s.master, kind, workflowID, runID)
	if messaging.Verify(key, raw, sig) == nil {
		return key, true
	}
	if s.acceptMaster && messaging.Verify(s.master, raw, sig) == nil {
		n := s.masterAccepted.Add(1)
		log.Printf("[callback] accepted a master-key signature for %s %s/%s (pre-upgrade run; %d since start). Set CALLBACK_ACCEPT_MASTER_KEY=false once none remain", kind, workflowID, runID, n)
		return s.master, true
	}
	return "", false
}

func (s *CallbackServer) Handler() http.Handler {
	router := gin.New()
	router.Use(gin.Recovery())
	router.GET("/healthz", func(c *gin.Context) { c.String(http.StatusOK, "ok") })
	router.POST("/callback/:workflowID/:jobID", s.handleCallback)
	router.POST("/callback/:workflowID/:jobID/up", s.handleAgentUp)
	router.POST("/callback/:workflowID/:jobID/down", s.handleAgentDown)
	return router
}

func (s *CallbackServer) handleCallback(c *gin.Context) {
	workflowID := c.Param("workflowID")
	jobID := c.Param("jobID")

	raw, err := io.ReadAll(io.LimitReader(c.Request.Body, maxCallbackBody+1))
	if err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "read body: " + err.Error()})
		return
	}
	if len(raw) > maxCallbackBody {
		c.JSON(http.StatusRequestEntityTooLarge, gin.H{"error": "event exceeds 1MiB; ship large results as artifacts"})
		return
	}

	// Signature over the exact raw body, before any parsing, with the key of
	// the tool run the path names.
	if _, ok := s.verifyRun(messaging.ToolRunKey, workflowID, jobID, raw, c.GetHeader(messaging.SignatureHeader)); !ok {
		c.JSON(http.StatusUnauthorized, gin.H{"error": "signature verification failed"})
		return
	}

	event, err := messaging.ParseEvent(raw)
	if err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}
	// Correlation is by URL path, deliberately (the URL was minted by us and
	// carried through the CR; the body is tool-authored). A mismatched body
	// job_id is suspicious but non-fatal.
	if event.JobID != jobID {
		log.Printf("callback body job_id %q != path job id %q (workflow %s); trusting path", event.JobID, jobID, workflowID)
		event.JobID = jobID
	}

	err = s.signaler.SignalWorkflow(c.Request.Context(), workflowID, "", workflows.ToolEventSignalPrefix+jobID, event)
	if err != nil {
		var notFound *serviceerror.NotFound
		if errors.As(err, &notFound) {
			// Workflow gone (completed/timed out) — a late event has nowhere
			// to go; tell the sink not to bother retrying.
			c.JSON(http.StatusGone, gin.H{"error": "workflow no longer running"})
			return
		}
		log.Printf("signal %s to workflow %s failed: %v", event.Type, workflowID, err)
		c.JSON(http.StatusBadGateway, gin.H{"error": "failed to deliver event"})
		return
	}
	c.JSON(http.StatusAccepted, gin.H{"delivered": event.Type, "seq": event.Seq})
}
