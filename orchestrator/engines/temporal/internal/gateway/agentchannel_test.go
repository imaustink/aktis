package gateway_test

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	commonpb "go.temporal.io/api/common/v1"
	querypb "go.temporal.io/api/query/v1"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/converter"

	"github.com/aktisai/orchestrator/engines/temporal/internal/agentrun"
	"github.com/aktisai/orchestrator/engines/temporal/internal/gateway"
	"github.com/aktisai/orchestrator/engines/temporal/internal/messaging"
)

// fakeAgentWorkflow plays one bridged agent workflow: it records the signals
// the up route delivers and answers the down route's queries from an outbox.
type fakeAgentWorkflow struct {
	mu        sync.Mutex
	signals   []agentrun.UpMessage
	names     []string
	signalErr error

	outbox   []agentrun.DownMessage
	queryErr error
	closed   bool
	queries  int
	afters   []int
}

func (f *fakeAgentWorkflow) SignalWorkflow(_ context.Context, _, _ string, name string, arg any) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.signalErr != nil {
		return f.signalErr
	}
	f.names = append(f.names, name)
	f.signals = append(f.signals, arg.(agentrun.UpMessage))
	return nil
}

func (f *fakeAgentWorkflow) QueryWorkflowWithOptions(_ context.Context, req *client.QueryWorkflowWithOptionsRequest) (*client.QueryWorkflowWithOptionsResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.queries++
	if req.QueryType != agentrun.DownQuery {
		return nil, errors.New("unexpected query " + req.QueryType)
	}
	if f.queryErr != nil {
		return nil, f.queryErr
	}
	if f.closed {
		return &client.QueryWorkflowWithOptionsResponse{QueryRejected: &querypb.QueryRejected{}}, nil
	}
	after := req.Args[0].(int)
	f.afters = append(f.afters, after)
	var out []agentrun.DownMessage
	for _, m := range f.outbox {
		if m.Seq > after {
			out = append(out, m)
		}
	}
	payload, err := converter.GetDefaultDataConverter().ToPayload(out)
	if err != nil {
		return nil, err
	}
	return &client.QueryWorkflowWithOptionsResponse{QueryResult: encodedValue{payload}}, nil
}

// encodedValue is a query result as the real client hands it back.
type encodedValue struct{ payload *commonpb.Payload }

func (v encodedValue) HasValue() bool { return v.payload != nil }
func (v encodedValue) Get(ptr any) error {
	return converter.GetDefaultDataConverter().FromPayload(v.payload, ptr)
}

func (f *fakeAgentWorkflow) queue(m agentrun.DownMessage) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.outbox = append(f.outbox, m)
}

func channel(f *fakeAgentWorkflow) http.Handler {
	return gateway.NewCallbackServer(f, testSecret).WithDownTiming(300*time.Millisecond, 20*time.Millisecond).Handler()
}

const agentPath = "/callback/agent-swe-1/agentrun-swe-1"

func TestAgentUpIsSignalledToTheWorkflow(t *testing.T) {
	wf := &fakeAgentWorkflow{}
	rec := post(t, channel(wf), agentPath+"/up",
		[]byte(`{"agent_run_id":"agentrun-swe-1","seq":4,"ts":"t","type":"reply","message":"done","final":true}`), true)

	require.Equal(t, http.StatusAccepted, rec.Code, rec.Body.String())
	require.Equal(t, []string{agentrun.UpSignalPrefix + "agentrun-swe-1"}, wf.names)
	require.Equal(t, 4, wf.signals[0].Seq)
	require.True(t, wf.signals[0].Final)
}

// Correlation is by path: the URL was minted by the engine, the body by the
// agent.
func TestAgentUpTrustsThePathRunID(t *testing.T) {
	wf := &fakeAgentWorkflow{}
	rec := post(t, channel(wf), agentPath+"/up",
		[]byte(`{"agent_run_id":"someone-else","seq":1,"ts":"t","type":"ready"}`), true)
	require.Equal(t, http.StatusAccepted, rec.Code)
	require.Equal(t, "agentrun-swe-1", wf.signals[0].AgentRunID)
	require.Equal(t, agentrun.UpSignalPrefix+"agentrun-swe-1", wf.names[0])
}

func TestAgentUpRejectsABadSignature(t *testing.T) {
	wf := &fakeAgentWorkflow{}
	rec := post(t, channel(wf), agentPath+"/up", []byte(`{"agent_run_id":"x","seq":1,"ts":"t","type":"ready"}`), false)
	require.Equal(t, http.StatusUnauthorized, rec.Code)
	require.Empty(t, wf.signals)
}

// A contract violation is refused, so the agent does not take it as delivered.
func TestAgentUpRejectsAContractViolation(t *testing.T) {
	wf := &fakeAgentWorkflow{}
	rec := post(t, channel(wf), agentPath+"/up", []byte(`{"agent_run_id":"x","seq":1,"ts":"t","type":"reply","message":"no final"}`), true)
	require.Equal(t, http.StatusBadRequest, rec.Code)
	require.Empty(t, wf.signals)
}

func TestAgentUpToAGoneWorkflowIs410(t *testing.T) {
	wf := &fakeAgentWorkflow{signalErr: serviceerror.NewNotFound("gone")}
	rec := post(t, channel(wf), agentPath+"/up", []byte(`{"agent_run_id":"x","seq":1,"ts":"t","type":"ready"}`), true)
	require.Equal(t, http.StatusGone, rec.Code)
}

// A signal Temporal did not take is not acknowledged: the agent re-offers.
func TestAgentUpThatCouldNotBeSignalledIsNotAcknowledged(t *testing.T) {
	wf := &fakeAgentWorkflow{signalErr: errors.New("frontend unavailable")}
	rec := post(t, channel(wf), agentPath+"/up", []byte(`{"agent_run_id":"x","seq":1,"ts":"t","type":"failed","code":"c","message":"m"}`), true)
	require.Equal(t, http.StatusBadGateway, rec.Code)
}

func decodeDown(t *testing.T, body []byte) []map[string]any {
	t.Helper()
	var resp struct {
		Messages []map[string]any `json:"messages"`
	}
	require.NoError(t, json.Unmarshal(body, &resp))
	require.NotNil(t, resp.Messages, "messages is always a list")
	return resp.Messages
}

func TestAgentDownAnswersWithWhatFollowsAfter(t *testing.T) {
	ok := true
	wf := &fakeAgentWorkflow{outbox: []agentrun.DownMessage{
		{AgentRunID: "agentrun-swe-1", Seq: 1, TS: "t", Type: agentrun.DownPrompt, Message: "first"},
		{AgentRunID: "agentrun-swe-1", Seq: 2, TS: "t", Type: agentrun.DownToolResult, CallID: "c1", OK: &ok, Result: json.RawMessage(`"out"`)},
	}}
	rec := post(t, channel(wf), agentPath+"/down", []byte(`{"after":1}`), true)
	require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
	msgs := decodeDown(t, rec.Body.Bytes())
	require.Len(t, msgs, 1)
	require.Equal(t, "tool_result", msgs[0]["type"])
	require.Equal(t, "c1", msgs[0]["callId"], "wire spelling, not the proto default")
	require.Equal(t, "out", msgs[0]["result"])
}

// Nothing queued: the poll is held, and answered as soon as something is.
func TestAgentDownIsHeldUntilAMessageArrives(t *testing.T) {
	wf := &fakeAgentWorkflow{}
	go func() {
		time.Sleep(60 * time.Millisecond)
		wf.queue(agentrun.DownMessage{AgentRunID: "agentrun-swe-1", Seq: 1, TS: "t", Type: agentrun.DownCancel, Reason: "timed out"})
	}()
	start := time.Now()
	rec := post(t, channel(wf), agentPath+"/down", []byte(`{"after":0}`), true)
	require.Equal(t, http.StatusOK, rec.Code)
	msgs := decodeDown(t, rec.Body.Bytes())
	require.Len(t, msgs, 1)
	require.Equal(t, "cancel", msgs[0]["type"])
	require.Less(t, time.Since(start), 300*time.Millisecond)
	require.Greater(t, wf.queries, 1, "re-queried while held")
}

func TestAgentDownWithNothingToSendIsAnEmptyList(t *testing.T) {
	wf := &fakeAgentWorkflow{}
	rec := post(t, channel(wf), agentPath+"/down", []byte(`{"after":0}`), true)
	require.Equal(t, http.StatusOK, rec.Code)
	require.Empty(t, decodeDown(t, rec.Body.Bytes()))
}

// A down answer carries the run's config (its write gate among it), so it is
// signed over the exact body the agent receives, empty answers included, with
// the run's own key (the only one its pod holds).
func TestAgentDownAnswersAreSigned(t *testing.T) {
	wf := &fakeAgentWorkflow{outbox: []agentrun.DownMessage{
		{AgentRunID: "agentrun-swe-1", Seq: 1, TS: "t", Type: agentrun.DownPrompt, Message: "first"},
	}}
	rec := post(t, channel(wf), agentPath+"/down", []byte(`{"after":0}`), true)
	require.Equal(t, http.StatusOK, rec.Code)
	runKey := runKeyFor(t, agentPath+"/down")
	require.NoError(t, messaging.Verify(runKey, rec.Body.Bytes(), rec.Header().Get(messaging.SignatureHeader)))
	require.Error(t, messaging.Verify(testSecret, rec.Body.Bytes(), rec.Header().Get(messaging.SignatureHeader)), "not the master key")
	require.Error(t, messaging.Verify("wrong-secret", rec.Body.Bytes(), rec.Header().Get(messaging.SignatureHeader)))

	rec = post(t, channel(&fakeAgentWorkflow{}), agentPath+"/down", []byte(`{"after":0}`), true)
	require.Equal(t, http.StatusOK, rec.Code)
	require.Empty(t, decodeDown(t, rec.Body.Bytes()))
	require.NoError(t, messaging.Verify(runKey, rec.Body.Bytes(), rec.Header().Get(messaging.SignatureHeader)))
}

// A pod launched before run keys holds the master key. With the fallback on,
// its requests are accepted (and counted) and its down answers are signed
// with the master key it can verify; with it off, it gets 401. A run-key
// request is accepted either way and answered with the run key.
func TestAgentChannelMasterKeyFallback(t *testing.T) {
	up := []byte(`{"agent_run_id":"agentrun-swe-1","seq":1,"ts":"t","type":"reply","message":"done","final":true}`)
	newServer := func(on bool) *gateway.CallbackServer {
		return gateway.NewCallbackServer(&fakeAgentWorkflow{outbox: []agentrun.DownMessage{
			{AgentRunID: "agentrun-swe-1", Seq: 1, TS: "t", Type: agentrun.DownPrompt, Message: "first"},
		}}, testSecret).WithDownTiming(300*time.Millisecond, 20*time.Millisecond).WithMasterKeyFallback(on)
	}

	on := newServer(true)
	require.Equal(t, http.StatusAccepted, postSignedWith(on.Handler(), agentPath+"/up", testSecret, up).Code)
	rec := postSignedWith(on.Handler(), agentPath+"/down", testSecret, []byte(`{"after":0}`))
	require.Equal(t, http.StatusOK, rec.Code)
	require.NoError(t, messaging.Verify(testSecret, rec.Body.Bytes(), rec.Header().Get(messaging.SignatureHeader)), "answered with the key the pod holds")
	require.EqualValues(t, 2, on.MasterKeyAcceptances())

	rec = post(t, on.Handler(), agentPath+"/down", []byte(`{"after":0}`), true)
	require.Equal(t, http.StatusOK, rec.Code)
	require.NoError(t, messaging.Verify(runKeyFor(t, agentPath+"/down"), rec.Body.Bytes(), rec.Header().Get(messaging.SignatureHeader)))
	require.EqualValues(t, 2, on.MasterKeyAcceptances(), "a run-key request is not a fallback")

	off := newServer(false)
	require.Equal(t, http.StatusUnauthorized, postSignedWith(off.Handler(), agentPath+"/up", testSecret, up).Code)
	require.Equal(t, http.StatusUnauthorized, postSignedWith(off.Handler(), agentPath+"/down", testSecret, []byte(`{"after":0}`)).Code)
	require.Equal(t, http.StatusAccepted, post(t, off.Handler(), agentPath+"/up", up, true).Code)
	require.Zero(t, off.MasterKeyAcceptances())
}

func TestAgentDownOfAClosedOrMissingWorkflowIs410(t *testing.T) {
	rec := post(t, channel(&fakeAgentWorkflow{closed: true}), agentPath+"/down", []byte(`{"after":0}`), true)
	require.Equal(t, http.StatusGone, rec.Code)
	rec = post(t, channel(&fakeAgentWorkflow{queryErr: serviceerror.NewNotFound("gone")}), agentPath+"/down", []byte(`{"after":0}`), true)
	require.Equal(t, http.StatusGone, rec.Code)
}

func TestAgentDownRejectsABadSignatureOrBody(t *testing.T) {
	wf := &fakeAgentWorkflow{}
	require.Equal(t, http.StatusUnauthorized, post(t, channel(wf), agentPath+"/down", []byte(`{"after":0}`), false).Code)
	require.Equal(t, http.StatusBadRequest, post(t, channel(wf), agentPath+"/down", []byte(`nope`), true).Code)
	require.Zero(t, wf.queries)
}

// An agent pod holds only its own run's key, so it can neither post up for
// another run nor read another workflow's outbox; nor does the master key,
// or a tool run's key for the same IDs, open the channel.
func TestAgentChannelRejectsOtherRunsKeys(t *testing.T) {
	const victim = "/callback/wf-victim/agentrun-victim"
	attacker := messaging.DeriveRunKey(testSecret, messaging.AgentRunKey, "wf-attacker", "agentrun-attacker")
	for name, key := range map[string]string{
		"another run's key":           attacker,
		"same run ID, other workflow": messaging.DeriveRunKey(testSecret, messaging.AgentRunKey, "wf-attacker", "agentrun-victim"),
		"tool key for the same IDs":   messaging.DeriveRunKey(testSecret, messaging.ToolRunKey, "wf-victim", "agentrun-victim"),
		"the master key":              testSecret,
	} {
		t.Run(name, func(t *testing.T) {
			wf := &fakeAgentWorkflow{}
			up := postSignedWith(channel(wf), victim+"/up", key, []byte(`{"agent_run_id":"agentrun-victim","seq":1,"ts":"t","type":"ready"}`))
			require.Equal(t, http.StatusUnauthorized, up.Code)
			down := postSignedWith(channel(wf), victim+"/down", key, []byte(`{"after":0}`))
			require.Equal(t, http.StatusUnauthorized, down.Code)
			require.Empty(t, wf.names)
			require.Zero(t, wf.queries)
		})
	}
	// The attacker's own key still works on its own path.
	own := postSignedWith(channel(&fakeAgentWorkflow{}), "/callback/wf-attacker/agentrun-attacker/up", attacker,
		[]byte(`{"agent_run_id":"agentrun-attacker","seq":1,"ts":"t","type":"ready"}`))
	require.Equal(t, http.StatusAccepted, own.Code)
}

// A signaler that cannot query (a test double, not a real client) leaves the
// down route unserved rather than broken.
func TestAgentDownWithoutAQuerierIs501(t *testing.T) {
	handler := gateway.NewCallbackServer(&fakeSignaler{}, testSecret).Handler()
	require.Equal(t, http.StatusNotImplemented, post(t, handler, agentPath+"/down", []byte(`{"after":0}`), true).Code)
}
