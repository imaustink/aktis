package gateway_test

import (
	"bytes"
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"go.temporal.io/api/serviceerror"

	"github.com/aktisai/orchestrator/engines/temporal/internal/gateway"
	"github.com/aktisai/orchestrator/engines/temporal/internal/messaging"
)

type fakeSignaler struct {
	workflowID string
	signalName string
	event      messaging.Event
	calls      int
	err        error
}

func (f *fakeSignaler) SignalWorkflow(_ context.Context, workflowID, _ string, signalName string, arg any) error {
	f.calls++
	f.workflowID = workflowID
	f.signalName = signalName
	f.event = arg.(messaging.Event)
	return f.err
}

// testSecret is the gateway's master key. No pod ever signs with it: each
// signs with its own run's key (runKeyFor).
const testSecret = "cb-secret"

// runKeyFor is the key the launcher would hand the run a callback path names:
// a tool run's for /callback/<wf>/<job>, an agent run's for .../up and .../down.
func runKeyFor(t *testing.T, path string) string {
	t.Helper()
	parts := strings.Split(strings.TrimPrefix(path, "/callback/"), "/")
	require.GreaterOrEqual(t, len(parts), 2, "callback path %q", path)
	kind := messaging.ToolRunKey
	if len(parts) > 2 {
		kind = messaging.AgentRunKey
	}
	return messaging.DeriveRunKey(testSecret, kind, parts[0], parts[1])
}

func post(t *testing.T, handler http.Handler, path string, body []byte, sign bool) *httptest.ResponseRecorder {
	t.Helper()
	req := httptest.NewRequest(http.MethodPost, path, bytes.NewReader(body))
	if sign {
		req.Header.Set(messaging.SignatureHeader, messaging.Sign(runKeyFor(t, path), body))
	}
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	return rec
}

// postSignedWith signs with an explicit key, for the forgery cases.
func postSignedWith(handler http.Handler, path, key string, body []byte) *httptest.ResponseRecorder {
	req := httptest.NewRequest(http.MethodPost, path, bytes.NewReader(body))
	req.Header.Set(messaging.SignatureHeader, messaging.Sign(key, body))
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	return rec
}

// A pod holds only its own run's key. Every other key -- another run's, the
// same run ID under another workflow, an agent run's on the tool route, and
// the master key itself -- must be refused before anything reaches a
// workflow.
func TestCallbackRejectsOtherRunsKeys(t *testing.T) {
	body := []byte(`{"job_id":"run-b","seq":2,"ts":"t","type":"succeeded","result":"forged"}`)
	const target = "/callback/wf-victim/run-b"
	for name, key := range map[string]string{
		"another run's key":           messaging.DeriveRunKey(testSecret, messaging.ToolRunKey, "wf-victim", "run-a"),
		"same run ID, other workflow": messaging.DeriveRunKey(testSecret, messaging.ToolRunKey, "wf-attacker", "run-b"),
		"agent key for the same IDs":  messaging.DeriveRunKey(testSecret, messaging.AgentRunKey, "wf-victim", "run-b"),
		"the master key":              testSecret,
	} {
		t.Run(name, func(t *testing.T) {
			signaler := &fakeSignaler{}
			handler := gateway.NewCallbackServer(signaler, testSecret).Handler()
			rec := postSignedWith(handler, target, key, body)
			require.Equal(t, http.StatusUnauthorized, rec.Code)
			require.Zero(t, signaler.calls)
		})
	}
}

func TestCallbackDeliversSignal(t *testing.T) {
	signaler := &fakeSignaler{}
	handler := gateway.NewCallbackServer(signaler, testSecret).Handler()

	body := []byte(`{"job_id":"run-1","seq":2,"ts":"t","type":"succeeded","result":"done"}`)
	rec := post(t, handler, "/callback/conversation-abc/run-1", body, true)

	require.Equal(t, http.StatusAccepted, rec.Code)
	require.Equal(t, 1, signaler.calls)
	require.Equal(t, "conversation-abc", signaler.workflowID)
	require.Equal(t, "tool-event::run-1", signaler.signalName)
	require.Equal(t, "succeeded", signaler.event.Type)
}

// A tool Job launched before run keys signs with the master key: accepted
// (and counted) with the fallback on, 401 with it off. A run-key event is
// accepted either way.
func TestToolCallbackMasterKeyFallback(t *testing.T) {
	body := []byte(`{"job_id":"run-1","seq":2,"ts":"t","type":"succeeded","result":"done"}`)
	const path = "/callback/conversation-abc/run-1"

	signaler := &fakeSignaler{}
	on := gateway.NewCallbackServer(signaler, testSecret).WithMasterKeyFallback(true)
	require.Equal(t, http.StatusAccepted, postSignedWith(on.Handler(), path, testSecret, body).Code)
	require.Equal(t, http.StatusAccepted, post(t, on.Handler(), path, body, true).Code)
	require.Equal(t, 2, signaler.calls)
	require.EqualValues(t, 1, on.MasterKeyAcceptances())

	signaler = &fakeSignaler{}
	off := gateway.NewCallbackServer(signaler, testSecret).WithMasterKeyFallback(false)
	require.Equal(t, http.StatusUnauthorized, postSignedWith(off.Handler(), path, testSecret, body).Code)
	require.Equal(t, http.StatusAccepted, post(t, off.Handler(), path, body, true).Code)
	require.Equal(t, 1, signaler.calls)
}

func TestCallbackRejectsBadSignature(t *testing.T) {
	signaler := &fakeSignaler{}
	handler := gateway.NewCallbackServer(signaler, testSecret).Handler()
	body := []byte(`{"job_id":"run-1","seq":0,"ts":"t","type":"accepted"}`)

	rec := post(t, handler, "/callback/wf/run-1", body, false)
	require.Equal(t, http.StatusUnauthorized, rec.Code)

	req := httptest.NewRequest(http.MethodPost, "/callback/wf/run-1", bytes.NewReader(body))
	req.Header.Set(messaging.SignatureHeader, messaging.Sign("wrong-secret", body))
	rec2 := httptest.NewRecorder()
	handler.ServeHTTP(rec2, req)
	require.Equal(t, http.StatusUnauthorized, rec2.Code)

	require.Zero(t, signaler.calls, "unsigned events must never reach a workflow")
}

func TestCallbackRejectsInvalidEvent(t *testing.T) {
	signaler := &fakeSignaler{}
	handler := gateway.NewCallbackServer(signaler, testSecret).Handler()
	rec := post(t, handler, "/callback/wf/run-1", []byte(`{"seq":0,"type":"exploded"}`), true)
	require.Equal(t, http.StatusBadRequest, rec.Code)
	require.Zero(t, signaler.calls)
}

func TestCallbackTrustsPathOverBodyJobID(t *testing.T) {
	signaler := &fakeSignaler{}
	handler := gateway.NewCallbackServer(signaler, testSecret).Handler()
	body := []byte(`{"job_id":"spoofed","seq":1,"ts":"t","type":"progress","stage":"fetch"}`)
	rec := post(t, handler, "/callback/wf/run-real", body, true)

	require.Equal(t, http.StatusAccepted, rec.Code)
	require.Equal(t, "tool-event::run-real", signaler.signalName)
	require.Equal(t, "run-real", signaler.event.JobID, "body job_id must be overridden by path")
}

func TestCallbackGoneWhenWorkflowMissing(t *testing.T) {
	signaler := &fakeSignaler{err: serviceerror.NewNotFound("no workflow")}
	handler := gateway.NewCallbackServer(signaler, testSecret).Handler()
	body := []byte(`{"job_id":"run-1","seq":3,"ts":"t","type":"progress","stage":"fetch"}`)
	rec := post(t, handler, "/callback/wf-done/run-1", body, true)
	require.Equal(t, http.StatusGone, rec.Code)
}
