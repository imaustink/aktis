package agentrun_test

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	protocolv1 "github.com/imaustink/aktis/framework/protocol/go/aktis/protocol/v1"

	"github.com/aktisai/orchestrator/engines/temporal/internal/agentrun"
	"github.com/aktisai/orchestrator/engines/temporal/internal/messaging"
)

// The agent channel speaks the canonical wire contract (framework/protocol,
// ADR 0047) in both directions. Each test here pins a behaviour the
// hand-written protocol got wrong before the contract existed.

func up(body string) []byte {
	return []byte(`{"agent_run_id":"` + runID + `","seq":3,"ts":"t",` + body + `}`)
}

// An agent may report fractional progress. UpMessage.Pct used to be an *int,
// so `42.5` made the whole message undecodable and it was dropped.
func TestAFractionalPctIsDecoded(t *testing.T) {
	msg, err := agentrun.DecodeUp(up(`"type":"progress","message":"cloning","pct":42.5`))
	require.NoError(t, err)
	require.NotNil(t, msg.Pct)
	require.InDelta(t, 42.5, *msg.Pct, 1e-9)
}

// The agent's own schema requires `message` on a prompt. DownMessage's
// omitempty tag used to drop it whenever the prompt was empty, so the agent
// rejected the turn.
func TestAnEmptyPromptStillCarriesMessage(t *testing.T) {
	raw, err := agentrun.EncodeDown(agentrun.DownMessage{AgentRunID: runID, Seq: 1, TS: "t", Type: agentrun.DownPrompt})
	require.NoError(t, err)
	var wire map[string]any
	require.NoError(t, json.Unmarshal(raw, &wire))
	require.Contains(t, wire, "message")
	require.Equal(t, "", wire["message"])
}

// Every down-message the workflow can queue is a valid contract message, with
// the wire's own field spellings (`ackSeq`, `callId`), not proto's defaults.
func TestEveryDownMessageConformsToTheContract(t *testing.T) {
	ok, notOK := true, false
	seven := 7
	result, _ := json.Marshal("42 results")
	msgs := []agentrun.DownMessage{
		{Type: agentrun.DownPrompt, Message: "go"},
		{Type: agentrun.DownCancel},
		{Type: agentrun.DownCancel, Reason: "user left"},
		{Type: agentrun.DownToolResult, CallID: "c1", OK: &ok, Result: result},
		{Type: agentrun.DownToolResult, CallID: "c2", OK: &notOK, Error: "denied"},
		{Type: agentrun.DownReplyAck, AckSeq: &seven},
	}
	var raws [][]byte
	for i, m := range msgs {
		m.AgentRunID, m.Seq, m.TS = runID, i+1, "t"
		raw, err := agentrun.EncodeDown(m)
		require.NoError(t, err)
		require.NoError(t, messaging.CheckContract(raw, &protocolv1.AgentDownMessage{}), "%s: %s", m.Type, raw)
		raws = append(raws, raw)
	}
	require.Contains(t, string(raws[3]), `"callId"`)
	require.Contains(t, string(raws[5]), `"ackSeq"`)
}

// A message the contract rejects is an error, so the gateway drops it without
// acknowledging it, and a real agent keeps re-offering it rather than
// believing it was delivered.
func TestAnUpMessageViolatingTheContractIsRejected(t *testing.T) {
	_, err := agentrun.DecodeUp(up(`"type":"reply","message":"no final flag"`))
	require.Error(t, err)
	_, err = agentrun.DecodeUp(up(`"type":"ask","message":"unknown type"`))
	require.Error(t, err)
	_, err = agentrun.DecodeUp([]byte(`not json`))
	require.Error(t, err)
}

// Every up-message type, built the way the agent SDK builds it, passes the
// gate -- so the gate can only ever drop a message no real agent sends.
func TestEveryValidUpMessageTypePassesTheGate(t *testing.T) {
	cases := map[string]string{
		"ready":            `"type":"ready"`,
		"ready (v2)":       `"type":"ready","contractVersion":2`,
		"progress":         `"type":"progress","message":"cloning","stage":"setup","pct":12.5`,
		"progress (bare)":  `"type":"progress","message":"Starting opencode…"`,
		"warning":          `"type":"warning","message":"flaky test"`,
		"reply (question)": `"type":"reply","message":"Which branch?","final":false`,
		"reply (final)":    `"type":"reply","message":"done","final":true,"result":{"pr":12}`,
		"failed":           `"type":"failed","code":"agent_error","message":"boom"`,
		"tool_call":        `"type":"tool_call","callId":"c1","tool":"web-search","input":"{\"q\":\"x\"}"`,
	}
	for name, body := range cases {
		t.Run(name, func(t *testing.T) {
			msg, err := agentrun.DecodeUp(up(body))
			require.NoError(t, err, "a valid %s must pass", name)
			require.Equal(t, 3, msg.Seq)
		})
	}
}

// docs/adr/0065 §3: the retired live-tunnel types are gone from the contract.
func TestTheRetiredTunnelTypesAreRejected(t *testing.T) {
	for _, body := range []string{
		`"type":"opencode_event","event":{"type":"message.part"}`,
		`"type":"session_idle","liveUntil":"2026-10-10T01:00:00Z"`,
		`"type":"session_ended","reason":"idle timeout"`,
	} {
		_, err := agentrun.DecodeUp(up(body))
		require.Error(t, err, body)
	}
}

// The ready's contract version reaches the struct.
func TestReadyCarriesItsContractVersion(t *testing.T) {
	msg, err := agentrun.DecodeUp(up(`"type":"ready","contractVersion":2`))
	require.NoError(t, err)
	require.Equal(t, uint32(2), msg.ContractVersion)
}

// docs/adr/0065 §3: a config encodes through the contract with the wire's
// field spellings, and one missing what the contract requires is refused at
// the sender.
func TestAConfigConformsToTheContract(t *testing.T) {
	cfg := &agentrun.RunConfig{
		Version:      agentrun.ContractVersion,
		SystemPrompt: "You review pull requests.",
		Model:        &agentrun.ModelConfig{Model: "claude-sonnet-4-5"},
		Tools: []agentrun.ToolConfig{
			{Name: "web-search", Description: "searches", Input: "a query", RequireApproval: true},
			{Name: "gh-issue", InputSchema: json.RawMessage(`{"type":"object","properties":{"n":{"type":"integer"}}}`)},
		},
		Skills:         []agentrun.SkillConfig{{Name: "review", Path: "/etc/aktis/skills/review"}},
		MaxIterations:  20,
		ReadOnly:       true,
		Params:         map[string]string{"repo": "acme/widgets"},
		Outcome:        "verdict",
		IdentityMode:   "agent",
		CaptureContent: true,
	}
	raw, err := agentrun.EncodeDown(agentrun.DownMessage{AgentRunID: runID, Seq: 1, TS: "t", Type: agentrun.DownConfig, Config: cfg})
	require.NoError(t, err)
	require.NoError(t, messaging.CheckContract(raw, &protocolv1.AgentDownMessage{}), "%s", raw)
	for _, key := range []string{`"systemPrompt"`, `"maxIterations"`, `"readOnly"`, `"identityMode"`, `"captureContent"`, `"requireApproval"`, `"inputSchema"`} {
		require.Contains(t, string(raw), key)
	}

	_, err = agentrun.EncodeDown(agentrun.DownMessage{AgentRunID: runID, Seq: 1, TS: "t", Type: agentrun.DownConfig})
	require.Error(t, err, "a config message without a config")
	_, err = agentrun.EncodeDown(agentrun.DownMessage{AgentRunID: runID, Seq: 1, TS: "t", Type: agentrun.DownConfig,
		Config: &agentrun.RunConfig{Version: 2, Tools: []agentrun.ToolConfig{{}}}})
	require.Error(t, err, "a tool without a name")
}

// docs/adr/0052 §2: a final reply's runner outcome (proto field 20) survives
// the contract gate and the struct decode untouched -- distinct from result,
// the continuation token.
func TestAReplyOutcomeIsDecoded(t *testing.T) {
	msg, err := agentrun.DecodeUp(up(`"type":"reply","message":"Reviewed","final":true,"result":"tok",` +
		`"outcome":{"pullRequest":{"number":12,"url":"https://x"},"madeNewCommits":false,"verdict":"ready"}`))
	require.NoError(t, err)
	require.Equal(t, "tok", msg.ResultText())
	require.JSONEq(t, `{"pullRequest":{"number":12,"url":"https://x"},"madeNewCommits":false,"verdict":"ready"}`, string(msg.Outcome))
}

func TestValidOutcome(t *testing.T) {
	// Exactly at the limit, compact: {"p":"<pad>"} is 8 bytes of framing.
	atLimit := `{"p":"` + strings.Repeat("x", agentrun.MaxOutcomeBytes-8) + `"}`
	require.Len(t, atLimit, agentrun.MaxOutcomeBytes)
	overLimit := `{"p":"` + strings.Repeat("x", agentrun.MaxOutcomeBytes-7) + `"}`

	valid := map[string]struct{ in, want string }{
		"object, compacted":      {` { "a" : 1, "b": [ true ] } `, `{"a":1,"b":[true]}`},
		"empty object":           {`{}`, `{}`},
		"exactly at the limit":   {atLimit, atLimit},
		"whitespace not counted": {"{\n  \"p\": \"" + strings.Repeat("x", agentrun.MaxOutcomeBytes-8) + "\"\n}", atLimit},
	}
	for name, c := range valid {
		t.Run(name, func(t *testing.T) {
			got, err := agentrun.ValidOutcome(json.RawMessage(c.in))
			require.NoError(t, err)
			require.Equal(t, c.want, string(got))
		})
	}

	got, err := agentrun.ValidOutcome(nil)
	require.NoError(t, err)
	require.Nil(t, got, "no outcome is not an error")

	for name, in := range map[string]string{
		"array":            `[{"a":1}]`,
		"string":           `"ready"`,
		"number":           `12`,
		"null":             `null`,
		"bool":             `true`,
		"malformed":        `{"a":`,
		"trailing garbage": `{"a":1} {"b":2}`,
		"one byte over":    overLimit,
	} {
		t.Run(name, func(t *testing.T) {
			got, err := agentrun.ValidOutcome(json.RawMessage(in))
			require.Error(t, err)
			require.Nil(t, got)
		})
	}
}

// The struct still encodes a non-final reply with `final` present.
func TestANonFinalReplyStructEncodesFinal(t *testing.T) {
	raw, err := json.Marshal(agentrun.UpMessage{AgentRunID: runID, Seq: 1, TS: "t", Type: agentrun.UpReply, Message: "which branch?"})
	require.NoError(t, err)
	require.NoError(t, messaging.CheckContract(raw, &protocolv1.AgentUpMessage{}))
}
