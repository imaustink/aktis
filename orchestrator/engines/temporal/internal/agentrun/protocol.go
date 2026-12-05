// Package agentrun launches Aktis's pod agents and speaks their wire
// protocol (framework/protocol's AgentUpMessage / AgentDownMessage).
//
// # The channel
//
// An agent talks to the workflow that launched it over HTTP on the engine
// gateway's callback listener (docs/adr/0064 §3): it POSTs each up-message to
// `<callbackUrl>/up`, which the gateway turns into a workflow signal, and
// long-polls `<callbackUrl>/down` for the down-messages the workflow keeps in
// an outbox it serves as a query. Both are HMAC-signed with the callback
// secret tool events already use.
//
// This package holds the parts both ends of that hop share: the message
// structs, the contract-checked codec (DecodeUp, EncodeDown) and the run's
// trace record. It holds no connection and no per-run state: the workflow is
// the durable half of the conversation, and any gateway replica can carry any
// message.
//
// The agent still holds a concluding message (reply or failed) until it is
// acknowledged, re-offering it with the same seq (docs/adr/0033). Over HTTP
// the acknowledgement is the gateway's 2xx, sent only once Temporal has the
// signal, so the hold has become a delivery retry; the workflow de-duplicates
// every up-message by seq because a retry can repeat any of them.
package agentrun

import (
	"bytes"
	"encoding/json"
	"fmt"

	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/structpb"

	protocolv1 "github.com/imaustink/aktis/framework/protocol/go/aktis/protocol/v1"

	"github.com/aktisai/orchestrator/engines/temporal/internal/messaging"
)

// UpSignalPrefix + <agentRunID> is the signal channel a pod agent's
// up-messages arrive on. One channel per run, so concurrent runs in one
// workflow cannot cross-talk — the same discipline as the tool event signals.
const UpSignalPrefix = "agent-run-up::"

// DownQuery is the query a bridged agent workflow answers with its outbox:
// given the highest down seq the agent has received, every message after it.
// The gateway polls it to serve an agent's long poll (docs/adr/0064 §3).
const DownQuery = "agent-down"

// Up-message types (agent → orchestrator).
const (
	UpReady            = "ready"
	UpProgress         = "progress"
	UpWarning          = "warning"
	UpReply            = "reply"
	UpFailed           = "failed"
	UpToolCall         = "tool_call"
	UpOpencodeEvent    = "opencode_event"
	UpOpencodeResponse = "opencode_response"
	UpSessionIdle      = "session_idle"
	UpSessionEnded     = "session_ended"
)

// Down-message types (orchestrator → agent).
const (
	DownPrompt          = "prompt"
	DownCancel          = "cancel"
	DownSignal          = "signal"
	DownReplyAck        = "reply_ack"
	DownToolResult      = "tool_result"
	DownOpencodeRequest = "opencode_request"
)

// UpMessage is one agent → orchestrator message. A superset of every variant;
// Type says which fields are meaningful.
type UpMessage struct {
	AgentRunID string `json:"agent_run_id"`
	Seq        int    `json:"seq"`
	TS         string `json:"ts"`
	Type       string `json:"type"`

	// progress / warning / reply / failed
	Stage   string `json:"stage,omitempty"`
	Message string `json:"message,omitempty"`
	// A float, as on the wire: an agent may report 42.5, which an *int could
	// not decode -- the whole message used to be dropped as undecodable.
	Pct  *float64 `json:"pct,omitempty"`
	Code string   `json:"code,omitempty"`

	// reply. Final=false means the agent awaits a further prompt — including
	// the case where Message is a question for the user. HITL is expressed
	// without a dedicated ask/answer pair, because a human may take
	// arbitrarily long and answer across chat turns, so no reply timeout can
	// apply.
	// Not omitempty: the contract requires `final` on every reply, and a
	// non-final reply (a question) is exactly the one omitempty would strip.
	Final  bool            `json:"final"`
	Result json.RawMessage `json:"result,omitempty"`
	// Outcome is the runner-produced facts about a finished turn (the pull
	// request it ended with, a review verdict; docs/adr/0052 §2). Distinct
	// from Result, which agents use as an opaque continuation token. Raw on
	// purpose: this engine carries it, never interprets it, and trusts it only
	// after ValidOutcome. The contract gate (messaging.CheckContract) decodes
	// with DiscardUnknown, so the field reaches this struct even if the pinned
	// protocol module predates proto field 20.
	Outcome json.RawMessage `json:"outcome,omitempty"`

	// tool_call
	CallID string `json:"callId,omitempty"`
	Tool   string `json:"tool,omitempty"`
	Input  string `json:"input,omitempty"`
}

// IsConcluding reports whether this message carries the turn's whole outcome,
// and therefore whether losing it would turn a run that succeeded into a turn
// that visibly failed. These are the messages the agent holds until acked.
func (m UpMessage) IsConcluding() bool {
	return m.Type == UpReply || m.Type == UpFailed
}

// ResultText renders a reply's optional structured result as text.
func (m UpMessage) ResultText() string {
	if len(m.Result) == 0 {
		return ""
	}
	var asString string
	if err := json.Unmarshal(m.Result, &asString); err == nil {
		return asString
	}
	return string(m.Result)
}

// MaxOutcomeBytes bounds a reply's outcome in compact form (docs/adr/0052 §2).
// It rides workflow history, the invocation record and, from there, a
// run-completion event, so one agent must not be able to inflate all three.
const MaxOutcomeBytes = 8192

// ValidOutcome returns raw in compact form when it is a JSON object whose
// compact serialization fits MaxOutcomeBytes. Anything else -- an array, a
// string, null, malformed JSON, an oversized object -- is an error, and the
// caller drops the outcome rather than forwarding something a trigger's
// `has(body.outcome.pullRequest)` would read wrongly. Empty input is
// (nil, nil): most replies carry no outcome at all.
func ValidOutcome(raw json.RawMessage) (json.RawMessage, error) {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 {
		return nil, nil
	}
	if trimmed[0] != '{' {
		return nil, fmt.Errorf("outcome must be a JSON object")
	}
	var compact bytes.Buffer
	if err := json.Compact(&compact, trimmed); err != nil {
		return nil, fmt.Errorf("outcome is not valid JSON: %w", err)
	}
	if compact.Len() > MaxOutcomeBytes {
		return nil, fmt.Errorf("outcome is %d bytes compact, over the %d-byte limit", compact.Len(), MaxOutcomeBytes)
	}
	return json.RawMessage(compact.Bytes()), nil
}

// DownMessage is one orchestrator → agent message.
type DownMessage struct {
	AgentRunID string `json:"agent_run_id"`
	Seq        int    `json:"seq"`
	TS         string `json:"ts"`
	Type       string `json:"type"`

	Message string `json:"message,omitempty"` // prompt
	Reason  string `json:"reason,omitempty"`  // cancel
	Name    string `json:"name,omitempty"`    // signal
	AckSeq  *int   `json:"ackSeq,omitempty"`  // reply_ack

	// tool_result
	CallID string          `json:"callId,omitempty"`
	OK     *bool           `json:"ok,omitempty"`
	Result json.RawMessage `json:"result,omitempty"`
	Error  string          `json:"error,omitempty"`
}

// wire returns m as the canonical contract message (framework/protocol), with
// exactly the fields m's type carries. Encoding through the contract rather
// than this struct's omitempty tags is what guarantees a prompt always carries
// `message`, even an empty one: the agent requires the key, and omitempty used
// to drop it.
func (m DownMessage) wire() (*protocolv1.AgentDownMessage, error) {
	w := &protocolv1.AgentDownMessage{
		AgentRunId: proto.String(m.AgentRunID),
		Seq:        proto.Uint32(uint32(m.Seq)),
		Ts:         proto.String(m.TS),
		Type:       proto.String(m.Type),
	}
	switch m.Type {
	case DownPrompt:
		w.Message = proto.String(m.Message)
	case DownCancel:
		if m.Reason != "" {
			w.Reason = proto.String(m.Reason)
		}
	case DownSignal:
		w.Name = proto.String(m.Name)
	case DownReplyAck:
		if m.AckSeq != nil {
			w.AckSeq = proto.Uint32(uint32(*m.AckSeq))
		}
	case DownToolResult:
		w.CallId = proto.String(m.CallID)
		w.Ok = m.OK
		if len(m.Result) > 0 {
			v := &structpb.Value{}
			if err := protojson.Unmarshal(m.Result, v); err != nil {
				return nil, fmt.Errorf("tool_result result: %w", err)
			}
			w.Result = v
		}
		if m.Error != "" {
			w.Error = proto.String(m.Error)
		}
	}
	return w, nil
}

// DecodeUp validates raw against the wire contract and decodes it. A message
// that violates the contract is an error: the caller drops it, and since it is
// not acknowledged, a real agent keeps re-offering it rather than believing it
// was delivered. The conformance fixtures (framework/protocol/conformance) pin
// which messages are valid; no real producer sends an invalid one, because the
// agent SDK builds up-messages through the typed AgentUpMessage.
func DecodeUp(raw []byte) (UpMessage, error) {
	if err := messaging.CheckContract(raw, &protocolv1.AgentUpMessage{}); err != nil {
		return UpMessage{}, fmt.Errorf("up-message violates the wire contract: %w", err)
	}
	var msg UpMessage
	if err := json.Unmarshal(raw, &msg); err != nil {
		return UpMessage{}, fmt.Errorf("undecodable up-message: %w", err)
	}
	return msg, nil
}

// EncodeDown renders m as the canonical wire JSON, with exactly the fields
// its type carries (see wire).
func EncodeDown(m DownMessage) ([]byte, error) {
	w, err := m.wire()
	if err != nil {
		return nil, fmt.Errorf("encode %s: %w", m.Type, err)
	}
	data, err := messaging.EncodeContract(w)
	if err != nil {
		return nil, fmt.Errorf("%s violates the wire contract: %w", m.Type, err)
	}
	return data, nil
}
