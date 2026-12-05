package agentrun

import (
	"context"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"

	"github.com/aktisai/orchestrator/engines/temporal/internal/telemetry"
)

// RunTrace is one pod agent's run as the workflow saw it (docs/adr/0050 §3b):
// enough to rebuild its spans once the run is over. The workflow fills it in
// as messages arrive, with workflow.Now timestamps, so recording it stays
// deterministic; RecordRunTrace turns it into spans in an activity, which may
// do I/O.
//
// Spans used to be made live by the NATS bridge, which saw every message in
// one process. Over HTTP any gateway replica carries any message, so no
// process sees the run whole except the workflow, and a workflow must not
// make spans itself.
//
// Metadata only: message text, tool input and tool output are never stored
// here, so they can reach neither a span nor workflow history through it
// (content capture is a separate, off-by-default policy, §5).
type RunTrace struct {
	RunID    string `json:"runId"`
	AgentRef string `json:"agentRef"`
	// Parent is the W3C traceparent of the activity that launched the run.
	// Empty: the launch was not traced, and nothing is recorded.
	Parent string    `json:"parent,omitempty"`
	Start  time.Time `json:"start"`
	End    time.Time `json:"end,omitempty"`

	Events []RunEvent  `json:"events,omitempty"`
	Tools  []ToolTrace `json:"tools,omitempty"`
	// FailedCode is the code of the agent's `failed`, when it sent one.
	FailedCode string `json:"failedCode,omitempty"`
	// DroppedEvents counts events past MaxRunTraceEvents, which are not kept.
	DroppedEvents int `json:"droppedEvents,omitempty"`
}

// RunEvent is one progress, warning, reply or failed message.
type RunEvent struct {
	Type  string    `json:"type"`
	At    time.Time `json:"at"`
	Stage string    `json:"stage,omitempty"`
	Pct   *float64  `json:"pct,omitempty"`
	Final bool      `json:"final,omitempty"`
	Code  string    `json:"code,omitempty"`
}

// ToolTrace is one tool_call and, once answered, its tool_result.
type ToolTrace struct {
	CallID string    `json:"callId"`
	Tool   string    `json:"tool"`
	Start  time.Time `json:"start"`
	End    time.Time `json:"end,omitempty"`
	Done   bool      `json:"done,omitempty"`
	OK     bool      `json:"ok,omitempty"`
}

// MaxRunTraceEvents bounds RunTrace.Events, which rides workflow state and an
// activity input. A long run narrates a lot; the span keeps the first ones.
const MaxRunTraceEvents = 200

// Observe records an up-message received at `at`.
func (t *RunTrace) Observe(msg UpMessage, at time.Time) {
	switch msg.Type {
	case UpToolCall:
		t.Tools = append(t.Tools, ToolTrace{CallID: msg.CallID, Tool: msg.Tool, Start: at})
	case UpProgress, UpWarning, UpReply, UpFailed:
		if msg.Type == UpFailed {
			t.FailedCode = msg.Code
		}
		if len(t.Events) >= MaxRunTraceEvents {
			t.DroppedEvents++
			return
		}
		t.Events = append(t.Events, RunEvent{Type: msg.Type, At: at, Stage: msg.Stage, Pct: msg.Pct, Final: msg.Final, Code: msg.Code})
	}
}

// ToolAnswered records the tool_result for callID sent at `at`.
func (t *RunTrace) ToolAnswered(callID string, ok bool, at time.Time) {
	for i := range t.Tools {
		if t.Tools[i].CallID == callID && !t.Tools[i].Done {
			t.Tools[i].End, t.Tools[i].Done, t.Tools[i].OK = at, true, ok
			return
		}
	}
}

// Traceparent renders the span in ctx as a W3C traceparent, or "" when ctx
// carries no valid span.
func Traceparent(ctx context.Context) string {
	if !trace.SpanContextFromContext(ctx).IsValid() {
		return ""
	}
	carrier := propagation.MapCarrier{}
	propagation.TraceContext{}.Inject(ctx, carrier)
	return carrier.Get("traceparent")
}

// RecordRunTrace emits t as spans: an agent_run span under t.Parent, a child
// per tool call, and progress, warnings and replies as events, each at the
// time the workflow saw it. A tool still unanswered when the run ended is
// closed as failed. Does nothing without a parent.
func RecordRunTrace(t RunTrace) {
	if t.Parent == "" {
		return
	}
	parent := propagation.TraceContext{}.Extract(context.Background(), propagation.MapCarrier{"traceparent": t.Parent})
	if !trace.SpanContextFromContext(parent).IsValid() {
		return
	}
	end := t.End
	if end.IsZero() {
		end = time.Now()
	}
	ctx, span := telemetry.Tracer().Start(parent, "agent_run "+t.AgentRef,
		trace.WithTimestamp(t.Start),
		trace.WithAttributes(
			attribute.String("aktis.agent", t.AgentRef),
			attribute.String("aktis.agent_run", t.RunID),
			attribute.String("langfuse.observation.type", "agent"),
		))
	for _, e := range t.Events {
		switch e.Type {
		case UpProgress, UpWarning:
			attrs := []attribute.KeyValue{attribute.String("aktis.stage", e.Stage)}
			if e.Pct != nil {
				attrs = append(attrs, attribute.Float64("aktis.pct", *e.Pct))
			}
			span.AddEvent(e.Type, trace.WithTimestamp(e.At), trace.WithAttributes(attrs...))
		case UpReply:
			span.AddEvent("reply", trace.WithTimestamp(e.At), trace.WithAttributes(attribute.Bool("aktis.final", e.Final)))
		case UpFailed:
			span.AddEvent("failed", trace.WithTimestamp(e.At), trace.WithAttributes(attribute.String("aktis.code", e.Code)))
		}
	}
	if t.DroppedEvents > 0 {
		span.SetAttributes(attribute.Int("aktis.dropped_events", t.DroppedEvents))
	}
	for _, tool := range t.Tools {
		_, ts := telemetry.Tracer().Start(ctx, "tool "+tool.Tool,
			trace.WithTimestamp(tool.Start),
			trace.WithAttributes(
				attribute.String("aktis.tool", tool.Tool),
				attribute.String("aktis.tool_call_id", tool.CallID),
				attribute.String("langfuse.observation.type", "tool"),
			))
		toolEnd := tool.End
		switch {
		case !tool.Done:
			ts.SetStatus(codes.Error, "run ended before the tool returned")
			toolEnd = end
		case !tool.OK:
			ts.SetAttributes(attribute.Bool("aktis.ok", false))
			// The error class, not its text: tool errors can echo input.
			ts.SetStatus(codes.Error, "tool failed")
		default:
			ts.SetAttributes(attribute.Bool("aktis.ok", true))
		}
		ts.End(trace.WithTimestamp(toolEnd))
	}
	if t.FailedCode != "" {
		span.SetStatus(codes.Error, t.FailedCode)
	}
	span.End(trace.WithTimestamp(end))
}
