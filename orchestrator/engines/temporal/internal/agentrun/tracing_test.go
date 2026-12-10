package agentrun_test

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/codes"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"

	"github.com/aktisai/orchestrator/engines/temporal/internal/agentrun"
)

const runID = "agentrun-swe-1"

func recorder(t *testing.T) (*tracetest.SpanRecorder, *sdktrace.TracerProvider) {
	rec := tracetest.NewSpanRecorder()
	tp := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(rec))
	prev := otel.GetTracerProvider()
	otel.SetTracerProvider(tp)
	t.Cleanup(func() { otel.SetTracerProvider(prev) })
	return rec, tp
}

// docs/adr/0050 §3b: a pod agent's run becomes spans under the launching
// activity -- one agent_run span, a child per tool call closed by its result,
// progress and replies as events, each at the time the workflow saw it -- with
// no message text.
func TestARunTraceBecomesSpansUnderItsLauncher(t *testing.T) {
	rec, tp := recorder(t)
	ctx, launch := tp.Tracer("test").Start(context.Background(), "RunActivity:LaunchAgentRun")
	t0 := time.Date(2026, 12, 4, 10, 0, 0, 0, time.UTC)

	run := agentrun.RunTrace{RunID: runID, AgentRef: "swe", Parent: agentrun.Traceparent(ctx), Start: t0}
	run.Observe(agentrun.UpMessage{Type: agentrun.UpReady, ContractVersion: agentrun.ContractVersion}, t0.Add(time.Second))
	run.Observe(agentrun.UpMessage{Type: agentrun.UpProgress, Stage: "clone", Message: "SECRET narration"}, t0.Add(2*time.Second))
	run.Observe(agentrun.UpMessage{Type: agentrun.UpToolCall, CallID: "c1", Tool: "github", Input: "SECRET input"}, t0.Add(3*time.Second))
	run.Observe(agentrun.UpMessage{Type: agentrun.UpToolCall, CallID: "c2", Tool: "web-search", Input: "x"}, t0.Add(4*time.Second))
	run.ToolAnswered("c1", true, t0.Add(5*time.Second))
	run.Observe(agentrun.UpMessage{Type: agentrun.UpReply, Final: true, Message: "SECRET reply"}, t0.Add(6*time.Second))
	run.End = t0.Add(7 * time.Second) // c2 never returned
	launch.End()
	agentrun.RecordRunTrace(run)

	byName := map[string]sdktrace.ReadOnlySpan{}
	for _, s := range rec.Ended() {
		byName[s.Name()] = s
	}
	span, tool1, tool2 := byName["agent_run swe"], byName["tool github"], byName["tool web-search"]
	require.NotNil(t, span)
	require.NotNil(t, tool1)
	require.NotNil(t, tool2)

	require.Equal(t, launch.SpanContext().SpanID(), span.Parent().SpanID(), "the run hangs off the launching activity")
	require.Equal(t, launch.SpanContext().TraceID(), span.SpanContext().TraceID())
	require.Equal(t, span.SpanContext().SpanID(), tool1.Parent().SpanID())
	require.Equal(t, t0, span.StartTime())
	require.Equal(t, t0.Add(7*time.Second), span.EndTime())
	require.Equal(t, t0.Add(3*time.Second), tool1.StartTime())
	require.Equal(t, t0.Add(5*time.Second), tool1.EndTime())
	require.Equal(t, codes.Unset, tool1.Status().Code)
	require.Equal(t, codes.Error, tool2.Status().Code, "a tool still open when the run ends is closed as failed")
	require.Equal(t, t0.Add(7*time.Second), tool2.EndTime())

	var events []string
	for _, e := range span.Events() {
		events = append(events, e.Name)
	}
	require.Equal(t, []string{"progress", "reply"}, events)

	for _, s := range rec.Ended() {
		for _, kv := range s.Attributes() {
			require.False(t, strings.Contains(kv.Value.Emit(), "SECRET"), "%s.%s leaks content", s.Name(), kv.Key)
		}
		for _, e := range s.Events() {
			for _, kv := range e.Attributes {
				require.False(t, strings.Contains(kv.Value.Emit(), "SECRET"), "%s event %s leaks content", s.Name(), e.Name)
			}
		}
	}
}

func TestAFailedRunIsMarkedFailed(t *testing.T) {
	rec, tp := recorder(t)
	ctx, launch := tp.Tracer("test").Start(context.Background(), "launch")
	run := agentrun.RunTrace{RunID: runID, AgentRef: "swe", Parent: agentrun.Traceparent(ctx), Start: time.Now()}
	run.Observe(agentrun.UpMessage{Type: agentrun.UpFailed, Code: "agent_error", Message: "SECRET"}, time.Now())
	launch.End()
	agentrun.RecordRunTrace(run)

	for _, s := range rec.Ended() {
		if s.Name() == "agent_run swe" {
			require.Equal(t, codes.Error, s.Status().Code)
			require.Equal(t, "agent_error", s.Status().Description)
			return
		}
	}
	t.Fatal("no agent_run span")
}

// A launch with no trace context records nothing.
func TestAnUntracedRunMakesNoSpans(t *testing.T) {
	rec, _ := recorder(t)
	require.Empty(t, agentrun.Traceparent(context.Background()))
	run := agentrun.RunTrace{RunID: runID, AgentRef: "swe", Start: time.Now()}
	run.Observe(agentrun.UpMessage{Type: agentrun.UpToolCall, CallID: "c1", Tool: "github"}, time.Now())
	agentrun.RecordRunTrace(run)
	require.Empty(t, rec.Ended())
}

// The events kept in workflow state are bounded; the rest are counted.
func TestRunTraceEventsAreBounded(t *testing.T) {
	var run agentrun.RunTrace
	for i := 0; i < agentrun.MaxRunTraceEvents+5; i++ {
		run.Observe(agentrun.UpMessage{Type: agentrun.UpProgress}, time.Now())
	}
	require.Len(t, run.Events, agentrun.MaxRunTraceEvents)
	require.Equal(t, 5, run.DroppedEvents)
}
