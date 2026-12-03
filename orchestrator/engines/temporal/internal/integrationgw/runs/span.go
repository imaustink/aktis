package runs

import (
	"context"
	"encoding/hex"
	"regexp"
	"sync"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"

	"github.com/aktisai/orchestrator/engines/temporal/internal/integrationgw/orchestrator"
	"github.com/aktisai/orchestrator/engines/temporal/internal/telemetry"
)

// Span is one hop of a delivery's trace (docs/adr/0050 §4): the relay, a
// run event, a resubmit. Port of the TypeScript gateway's TraceSpan.
type Span interface {
	// Traceparent is the `traceparent` to forward on the next hop: this
	// span's own context.
	Traceparent() string
	// TraceID is this span's trace id (32 hex chars).
	TraceID() string
	// Set sets attributes; keys outside the allowlist and empty values are
	// dropped.
	Set(attrs map[string]any)
	// Fail marks the span failed with a machine-readable code (`error.type`).
	Fail(code string)
	// End ends the span. Idempotent.
	End()
}

// safeAttribute is the attribute keys a span may carry: our own namespace
// plus the few semantic conventions we set. Anything else is dropped at the
// emitter (the collector redacts token-shaped values a second time).
var safeAttribute = regexp.MustCompile(`^(aktis\.[a-z0-9_.]+|http\.request\.method|http\.route|http\.response\.status_code|error\.type)$`)

// StartSpan starts a span that continues parent (a W3C traceparent) when it
// is valid, else roots a new trace. With telemetry off (no OTLP endpoint) it
// returns a stand-in whose traceparent is a fresh child of parent (or a new
// root), so trace context crosses this hop exactly as it would with export
// on.
func StartSpan(name, parent string, kind trace.SpanKind, attrs map[string]any) Span {
	if !telemetry.Enabled() {
		tp := orchestrator.NextTraceparent(parent)
		return standIn{traceparent: tp, traceID: orchestrator.TraceIDOf(tp)}
	}
	ctx := context.Background()
	if remote, ok := orchestrator.ParseTraceparent(parent); ok {
		var tid trace.TraceID
		var sid trace.SpanID
		_, _ = hex.Decode(tid[:], []byte(remote.TraceID))
		_, _ = hex.Decode(sid[:], []byte(remote.SpanID))
		ctx = trace.ContextWithRemoteSpanContext(ctx, trace.NewSpanContext(trace.SpanContextConfig{
			TraceID: tid, SpanID: sid, TraceFlags: trace.TraceFlags(remote.Flags), Remote: true,
		}))
	}
	_, span := telemetry.Tracer().Start(ctx, name, trace.WithSpanKind(kind))
	s := &otelSpan{span: span}
	if attrs != nil {
		s.Set(attrs)
	}
	return s
}

type standIn struct{ traceparent, traceID string }

func (s standIn) Traceparent() string { return s.traceparent }
func (s standIn) TraceID() string     { return s.traceID }
func (standIn) Set(map[string]any)    {}
func (standIn) Fail(string)           {}
func (standIn) End()                  {}

type otelSpan struct {
	span trace.Span
	once sync.Once
}

func (s *otelSpan) Traceparent() string {
	sc := s.span.SpanContext()
	flags := "00"
	if sc.IsSampled() {
		flags = "01"
	}
	return "00-" + sc.TraceID().String() + "-" + sc.SpanID().String() + "-" + flags
}

func (s *otelSpan) TraceID() string { return s.span.SpanContext().TraceID().String() }

func (s *otelSpan) Set(attrs map[string]any) {
	for key, value := range attrs {
		if !safeAttribute.MatchString(key) {
			continue
		}
		switch v := value.(type) {
		case string:
			if v != "" {
				s.span.SetAttributes(attribute.String(key, v))
			}
		case int:
			s.span.SetAttributes(attribute.Int(key, v))
		case int64:
			s.span.SetAttributes(attribute.Int64(key, v))
		case bool:
			s.span.SetAttributes(attribute.Bool(key, v))
		case float64:
			s.span.SetAttributes(attribute.Float64(key, v))
		}
	}
}

func (s *otelSpan) Fail(code string) {
	s.span.SetAttributes(attribute.String("error.type", code))
	s.span.SetStatus(codes.Error, "")
}

func (s *otelSpan) End() { s.once.Do(func() { s.span.End() }) }
