package orchestrator

import (
	"crypto/rand"
	"encoding/hex"
	"regexp"
	"strconv"
	"strings"
)

// TraceparentHeader is the W3C trace-context header (docs/adr/0050 §4). A
// webhook delivery and the turn it starts are ONE trace: the gateway
// continues a valid inbound traceparent (or roots a new trace) and forwards
// its own span's context to agent-orchestrator, which forwards its own to the
// engine.
const TraceparentHeader = "traceparent"

var traceparentRE = regexp.MustCompile(`^00-([0-9a-f]{32})-([0-9a-f]{16})-([0-9a-f]{2})$`)

const (
	zeroTrace = "00000000000000000000000000000000"
	zeroSpan  = "0000000000000000"
)

// Traceparent is a parsed version-00 traceparent.
type Traceparent struct {
	TraceID string
	SpanID  string
	Flags   byte
}

// ParseTraceparent returns the parts of a valid version-00 traceparent
// (surrounding whitespace ignored; all-zero ids invalid).
func ParseTraceparent(s string) (Traceparent, bool) {
	m := traceparentRE.FindStringSubmatch(strings.TrimSpace(s))
	if m == nil || m[1] == zeroTrace || m[2] == zeroSpan {
		return Traceparent{}, false
	}
	flags, _ := strconv.ParseUint(m[3], 16, 8)
	return Traceparent{TraceID: m[1], SpanID: m[2], Flags: byte(flags)}, true
}

// TraceIDOf is the trace id of a valid traceparent, else "".
func TraceIDOf(s string) string {
	tp, _ := ParseTraceparent(s)
	return tp.TraceID
}

// NextTraceparent is a traceparent for a new hop: a child of inbound when it
// is valid (same trace, fresh span id), else the root of a new sampled trace.
func NextTraceparent(inbound string) string {
	traceID := TraceIDOf(inbound)
	if traceID == "" {
		traceID = randomHex(16)
	}
	return "00-" + traceID + "-" + randomHex(8) + "-01"
}

func randomHex(n int) string {
	b := make([]byte, n)
	_, _ = rand.Read(b) // crypto/rand.Read never fails on supported platforms
	return hex.EncodeToString(b)
}
