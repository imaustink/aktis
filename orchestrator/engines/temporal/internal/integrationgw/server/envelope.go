package server

import (
	"encoding/json"
	"net/http"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/google/uuid"

	"github.com/aktisai/orchestrator/engines/temporal/internal/catalog"
)

// Envelope construction (docs/event-triggers.md §2): the Go port of
// 9eebd6a3:orchestrator/packages/event-triggers/src/envelope.ts, whose only
// user was this gateway (the package is gone).

// alwaysDroppedHeaders are removed from envelope headers in addition to the
// verify header.
var alwaysDroppedHeaders = []string{"authorization", "cookie"}

func newUUID() string { return uuid.NewString() }

// NormalizeHeaders lower-cases header names, joins repeated values with
// ", ", and removes authorization, cookie and drop (case-insensitive). host
// (the request's Host, which net/http keeps out of the header map) is added
// as `host`, as Node's request headers carried it.
func NormalizeHeaders(h http.Header, host string, drop ...string) map[string]string {
	dropped := map[string]bool{}
	for _, n := range alwaysDroppedHeaders {
		dropped[n] = true
	}
	for _, n := range drop {
		if n != "" {
			dropped[strings.ToLower(n)] = true
		}
	}
	out := map[string]string{}
	add := func(name, value string) {
		if dropped[name] {
			return
		}
		if prev, ok := out[name]; ok {
			out[name] = prev + ", " + value
			return
		}
		out[name] = value
	}
	if host != "" {
		add("host", host)
	}
	for name, values := range h {
		add(strings.ToLower(name), strings.Join(values, ", "))
	}
	return out
}

func mediaType(contentType string) string {
	media, _, _ := strings.Cut(contentType, ";")
	return strings.ToLower(strings.TrimSpace(media))
}

// ParseBody parses a request body per §2: application/json -> the parsed
// JSON; application/x-www-form-urlencoded -> an object of string fields (the
// first value wins for a repeated key); anything else -- including JSON that
// does not parse -- -> {"text": "<raw utf-8>"}.
func ParseBody(raw []byte, contentType string) any {
	text := strings.ToValidUTF8(string(raw), "�")
	switch mediaType(contentType) {
	case "application/json":
		var v any
		if err := json.Unmarshal(raw, &v); err == nil {
			return v
		}
	case "application/x-www-form-urlencoded":
		out := map[string]any{}
		for _, pair := range parseSearchParams(text) {
			if _, seen := out[pair[0]]; !seen {
				out[pair[0]] = pair[1]
			}
		}
		return out
	}
	return map[string]any{"text": text}
}

// FormatEventTime is RFC 3339 UTC at second precision
// ("2026-10-13T12:00:00Z").
func FormatEventTime(now time.Time) string { return now.UTC().Format("2006-01-02T15:04:05Z") }

// BuildWebhookEnvelope builds a webhook envelope. sender nil is {}.
func BuildWebhookEnvelope(source, id string, headers map[string]string, body any, sender map[string]any, repository string, now time.Time) catalog.Envelope {
	h := make(map[string]string, len(headers))
	for k, v := range headers {
		h[k] = v
	}
	if id == "" {
		id = newUUID()
	}
	s := map[string]any{}
	for k, v := range sender {
		s[k] = v
	}
	return catalog.Envelope{
		Source:     source,
		Kind:       "webhook",
		ID:         id,
		Time:       FormatEventTime(now),
		Headers:    h,
		Body:       body,
		Sender:     s,
		Repository: repository,
	}
}

// BuildCronEnvelope builds a cron tick's envelope; its body is the CR's
// payload ({} when absent). The timestamp keeps ids readable and sortable;
// the random suffix (the first 8 characters of random) keeps two ticks in
// the same second (a manual tick racing the schedule) from sharing an id,
// and with it a default session.
func BuildCronEnvelope(source string, payload any, now time.Time, random string) catalog.Envelope {
	if payload == nil {
		payload = map[string]any{}
	}
	if len(random) > 8 {
		random = random[:8]
	}
	return catalog.Envelope{
		Source:     source,
		Kind:       "cron",
		ID:         source + "-" + strconv.FormatInt(now.Unix(), 10) + "-" + random,
		Time:       FormatEventTime(now),
		Headers:    map[string]string{},
		Body:       payload,
		Sender:     map[string]any{},
		Repository: "",
	}
}

// parseSearchParams is the WHATWG application/x-www-form-urlencoded parser
// (what URLSearchParams does): `&`-separated, empty pieces skipped, split on
// the first `=`, `+` is a space, and percent-decoding is lenient -- a
// malformed escape is kept literally rather than failing the whole body, and
// `;` is an ordinary character (unlike net/url.ParseQuery).
func parseSearchParams(s string) [][2]string {
	var out [][2]string
	for _, piece := range strings.Split(s, "&") {
		if piece == "" {
			continue
		}
		name, value, _ := strings.Cut(piece, "=")
		out = append(out, [2]string{formDecode(name), formDecode(value)})
	}
	return out
}

// searchParam is URLSearchParams.get: the first value for key.
func searchParam(s, key string) (string, bool) {
	for _, pair := range parseSearchParams(s) {
		if pair[0] == key {
			return pair[1], true
		}
	}
	return "", false
}

func formDecode(s string) string {
	return percentDecode(strings.ReplaceAll(s, "+", " "))
}

func unhex(c byte) (byte, bool) {
	switch {
	case '0' <= c && c <= '9':
		return c - '0', true
	case 'a' <= c && c <= 'f':
		return c - 'a' + 10, true
	case 'A' <= c && c <= 'F':
		return c - 'A' + 10, true
	}
	return 0, false
}

// percentDecode decodes %XX escapes, leaving malformed ones as they are, and
// replaces invalid UTF-8 in the result with U+FFFD.
func percentDecode(s string) string {
	if !strings.Contains(s, "%") {
		return s
	}
	b := make([]byte, 0, len(s))
	for i := 0; i < len(s); i++ {
		if s[i] == '%' && i+2 < len(s) {
			hi, ok1 := unhex(s[i+1])
			lo, ok2 := unhex(s[i+2])
			if ok1 && ok2 {
				b = append(b, hi<<4|lo)
				i += 2
				continue
			}
		}
		b = append(b, s[i])
	}
	return strings.ToValidUTF8(string(b), "�")
}

// decodeURIComponent is JavaScript's decodeURIComponent: every %XX escape is
// decoded, and the result must be valid UTF-8; a malformed escape or invalid
// UTF-8 is an error (false), which the routes answer as "no such source".
func decodeURIComponent(s string) (string, bool) {
	if !strings.Contains(s, "%") {
		return s, true
	}
	b := make([]byte, 0, len(s))
	for i := 0; i < len(s); i++ {
		if s[i] != '%' {
			b = append(b, s[i])
			continue
		}
		if i+2 >= len(s) {
			return "", false
		}
		hi, ok1 := unhex(s[i+1])
		lo, ok2 := unhex(s[i+2])
		if !ok1 || !ok2 {
			return "", false
		}
		b = append(b, hi<<4|lo)
		i += 2
	}
	out := string(b)
	if !utf8.ValidString(out) {
		return "", false
	}
	return out, true
}
