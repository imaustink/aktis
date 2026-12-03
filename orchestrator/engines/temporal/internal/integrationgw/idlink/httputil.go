package idlink

import (
	"bytes"
	"crypto/subtle"
	"encoding/json"
	"io"
	"net/http"
	"strings"
)

// MaxBodyBytes bounds every JSON or form body the identity-link, claude-auth
// and connections handlers read. Their bodies are a subject, a device code or
// a credentials file of a few KB; the TS gateway read these unbounded.
const MaxBodyBytes = 1 << 20

// CheckBearer reports whether r carries `Authorization: Bearer <expected>`.
// An empty expected token never matches. The comparison is constant-time
// (the TS used ===).
func CheckBearer(r *http.Request, expected string) bool {
	presented, ok := BearerToken(r)
	if !ok || expected == "" {
		return false
	}
	return subtle.ConstantTimeCompare([]byte(presented), []byte(expected)) == 1
}

// BearerToken extracts the token from `Authorization: Bearer <token>`
// (exactly the TS's /^Bearer (.+)$/: case-sensitive scheme, one space,
// non-empty remainder).
func BearerToken(r *http.Request) (string, bool) {
	header := r.Header.Get("Authorization")
	token, found := strings.CutPrefix(header, "Bearer ")
	if !found || token == "" || strings.ContainsAny(token, "\r\n") {
		return "", false
	}
	return token, true
}

// ReadBody reads up to MaxBodyBytes of r's body; tooLarge reports a body
// over the limit (whose content is then discarded).
func ReadBody(r *http.Request) (body []byte, tooLarge bool) {
	if r.Body == nil {
		return nil, false
	}
	b, err := io.ReadAll(io.LimitReader(r.Body, MaxBodyBytes+1))
	if err != nil {
		return nil, false
	}
	if len(b) > MaxBodyBytes {
		return nil, true
	}
	return b, false
}

// ParseJSONObject parses raw as a JSON object (JSON.parse plus "is a
// non-null object"); nil for anything else, arrays included.
func ParseJSONObject(raw []byte) map[string]any {
	var v any
	dec := json.NewDecoder(bytes.NewReader(raw))
	if err := dec.Decode(&v); err != nil {
		return nil
	}
	// Trailing garbage makes JSON.parse throw.
	if _, err := dec.Token(); err != io.EOF {
		return nil
	}
	m, _ := v.(map[string]any)
	return m
}

// StringField is body[key] when it is a JSON string.
func StringField(body map[string]any, key string) (string, bool) {
	s, ok := body[key].(string)
	return s, ok
}

// NumberField is body[key] when it is a JSON number.
func NumberField(body map[string]any, key string) (float64, bool) {
	n, ok := body[key].(float64)
	return n, ok
}

// WriteJSON writes status and body as JSON the way JSON.stringify does:
// struct field order is the wire order and <, >, & are not escaped.
func WriteJSON(w http.ResponseWriter, status int, body any) {
	var b bytes.Buffer
	enc := json.NewEncoder(&b)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(body); err != nil {
		w.WriteHeader(http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_, _ = w.Write(bytes.TrimRight(b.Bytes(), "\n"))
}

// WriteHTML writes an HTML page.
func WriteHTML(w http.ResponseWriter, status int, html string) {
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	w.WriteHeader(status)
	_, _ = io.WriteString(w, html)
}

// ErrorBody is the `{"error": ...}` shape every route uses.
type ErrorBody struct {
	Error string `json:"error"`
}

// PathSegments is url.pathname.split("/").filter(Boolean).
func PathSegments(path string) []string {
	var out []string
	for _, s := range strings.Split(path, "/") {
		if s != "" {
			out = append(out, s)
		}
	}
	return out
}

// SearchParam is `new URLSearchParams(raw).get(key)`: the first value for
// key, decoded the way the WHATWG parser does (`+` is a space, a malformed
// percent-escape is kept literally, and nothing is ever dropped -- unlike
// url.ParseQuery, which discards pairs it cannot decode and refuses `;`).
// raw must not carry the leading "?".
func SearchParam(raw, key string) (string, bool) {
	for _, pair := range strings.Split(raw, "&") {
		if pair == "" {
			continue
		}
		name, value, _ := strings.Cut(pair, "=")
		if formUnescape(name) == key {
			return formUnescape(value), true
		}
	}
	return "", false
}
