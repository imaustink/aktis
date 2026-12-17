package claudeauth

// Refreshing a stored `login` (Remote Control) credential here, in the
// gateway, rather than leaving it to whatever run happens to pick it up next.
//
// Why this has to exist at all. Anthropic ROTATES the refresh token on every
// refresh. Runs no longer refresh (the egress proxy holds a Remote Control
// run's login, the pod a placeholder copy that never expires, and the proxy
// asks this gateway for a renewed one: docs/adr/0065 §5), so the gateway is
// the only party that spends a stored refresh token. Before that, a run's
// in-pod CLI refreshed it, which gave the stored credential two ways to die:
//
//  1. a refresh the pod failed to report back killed the stored copy (its
//     refresh token had been spent), and two concurrent runs for one subject
//     could each refresh from the same stored token and invalidate the other;
//  2. nothing refreshed it between runs, so a link nobody exercised aged out
//     on its own. The CLI itself knows this failure has a name --
//     `refresh_token_expired` and `refresh_token_expires_in` are both strings
//     in the shipped binary -- so a refresh token is NOT indefinitely valid
//     and an idle link is a link on a timer.
//
// Doing it here fixes both, because the gateway is the one place that holds
// the store and can serialize per subject. It is NOT one process, though: the
// chart allows several replicas, and a rollout overlaps old and new pods. So
// the serialization lives in Temporal, not in memory (docs/adr/0058 §3): every
// refresh of a subject runs as that subject's claudeCredentialRefresh
// workflow (package runs), whose id is the subject's, and every caller on
// every replica attaches to the one that is running. The pieces:
//
//   - Refresher: the read path. Serves a healthy blob without leaving the
//     process; hands a due one to the workflow (RefreshSerializer).
//   - CredentialRenewer: what the workflow's activity runs -- re-read,
//     re-check, refresh, persist -- and the sweep's listing (Renewer).
//   - package runs: starting/attaching to the workflows.
//
// ONE INVARIANT DOMINATES THIS FILE: the instant Anthropic returns new tokens,
// the old refresh token is dead. From that moment the new blob is the only
// living copy of the credential, so it must be persisted (or, failing that,
// still handed to the caller and complained about loudly) rather than dropped.
// Every error path below is written so that a refresh we did not complete
// leaves the stored credential exactly as it was.

import (
	"bytes"
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"net/http"
	"regexp"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/aktisai/orchestrator/engines/temporal/internal/integrationgw/idlink"
)

// ClaudeTokenURL is Claude Code's OAuth token endpoint. Confirmed present in
// the shipped CLI binary (v2.1.220).
const ClaudeTokenURL = "https://platform.claude.com/v1/oauth/token"

// ClaudeOAuthClientID is Claude Code's public OAuth client id. Taken from the
// authorize URL this gateway itself hands users (the client_id in the link it
// posts), so it is observed rather than assumed.
const ClaudeOAuthClientID = "9d1c250a-e61b-44d9-88ed-5944d1962f5e"

// DefaultRefreshMargin: refresh when the access token expires within this
// long.
const DefaultRefreshMargin = 30 * time.Minute

// DefaultSweepInterval is how often the background sweep runs.
const DefaultSweepInterval = time.Hour

// DefaultSweepMargin is how close to expiry a credential must be for the
// SWEEP to renew it.
//
// Wider than the on-read margin on purpose. The sweep's job is that a link is
// never found dead, so it should act well before anything needs the
// credential; the read path's job is only that the blob it is about to hand
// out is usable.
const DefaultSweepMargin = 4 * time.Hour

// RefreshOutcome is the result of RefreshBlob. Status is one of refreshed,
// not-needed, unrefreshable, rejected, transient.
type RefreshOutcome struct {
	Status RefreshStatus
	// CredentialsJSON is set only on refreshed: the new blob, which is now
	// the ONLY live copy.
	CredentialsJSON string
	// ExpiresAt is set only on refreshed: the new expiry, for logging.
	ExpiresAt string
	Detail    string
}

// orderedObject is a JSON object that keeps its key order (a re-set key
// keeps its first position, as a JS object does), so a rewritten credentials
// file differs from the original only where it was meant to.
type orderedObject struct {
	keys   []string
	values map[string]json.RawMessage
}

func (o *orderedObject) get(k string) (json.RawMessage, bool) {
	v, ok := o.values[k]
	return v, ok
}

func (o *orderedObject) set(k string, v json.RawMessage) {
	if _, ok := o.values[k]; !ok {
		o.keys = append(o.keys, k)
	}
	o.values[k] = v
}

func (o *orderedObject) del(k string) {
	if _, ok := o.values[k]; !ok {
		return
	}
	delete(o.values, k)
	for i, key := range o.keys {
		if key == k {
			o.keys = append(o.keys[:i:i], o.keys[i+1:]...)
			break
		}
	}
}

func (o *orderedObject) clone() *orderedObject {
	c := &orderedObject{keys: append([]string(nil), o.keys...), values: make(map[string]json.RawMessage, len(o.values))}
	for k, v := range o.values {
		c.values[k] = v
	}
	return c
}

func (o *orderedObject) marshal() string {
	var b bytes.Buffer
	b.WriteByte('{')
	for i, k := range o.keys {
		if i > 0 {
			b.WriteByte(',')
		}
		kb, _ := marshalJS(k)
		b.Write(kb)
		b.WriteByte(':')
		var compact bytes.Buffer
		if err := json.Compact(&compact, o.values[k]); err != nil {
			b.Write(o.values[k])
		} else {
			b.Write(compact.Bytes())
		}
	}
	b.WriteByte('}')
	return b.String()
}

// parseObject parses raw as a JSON object. A JSON array also parses, as an
// object with no fields: JSON.parse(...) of one is a non-null "object" to
// the TS readOauth, whose fields then all read as absent.
func parseObject(raw []byte) (*orderedObject, bool) {
	if !json.Valid(raw) {
		return nil, false
	}
	dec := json.NewDecoder(bytes.NewReader(raw))
	tok, err := dec.Token()
	if err != nil {
		return nil, false
	}
	switch tok {
	case json.Delim('['):
		return &orderedObject{values: map[string]json.RawMessage{}}, true
	case json.Delim('{'):
	default:
		return nil, false
	}
	o := &orderedObject{values: map[string]json.RawMessage{}}
	for dec.More() {
		kt, err := dec.Token()
		if err != nil {
			return nil, false
		}
		var v json.RawMessage
		if err := dec.Decode(&v); err != nil {
			return nil, false
		}
		o.set(kt.(string), v)
	}
	return o, true
}

func marshalJS(v any) ([]byte, error) {
	var b bytes.Buffer
	enc := json.NewEncoder(&b)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(v); err != nil {
		return nil, err
	}
	return bytes.TrimRight(b.Bytes(), "\n"), nil
}

type oauthBlob struct {
	root, inner *orderedObject
	nested      bool
}

// readOauth: the credentials file nests everything under claudeAiOauth;
// tolerate a flat blob too.
func readOauth(blob string) (oauthBlob, bool) {
	root, ok := parseObject([]byte(blob))
	if !ok {
		return oauthBlob{}, false
	}
	if raw, present := root.get("claudeAiOauth"); present {
		// Present at all means the write keeps the nesting; a non-object
		// value reads as the flat root, as the TS did.
		if inner, isObj := parseObject(raw); isObj {
			return oauthBlob{root: root, inner: inner, nested: true}, true
		}
		return oauthBlob{root: root, inner: root, nested: true}, true
	}
	return oauthBlob{root: root, inner: root}, true
}

// jsNumber is Number(v) for the JSON value raw, NaN when it has none.
func jsNumber(raw json.RawMessage) float64 {
	var v any
	if json.Unmarshal(raw, &v) != nil {
		return math.NaN()
	}
	switch t := v.(type) {
	case float64:
		return t
	case nil:
		return 0
	case bool:
		if t {
			return 1
		}
		return 0
	case string:
		s := strings.TrimSpace(t)
		if s == "" {
			return 0
		}
		f, err := strconv.ParseFloat(s, 64)
		if err != nil {
			return math.NaN()
		}
		return f
	}
	return math.NaN()
}

type oauthFields struct {
	accessToken  string
	refreshToken string
	expiresAt    float64
	hasExpiry    bool
}

func fieldsOf(inner *orderedObject) oauthFields {
	var f oauthFields
	if raw, ok := inner.get("expiresAt"); ok {
		var v any
		_ = json.Unmarshal(raw, &v)
		var n float64
		switch v.(type) {
		case float64, string:
			n = jsNumber(raw)
		default:
			n = math.NaN()
		}
		if !math.IsNaN(n) && !math.IsInf(n, 0) {
			f.expiresAt, f.hasExpiry = n, true
		}
	}
	if raw, ok := inner.get("refreshToken"); ok {
		var s string
		if json.Unmarshal(raw, &s) == nil && len(raw) > 0 && raw[0] == '"' {
			f.refreshToken = s
		}
	}
	if raw, ok := inner.get("accessToken"); ok {
		var s string
		if json.Unmarshal(raw, &s) == nil && len(raw) > 0 && raw[0] == '"' {
			f.accessToken = s
		}
	}
	return f
}

// HoldsAccessToken reports whether the blob's access token is token, in
// constant time. "" never matches.
func HoldsAccessToken(blob, token string) bool {
	parsed, ok := readOauth(blob)
	if !ok || token == "" {
		return false
	}
	have := fieldsOf(parsed.inner).accessToken
	return have != "" && subtle.ConstantTimeCompare([]byte(have), []byte(token)) == 1
}

// AccessTokenFingerprint is a one-way digest (hex SHA-256) of an access
// token: what a refresh workflow carries in place of the token itself, since
// its input lands in workflow history. "" for "".
func AccessTokenFingerprint(token string) string {
	if token == "" {
		return ""
	}
	sum := sha256.Sum256([]byte(token))
	return hex.EncodeToString(sum[:])
}

// HoldsAccessTokenFingerprint is HoldsAccessToken for a fingerprint
// (AccessTokenFingerprint). "" never matches.
func HoldsAccessTokenFingerprint(blob, fingerprint string) bool {
	parsed, ok := readOauth(blob)
	if !ok || fingerprint == "" {
		return false
	}
	have := fieldsOf(parsed.inner).accessToken
	return have != "" && subtle.ConstantTimeCompare([]byte(AccessTokenFingerprint(have)), []byte(fingerprint)) == 1
}

func isoMillis(ms float64) string {
	return time.UnixMilli(int64(ms)).UTC().Format("2006-01-02T15:04:05.000Z")
}

// CredentialExpiresAt is the blob's access-token expiry as an ISO string, or
// "" when unknown. Never returns token material.
func CredentialExpiresAt(blob string) string {
	parsed, ok := readOauth(blob)
	if !ok {
		return ""
	}
	f := fieldsOf(parsed.inner)
	if !f.hasExpiry {
		return ""
	}
	return isoMillis(f.expiresAt)
}

// NeedsRefresh reports whether the access token is inside margin of expiry
// (or already past it). A blob with no readable expiry is treated as due: an
// unknown expiry is far more likely to be an expired credential than a
// healthy one, and a needless refresh costs one round trip while a skipped
// one costs a re-link. Something that is not a credentials file at all is
// never due.
func NeedsRefresh(blob string, margin time.Duration, now time.Time) bool {
	parsed, ok := readOauth(blob)
	if !ok {
		return false
	}
	f := fieldsOf(parsed.inner)
	if !f.hasExpiry {
		return true
	}
	return f.expiresAt-float64(now.UnixMilli()) <= float64(margin.Milliseconds())
}

// HasExpired reports whether the blob states an expiry that has passed. A
// blob with no expiry has not (unlike NeedsRefresh, which refreshes it).
func HasExpired(blob string, now time.Time) bool {
	parsed, ok := readOauth(blob)
	if !ok {
		return false
	}
	f := fieldsOf(parsed.inner)
	return f.hasExpiry && f.expiresAt <= float64(now.UnixMilli())
}

// IsRefreshable reports whether the blob carries a refresh token at all. A
// blob without one can never be refreshed, so a due one is served as it is
// without asking Temporal to serialize a refresh that cannot happen.
func IsRefreshable(blob string) bool {
	parsed, ok := readOauth(blob)
	return ok && fieldsOf(parsed.inner).refreshToken != ""
}

// mergeRefreshed rebuilds the credentials blob with the new tokens,
// PRESERVING every other field. The file carries things this code has no
// business understanding (subscription type, scopes, account hints);
// dropping them would hand runs a blob subtly unlike the one
// `claude auth login` produces.
func mergeRefreshed(parsed oauthBlob, accessToken, refreshToken string, expiresAt int64, scopes []string) string {
	inner := parsed.inner.clone()
	at, _ := marshalJS(accessToken)
	rt, _ := marshalJS(refreshToken)
	inner.set("accessToken", at)
	inner.set("refreshToken", rt)
	inner.set("expiresAt", json.RawMessage(strconv.FormatInt(expiresAt, 10)))
	if len(scopes) > 0 {
		sc, _ := marshalJS(scopes)
		inner.set("scopes", sc)
	}
	// Keep the nesting the file actually had.
	if parsed.nested {
		root := parsed.root.clone()
		root.set("claudeAiOauth", json.RawMessage(inner.marshal()))
		return root.marshal()
	}
	return inner.marshal()
}

// withoutRefreshToken is blob with refreshToken removed (under claudeAiOauth
// or flat) and every other field kept, for a reader that may use the login
// but must never spend it. A blob that doesn't parse yields "".
func withoutRefreshToken(blob string) string {
	parsed, ok := readOauth(blob)
	if !ok {
		return ""
	}
	inner := parsed.inner.clone()
	inner.del("refreshToken")
	if parsed.nested && parsed.inner != parsed.root {
		root := parsed.root.clone()
		root.set("claudeAiOauth", json.RawMessage(inner.marshal()))
		return root.marshal()
	}
	return inner.marshal()
}

// RefreshDeps are RefreshBlob's injectable dependencies.
type RefreshDeps struct {
	HTTPClient *http.Client
	TokenURL   string // "" means ClaudeTokenURL
	ClientID   string // "" means ClaudeOAuthClientID
	Now        func() time.Time
}

var rejectedBody = regexp.MustCompile(`(?i)invalid_grant|refresh_token_expired`)

// maxRefreshResponseBytes bounds the token endpoint's response.
const maxRefreshResponseBytes = 1 << 20

// truncateUTF8 cuts s to at most n bytes on a rune boundary.
func truncateUTF8(s string, n int) string {
	if len(s) <= n {
		return s
	}
	for n > 0 && !utf8.RuneStart(s[n]) {
		n--
	}
	return s[:n]
}

// RefreshBlob exchanges the blob's refresh token for a new pair.
//
// The request is the standard OAuth refresh grant against the endpoint and
// client id above. Both of those are observed (binary / our own authorize
// URL), but the exact body this service expects is NOT something this repo
// can prove from the outside, so every non-success path is deliberately
// inert: on anything other than a 2xx carrying a parseable token pair, the
// caller keeps using the credential it already had. The only way this can
// make things worse is if the service accepts a refresh and we then lose the
// result -- which is why CredentialRenewer persists before returning and
// shouts if it cannot.
func RefreshBlob(ctx context.Context, blob string, deps RefreshDeps) RefreshOutcome {
	parsed, ok := readOauth(blob)
	if !ok {
		return RefreshOutcome{Status: StatusUnrefreshable, Detail: "not a credentials file"}
	}
	refreshToken := fieldsOf(parsed.inner).refreshToken
	if refreshToken == "" {
		return RefreshOutcome{Status: StatusUnrefreshable, Detail: "blob carries no refreshToken"}
	}
	hc := deps.HTTPClient
	if hc == nil {
		hc = http.DefaultClient
	}
	now := deps.Now
	if now == nil {
		now = time.Now
	}
	tokenURL, clientID := deps.TokenURL, deps.ClientID
	if tokenURL == "" {
		tokenURL = ClaudeTokenURL
	}
	if clientID == "" {
		clientID = ClaudeOAuthClientID
	}
	form := "grant_type=refresh_token&refresh_token=" + idlink.FormEscape(refreshToken) + "&client_id=" + idlink.FormEscape(clientID)
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, tokenURL, strings.NewReader(form))
	if err != nil {
		return RefreshOutcome{Status: StatusTransient, Detail: err.Error()}
	}
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	req.Header.Set("Accept", "application/json")
	res, err := hc.Do(req)
	if err != nil {
		return RefreshOutcome{Status: StatusTransient, Detail: err.Error()}
	}
	defer res.Body.Close()
	raw, readErr := io.ReadAll(io.LimitReader(res.Body, maxRefreshResponseBytes))

	if res.StatusCode < 200 || res.StatusCode > 299 {
		// The body is a nicety here, not a requirement.
		body := truncateUTF8(string(raw), 300)
		// invalid_grant is the service saying the refresh token is spent or
		// expired -- the one case where trying again later cannot help, and
		// the case a human has to resolve by re-linking.
		status := StatusTransient
		if res.StatusCode == http.StatusBadRequest && rejectedBody.MatchString(body) {
			status = StatusRejected
		}
		detail := fmt.Sprintf("HTTP %d", res.StatusCode)
		if body != "" {
			detail += ": " + body
		}
		return RefreshOutcome{Status: status, Detail: detail}
	}
	if readErr != nil {
		return RefreshOutcome{Status: StatusTransient, Detail: "unparseable response: " + readErr.Error()}
	}
	var payload map[string]json.RawMessage
	if err := json.Unmarshal(raw, &payload); err != nil || payload == nil {
		msg := "not a JSON object"
		if err != nil {
			msg = err.Error()
		}
		return RefreshOutcome{Status: StatusTransient, Detail: "unparseable response: " + msg}
	}
	str := func(k string) string {
		var s string
		if v, ok := payload[k]; ok && len(v) > 0 && v[0] == '"' && json.Unmarshal(v, &s) == nil {
			return s
		}
		return ""
	}
	accessToken := str("access_token")
	// A rotating server returns a new refresh token; a non-rotating one omits
	// it and the old one stays valid. Carry the old one forward in that case
	// rather than writing nothing into the file.
	nextRefresh := str("refresh_token")
	if nextRefresh == "" {
		nextRefresh = refreshToken
	}
	expiresIn := math.NaN()
	if v, ok := payload["expires_in"]; ok {
		expiresIn = jsNumber(v)
	}
	if accessToken == "" || math.IsNaN(expiresIn) || math.IsInf(expiresIn, 0) {
		return RefreshOutcome{Status: StatusTransient, Detail: "response carried no usable access_token/expires_in"}
	}
	expiresAt := now().UnixMilli() + int64(math.Floor(expiresIn))*1000
	var scopes []string
	if s := strings.TrimSpace(str("scope")); s != "" {
		scopes = strings.Fields(s)
	}
	return RefreshOutcome{
		Status:          StatusRefreshed,
		CredentialsJSON: mergeRefreshed(parsed, accessToken, nextRefresh, expiresAt, scopes),
		ExpiresAt:       isoMillis(float64(expiresAt)),
	}
}
