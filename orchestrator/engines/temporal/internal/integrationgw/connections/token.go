// Package connections is the Connections page (docs/adr/0046): one place a
// person sees, links, relinks and removes the accounts agents act as.
package connections

import (
	"bytes"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"math"
	"strings"
	"time"
)

// SignToken mints a compact HMAC-signed, expiring JSON token:
// `<payload b64url>.<sig b64url>`.
//
// Used for the Connections page's own browser state (the session cookie and
// the in-flight OIDC login), which is why it is not githubapp.SignState: that
// one is fixed to a {provider, subject} payload for OAuth `state`, and these
// carry other fields.
//
// purpose is folded into the MAC so a token minted for one use (a login
// cookie, say) can never be replayed as another (a session) even though both
// are signed with the same key.
func SignToken(payload map[string]any, purpose string, key []byte, expiresAt time.Time) string {
	claims := make(map[string]any, len(payload)+1)
	for k, v := range payload {
		claims[k] = v
	}
	claims["exp"] = int64(math.Floor(float64(expiresAt.UnixMilli()) / 1000))
	var b bytes.Buffer
	enc := json.NewEncoder(&b)
	enc.SetEscapeHTML(false)
	_ = enc.Encode(claims) // maps of JSON-safe values cannot fail
	body := base64.RawURLEncoding.EncodeToString(bytes.TrimRight(b.Bytes(), "\n"))
	return body + "." + tokenMAC(body, purpose, key)
}

// VerifyToken verifies a SignToken token. Fails closed: any defect, or
// expiry, is nil.
func VerifyToken(token, purpose string, key []byte, now time.Time) map[string]any {
	parts := strings.Split(token, ".")
	if len(parts) != 2 || parts[0] == "" || parts[1] == "" {
		return nil
	}
	body, sig := parts[0], parts[1]
	expected, _ := base64.RawURLEncoding.DecodeString(tokenMAC(body, purpose, key))
	provided, err := base64.RawURLEncoding.DecodeString(strings.TrimRight(sig, "="))
	if err != nil || !hmac.Equal(expected, provided) {
		return nil
	}
	raw, err := base64.RawURLEncoding.DecodeString(strings.TrimRight(body, "="))
	if err != nil {
		return nil
	}
	var parsed map[string]any
	if err := json.Unmarshal(raw, &parsed); err != nil || parsed == nil {
		return nil
	}
	exp, ok := parsed["exp"].(float64)
	if !ok || exp*1000 <= float64(now.UnixMilli()) {
		return nil
	}
	return parsed
}

// DeriveKey derives a purpose-specific key from an existing secret, so the
// page needs no new Secret key of its own -- one more value for an operator
// to provision is one more way for the deploy to come up half-configured.
func DeriveKey(secret, label string) []byte {
	m := hmac.New(sha256.New, []byte(secret))
	m.Write([]byte("controller-agent/" + label))
	return m.Sum(nil)
}

func tokenMAC(body, purpose string, key []byte) string {
	m := hmac.New(sha256.New, key)
	m.Write([]byte(purpose + "." + body))
	return base64.RawURLEncoding.EncodeToString(m.Sum(nil))
}
