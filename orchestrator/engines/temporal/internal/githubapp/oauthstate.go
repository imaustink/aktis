package githubapp

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/json"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"
)

// OAuthStatePayload is what a signed OAuth `state` parameter carries.
type OAuthStatePayload struct {
	Provider string
	Subject  string
}

// stateClockSkewSeconds allows a slightly future-dated iat, mirroring the
// tolerance SignAppJWT applies to GitHub App JWTs.
const stateClockSkewSeconds = 60

func stateSignature(payloadB64, secret string) []byte {
	mac := hmac.New(sha256.New, []byte(secret))
	mac.Write([]byte(payloadB64))
	return mac.Sum(nil)
}

// SignState signs a CSRF `state` payload for the OAuth authorization-code
// flow: a minimal HMAC-SHA256-signed token (not a JWT; no alg/typ header
// machinery is needed since signer and verifier are this same package).
//
// The token is byte-compatible with the TS implementation:
// base64url(JSON.stringify({provider, subject, iat})) + "." +
// base64url(HMAC-SHA256(secret, payloadB64)), so states issued by either
// verify in the other during a rollout.
func SignState(payload OAuthStatePayload, secret string, now time.Time) string {
	var js strings.Builder
	js.WriteString(`{"provider":`)
	writeJSString(&js, payload.Provider)
	js.WriteString(`,"subject":`)
	writeJSString(&js, payload.Subject)
	js.WriteString(`,"iat":`)
	js.WriteString(strconv.FormatInt(now.Unix(), 10))
	js.WriteString("}")
	payloadB64 := b64url.EncodeToString([]byte(js.String()))
	return payloadB64 + "." + b64url.EncodeToString(stateSignature(payloadB64, secret))
}

// writeJSString writes s as JavaScript's JSON.stringify does. That differs
// from encoding/json, which also escapes <, >, &, U+2028 and U+2029; the HMAC
// covers these exact bytes, so they must match. Invalid UTF-8 becomes U+FFFD,
// as it would have on its way into a JS string.
func writeJSString(b *strings.Builder, s string) {
	const hex = "0123456789abcdef"
	b.WriteByte('"')
	for i := 0; i < len(s); {
		r, size := utf8.DecodeRuneInString(s[i:])
		i += size
		switch r {
		case '"':
			b.WriteString(`\"`)
		case '\\':
			b.WriteString(`\\`)
		case '\b':
			b.WriteString(`\b`)
		case '\f':
			b.WriteString(`\f`)
		case '\n':
			b.WriteString(`\n`)
		case '\r':
			b.WriteString(`\r`)
		case '\t':
			b.WriteString(`\t`)
		default:
			if r < 0x20 {
				b.WriteString(`\u00`)
				b.WriteByte(hex[r>>4])
				b.WriteByte(hex[r&15])
			} else {
				b.WriteRune(r)
			}
		}
	}
	b.WriteByte('"')
}

// VerifyState verifies a token produced by SignState. It fails closed: every
// failure mode (malformed shape, invalid base64/JSON, missing or non-string
// fields, tampered payload or signature, expired or implausibly future iat)
// returns ok=false and a zero payload, never an error or partial data, so a
// caller can never mistake a rejected token for a verified one.
//
// The signature is checked in constant time over the raw HMAC bytes BEFORE
// the payload is decoded, so an attacker-controlled payload never reaches the
// JSON parser unless it was signed with the secret.
func VerifyState(token, secret string, maxAgeSeconds int64, now time.Time) (OAuthStatePayload, bool) {
	parts := strings.Split(token, ".")
	if len(parts) != 2 || parts[0] == "" || parts[1] == "" {
		return OAuthStatePayload{}, false
	}
	payloadB64, signatureB64 := parts[0], parts[1]

	// Stricter than Node's lenient base64url decoder (which skips invalid
	// characters): anything that is not canonical unpadded base64url is
	// rejected. SignState never emits anything else.
	provided, err := b64url.DecodeString(signatureB64)
	if err != nil {
		return OAuthStatePayload{}, false
	}
	// hmac.Equal is constant-time; a length mismatch returns false early, and
	// the length (32 bytes) is public.
	if !hmac.Equal(stateSignature(payloadB64, secret), provided) {
		return OAuthStatePayload{}, false
	}

	raw, err := b64url.DecodeString(payloadB64)
	if err != nil {
		return OAuthStatePayload{}, false
	}
	// A map of raw values, not a struct: encoding/json matches struct fields
	// case-insensitively, JSON.parse property access does not.
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(raw, &fields); err != nil || fields == nil {
		return OAuthStatePayload{}, false
	}
	var provider, subject string
	var iat float64
	if json.Unmarshal(fields["provider"], &provider) != nil || !isJSONString(fields["provider"]) ||
		json.Unmarshal(fields["subject"], &subject) != nil || !isJSONString(fields["subject"]) ||
		json.Unmarshal(fields["iat"], &iat) != nil || !isJSONNumber(fields["iat"]) {
		return OAuthStatePayload{}, false
	}

	nowSeconds := float64(now.Unix())
	if iat > nowSeconds+stateClockSkewSeconds {
		return OAuthStatePayload{}, false
	}
	if nowSeconds-iat > float64(maxAgeSeconds) {
		return OAuthStatePayload{}, false
	}
	return OAuthStatePayload{Provider: provider, Subject: subject}, true
}

// isJSONString / isJSONNumber reject a JSON null, which json.Unmarshal would
// otherwise accept silently as the zero value.
func isJSONString(raw json.RawMessage) bool { return len(raw) > 0 && raw[0] == '"' }

func isJSONNumber(raw json.RawMessage) bool {
	return len(raw) > 0 && (raw[0] == '-' || (raw[0] >= '0' && raw[0] <= '9'))
}
