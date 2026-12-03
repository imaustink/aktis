// Package webhooks verifies inbound webhook requests for an EventSource
// (ADR 0048, docs/event-triggers.md §1).
//
// Every scheme runs on the RAW request bytes, before anything parses them: a
// forged body must never reach a JSON parser, a CEL expression or the
// orchestrator. There is deliberately no `none` scheme: a source that cannot
// prove its events came from where it claims fails closed.
//
// Every function returns a verdict instead of an error, and never puts the
// secret or the presented credential into the reason (the reason is logged).
package webhooks

import (
	"crypto/hmac"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net/http"
	"regexp"
	"strconv"
	"strings"
	"time"
)

// WebhookVerifyScheme names a verification scheme.
type WebhookVerifyScheme string

// The supported schemes.
const (
	SchemeHMACSHA256 WebhookVerifyScheme = "hmacSha256"
	SchemeSlackV0    WebhookVerifyScheme = "slackV0"
	SchemeBearer     WebhookVerifyScheme = "bearer"
)

// SecretKeySelector names one key of a Kubernetes Secret.
type SecretKeySelector struct {
	Name string `json:"name"`
	Key  string `json:"key"`
}

// WebhookVerify is an EventSource's webhook.verify block (the Go mirror of
// WebhookVerify in 9eebd6a3:orchestrator/packages/event-triggers/src/types.ts;
// same JSON field names).
type WebhookVerify struct {
	Scheme WebhookVerifyScheme `json:"scheme"`
	// Header carries the credential. Required for hmacSha256; defaults to
	// x-slack-signature for slackV0 and authorization for bearer.
	Header string `json:"header,omitempty"`
	// Prefix precedes the hex digest in an hmacSha256 header (e.g. "sha256=").
	Prefix    string            `json:"prefix,omitempty"`
	SecretRef SecretKeySelector `json:"secretRef"`
}

// VerifyResult is a verification verdict. Reason (set when !OK) is safe to
// log: it never contains the secret or the presented credential.
type VerifyResult struct {
	OK     bool
	Reason string
}

func fail(format string, args ...any) VerifyResult {
	return VerifyResult{Reason: fmt.Sprintf(format, args...)}
}

// SlackMaxSkewSeconds is the replay window: Slack rejects requests older than
// this, and so do we.
const SlackMaxSkewSeconds = 300

const (
	slackSignatureHeader = "x-slack-signature"
	slackTimestampHeader = "x-slack-request-timestamp"
	defaultBearerHeader  = "authorization"
)

var (
	hexSHA256      = regexp.MustCompile(`^[0-9a-fA-F]{64}$`)
	slackTimestamp = regexp.MustCompile(`^[0-9]{1,12}$`)
)

// VerifyHeaderName is the (lowercased) header carrying the credential for
// verify. Callers remove it from the envelope's headers (on top of
// authorization/cookie, which are always dropped) so a signature or shared
// secret is never handed to CEL, the orchestrator, or an agent's prompt.
func VerifyHeaderName(verify WebhookVerify) string {
	switch verify.Scheme {
	case SchemeSlackV0:
		if verify.Header == "" {
			return slackSignatureHeader
		}
	case SchemeBearer:
		if verify.Header == "" {
			return defaultBearerHeader
		}
	}
	return strings.ToLower(verify.Header)
}

// singleHeader returns one header value. A header sent more than once is
// ambiguous about which copy is the credential, so it is treated as absent
// (fail closed) rather than guessed.
func singleHeader(headers http.Header, name string) string {
	if name == "" {
		return ""
	}
	values := headers.Values(name)
	if len(values) != 1 {
		return ""
	}
	return values[0]
}

// hmacHexMatches computes HMAC-SHA256 of data and compares it with
// providedHex in constant time over the raw digest bytes. The hex is
// shape-checked first so a malformed value can't decode into something
// shorter; the length is public (always 32 bytes), so rejecting a wrong
// length early leaks nothing.
func hmacHexMatches(secret string, data []byte, providedHex string) bool {
	if !hexSHA256.MatchString(providedHex) {
		return false
	}
	provided, err := hex.DecodeString(providedHex)
	if err != nil {
		return false
	}
	mac := hmac.New(sha256.New, []byte(secret))
	mac.Write(data)
	return hmac.Equal(mac.Sum(nil), provided)
}

// ConstantTimeEquals compares secrets of unknown length in constant time:
// both sides are hashed to a fixed 32 bytes first, so neither the
// comparison's duration nor an early length mismatch reveals how long (or how
// much of) the secret is.
func ConstantTimeEquals(a, b string) bool {
	ha := sha256.Sum256([]byte(a))
	hb := sha256.Sum256([]byte(b))
	return subtle.ConstantTimeCompare(ha[:], hb[:]) == 1
}

// VerifyRequest verifies one request against its source's verify block.
// secret is the resolved verify.secretRef value; an empty secret (the Secret
// or key is missing or unreadable) FAILS verification: an HMAC keyed with ""
// is forgeable by anyone, and a missing secret is a misconfiguration to
// surface as 401s, not to paper over.
func VerifyRequest(verify WebhookVerify, secret string, headers http.Header, rawBody []byte, now time.Time) VerifyResult {
	if secret == "" {
		return fail("verification secret unavailable")
	}

	switch verify.Scheme {
	case SchemeHMACSHA256:
		header := VerifyHeaderName(verify)
		if header == "" {
			return fail("hmacSha256 source has no signature header configured")
		}
		provided := singleHeader(headers, header)
		if provided == "" {
			return fail("missing %s", header)
		}
		if !strings.HasPrefix(provided, verify.Prefix) {
			return fail("%s lacks the expected prefix", header)
		}
		if !hmacHexMatches(secret, rawBody, provided[len(verify.Prefix):]) {
			return fail("%s mismatch", header)
		}
		return VerifyResult{OK: true}

	case SchemeSlackV0:
		// https://api.slack.com/authentication/verifying-requests-from-slack:
		// v0=hex(hmac(secret, "v0:" + timestamp + ":" + rawBody)). The
		// timestamp is part of what's signed AND bounded, so a captured
		// request can't be replayed outside the window.
		header := VerifyHeaderName(verify)
		provided := singleHeader(headers, header)
		timestamp := singleHeader(headers, slackTimestampHeader)
		if provided == "" {
			return fail("missing %s", header)
		}
		if !slackTimestamp.MatchString(timestamp) {
			return fail("missing or malformed %s", slackTimestampHeader)
		}
		ts, _ := strconv.ParseInt(timestamp, 10, 64) // at most 12 digits: fits
		skew := now.Unix() - ts
		if skew < 0 {
			skew = -skew
		}
		if skew > SlackMaxSkewSeconds {
			return fail("%s outside the %ds window", slackTimestampHeader, SlackMaxSkewSeconds)
		}
		if !strings.HasPrefix(provided, "v0=") {
			return fail("%s is not a v0 signature", header)
		}
		basestring := append([]byte("v0:"+timestamp+":"), rawBody...)
		if !hmacHexMatches(secret, basestring, provided[3:]) {
			return fail("%s mismatch", header)
		}
		return VerifyResult{OK: true}

	case SchemeBearer:
		// The default authorization header carries "Bearer <secret>"; any
		// other header carries the raw secret (e.g. GitLab's X-Gitlab-Token).
		header := VerifyHeaderName(verify)
		provided := singleHeader(headers, header)
		if provided == "" {
			return fail("missing %s", header)
		}
		expected := secret
		if header == defaultBearerHeader {
			expected = "Bearer " + secret
		}
		if !ConstantTimeEquals(provided, expected) {
			return fail("%s mismatch", header)
		}
		return VerifyResult{OK: true}

	default:
		scheme, _ := json.Marshal(string(verify.Scheme))
		return fail("unsupported verify scheme %s", scheme)
	}
}

// SlackURLVerificationChallenge recognizes Slack's Events API endpoint
// handshake: a signed POST of {"type":"url_verification","challenge":"..."}
// that must be answered with the challenge, synchronously. body is the
// request body as decoded by encoding/json (into an any). It returns the
// challenge when body is one; the caller answers it and relays nothing (it is
// not an event).
func SlackURLVerificationChallenge(body any) (string, bool) {
	m, ok := body.(map[string]any)
	if !ok || m["type"] != "url_verification" {
		return "", false
	}
	challenge, ok := m["challenge"].(string)
	return challenge, ok
}
