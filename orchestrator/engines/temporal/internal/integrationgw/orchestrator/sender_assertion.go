package orchestrator

import (
	"bytes"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"time"

	"github.com/aktisai/orchestrator/engines/temporal/internal/rbac"
)

// SenderAssertionHeader carries the gateway's signed claim about WHO
// triggered a webhook turn (docs/adr/0030 §6).
//
// This gateway authenticates to /invoke with its own service token, which
// says "the gateway is calling" and nothing about the human behind it. The
// sender login therefore travels separately -- and signed, because it selects
// the caller's principal and hence which stored credentials the run receives.
// An unsigned field would let anything holding the gateway's token name an
// arbitrary login and be handed that person's credentials.
const SenderAssertionHeader = rbac.SenderAssertionHeader

// SenderClaims is what the gateway vouches for about a webhook sender; the
// verifier's own type, so the two sides cannot drift.
type SenderClaims = rbac.SenderClaims

// senderPayload is the claim set in the TS gateway's exact key order (login,
// accountId, subjectStatus, subject, exp).
//
// Minted here rather than with rbac.MintSenderClaims because that emits
// `subject` before `subjectStatus` and HTML-escapes the JSON; either
// implementation's assertion verifies with the other (the signature covers the
// bytes received), but keeping the TS's bytes exactly means a captured
// assertion, log line or test vector reads the same across the port. Verified
// by rbac.VerifySenderClaims in the tests.
type senderPayload struct {
	Login         string `json:"login"`
	AccountID     string `json:"accountId,omitempty"`
	SubjectStatus string `json:"subjectStatus,omitempty"`
	Subject       string `json:"subject,omitempty"`
	Exp           int64  `json:"exp"`
}

// MintSenderAssertion produces `<payload>.<signature>` for claims, valid for
// ttl (rbac.DefaultAssertionTTL when ttl <= 0).
//
// Deliberately not a JWT: both ends are ours and the only claims are a login,
// optional linkage, and an expiry. A subject is only ever vouched for when it
// is THE one linked subject (SubjectStatus "linked").
func MintSenderAssertion(secret string, claims SenderClaims, ttl time.Duration, now time.Time) string {
	if ttl <= 0 {
		ttl = rbac.DefaultAssertionTTL
	}
	p := senderPayload{
		Login:         claims.Login,
		AccountID:     claims.AccountID,
		SubjectStatus: claims.SubjectStatus,
		Exp:           now.Unix() + int64(ttl/time.Second),
	}
	if claims.SubjectStatus == rbac.SenderSubjectLinked {
		p.Subject = claims.Subject
	}
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false) // JSON.stringify does not escape <, >, &
	if err := enc.Encode(p); err != nil {
		return "" // unreachable: strings and an int
	}
	payloadB64 := base64.RawURLEncoding.EncodeToString(bytes.TrimSuffix(buf.Bytes(), []byte("\n")))
	mac := hmac.New(sha256.New, []byte(secret))
	mac.Write([]byte(payloadB64))
	return payloadB64 + "." + base64.RawURLEncoding.EncodeToString(mac.Sum(nil))
}
