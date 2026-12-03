package webhooks

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"net/http"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
)

const secret = "shh"

var body = []byte(`{"hello":"world"}`)

func sign(key string, data []byte) string {
	mac := hmac.New(sha256.New, []byte(key))
	mac.Write(data)
	return hex.EncodeToString(mac.Sum(nil))
}

func hdr(kv ...string) http.Header {
	h := http.Header{}
	for i := 0; i < len(kv); i += 2 {
		h.Add(kv[i], kv[i+1])
	}
	return h
}

var epoch = time.Unix(0, 0)

func TestVerifyHMACSHA256(t *testing.T) {
	verify := WebhookVerify{Scheme: SchemeHMACSHA256, Header: "X-Hub-Signature-256", Prefix: "sha256=", SecretRef: SecretKeySelector{Name: "s", Key: "k"}}
	good := "sha256=" + sign(secret, body)

	t.Run("accepts the right signature (header lookup is case-insensitive, hex case-insensitive)", func(t *testing.T) {
		assert.Equal(t, VerifyResult{OK: true}, VerifyRequest(verify, secret, hdr("x-hub-signature-256", good), body, epoch))
		assert.True(t, VerifyRequest(verify, secret, hdr("X-HUB-SIGNATURE-256", "sha256="+strings.ToUpper(sign(secret, body))), body, epoch).OK)
	})

	t.Run("rejects a wrong, missing, unprefixed, truncated or malformed signature", func(t *testing.T) {
		for _, h := range []http.Header{
			hdr("x-hub-signature-256", "sha256="+sign(secret, []byte("other"))),
			hdr(),
			hdr("x-hub-signature-256", sign(secret, body)),
			hdr("x-hub-signature-256", "sha256="+sign(secret, body)[:40]),
			hdr("x-hub-signature-256", "sha256="+sign(secret, body)[:62]+"zz"),
			hdr("x-hub-signature-256", good+"00"),
		} {
			r := VerifyRequest(verify, secret, h, body, epoch)
			assert.False(t, r.OK, h)
			assert.NotContains(t, r.Reason, secret)
		}
	})

	t.Run("rejects a body that does not match the signature", func(t *testing.T) {
		r := VerifyRequest(verify, secret, hdr("x-hub-signature-256", good), []byte(`{"hello":"w0rld"}`), epoch)
		assert.Equal(t, VerifyResult{Reason: "x-hub-signature-256 mismatch"}, r)
	})

	t.Run("treats a header sent twice as absent (fail closed)", func(t *testing.T) {
		r := VerifyRequest(verify, secret, hdr("x-hub-signature-256", good, "x-hub-signature-256", good), body, epoch)
		assert.Equal(t, VerifyResult{Reason: "missing x-hub-signature-256"}, r)
	})

	t.Run("fails closed on a missing or empty secret, even for a signature made with the empty key", func(t *testing.T) {
		r := VerifyRequest(verify, "", hdr("x-hub-signature-256", "sha256="+sign("", body)), body, epoch)
		assert.Equal(t, VerifyResult{Reason: "verification secret unavailable"}, r)
	})

	t.Run("fails closed without a configured header", func(t *testing.T) {
		v := verify
		v.Header = ""
		assert.Equal(t, VerifyResult{Reason: "hmacSha256 source has no signature header configured"}, VerifyRequest(v, secret, hdr("x-hub-signature-256", good), body, epoch))
	})

	t.Run("works with no prefix", func(t *testing.T) {
		v := WebhookVerify{Scheme: SchemeHMACSHA256, Header: "X-Signature"}
		assert.True(t, VerifyRequest(v, secret, hdr("x-signature", sign(secret, body)), body, epoch).OK)
		assert.Equal(t, "x-signature", VerifyHeaderName(v))
	})
}

func TestVerifySlackV0(t *testing.T) {
	verify := WebhookVerify{Scheme: SchemeSlackV0, SecretRef: SecretKeySelector{Name: "s", Key: "k"}}
	now := time.Date(2026, 10, 13, 12, 0, 0, 0, time.UTC)
	ts := strconv.FormatInt(now.Unix(), 10)
	sig := func(t string) string { return "v0=" + sign(secret, append([]byte("v0:"+t+":"), body...)) }
	req := func(s, t string) http.Header { return hdr("x-slack-signature", s, "x-slack-request-timestamp", t) }
	shifted := func(d int64) string { return strconv.FormatInt(now.Unix()+d, 10) }

	t.Run("accepts a fresh, correctly signed request", func(t *testing.T) {
		assert.Equal(t, VerifyResult{OK: true}, VerifyRequest(verify, secret, req(sig(ts), ts), body, now))
	})

	t.Run("rejects a stale timestamp even when the signature over it is valid (replay)", func(t *testing.T) {
		stale := shifted(-301)
		assert.False(t, VerifyRequest(verify, secret, req(sig(stale), stale), body, now).OK)
		edge := shifted(-300)
		assert.True(t, VerifyRequest(verify, secret, req(sig(edge), edge), body, now).OK)
		future := shifted(301)
		assert.False(t, VerifyRequest(verify, secret, req(sig(future), future), body, now).OK)
	})

	t.Run("rejects a signature whose timestamp was swapped", func(t *testing.T) {
		assert.False(t, VerifyRequest(verify, secret, req(sig(ts), shifted(-5)), body, now).OK)
	})

	t.Run("rejects a missing or malformed timestamp, a missing or non-v0 signature", func(t *testing.T) {
		for _, h := range []http.Header{
			hdr("x-slack-signature", sig(ts)),
			req(sig(ts), "12.5"),
			req(sig(ts), "-"+ts),
			req(sig(ts), "1234567890123"),
			hdr("x-slack-request-timestamp", ts),
			req("v1="+sign(secret, body), ts),
		} {
			assert.False(t, VerifyRequest(verify, secret, h, body, now).OK, h)
		}
	})

	t.Run("drops x-slack-signature from the envelope by default", func(t *testing.T) {
		assert.Equal(t, "x-slack-signature", VerifyHeaderName(verify))
	})
}

func TestVerifyBearer(t *testing.T) {
	t.Run("default authorization header expects 'Bearer <secret>'", func(t *testing.T) {
		verify := WebhookVerify{Scheme: SchemeBearer, SecretRef: SecretKeySelector{Name: "s", Key: "k"}}
		assert.True(t, VerifyRequest(verify, secret, hdr("authorization", "Bearer "+secret), body, epoch).OK)
		assert.False(t, VerifyRequest(verify, secret, hdr("authorization", secret), body, epoch).OK)
		r := VerifyRequest(verify, secret, hdr("authorization", "Bearer nope"), body, epoch)
		assert.Equal(t, VerifyResult{Reason: "authorization mismatch"}, r)
		assert.Equal(t, "authorization", VerifyHeaderName(verify))
	})

	t.Run("a custom header carries the raw secret", func(t *testing.T) {
		verify := WebhookVerify{Scheme: SchemeBearer, Header: "X-Gitlab-Token", SecretRef: SecretKeySelector{Name: "s", Key: "k"}}
		assert.True(t, VerifyRequest(verify, secret, hdr("x-gitlab-token", secret), body, epoch).OK)
		assert.False(t, VerifyRequest(verify, secret, hdr("x-gitlab-token", "Bearer "+secret), body, epoch).OK)
		assert.Equal(t, "x-gitlab-token", VerifyHeaderName(verify))
	})
}

func TestUnsupportedScheme(t *testing.T) {
	r := VerifyRequest(WebhookVerify{Scheme: "none"}, secret, hdr(), body, epoch)
	assert.Equal(t, VerifyResult{Reason: `unsupported verify scheme "none"`}, r)
}

func TestConstantTimeEquals(t *testing.T) {
	assert.True(t, ConstantTimeEquals("abc", "abc"))
	assert.False(t, ConstantTimeEquals("abc", "abd"))
	assert.False(t, ConstantTimeEquals("abc", "abcd"))
	assert.True(t, ConstantTimeEquals("", ""))
}

func TestWebhookVerifyJSON(t *testing.T) {
	var v WebhookVerify
	assert.NoError(t, json.Unmarshal([]byte(`{"scheme":"hmacSha256","header":"X-Hub-Signature-256","prefix":"sha256=","secretRef":{"name":"s","key":"k"}}`), &v))
	assert.Equal(t, WebhookVerify{Scheme: SchemeHMACSHA256, Header: "X-Hub-Signature-256", Prefix: "sha256=", SecretRef: SecretKeySelector{Name: "s", Key: "k"}}, v)
}

func TestSlackURLVerificationChallenge(t *testing.T) {
	decode := func(s string) any {
		var v any
		_ = json.Unmarshal([]byte(s), &v)
		return v
	}
	c, ok := SlackURLVerificationChallenge(decode(`{"type":"url_verification","challenge":"abc"}`))
	assert.True(t, ok)
	assert.Equal(t, "abc", c)
	for _, s := range []string{`{"type":"event_callback","challenge":"abc"}`, `{"text":"x"}`, `{"type":"url_verification","challenge":5}`, `[1]`, `null`} {
		_, ok := SlackURLVerificationChallenge(decode(s))
		assert.False(t, ok, s)
	}
}
