package githubapp

import (
	"encoding/base64"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
)

func TestSignVerifyState(t *testing.T) {
	const secret = "super-secret"
	payload := OAuthStatePayload{Provider: "github", Subject: "user-123"}

	t.Run("round-trips the original payload", func(t *testing.T) {
		got, ok := VerifyState(SignState(payload, secret, fixedNow), secret, 600, fixedNow)
		assert.True(t, ok)
		assert.Equal(t, payload, got)
	})

	// Vectors computed with the TS algorithm (node: base64url(JSON.stringify(
	// {provider, subject, iat})) + "." + base64url(HMAC-SHA256)), so a state
	// issued by either implementation verifies in the other mid-rollout.
	t.Run("is byte-compatible with the TS implementation", func(t *testing.T) {
		assert.Equal(t,
			"eyJwcm92aWRlciI6ImdpdGh1YiIsInN1YmplY3QiOiJ1c2VyLTEyMyIsImlhdCI6MTcwMDAwMDAwMH0.LwtfWHx_1r038zXs_qqyUiTD7agZvqH6Vo_q7Tf_Oeo",
			SignState(payload, secret, fixedNow))
		// JSON.stringify leaves <, >, & and U+2028 alone where encoding/json
		// would escape them; the HMAC covers those exact bytes.
		tricky := OAuthStatePayload{Provider: "github", Subject: "a<b>&c \"\\\n\u0001é😀"}
		const trickyVector = "eyJwcm92aWRlciI6ImdpdGh1YiIsInN1YmplY3QiOiJhPGI-JmPigKhcIlxcXG5cdTAwMDHDqfCfmIAiLCJpYXQiOjE3MDAwMDAwMDB9.E2OsE5rA7imxNOcI5UeJtW5tyLp9KZ3n9ikvd4rI1GU"
		assert.Equal(t, trickyVector, SignState(tricky, secret, fixedNow))
		got, ok := VerifyState(trickyVector, secret, 600, fixedNow)
		assert.True(t, ok)
		assert.Equal(t, tricky, got)
	})

	t.Run("rejects a tampered payload segment", func(t *testing.T) {
		sig := strings.Split(SignState(payload, secret, fixedNow), ".")[1]
		forged := base64.RawURLEncoding.EncodeToString([]byte(`{"provider":"github","subject":"attacker","iat":1700000000}`))
		_, ok := VerifyState(forged+"."+sig, secret, 600, fixedNow)
		assert.False(t, ok)
	})

	t.Run("rejects a tampered signature segment", func(t *testing.T) {
		p := strings.Split(SignState(payload, secret, fixedNow), ".")[0]
		_, ok := VerifyState(p+"."+base64.RawURLEncoding.EncodeToString([]byte("not-the-real-signature")), secret, 600, fixedNow)
		assert.False(t, ok)
	})

	t.Run("rejects an expired token (iat older than maxAgeSeconds), accepts the boundary", func(t *testing.T) {
		tok := SignState(payload, secret, fixedNow)
		_, ok := VerifyState(tok, secret, 600, fixedNow.Add(601*time.Second))
		assert.False(t, ok)
		_, ok = VerifyState(tok, secret, 600, fixedNow.Add(600*time.Second))
		assert.True(t, ok)
	})

	t.Run("rejects an implausibly future iat beyond the clock-skew allowance", func(t *testing.T) {
		_, ok := VerifyState(SignState(payload, secret, fixedNow.Add(61*time.Second)), secret, 600, fixedNow)
		assert.False(t, ok)
		_, ok = VerifyState(SignState(payload, secret, fixedNow.Add(60*time.Second)), secret, 600, fixedNow)
		assert.True(t, ok)
	})

	t.Run("rejects malformed tokens", func(t *testing.T) {
		valid := SignState(payload, secret, fixedNow)
		for _, tok := range []string{
			"not-a-valid-token",
			"not!!base64.also!!not",
			"",
			".",
			valid + ".extra",
			"." + strings.Split(valid, ".")[1],
			strings.Split(valid, ".")[0] + ".",
			valid + "=",
		} {
			_, ok := VerifyState(tok, secret, 600, fixedNow)
			assert.False(t, ok, tok)
		}
	})

	t.Run("rejects a token verified with the wrong secret", func(t *testing.T) {
		_, ok := VerifyState(SignState(payload, secret, fixedNow), "wrong-secret", 600, fixedNow)
		assert.False(t, ok)
	})

	// Correctly signed but semantically invalid payloads still fail closed.
	t.Run("rejects a validly signed payload with missing or mistyped fields", func(t *testing.T) {
		for _, js := range []string{
			`{"provider":"github","subject":"u"}`,
			`{"provider":"github","subject":null,"iat":1700000000}`,
			`{"provider":"github","subject":5,"iat":1700000000}`,
			`{"provider":"github","subject":"u","iat":"1700000000"}`,
			`{"Provider":"github","Subject":"u","Iat":1700000000}`,
			`["github","u",1700000000]`,
			`null`,
			`not json`,
		} {
			p := base64.RawURLEncoding.EncodeToString([]byte(js))
			tok := p + "." + base64.RawURLEncoding.EncodeToString(stateSignature(p, secret))
			_, ok := VerifyState(tok, secret, 600, fixedNow)
			assert.False(t, ok, js)
		}
	})
}
