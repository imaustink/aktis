package connections

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

var (
	tokenKey = DeriveKey("state-secret", "connections-cookie")
	tokenNow = time.Date(2026, 10, 3, 12, 0, 0, 0, time.UTC)
)

func TestSignedTokenRoundTrips(t *testing.T) {
	tok := SignToken(map[string]any{"email": "a@example.com"}, "session", tokenKey, tokenNow.Add(time.Minute))
	got := VerifyToken(tok, "session", tokenKey, tokenNow)
	require.NotNil(t, got)
	assert.Equal(t, "a@example.com", got["email"])
	assert.Equal(t, float64(tokenNow.Unix()+60), got["exp"])
}

func TestSignedTokenRejectsExpiry(t *testing.T) {
	tok := SignToken(map[string]any{"email": "a@example.com"}, "session", tokenKey, tokenNow.Add(time.Minute))
	assert.Nil(t, VerifyToken(tok, "session", tokenKey, tokenNow.Add(61*time.Second)))
	assert.Nil(t, VerifyToken(tok, "session", tokenKey, tokenNow.Add(60*time.Second)), "exactly at exp is expired")
}

func TestSignedTokenRejectsATamperedPayload(t *testing.T) {
	tok := SignToken(map[string]any{"email": "a@example.com"}, "session", tokenKey, tokenNow.Add(time.Minute))
	sig := strings.Split(tok, ".")[1]
	b, _ := json.Marshal(map[string]any{"email": "victim@example.com", "exp": tokenNow.Unix() + 60})
	forged := base64.RawURLEncoding.EncodeToString(b)
	assert.Nil(t, VerifyToken(forged+"."+sig, "session", tokenKey, tokenNow))
}

// A login cookie must never be accepted as a session, though both share a key.
func TestSignedTokenRejectsAnotherPurpose(t *testing.T) {
	tok := SignToken(map[string]any{"email": "a@example.com", "csrf": "x"}, "login", tokenKey, tokenNow.Add(time.Minute))
	assert.Nil(t, VerifyToken(tok, "session", tokenKey, tokenNow))
}

func TestSignedTokenRejectsAnotherKey(t *testing.T) {
	tok := SignToken(map[string]any{"email": "a@example.com"}, "session", DeriveKey("other", "connections-cookie"), tokenNow.Add(time.Minute))
	assert.Nil(t, VerifyToken(tok, "session", tokenKey, tokenNow))
}

func TestSignedTokenRejectsGarbage(t *testing.T) {
	for _, tok := range []string{"not-a-token", "a.b.c", "", ".", "a.", ".b", "a.!!!"} {
		assert.Nil(t, VerifyToken(tok, "session", tokenKey, tokenNow), tok)
	}
	// A correctly signed body that is not an object with a numeric exp.
	for _, body := range []string{`[1]`, `{"exp":"9999999999"}`, `null`, `{}`} {
		b := base64.RawURLEncoding.EncodeToString([]byte(body))
		assert.Nil(t, VerifyToken(b+"."+tokenMAC(b, "session", tokenKey), "session", tokenKey, tokenNow), body)
	}
}

// The wire format is the TS one, so a token minted by either gateway
// verifies on the other during a rollout.
func TestSignedTokenMatchesTheTSWireFormat(t *testing.T) {
	m := hmac.New(sha256.New, []byte("state-secret"))
	m.Write([]byte("controller-agent/connections-cookie"))
	assert.Equal(t, m.Sum(nil), tokenKey)

	// What the TS signToken({email:"a@example.com"}, "session", KEY, ms) emits.
	body := base64.RawURLEncoding.EncodeToString([]byte(`{"email":"a@example.com","exp":1790000000}`))
	ts := body + "." + tokenMAC(body, "session", tokenKey)
	got := VerifyToken(ts, "session", tokenKey, time.Unix(1789999999, 0))
	require.NotNil(t, got)
	assert.Equal(t, "a@example.com", got["email"])
	// Node's base64url decoder also accepts padding.
	assert.NotNil(t, VerifyToken(body+"."+tokenMAC(body, "session", tokenKey)+"=", "session", tokenKey, time.Unix(1789999999, 0)))
}
