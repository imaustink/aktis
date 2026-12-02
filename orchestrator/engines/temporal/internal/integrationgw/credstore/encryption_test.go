package credstore

import (
	"bytes"
	"crypto/rand"
	"encoding/base64"
	"encoding/hex"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func randomKey(t *testing.T) []byte {
	t.Helper()
	k := make([]byte, KeyBytes)
	_, err := rand.Read(k)
	require.NoError(t, err)
	return k
}

func TestParseKey(t *testing.T) {
	key := randomKey(t)

	got, err := ParseKey(base64.StdEncoding.EncodeToString(key))
	require.NoError(t, err)
	assert.Equal(t, key, got)

	got, err = ParseKey(hex.EncodeToString(key))
	require.NoError(t, err)
	assert.Equal(t, key, got)

	_, err = ParseKey("too-short")
	require.ErrorContains(t, err, "32 bytes")
	_, err = ParseKey("")
	require.Error(t, err)
}

// Node's Buffer.from(raw, "base64") is lenient, and a key the TS gateway
// accepted must decode to the same bytes here or every stored credential
// becomes undecryptable.
func TestParseKeyAcceptsWhatNodeAccepted(t *testing.T) {
	key := bytes.Repeat([]byte{7}, KeyBytes)
	for _, raw := range []string{
		"BwcHBwcHBwcHBwcHBwcHBwcHBwcHBwcHBwcHBwcHBwc=",   // padded
		"BwcHBwcHBwcHBwcHBwcHBwcHBwcHBwcHBwcHBwcHBwc",    // unpadded (URL-safe form)
		"BwcHBwcHBwcHBwcH\nBwcHBwcHBwcHBwcHBwcHBwcHBwc=", // a newline from a Secret
		"BwcHBwcHBwcHBwcHBwcHBwcHBwcHBwcHBwcHBwcHBwc= ",  // trailing whitespace
	} {
		got, err := ParseKey(raw)
		require.NoError(t, err, raw)
		assert.Equal(t, key, got, raw)
	}
	// 65 hex chars: Node drops the odd trailing nibble.
	got, err := ParseKey(strings.Repeat("07", 32) + "f")
	require.NoError(t, err)
	assert.Equal(t, key, got)
}

func TestNodeBase64Decode(t *testing.T) {
	// Vectors from node -e 'console.log(Buffer.from(x, "base64"))'.
	assert.Equal(t, []byte{0, 1, 2, 3, 4}, nodeBase64Decode("AAEC AwQ=\n"))
	assert.Equal(t, []byte{0, 1, 2, 3, 4}, nodeBase64Decode("AAEC*AwQ"))
	assert.Equal(t, []byte{0}, nodeBase64Decode("AA=EC"))
	assert.Equal(t, []byte{0xfb, 0xff, 0xbf}, nodeBase64Decode("-_-_"))
}

func TestCheckKey(t *testing.T) {
	require.NoError(t, CheckKey(randomKey(t), "Identity-link"))
	require.EqualError(t, CheckKey(make([]byte, 16), "Identity-link"), "Identity-link encryption key must be exactly 32 bytes")
}

func TestEncryptDecryptRoundTrip(t *testing.T) {
	key := randomKey(t)
	for _, plain := range []string{"", "ghu_secret", "unicode ✓ é", strings.Repeat("x", 10_000)} {
		packed, err := EncryptField(key, plain)
		require.NoError(t, err)
		assert.Len(t, strings.Split(packed, ":"), 3)
		assert.NotContains(t, packed, "ghu_secret")
		got, err := DecryptField(key, packed)
		require.NoError(t, err)
		assert.Equal(t, plain, got)
	}
}

func TestEncryptUsesAFreshIV(t *testing.T) {
	key := randomKey(t)
	a, err := EncryptField(key, "same")
	require.NoError(t, err)
	b, err := EncryptField(key, "same")
	require.NoError(t, err)
	assert.NotEqual(t, a, b)
}

// Produced by the TS field-encryption.ts algorithm (node:crypto, key = 32
// bytes of 0x07, iv = 12 bytes of 0x09) -- proves credentials stored by the
// TypeScript gateway still decrypt.
func TestDecryptsWhatTheTypeScriptGatewayWrote(t *testing.T) {
	key := bytes.Repeat([]byte{7}, KeyBytes)
	got, err := DecryptField(key, "CQkJCQkJCQkJCQkJ:I8ybf5hqP4DrcvwuzcNlhw==:QO3xy82VohPFFuZMiYHGsfRS/2A=")
	require.NoError(t, err)
	assert.Equal(t, "ghu_secret-token ✓", got)
}

func TestDecryptRejectsTamperingAndMalformedInput(t *testing.T) {
	key := randomKey(t)
	packed, err := EncryptField(key, "ghu_secret")
	require.NoError(t, err)
	parts := strings.Split(packed, ":")

	_, err = DecryptField(randomKey(t), packed)
	require.Error(t, err, "wrong key")

	ct, _ := base64.StdEncoding.DecodeString(parts[2])
	ct[0] ^= 1
	_, err = DecryptField(key, parts[0]+":"+parts[1]+":"+base64.StdEncoding.EncodeToString(ct))
	require.Error(t, err, "tampered ciphertext")

	tag, _ := base64.StdEncoding.DecodeString(parts[1])
	_, err = DecryptField(key, parts[0]+":"+base64.StdEncoding.EncodeToString(tag[:4])+":"+parts[2])
	require.ErrorIs(t, err, ErrMalformedField, "truncated auth tag")

	for _, bad := range []string{"", "a:b", "a:b:c:d", ":" + parts[1] + ":" + parts[2]} {
		_, err = DecryptField(key, bad)
		require.Error(t, err, bad)
	}
}
