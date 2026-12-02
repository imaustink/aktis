package googleauth

import (
	"context"
	"crypto"
	"crypto/rand"
	"crypto/rsa"
	"crypto/sha256"
	"crypto/x509"
	"encoding/base64"
	"encoding/json"
	"encoding/pem"
	"io"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

var (
	keyOnce sync.Once
	rsaKey  *rsa.PrivateKey
	keyPEM  string
)

func testKey(t *testing.T) (*rsa.PrivateKey, string) {
	t.Helper()
	keyOnce.Do(func() {
		k, err := rsa.GenerateKey(rand.Reader, 2048)
		require.NoError(t, err)
		der, err := x509.MarshalPKCS8PrivateKey(k)
		require.NoError(t, err)
		rsaKey, keyPEM = k, string(pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: der}))
	})
	return rsaKey, keyPEM
}

func saKey(t *testing.T, overrides map[string]any) string {
	_, pemText := testKey(t)
	fields := map[string]any{
		"type":         "service_account",
		"client_email": "kb-sync@proj.iam.gserviceaccount.com",
		"private_key":  pemText,
		"token_uri":    "https://oauth2.googleapis.com/token",
	}
	for k, v := range overrides {
		fields[k] = v
	}
	b, _ := json.Marshal(fields)
	return string(b)
}

// tokenEndpoint records the forms it was sent and answers a fixed token.
type tokenEndpoint struct {
	mu        sync.Mutex
	forms     []url.Values
	status    int
	body      string
	calls     int
	lastURL   string
	lastCType string
}

func (e *tokenEndpoint) Do(req *http.Request) (*http.Response, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	raw, _ := io.ReadAll(req.Body)
	form, _ := url.ParseQuery(string(raw))
	e.forms = append(e.forms, form)
	e.calls++
	e.lastURL, e.lastCType = req.URL.String(), req.Header.Get("content-type")
	status := e.status
	if status == 0 {
		status = 200
	}
	return &http.Response{StatusCode: status, Body: io.NopCloser(strings.NewReader(e.body)), Header: http.Header{}}, nil
}

func endpoint(token string, expiresIn int) *tokenEndpoint {
	b, _ := json.Marshal(map[string]any{"access_token": token, "expires_in": expiresIn})
	return &tokenEndpoint{body: string(b)}
}

func TestParseServiceAccountKey(t *testing.T) {
	t.Run("recognizes a service-account key", func(t *testing.T) {
		key := ParseServiceAccountKey(saKey(t, nil))
		require.NotNil(t, key)
		assert.Equal(t, "kb-sync@proj.iam.gserviceaccount.com", key.ClientEmail)
	})

	t.Run("returns nil for a raw access token or non-key JSON", func(t *testing.T) {
		assert.Nil(t, ParseServiceAccountKey("ya29.a0Af..."))
		assert.Nil(t, ParseServiceAccountKey("email@x.com:api-token"))
		assert.Nil(t, ParseServiceAccountKey(`{"type":"authorized_user"}`))
		assert.Nil(t, ParseServiceAccountKey(`{"type":"service_account","client_email":"x"}`))
	})
}

func TestBearer(t *testing.T) {
	ctx := context.Background()

	t.Run("passes a raw access token through unchanged, with no token call", func(t *testing.T) {
		e := endpoint("ya29.minted", 3600)
		got, err := (&ServiceCredential{HTTP: e}).Bearer(ctx, "ya29.raw")
		require.NoError(t, err)
		assert.Equal(t, "ya29.raw", got)
		assert.Zero(t, e.calls)
	})

	t.Run("refuses an empty credential", func(t *testing.T) {
		_, err := (&ServiceCredential{}).Bearer(ctx, "")
		assert.ErrorContains(t, err, "no credential")
	})

	t.Run("mints an access token from a key, with a correctly signed JWT assertion", func(t *testing.T) {
		e := endpoint("ya29.minted", 3600)
		creds := &ServiceCredential{HTTP: e, Now: func() time.Time { return time.UnixMilli(1_000_000) }}
		got, err := creds.Bearer(ctx, saKey(t, nil))
		require.NoError(t, err)
		assert.Equal(t, "ya29.minted", got)
		assert.Equal(t, "https://oauth2.googleapis.com/token", e.lastURL)
		assert.Equal(t, "application/x-www-form-urlencoded", e.lastCType)

		form := e.forms[0]
		assert.Equal(t, "urn:ietf:params:oauth:grant-type:jwt-bearer", form.Get("grant_type"))
		parts := strings.Split(form.Get("assertion"), ".")
		require.Len(t, parts, 3)
		// The signature must verify against the key's PUBLIC half.
		priv, _ := testKey(t)
		sig, err := base64.RawURLEncoding.DecodeString(parts[2])
		require.NoError(t, err)
		digest := sha256.Sum256([]byte(parts[0] + "." + parts[1]))
		require.NoError(t, rsa.VerifyPKCS1v15(&priv.PublicKey, crypto.SHA256, digest[:], sig))

		payload, err := base64.RawURLEncoding.DecodeString(parts[1])
		require.NoError(t, err)
		var claims map[string]any
		require.NoError(t, json.Unmarshal(payload, &claims))
		assert.Equal(t, "kb-sync@proj.iam.gserviceaccount.com", claims["iss"])
		assert.Equal(t, "https://www.googleapis.com/auth/drive.readonly", claims["scope"])
		assert.Equal(t, "https://oauth2.googleapis.com/token", claims["aud"])
		assert.EqualValues(t, 1000, claims["iat"])
		assert.EqualValues(t, 4600, claims["exp"])
	})

	t.Run("caches a minted token and re-mints only after it nears expiry", func(t *testing.T) {
		now := time.UnixMilli(1_000_000)
		e := endpoint("ya29.first", 3600)
		creds := &ServiceCredential{HTTP: e, Now: func() time.Time { return now }}

		_, err := creds.Bearer(ctx, saKey(t, nil))
		require.NoError(t, err)
		_, err = creds.Bearer(ctx, saKey(t, nil))
		require.NoError(t, err)
		// Second call inside the token's lifetime reuses the cache.
		assert.Equal(t, 1, e.calls)

		// Past expiry (minus skew): a fresh mint.
		now = now.Add(time.Hour)
		_, err = creds.Bearer(ctx, saKey(t, nil))
		require.NoError(t, err)
		assert.Equal(t, 2, e.calls)
	})

	t.Run("does not serve a rotated key from the old key's cache", func(t *testing.T) {
		e := endpoint("ya29.x", 3600)
		creds := &ServiceCredential{HTTP: e}
		_, _ = creds.Bearer(ctx, saKey(t, nil))
		_, _ = creds.Bearer(ctx, saKey(t, map[string]any{"client_email": "rotated@proj.iam.gserviceaccount.com"}))
		assert.Equal(t, 2, e.calls)
	})

	t.Run("surfaces a token-endpoint failure instead of silently using nothing", func(t *testing.T) {
		e := &tokenEndpoint{status: 400, body: "invalid_grant"}
		_, err := (&ServiceCredential{HTTP: e}).Bearer(ctx, saKey(t, nil))
		assert.ErrorContains(t, err, "token exchange failed: 400 invalid_grant")
	})

	t.Run("refuses a token response with no access_token", func(t *testing.T) {
		e := &tokenEndpoint{body: `{}`}
		_, err := (&ServiceCredential{HTTP: e}).Bearer(ctx, saKey(t, nil))
		assert.ErrorContains(t, err, "no access_token")
	})

	t.Run("accepts a PKCS#1 key as well as PKCS#8", func(t *testing.T) {
		priv, _ := testKey(t)
		pkcs1 := string(pem.EncodeToMemory(&pem.Block{Type: "RSA PRIVATE KEY", Bytes: x509.MarshalPKCS1PrivateKey(priv)}))
		got, err := (&ServiceCredential{HTTP: endpoint("ya29.p1", 3600)}).Bearer(ctx, saKey(t, map[string]any{"private_key": pkcs1}))
		require.NoError(t, err)
		assert.Equal(t, "ya29.p1", got)
	})
}
