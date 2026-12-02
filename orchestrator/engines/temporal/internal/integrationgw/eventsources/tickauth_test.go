package eventsources

import (
	"context"
	"crypto"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/rsa"
	"encoding/base64"
	"encoding/json"
	"errors"
	"math/big"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/golang-jwt/jwt/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"k8s.io/client-go/rest"
)

const (
	testIssuer = "https://kubernetes.default.svc.cluster.local"
	testSub    = "system:serviceaccount:ns:eventsource-x"
)

var testNow = time.UnixMilli(1_800_000_000_000)

func b64(b []byte) string { return base64.RawURLEncoding.EncodeToString(b) }

func rsaJWK(t *testing.T, kid string) (*rsa.PrivateKey, map[string]any) {
	t.Helper()
	k, err := rsa.GenerateKey(rand.Reader, 2048)
	require.NoError(t, err)
	return k, map[string]any{
		"kty": "RSA", "kid": kid, "alg": "RS256", "use": "sig",
		"n": b64(k.N.Bytes()), "e": b64(big.NewInt(int64(k.E)).Bytes()),
	}
}

func jwks(keys ...map[string]any) json.RawMessage {
	b, _ := json.Marshal(map[string]any{"keys": keys})
	return b
}

type tokenOpts struct {
	kid      string
	method   jwt.SigningMethod
	signWith crypto.Signer
	iss, aud string
	sub      *string
	life     time.Duration
	iat      *time.Time
	noIat    bool
}

func signToken(t *testing.T, key crypto.Signer, o tokenOpts) string {
	t.Helper()
	iat := testNow.Add(-10 * time.Second)
	if o.iat != nil {
		iat = *o.iat
	}
	if o.life == 0 {
		o.life = 600 * time.Second
	}
	claims := jwt.MapClaims{
		"iss": testIssuer, "aud": TickTokenAudience, "sub": testSub,
		"iat": iat.Unix(), "exp": iat.Add(o.life).Unix(),
	}
	if o.iss != "" {
		claims["iss"] = o.iss
	}
	if o.aud != "" {
		claims["aud"] = o.aud
	}
	if o.sub != nil {
		claims["sub"] = *o.sub
	}
	if o.noIat {
		delete(claims, "iat")
	}
	method := o.method
	if method == nil {
		method = jwt.SigningMethodRS256
	}
	tok := jwt.NewWithClaims(method, claims)
	tok.Header["kid"] = "k1"
	if o.kid != "" {
		tok.Header["kid"] = o.kid
	}
	if o.signWith != nil {
		key = o.signWith
	}
	s, err := tok.SignedString(key)
	require.NoError(t, err)
	return s
}

// keySource serves keysets[i] on the i-th call (repeating the last).
func keySource(calls *atomic.Int32, keysets ...json.RawMessage) IssuerKeySource {
	return func(context.Context) (IssuerKeys, error) {
		i := int(calls.Add(1)) - 1
		if i >= len(keysets) {
			i = len(keysets) - 1
		}
		return IssuerKeys{Issuer: testIssuer, JWKS: keysets[i]}, nil
	}
}

func fixedClock(t *time.Time) func() time.Time { return func() time.Time { return *t } }

func TestJWKSAuthenticatorAcceptsAnIssuerSignedTickToken(t *testing.T) {
	key, jwk := rsaJWK(t, "k1")
	now := testNow
	var calls atomic.Int32
	auth := NewJWKSAuthenticator(keySource(&calls, jwks(jwk)), "", fixedClock(&now))
	user, ok := auth.Authenticate(context.Background(), signToken(t, key, tokenOpts{}))
	assert.True(t, ok)
	assert.Equal(t, testSub, user)
}

func TestJWKSAuthenticatorAcceptsES256(t *testing.T) {
	k, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	jwk := map[string]any{
		"kty": "EC", "crv": "P-256", "kid": "e1", "alg": "ES256", "use": "sig",
		"x": b64(k.X.FillBytes(make([]byte, 32))), "y": b64(k.Y.FillBytes(make([]byte, 32))),
	}
	now := testNow
	var calls atomic.Int32
	auth := NewJWKSAuthenticator(keySource(&calls, jwks(jwk)), TickTokenAudience, fixedClock(&now))
	user, ok := auth.Authenticate(context.Background(), signToken(t, k, tokenOpts{kid: "e1", method: jwt.SigningMethodES256}))
	assert.True(t, ok)
	assert.Equal(t, testSub, user)
}

func TestJWKSAuthenticatorRefusesBadTokens(t *testing.T) {
	key, jwk := rsaJWK(t, "k1")
	other, _ := rsaJWK(t, "k2")
	now := testNow
	var calls atomic.Int32
	auth := NewJWKSAuthenticator(keySource(&calls, jwks(jwk)), TickTokenAudience, fixedClock(&now))
	expiredAt := testNow.Add(-700 * time.Second)
	futureIat := testNow.Add(-10 * time.Second)
	empty := ""

	hs, err := jwt.NewWithClaims(jwt.SigningMethodHS256, jwt.MapClaims{
		"iss": testIssuer, "aud": TickTokenAudience, "sub": testSub, "iat": testNow.Unix(), "exp": testNow.Add(time.Minute).Unix(),
	}).SignedString([]byte("k1"))
	require.NoError(t, err)

	cases := map[string]string{
		"a wrong issuer":                  signToken(t, key, tokenOpts{iss: "https://elsewhere"}),
		"a wrong audience":                signToken(t, key, tokenOpts{aud: "https://kubernetes.default.svc"}),
		"an expired token":                signToken(t, key, tokenOpts{iat: &expiredAt}),
		"a foreign signature":             signToken(t, key, tokenOpts{signWith: other}),
		"an over-long lifetime":           signToken(t, key, tokenOpts{life: 86_400 * time.Second, iat: &futureIat}),
		"no iat":                          signToken(t, key, tokenOpts{noIat: true}),
		"an empty subject":                signToken(t, key, tokenOpts{sub: &empty}),
		"an HMAC token (alg confusion)":   hs,
		"not a JWT":                       "not-a-jwt",
		"an empty string":                 "",
		"a token for a key we never held": signToken(t, other, tokenOpts{kid: "k9"}),
	}
	for name, tok := range cases {
		t.Run(name, func(t *testing.T) {
			_, ok := auth.Authenticate(context.Background(), tok)
			assert.False(t, ok)
		})
	}

	// A lifetime of exactly the maximum is fine.
	_, ok := auth.Authenticate(context.Background(), signToken(t, key, tokenOpts{life: TickTokenMaxLifetime}))
	assert.True(t, ok)
}

func TestJWKSAuthenticatorFailsClosedWithoutKeys(t *testing.T) {
	key, _ := rsaJWK(t, "k1")
	now := testNow
	failing := func(context.Context) (IssuerKeys, error) { return IssuerKeys{}, errors.New("forbidden") }
	auth := NewJWKSAuthenticator(failing, "", fixedClock(&now))
	_, ok := auth.Authenticate(context.Background(), signToken(t, key, tokenOpts{}))
	assert.False(t, ok)

	garbage := func(context.Context) (IssuerKeys, error) {
		return IssuerKeys{Issuer: testIssuer, JWKS: json.RawMessage(`{"keys":"nope"}`)}, nil
	}
	auth = NewJWKSAuthenticator(garbage, "", fixedClock(&now))
	_, ok = auth.Authenticate(context.Background(), signToken(t, key, tokenOpts{}))
	assert.False(t, ok)
}

func TestJWKSAuthenticatorRefetchesOnceForAnUnknownKeyRateLimited(t *testing.T) {
	key, jwk := rsaJWK(t, "k1")
	other, otherJWK := rsaJWK(t, "k2")
	now := testNow
	var calls atomic.Int32
	auth := NewJWKSAuthenticator(keySource(&calls, jwks(jwk), jwks(jwk, otherJWK)), "", fixedClock(&now))
	ctx := context.Background()

	user, ok := auth.Authenticate(ctx, signToken(t, key, tokenOpts{}))
	assert.True(t, ok)
	assert.Equal(t, testSub, user)
	assert.EqualValues(t, 1, calls.Load())

	// Rotated within the rate limit: not refetched yet, so refused.
	_, ok = auth.Authenticate(ctx, signToken(t, other, tokenOpts{kid: "k2"}))
	assert.False(t, ok)
	assert.EqualValues(t, 1, calls.Load())

	now = now.Add(31 * time.Second)
	iat := now.Add(-10 * time.Second)
	user, ok = auth.Authenticate(ctx, signToken(t, other, tokenOpts{kid: "k2", iat: &iat}))
	assert.True(t, ok)
	assert.Equal(t, testSub, user)
	assert.EqualValues(t, 2, calls.Load())

	// A known key never triggers a fetch, and junk tokens stay rate limited.
	for range 5 {
		auth.Authenticate(ctx, signToken(t, other, tokenOpts{kid: "k7"}))
	}
	assert.EqualValues(t, 2, calls.Load())
}

func TestJWKSAuthenticatorKeepsOldKeysWhenARefetchFails(t *testing.T) {
	key, jwk := rsaJWK(t, "k1")
	now := testNow
	var calls atomic.Int32
	src := func(context.Context) (IssuerKeys, error) {
		if calls.Add(1) == 1 {
			return IssuerKeys{Issuer: testIssuer, JWKS: jwks(jwk)}, nil
		}
		return IssuerKeys{}, errors.New("apiserver down")
	}
	auth := NewJWKSAuthenticator(src, "", fixedClock(&now))
	_, ok := auth.Authenticate(context.Background(), signToken(t, key, tokenOpts{}))
	require.True(t, ok)

	now = now.Add(time.Minute)
	auth.Authenticate(context.Background(), signToken(t, key, tokenOpts{kid: "k9"})) // forces a (failing) refetch
	iat := now.Add(-time.Second)
	_, ok = auth.Authenticate(context.Background(), signToken(t, key, tokenOpts{iat: &iat}))
	assert.True(t, ok)
	assert.EqualValues(t, 2, calls.Load())
}

func TestTickUsername(t *testing.T) {
	assert.Equal(t, "system:serviceaccount:agents:eventsource-nightly", TickUsername("agents", "nightly"))
	assert.Equal(t, "eventsource-nightly", TickServiceAccountName("nightly"))
}

func TestKubeIssuerKeySource(t *testing.T) {
	_, jwk := rsaJWK(t, "k1")
	discovery := `{"issuer":"` + testIssuer + `","jwks_uri":"https://public.example/keys"}`
	keys := string(jwks(jwk))
	var gotAuth string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotAuth = r.Header.Get("Authorization")
		switch r.URL.Path {
		case "/.well-known/openid-configuration":
			_, _ = w.Write([]byte(discovery))
		case "/openid/v1/jwks":
			_, _ = w.Write([]byte(keys))
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	src, err := KubeIssuerKeySource(&rest.Config{Host: srv.URL, BearerToken: "sa-token"})
	require.NoError(t, err)
	got, err := src(context.Background())
	require.NoError(t, err)
	assert.Equal(t, testIssuer, got.Issuer)
	assert.JSONEq(t, keys, string(got.JWKS), "keys come from the API server, not jwks_uri")
	assert.Equal(t, "Bearer sa-token", gotAuth)

	discovery = `{"jwks_uri":"x"}`
	_, err = src(context.Background())
	assert.EqualError(t, err, "issuer discovery has no issuer")

	discovery = `{"issuer":"` + testIssuer + `"}`
	keys = `{"nokeys":true}`
	_, err = src(context.Background())
	assert.EqualError(t, err, "issuer keyset has no keys")

	broken, err := KubeIssuerKeySource(&rest.Config{Host: srv.URL + "/prefix"})
	require.NoError(t, err)
	_, err = broken(context.Background())
	assert.EqualError(t, err, "GET /.well-known/openid-configuration: HTTP 404")
}
