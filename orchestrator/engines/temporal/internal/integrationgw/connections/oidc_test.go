package connections

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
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

// A Keycloak-shaped issuer: the realm is part of the path, so discovery must
// be appended to it rather than to the host.
const issuer = "https://kc.example.com/realms/acme"

var oidcNow = time.Date(2026, 10, 3, 12, 0, 0, 0, time.UTC)

var oidcConfig = OIDCConfig{
	Issuer:       issuer,
	ClientID:     "connections",
	ClientSecret: "s3cret",
	RedirectURI:  "https://gw.example.com/connections/callback",
	Scopes:       "openid email profile",
}

type rt func(*http.Request) (*http.Response, error)

func (f rt) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

type oidcFake struct {
	mu        sync.Mutex
	requests  []*http.Request
	bodies    []string
	discovery int
}

func jsonResp(status int, v any) *http.Response {
	b, _ := json.Marshal(v)
	return &http.Response{StatusCode: status, Body: io.NopCloser(strings.NewReader(string(b))), Header: http.Header{}}
}

func idToken(claims map[string]any) string {
	b64 := func(v any) string { b, _ := json.Marshal(v); return base64.RawURLEncoding.EncodeToString(b) }
	return b64(map[string]any{"alg": "RS256"}) + "." + b64(claims) + ".sig"
}

func newOIDC(tokenClaims map[string]any, cfg func(*OIDCConfig)) (*OIDCLoginClient, *oidcFake) {
	f := &oidcFake{}
	hc := &http.Client{Transport: rt(func(r *http.Request) (*http.Response, error) {
		body := ""
		if r.Body != nil {
			b, _ := io.ReadAll(r.Body)
			body = string(b)
		}
		f.mu.Lock()
		f.requests = append(f.requests, r)
		f.bodies = append(f.bodies, body)
		f.mu.Unlock()
		if r.URL.String() == issuer+"/.well-known/openid-configuration" {
			f.mu.Lock()
			f.discovery++
			f.mu.Unlock()
			return jsonResp(200, map[string]any{
				"issuer":                 issuer,
				"authorization_endpoint": issuer + "/protocol/openid-connect/auth",
				"token_endpoint":         issuer + "/protocol/openid-connect/token",
			}), nil
		}
		if tokenClaims == nil {
			return jsonResp(400, map[string]any{"error": "invalid_grant"}), nil
		}
		return jsonResp(200, map[string]any{"id_token": idToken(tokenClaims)}), nil
	})}
	c := oidcConfig
	if cfg != nil {
		cfg(&c)
	}
	return NewOIDCLoginClient(c, hc, func() time.Time { return oidcNow }), f
}

func good(nonce string, extra map[string]any) map[string]any {
	claims := map[string]any{
		"iss":            issuer,
		"aud":            "connections",
		"sub":            "kc-user-1",
		"exp":            oidcNow.Unix() + 300,
		"nonce":          nonce,
		"email":          "Ada@Example.com",
		"email_verified": true,
	}
	for k, v := range extra {
		if v == nil {
			delete(claims, k)
		} else {
			claims[k] = v
		}
	}
	return claims
}

var pendingN1 = PendingLogin{State: "s", Nonce: "n1", CodeVerifier: "v"}

func TestOIDCBuildsAPKCEAuthorizationRequestFromDiscovery(t *testing.T) {
	c, _ := newOIDC(nil, nil)
	authorizeURL, pending, err := c.Begin(context.Background())
	require.NoError(t, err)
	u, err := url.Parse(authorizeURL)
	require.NoError(t, err)
	assert.Equal(t, issuer+"/protocol/openid-connect/auth", u.Scheme+"://"+u.Host+u.Path)
	q := u.Query()
	assert.Equal(t, "code", q.Get("response_type"))
	assert.Equal(t, "connections", q.Get("client_id"))
	assert.Equal(t, oidcConfig.RedirectURI, q.Get("redirect_uri"))
	assert.Equal(t, "openid email profile", q.Get("scope"))
	assert.Contains(t, authorizeURL, "scope=openid+email+profile", "URLSearchParams encoding")
	assert.Equal(t, pending.State, q.Get("state"))
	assert.Equal(t, pending.Nonce, q.Get("nonce"))
	assert.Equal(t, "S256", q.Get("code_challenge_method"))
	sum := sha256.Sum256([]byte(pending.CodeVerifier))
	assert.Equal(t, base64.RawURLEncoding.EncodeToString(sum[:]), q.Get("code_challenge"))
	assert.Len(t, pending.State, 22)
	assert.Len(t, pending.CodeVerifier, 43)
}

func TestOIDCReturnsTheNormalizedVerifiedEmail(t *testing.T) {
	c, f := newOIDC(good("n1", nil), nil)
	res, err := c.Complete(context.Background(), "code", pendingN1)
	require.NoError(t, err)
	assert.Equal(t, LoginResult{Email: "ada@example.com", IDPSubject: "kc-user-1"}, res)
	assert.True(t, res.OK())
	assert.Contains(t, f.bodies[1], "code_verifier=v")
	assert.Equal(t, "grant_type=authorization_code&code=code&redirect_uri=https%3A%2F%2Fgw.example.com%2Fconnections%2Fcallback&code_verifier=v", f.bodies[1])
	assert.Equal(t, "Basic "+base64.StdEncoding.EncodeToString([]byte("connections:s3cret")), f.requests[1].Header.Get("Authorization"))
	assert.Equal(t, "application/x-www-form-urlencoded", f.requests[1].Header.Get("Content-Type"))
}

func TestOIDCFormEncodesEachHalfOfBasicAuth(t *testing.T) {
	c, f := newOIDC(good("n1", nil), func(c *OIDCConfig) { c.ClientSecret = "a:b c/é" })
	_, _ = c.Complete(context.Background(), "code", pendingN1)
	assert.Equal(t, "Basic "+base64.StdEncoding.EncodeToString([]byte("connections:a%3Ab%20c%2F%C3%A9")), f.requests[1].Header.Get("Authorization"))
}

func TestOIDCCachesDiscovery(t *testing.T) {
	c, f := newOIDC(good("n1", nil), nil)
	_, _, _ = c.Begin(context.Background())
	_, _ = c.Complete(context.Background(), "code", pendingN1)
	assert.Equal(t, 1, f.discovery)
}

func TestOIDCAcceptsAnAudienceArray(t *testing.T) {
	c, _ := newOIDC(good("n1", map[string]any{"aud": []string{"account", "connections"}}), nil)
	res, _ := c.Complete(context.Background(), "c", pendingN1)
	assert.True(t, res.OK())
}

func TestOIDCRejectsABadIDToken(t *testing.T) {
	for name, override := range map[string]map[string]any{
		"a different nonce": {"nonce": "replayed"},
		"another issuer":    {"iss": "https://evil.example.com"},
		"another audience":  {"aud": "someone-else"},
		"an expired token":  {"exp": oidcNow.Unix() - 1},
		"no subject":        {"sub": nil},
		"a string exp":      {"exp": "9999999999"},
	} {
		c, _ := newOIDC(good("n1", override), nil)
		res, err := c.Complete(context.Background(), "c", pendingN1)
		require.NoError(t, err)
		assert.Equal(t, LoginResult{Reason: LoginInvalidIDToken}, res, name)
	}
}

// The email is what selects whose credentials the page manages.
func TestOIDCRefusesAnUnverifiedEmailByDefault(t *testing.T) {
	c, _ := newOIDC(good("n1", map[string]any{"email_verified": false}), nil)
	res, _ := c.Complete(context.Background(), "c", pendingN1)
	assert.Equal(t, LoginResult{Reason: LoginEmailUnverified}, res)

	c, _ = newOIDC(good("n1", map[string]any{"email_verified": nil}), nil)
	res, _ = c.Complete(context.Background(), "c", pendingN1)
	assert.False(t, res.OK(), "missing email_verified is unverified")

	c, _ = newOIDC(good("n1", map[string]any{"email_verified": "true"}), nil)
	res, _ = c.Complete(context.Background(), "c", pendingN1)
	assert.True(t, res.OK(), "the string form some IdPs send")

	c, _ = newOIDC(good("n1", map[string]any{"email_verified": false}), func(c *OIDCConfig) { c.AllowUnverifiedEmail = true })
	res, _ = c.Complete(context.Background(), "c", pendingN1)
	assert.True(t, res.OK(), "only when explicitly allowed")

	c, _ = newOIDC(good("n1", map[string]any{"email": "  "}), nil)
	res, _ = c.Complete(context.Background(), "c", pendingN1)
	assert.Equal(t, LoginResult{Reason: LoginNoEmail}, res)
}

func TestOIDCReportsARefusedCodeExchange(t *testing.T) {
	c, _ := newOIDC(nil, nil)
	res, err := c.Complete(context.Background(), "c", pendingN1)
	require.NoError(t, err)
	assert.Equal(t, LoginResult{Reason: LoginExchangeFailed}, res)
}

func TestOIDCDiscoveryFailureIsAnError(t *testing.T) {
	hc := &http.Client{Transport: rt(func(*http.Request) (*http.Response, error) { return jsonResp(500, map[string]any{}), nil })}
	c := NewOIDCLoginClient(oidcConfig, hc, nil)
	_, _, err := c.Begin(context.Background())
	assert.EqualError(t, err, "OIDC discovery failed for "+issuer+": HTTP 500")

	hc = &http.Client{Transport: rt(func(*http.Request) (*http.Response, error) {
		return jsonResp(200, map[string]any{"issuer": issuer}), nil
	})}
	c = NewOIDCLoginClient(OIDCConfig{Issuer: issuer + "//"}, hc, nil)
	_, _, err = c.Begin(context.Background())
	assert.EqualError(t, err, "OIDC discovery document for "+issuer+" is missing required endpoints")
}
