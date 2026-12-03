package connections

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"

	"github.com/aktisai/orchestrator/engines/temporal/internal/integrationgw/idlink"
)

// OIDCConfig configures OIDCLoginClient.
type OIDCConfig struct {
	// Issuer URL, e.g. `https://pocket-id.example.com` or
	// `https://kc.example.com/realms/acme`.
	Issuer       string
	ClientID     string
	ClientSecret string
	RedirectURI  string
	// Scopes is space-separated. Must include `openid` and `email`.
	Scopes string
	// AllowUnverifiedEmail accepts an `email` the IdP does not mark
	// `email_verified`. Off by default and should stay off: the email is what
	// maps a sign-in to a chat user's stored credentials, so an unverified one
	// lets whoever typed it claim someone else's connections.
	AllowUnverifiedEmail bool
}

// PendingLogin is what the page keeps between redirecting to the IdP and
// handling its callback.
type PendingLogin struct {
	State        string
	Nonce        string
	CodeVerifier string
}

// LoginFailure is why Complete did not sign anyone in.
type LoginFailure string

const (
	LoginExchangeFailed  LoginFailure = "exchange-failed"
	LoginInvalidIDToken  LoginFailure = "invalid-id-token"
	LoginNoEmail         LoginFailure = "no-email"
	LoginEmailUnverified LoginFailure = "email-unverified"
)

// LoginResult is Complete's outcome: Reason is "" on success.
type LoginResult struct {
	Email      string
	IDPSubject string
	Reason     LoginFailure
}

// OK reports a successful sign-in.
func (r LoginResult) OK() bool { return r.Reason == "" }

type discovery struct {
	Issuer                string `json:"issuer"`
	AuthorizationEndpoint string `json:"authorization_endpoint"`
	TokenEndpoint         string `json:"token_endpoint"`
}

const discoveryTTL = time.Hour

// maxOIDCResponseBytes bounds discovery and token responses.
const maxOIDCResponseBytes = 1 << 20

// OIDCLoginClient is browser sign-in for the Connections page, against any
// standards-compliant OpenID Connect provider -- Pocket ID in one deployment,
// Keycloak in another (docs/adr/0046). Nothing here is provider-specific: the
// issuer's discovery document supplies every endpoint, so switching IdPs is
// three config values.
//
// Authorization-code flow with PKCE and a nonce. The ID token is NOT
// signature-verified, deliberately: it arrives on the back channel, straight
// from the token endpoint over TLS in exchange for our client secret, and
// OIDC Core §3.1.3.7(6) allows TLS server validation to stand in for the
// signature check in exactly that case. Its `iss`, `aud`, `exp` and `nonce`
// are still checked, which is what binds it to this login attempt.
type OIDCLoginClient struct {
	config OIDCConfig
	http   *http.Client
	now    func() time.Time

	mu        sync.Mutex
	disc      *discovery
	fetchedAt time.Time
}

// NewOIDCLoginClient builds the client; nil httpClient and now default.
func NewOIDCLoginClient(config OIDCConfig, httpClient *http.Client, now func() time.Time) *OIDCLoginClient {
	if httpClient == nil {
		httpClient = &http.Client{Timeout: 30 * time.Second}
	}
	if now == nil {
		now = time.Now
	}
	return &OIDCLoginClient{config: config, http: httpClient, now: now}
}

func randomB64(n int) string {
	b := make([]byte, n)
	_, _ = rand.Read(b)
	return base64.RawURLEncoding.EncodeToString(b)
}

// Begin starts a login: the URL to send the browser to, and what to remember
// until it comes back.
func (c *OIDCLoginClient) Begin(ctx context.Context) (string, PendingLogin, error) {
	d, err := c.discover(ctx)
	if err != nil {
		return "", PendingLogin{}, err
	}
	pending := PendingLogin{State: randomB64(16), Nonce: randomB64(16), CodeVerifier: randomB64(32)}
	challenge := sha256.Sum256([]byte(pending.CodeVerifier))
	authorizeURL := idlink.SetSearchParams(d.AuthorizationEndpoint,
		idlink.Param{Key: "response_type", Value: "code"},
		idlink.Param{Key: "client_id", Value: c.config.ClientID},
		idlink.Param{Key: "redirect_uri", Value: c.config.RedirectURI},
		idlink.Param{Key: "scope", Value: c.config.Scopes},
		idlink.Param{Key: "state", Value: pending.State},
		idlink.Param{Key: "nonce", Value: pending.Nonce},
		idlink.Param{Key: "code_challenge", Value: base64.RawURLEncoding.EncodeToString(challenge[:])},
		idlink.Param{Key: "code_challenge_method", Value: "S256"},
	)
	return authorizeURL, pending, nil
}

// encodeURIComponent is JavaScript's encodeURIComponent.
func encodeURIComponent(s string) string {
	const hex = "0123456789ABCDEF"
	var b strings.Builder
	for i := 0; i < len(s); i++ {
		c := s[i]
		if c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9' || strings.IndexByte("-_.!~*'()", c) >= 0 {
			b.WriteByte(c)
			continue
		}
		b.WriteByte('%')
		b.WriteByte(hex[c>>4])
		b.WriteByte(hex[c&15])
	}
	return b.String()
}

// Complete completes a login. The caller has already matched `state`
// against pending. The error is only a failed discovery.
func (c *OIDCLoginClient) Complete(ctx context.Context, code string, pending PendingLogin) (LoginResult, error) {
	d, err := c.discover(ctx)
	if err != nil {
		return LoginResult{}, err
	}
	fail := func(r LoginFailure) (LoginResult, error) { return LoginResult{Reason: r}, nil }

	body := idlink.FormBody(
		idlink.Param{Key: "grant_type", Value: "authorization_code"},
		idlink.Param{Key: "code", Value: code},
		idlink.Param{Key: "redirect_uri", Value: c.config.RedirectURI},
		idlink.Param{Key: "code_verifier", Value: pending.CodeVerifier},
	)
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, d.TokenEndpoint, strings.NewReader(body))
	if err != nil {
		return fail(LoginExchangeFailed)
	}
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	req.Header.Set("Accept", "application/json")
	// client_secret_basic: the OIDC default, and supported by both Pocket ID
	// and Keycloak. Each half is form-encoded first, per RFC 6749 §2.3.1.
	req.Header.Set("Authorization", "Basic "+base64.StdEncoding.EncodeToString(
		[]byte(encodeURIComponent(c.config.ClientID)+":"+encodeURIComponent(c.config.ClientSecret))))
	res, err := c.http.Do(req)
	if err != nil {
		return fail(LoginExchangeFailed)
	}
	defer res.Body.Close()
	if res.StatusCode < 200 || res.StatusCode > 299 {
		return fail(LoginExchangeFailed)
	}
	raw, err := io.ReadAll(io.LimitReader(res.Body, maxOIDCResponseBytes))
	if err != nil {
		return fail(LoginExchangeFailed)
	}
	var tokenRes map[string]any
	if err := json.Unmarshal(raw, &tokenRes); err != nil {
		return fail(LoginExchangeFailed)
	}
	idToken, ok := tokenRes["id_token"].(string)
	if !ok {
		return fail(LoginInvalidIDToken)
	}

	claims := decodeJWTPayload(idToken)
	if claims == nil {
		return fail(LoginInvalidIDToken)
	}
	audOK := false
	switch aud := claims["aud"].(type) {
	case string:
		audOK = aud == c.config.ClientID
	case []any:
		for _, a := range aud {
			if s, ok := a.(string); ok && s == c.config.ClientID {
				audOK = true
			}
		}
	}
	iss, _ := claims["iss"].(string)
	exp, expOK := claims["exp"].(float64)
	nonce, nonceOK := claims["nonce"].(string)
	sub, subOK := claims["sub"].(string)
	if _, isStr := claims["iss"].(string); !isStr || iss != d.Issuer || !audOK || !expOK ||
		exp*1000 <= float64(c.now().UnixMilli()) || !nonceOK || nonce != pending.Nonce || !subOK {
		return fail(LoginInvalidIDToken)
	}

	email := ""
	if e, ok := claims["email"].(string); ok {
		email = strings.ToLower(strings.TrimSpace(e))
	}
	if email == "" {
		return fail(LoginNoEmail)
	}
	// Some IdPs send the string "true"; anything else is unverified.
	verified := claims["email_verified"] == true || claims["email_verified"] == "true"
	if !verified && !c.config.AllowUnverifiedEmail {
		return fail(LoginEmailUnverified)
	}
	return LoginResult{Email: email, IDPSubject: sub}, nil
}

func (c *OIDCLoginClient) discover(ctx context.Context) (*discovery, error) {
	c.mu.Lock()
	if c.disc != nil && c.now().Sub(c.fetchedAt) < discoveryTTL {
		d := c.disc
		c.mu.Unlock()
		return d, nil
	}
	c.mu.Unlock()

	base := strings.TrimRight(c.config.Issuer, "/")
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, base+"/.well-known/openid-configuration", nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Accept", "application/json")
	res, err := c.http.Do(req)
	if err != nil {
		return nil, err
	}
	defer res.Body.Close()
	if res.StatusCode < 200 || res.StatusCode > 299 {
		return nil, fmt.Errorf("OIDC discovery failed for %s: HTTP %d", base, res.StatusCode)
	}
	raw, err := io.ReadAll(io.LimitReader(res.Body, maxOIDCResponseBytes))
	if err != nil {
		return nil, err
	}
	var d discovery
	if err := json.Unmarshal(raw, &d); err != nil {
		return nil, err
	}
	if d.Issuer == "" || d.AuthorizationEndpoint == "" || d.TokenEndpoint == "" {
		return nil, fmt.Errorf("OIDC discovery document for %s is missing required endpoints", base)
	}
	if _, err := url.Parse(d.AuthorizationEndpoint); err != nil {
		return nil, fmt.Errorf("OIDC discovery document for %s has an invalid authorization_endpoint", base)
	}
	c.mu.Lock()
	c.disc, c.fetchedAt = &d, c.now()
	c.mu.Unlock()
	return &d, nil
}

func decodeJWTPayload(jwt string) map[string]any {
	parts := strings.Split(jwt, ".")
	if len(parts) != 3 || parts[1] == "" {
		return nil
	}
	raw, err := base64.RawURLEncoding.DecodeString(strings.TrimRight(parts[1], "="))
	if err != nil {
		return nil
	}
	var claims map[string]any
	if err := json.Unmarshal(raw, &claims); err != nil {
		return nil
	}
	return claims
}
