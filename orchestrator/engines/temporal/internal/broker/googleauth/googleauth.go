// Package googleauth turns a connection's Google service credential into a
// usable bearer token — refreshing it itself, so ingestion never depends on a
// human pasting a token.
//
// The credential in the Secret may be either:
//
//   - a GCP SERVICE-ACCOUNT KEY (the downloaded JSON). We sign a JWT with its
//     private key and exchange it for a ~1h drive.readonly access token,
//     cache it, and re-mint before expiry. No human in the loop. This is the
//     recommended shape.
//   - a raw access token (e.g. `gcloud auth print-access-token`). Used
//     verbatim, for backward compatibility — but it expires in ~1h with
//     nothing to refresh it, which is the failure this package exists to
//     remove. Prefer the key.
//
// Deliberately no google.golang.org/api or golang.org/x/oauth2/google
// dependency: the broker holds every client's third-party credentials, so
// keeping its footprint (and its supply chain) small is worth a few lines of
// crypto/rsa.
//
// NOTE for EKS: the keyless end-state is Google Workload Identity Federation
// via IRSA (no stored key at all). That needs GCP-side pool setup; this keyed
// path is the portable interim, and the driver boundary stays the same so
// swapping to federation later is contained to this package.
//
// Ported from 9eebd6a3:orchestrator/apps/connection-broker/src/drivers/google-auth.ts.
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
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"time"
)

const (
	// DefaultTokenURI is Google's token endpoint, when the key names none.
	DefaultTokenURI = "https://oauth2.googleapis.com/token"
	// DriveReadonlyScope is the default scope minted.
	DriveReadonlyScope = "https://www.googleapis.com/auth/drive.readonly"
	jwtBearerGrant     = "urn:ietf:params:oauth:grant-type:jwt-bearer"
	// refreshSkew re-mints this far before expiry so a token never dies mid-sync.
	refreshSkew = time.Minute
)

// ServiceAccountKey is the fields read from a service-account key JSON.
type ServiceAccountKey struct {
	Type        string `json:"type"`
	ClientEmail string `json:"client_email"`
	PrivateKey  string `json:"private_key"`
	TokenURI    string `json:"token_uri,omitempty"`
}

// HTTPDoer is the slice of *http.Client the token exchange needs.
type HTTPDoer interface {
	Do(*http.Request) (*http.Response, error)
}

// ParseServiceAccountKey parses a service-account key, or returns nil if the
// string is not one (an opaque access token, or anything that is not a
// well-formed SA key JSON).
//
// Shape-detected, not heuristic on the token text: an SA key is JSON with
// type "service_account" and both a client_email and a private_key. A raw
// access token is neither JSON nor any of those, so the two can't be confused.
func ParseServiceAccountKey(credential string) *ServiceAccountKey {
	var key ServiceAccountKey
	if err := json.Unmarshal([]byte(credential), &key); err != nil {
		return nil
	}
	if key.Type != "service_account" || key.ClientEmail == "" || key.PrivateKey == "" {
		return nil
	}
	return &key
}

func (k *ServiceAccountKey) tokenURI() string {
	if k.TokenURI != "" {
		return k.TokenURI
	}
	return DefaultTokenURI
}

func b64url(b []byte) string { return base64.RawURLEncoding.EncodeToString(b) }

func parsePrivateKey(pemText string) (*rsa.PrivateKey, error) {
	block, _ := pem.Decode([]byte(pemText))
	if block == nil {
		return nil, errors.New("service-account private_key is not PEM")
	}
	if key, err := x509.ParsePKCS8PrivateKey(block.Bytes); err == nil {
		rsaKey, ok := key.(*rsa.PrivateKey)
		if !ok {
			return nil, errors.New("service-account private_key is not an RSA key")
		}
		return rsaKey, nil
	}
	key, err := x509.ParsePKCS1PrivateKey(block.Bytes)
	if err != nil {
		return nil, fmt.Errorf("parse service-account private_key: %w", err)
	}
	return key, nil
}

// signAssertion signs the service-account JWT assertion (RS256), as Google's
// token endpoint expects.
func signAssertion(key *ServiceAccountKey, scopes []string, now time.Time) (string, error) {
	priv, err := parsePrivateKey(key.PrivateKey)
	if err != nil {
		return "", err
	}
	iat := now.Unix()
	header, _ := json.Marshal(map[string]string{"alg": "RS256", "typ": "JWT"})
	claims, _ := json.Marshal(map[string]any{
		"iss":   key.ClientEmail,
		"scope": strings.Join(scopes, " "),
		"aud":   key.tokenURI(),
		"iat":   iat,
		"exp":   iat + 3600,
	})
	signingInput := b64url(header) + "." + b64url(claims)
	digest := sha256.Sum256([]byte(signingInput))
	sig, err := rsa.SignPKCS1v15(rand.Reader, priv, crypto.SHA256, digest[:])
	if err != nil {
		return "", fmt.Errorf("sign service-account assertion: %w", err)
	}
	return signingInput + "." + b64url(sig), nil
}

// MintAccessToken exchanges a signed assertion for an access token.
func MintAccessToken(ctx context.Context, key *ServiceAccountKey, scopes []string, doer HTTPDoer, now time.Time) (string, time.Time, error) {
	assertion, err := signAssertion(key, scopes, now)
	if err != nil {
		return "", time.Time{}, err
	}
	form := url.Values{"grant_type": {jwtBearerGrant}, "assertion": {assertion}}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, key.tokenURI(), strings.NewReader(form.Encode()))
	if err != nil {
		return "", time.Time{}, fmt.Errorf("google token exchange: %w", err)
	}
	req.Header.Set("content-type", "application/x-www-form-urlencoded")
	resp, err := doer.Do(req)
	if err != nil {
		return "", time.Time{}, fmt.Errorf("google token exchange failed: %w", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode > 299 {
		detail, _ := io.ReadAll(io.LimitReader(resp.Body, 200))
		return "", time.Time{}, fmt.Errorf("google token exchange failed: %d %s", resp.StatusCode, detail)
	}
	var body struct {
		AccessToken string          `json:"access_token"`
		ExpiresIn   json.RawMessage `json:"expires_in"`
	}
	if err := json.NewDecoder(io.LimitReader(resp.Body, 1<<20)).Decode(&body); err != nil {
		return "", time.Time{}, fmt.Errorf("google token exchange: decode: %w", err)
	}
	if body.AccessToken == "" {
		return "", time.Time{}, errors.New("google token exchange returned no access_token")
	}
	expiresIn := 3600.0
	if raw := strings.Trim(string(body.ExpiresIn), `"`); raw != "" {
		if v, err := strconv.ParseFloat(raw, 64); err == nil {
			expiresIn = v
		}
	}
	return body.AccessToken, now.Add(time.Duration(expiresIn * float64(time.Second))), nil
}

// ServiceCredential resolves a connection's Google service credential to a
// bearer token, caching and refreshing a key-minted token. One per driver
// instance (one connection), so the cache is naturally scoped to that
// connection's credential. Safe for concurrent use.
type ServiceCredential struct {
	// HTTP performs the token exchange; nil means http.DefaultClient.
	HTTP HTTPDoer
	// Scopes minted; nil means [DriveReadonlyScope].
	Scopes []string
	// Now is the clock; nil means time.Now.
	Now func() time.Time

	mu     sync.Mutex
	cached *cachedToken
}

type cachedToken struct {
	token       string
	expiresAt   time.Time
	fingerprint string
}

// Bearer returns the token to send for credential: the credential itself if
// it is a raw access token, or a cached/minted access token if it is a
// service-account key.
func (c *ServiceCredential) Bearer(ctx context.Context, credential string) (string, error) {
	if credential == "" {
		return "", errors.New("no credential supplied for a gdrive request")
	}
	key := ParseServiceAccountKey(credential)
	// A raw access token: used as-is (and cannot be refreshed — prefer a key).
	if key == nil {
		return credential, nil
	}

	now := time.Now
	if c.Now != nil {
		now = c.Now
	}
	// Fingerprint the key so a rotated credential is not served from a stale
	// cache; never the private key itself.
	fingerprint := key.ClientEmail + ":" + strconv.Itoa(len(key.PrivateKey))

	c.mu.Lock()
	defer c.mu.Unlock()
	if c.cached != nil && c.cached.fingerprint == fingerprint && c.cached.expiresAt.Sub(now()) > refreshSkew {
		return c.cached.token, nil
	}
	doer := c.HTTP
	if doer == nil {
		doer = http.DefaultClient
	}
	scopes := c.Scopes
	if scopes == nil {
		scopes = []string{DriveReadonlyScope}
	}
	token, expiresAt, err := MintAccessToken(ctx, key, scopes, doer, now())
	if err != nil {
		return "", err
	}
	c.cached = &cachedToken{token: token, expiresAt: expiresAt, fingerprint: fingerprint}
	return token, nil
}
