package githubapp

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
	"net/http"
	"time"
)

// Credentials identifies one GitHub App installation.
type Credentials struct {
	AppID          string
	PrivateKey     string // PEM, PKCS#1 or PKCS#8; see NormalizePem.
	InstallationID string
}

// InstallationToken is a short-lived (~1h) installation access token.
type InstallationToken struct {
	Token string
	// ExpiresAt is GitHub's expires_at, verbatim ("" if GitHub sent none).
	ExpiresAt string
}

// MintOptions narrows a minted installation token. The zero value mints the
// installation's full grant.
type MintOptions struct {
	// Repositories are repo names (not owner/repo) to scope the token to.
	Repositories []string
	// Permissions is a per-permission ceiling, e.g.
	// {"contents": "read", "pull_requests": "write"}. GitHub narrows the
	// token to AT MOST these (it can only restrict, never exceed, what the
	// installation was granted). A review run uses this to get a genuinely
	// read-only token: contents:read makes `git push` fail at the credential
	// layer, not merely at a CLI deny rule, while it can still post findings.
	Permissions map[string]string
}

var b64url = base64.RawURLEncoding

// parseRSAPrivateKey accepts PKCS#1 ("RSA PRIVATE KEY", what GitHub hands
// out) and PKCS#8 ("PRIVATE KEY") PEM, as Node's createSign does.
func parseRSAPrivateKey(pemText string) (*rsa.PrivateKey, error) {
	block, _ := pem.Decode([]byte(pemText))
	if block == nil {
		return nil, errors.New("private key is not PEM")
	}
	if key, err := x509.ParsePKCS1PrivateKey(block.Bytes); err == nil {
		return key, nil
	}
	parsed, err := x509.ParsePKCS8PrivateKey(block.Bytes)
	if err != nil {
		return nil, fmt.Errorf("parse private key: %w", err)
	}
	key, ok := parsed.(*rsa.PrivateKey)
	if !ok {
		return nil, errors.New("private key is not an RSA key")
	}
	return key, nil
}

// SignAppJWT signs a GitHub App JWT (RS256) per GitHub's App-authentication
// spec. iat is backdated 60s to tolerate clock drift between this process and
// GitHub; exp sits at GitHub's 10-minute maximum. This JWT authenticates as
// the App itself: it is only ever used to mint a scoped installation token,
// never handed to git/gh directly.
func SignAppJWT(appID, privateKeyPEM string, now time.Time) (string, error) {
	key, err := parseRSAPrivateKey(privateKeyPEM)
	if err != nil {
		return "", fmt.Errorf("sign GitHub App JWT: %w", err)
	}
	nowSeconds := now.Unix()
	// Struct fields keep the TS claim order: {iat, exp, iss}.
	payload, err := json.Marshal(struct {
		Iat int64  `json:"iat"`
		Exp int64  `json:"exp"`
		Iss string `json:"iss"`
	}{nowSeconds - 60, nowSeconds + 600, appID})
	if err != nil {
		return "", err
	}
	signingInput := b64url.EncodeToString([]byte(`{"alg":"RS256","typ":"JWT"}`)) + "." + b64url.EncodeToString(payload)
	digest := sha256.Sum256([]byte(signingInput))
	sig, err := rsa.SignPKCS1v15(rand.Reader, key, crypto.SHA256, digest[:])
	if err != nil {
		return "", fmt.Errorf("sign GitHub App JWT: %w", err)
	}
	return signingInput + "." + b64url.EncodeToString(sig), nil
}

// MintInstallationToken exchanges an App JWT for a short-lived (~1h)
// installation access token, scoped to exactly what the installation grants:
// the per-repo governance and short-lived-credential properties a static PAT
// lacks. opts narrows it further (see MintOptions).
func MintInstallationToken(ctx context.Context, hc *http.Client, creds Credentials, apiBaseURL string, now time.Time, opts MintOptions) (InstallationToken, error) {
	jwt, err := SignAppJWT(creds.AppID, creds.PrivateKey, now)
	if err != nil {
		return InstallationToken{}, err
	}
	headers := map[string]string{
		"Authorization":        "Bearer " + jwt,
		"Accept":               acceptGitHubJSON,
		"X-GitHub-Api-Version": apiVersion,
	}
	var body []byte
	if opts.Repositories != nil || opts.Permissions != nil {
		// A map, not omitempty fields: an explicitly empty list is still sent,
		// as the TS implementation sends it.
		reqBody := map[string]any{}
		if opts.Repositories != nil {
			reqBody["repositories"] = opts.Repositories
		}
		if opts.Permissions != nil {
			reqBody["permissions"] = opts.Permissions
		}
		body, err = json.Marshal(reqBody)
		if err != nil {
			return InstallationToken{}, err
		}
		headers["Content-Type"] = "application/json"
	}
	res, err := do(ctx, hc, http.MethodPost, apiBaseURL+"/app/installations/"+creds.InstallationID+"/access_tokens", headers, body)
	if err != nil {
		return InstallationToken{}, fmt.Errorf("failed to mint GitHub App installation token: %w", err)
	}
	if !res.ok() {
		return InstallationToken{}, fmt.Errorf("Failed to mint GitHub App installation token: %d %s", res.status, res.body)
	}
	var parsed struct {
		Token     string `json:"token"`
		ExpiresAt string `json:"expires_at"`
	}
	if err := json.Unmarshal(res.body, &parsed); err != nil {
		return InstallationToken{}, fmt.Errorf("decode GitHub App installation-token response: %w", err)
	}
	if parsed.Token == "" {
		return InstallationToken{}, errors.New("GitHub App installation-token response had no token field")
	}
	return InstallationToken{Token: parsed.Token, ExpiresAt: parsed.ExpiresAt}, nil
}

// AuthConfig is the GitHub credential configuration shared by every consumer
// (env GITHUB_TOKEN, GITHUB_APP_ID, GITHUB_APP_PRIVATE_KEY,
// GITHUB_APP_INSTALLATION_ID, GITHUB_API_URL).
type AuthConfig struct {
	GithubToken             string
	GithubAppID             string
	GithubAppPrivateKey     string
	GithubAppInstallationID string
	GithubAPIURL            string
}

// HasAppCredentials reports whether all three GitHub App fields are set.
func (c AuthConfig) HasAppCredentials() bool {
	return c.GithubAppID != "" && c.GithubAppPrivateKey != "" && c.GithubAppInstallationID != ""
}

// ResolveToken resolves the token used for git/gh operations. It prefers a
// freshly minted GitHub App installation token (short-lived, one
// installation) when all three App fields are set, otherwise falls back to
// the static fine-grained PAT. A partial App configuration (one or two of the
// three fields) is rejected rather than silently falling back, since that is
// almost certainly a misconfiguration. Nothing is cached: every call with App
// credentials mints a new token, as the TS implementation does.
func ResolveToken(ctx context.Context, hc *http.Client, cfg AuthConfig, now time.Time) (string, error) {
	set := 0
	for _, f := range []string{cfg.GithubAppID, cfg.GithubAppPrivateKey, cfg.GithubAppInstallationID} {
		if f != "" {
			set++
		}
	}
	if set > 0 && set < 3 {
		return "", errors.New("Partial GitHub App configuration: GITHUB_APP_ID, GITHUB_APP_PRIVATE_KEY, and GITHUB_APP_INSTALLATION_ID must all be set together")
	}
	if set == 3 {
		tok, err := MintInstallationToken(ctx, hc, Credentials{
			AppID:          cfg.GithubAppID,
			PrivateKey:     cfg.GithubAppPrivateKey,
			InstallationID: cfg.GithubAppInstallationID,
		}, cfg.GithubAPIURL, now, MintOptions{})
		if err != nil {
			return "", err
		}
		return tok.Token, nil
	}
	if cfg.GithubToken != "" {
		return cfg.GithubToken, nil
	}
	return "", errors.New("GitHub credentials are required: set either GITHUB_TOKEN (fine-grained PAT) or all of " +
		"GITHUB_APP_ID/GITHUB_APP_PRIVATE_KEY/GITHUB_APP_INSTALLATION_ID (GitHub App) — inject via secretEnv/secretKeyRef on the Agent CR")
}
