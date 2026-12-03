package githubapp

import (
	"context"
	"crypto"
	"crypto/rsa"
	"crypto/sha256"
	"crypto/x509"
	"encoding/json"
	"encoding/pem"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestNormalizePem(t *testing.T) {
	t.Run("converts literal backslash-n escapes into real newlines", func(t *testing.T) {
		assert.Equal(t, "-----BEGIN KEY-----\nabc\n-----END KEY-----", NormalizePem(`-----BEGIN KEY-----\nabc\n-----END KEY-----`))
	})
	t.Run("leaves a PEM that already has real newlines untouched", func(t *testing.T) {
		p := "-----BEGIN KEY-----\nabc\n-----END KEY-----"
		assert.Equal(t, p, NormalizePem(p))
	})
	t.Run("yields an empty string for empty input", func(t *testing.T) {
		assert.Equal(t, "", NormalizePem(""))
	})
	t.Run("produces a key SignAppJWT can actually sign with", func(t *testing.T) {
		_, key := rsaKey(t)
		escaped := strings.ReplaceAll(key, "\n", `\n`)
		require.Contains(t, escaped, `\n`)
		_, err := SignAppJWT("123", NormalizePem(escaped), fixedNow)
		require.NoError(t, err)
		_, err = SignAppJWT("123", escaped, fixedNow)
		require.Error(t, err, "the escaped form is not valid PEM on its own")
	})
}

func verifyJWT(t *testing.T, jwt string, pub *rsa.PublicKey) (header, payload map[string]any) {
	t.Helper()
	parts := strings.Split(jwt, ".")
	require.Len(t, parts, 3)
	for i, dst := range []*map[string]any{&header, &payload} {
		raw, err := b64url.DecodeString(parts[i])
		require.NoError(t, err)
		require.NoError(t, json.Unmarshal(raw, dst))
	}
	sig, err := b64url.DecodeString(parts[2])
	require.NoError(t, err)
	digest := sha256.Sum256([]byte(parts[0] + "." + parts[1]))
	require.NoError(t, rsa.VerifyPKCS1v15(pub, crypto.SHA256, digest[:], sig))
	return header, payload
}

func TestSignAppJWT(t *testing.T) {
	key, keyPEM := rsaKey(t)

	t.Run("produces a compact JWT with a valid RS256 signature and correct claims", func(t *testing.T) {
		jwt, err := SignAppJWT("12345", keyPEM, fixedNow)
		require.NoError(t, err)
		header, payload := verifyJWT(t, jwt, &key.PublicKey)
		assert.Equal(t, map[string]any{"alg": "RS256", "typ": "JWT"}, header)
		assert.Equal(t, "12345", payload["iss"])
		assert.Equal(t, float64(1_700_000_000-60), payload["iat"])
		assert.Equal(t, float64(1_700_000_000+600), payload["exp"])
		// Same claim order as the TS implementation.
		raw, _ := b64url.DecodeString(strings.Split(jwt, ".")[1])
		assert.Equal(t, `{"iat":1699999940,"exp":1700000600,"iss":"12345"}`, string(raw))
	})

	t.Run("accepts a PKCS#1 key, the form GitHub hands out", func(t *testing.T) {
		pkcs1 := string(pem.EncodeToMemory(&pem.Block{Type: "RSA PRIVATE KEY", Bytes: x509.MarshalPKCS1PrivateKey(key)}))
		jwt, err := SignAppJWT("1", pkcs1, fixedNow)
		require.NoError(t, err)
		verifyJWT(t, jwt, &key.PublicKey)
	})

	t.Run("rejects a key that is not PEM", func(t *testing.T) {
		_, err := SignAppJWT("1", "not a key", fixedNow)
		require.Error(t, err)
	})
}

func TestMintInstallationToken(t *testing.T) {
	_, keyPEM := rsaKey(t)
	creds := func() Credentials { return Credentials{AppID: "1", PrivateKey: keyPEM, InstallationID: "999"} }
	ctx := context.Background()

	t.Run("POSTs the App JWT and returns the installation token", func(t *testing.T) {
		gh := newFakeGitHub(t, cannedResponse{201, `{"token":"ghs_abc123","expires_at":"2026-07-17T12:00:00Z"}`})
		got, err := MintInstallationToken(ctx, nil, creds(), gh.URL(), fixedNow, MintOptions{})
		require.NoError(t, err)
		assert.Equal(t, InstallationToken{Token: "ghs_abc123", ExpiresAt: "2026-07-17T12:00:00Z"}, got)
		req := gh.only(t)
		assert.Equal(t, "POST", req.Method)
		assert.Equal(t, "/app/installations/999/access_tokens", req.Path)
		assert.Equal(t, "application/vnd.github+json", req.Header.Get("Accept"))
		assert.Equal(t, "2022-11-28", req.Header.Get("X-GitHub-Api-Version"))
		assert.True(t, strings.HasPrefix(req.Header.Get("Authorization"), "Bearer ey"))
	})

	t.Run("errors with response detail on a non-2xx response", func(t *testing.T) {
		gh := newFakeGitHub(t, cannedResponse{403, "installation not found"})
		_, err := MintInstallationToken(ctx, nil, creds(), gh.URL(), fixedNow, MintOptions{})
		require.Error(t, err)
		assert.Regexp(t, `403.*installation not found`, err.Error())
	})

	bodyCases := []struct {
		name string
		opts MintOptions
		want string
	}{
		{"scopes the request to the given repositories", MintOptions{Repositories: []string{"widgets"}}, `{"repositories":["widgets"]}`},
		{"scopes the request to the given permissions (the read-only review token)",
			MintOptions{Permissions: map[string]string{"contents": "read", "pull_requests": "write"}},
			`{"permissions":{"contents":"read","pull_requests":"write"}}`},
		{"sends repositories and permissions together in one body",
			MintOptions{Repositories: []string{"widgets"}, Permissions: map[string]string{"contents": "read", "pull_requests": "write", "issues": "write"}},
			`{"repositories":["widgets"],"permissions":{"contents":"read","pull_requests":"write","issues":"write"}}`},
	}
	for _, tc := range bodyCases {
		t.Run(tc.name, func(t *testing.T) {
			gh := newFakeGitHub(t, cannedResponse{201, `{"token":"ghs_scoped","expires_at":""}`})
			_, err := MintInstallationToken(ctx, nil, creds(), gh.URL(), fixedNow, tc.opts)
			require.NoError(t, err)
			req := gh.only(t)
			assert.JSONEq(t, tc.want, req.Body)
			assert.Equal(t, "application/json", req.Header.Get("Content-Type"))
		})
	}

	t.Run("omits a body entirely when neither repositories nor permissions is set", func(t *testing.T) {
		gh := newFakeGitHub(t, cannedResponse{201, `{"token":"ghs_abc123","expires_at":""}`})
		_, err := MintInstallationToken(ctx, nil, creds(), gh.URL(), fixedNow, MintOptions{})
		require.NoError(t, err)
		req := gh.only(t)
		assert.Empty(t, req.Body)
		assert.Empty(t, req.Header.Get("Content-Type"))
	})

	t.Run("errors if the response has no token field", func(t *testing.T) {
		gh := newFakeGitHub(t, cannedResponse{201, `{}`})
		_, err := MintInstallationToken(ctx, nil, creds(), gh.URL(), fixedNow, MintOptions{})
		require.ErrorContains(t, err, "no token field")
	})
}

func TestResolveToken(t *testing.T) {
	_, keyPEM := rsaKey(t)
	ctx := context.Background()
	base := AuthConfig{GithubAPIURL: "http://unused.invalid"}

	t.Run("falls back to the static PAT when no App fields are set", func(t *testing.T) {
		cfg := base
		cfg.GithubToken = "github_pat_xyz"
		got, err := ResolveToken(ctx, nil, cfg, fixedNow)
		require.NoError(t, err)
		assert.Equal(t, "github_pat_xyz", got)
	})

	t.Run("prefers a minted installation token when all three App fields are set", func(t *testing.T) {
		gh := newFakeGitHub(t, cannedResponse{201, `{"token":"ghs_minted"}`})
		cfg := AuthConfig{
			GithubToken:             "github_pat_should_be_ignored",
			GithubAppID:             "1",
			GithubAppPrivateKey:     keyPEM,
			GithubAppInstallationID: "999",
			GithubAPIURL:            gh.URL(),
		}
		assert.True(t, cfg.HasAppCredentials())
		got, err := ResolveToken(ctx, nil, cfg, fixedNow)
		require.NoError(t, err)
		assert.Equal(t, "ghs_minted", got)
	})

	t.Run("rejects a partial App configuration instead of silently falling back", func(t *testing.T) {
		cfg := base
		cfg.GithubToken = "github_pat_xyz"
		cfg.GithubAppID = "1"
		assert.False(t, cfg.HasAppCredentials())
		_, err := ResolveToken(ctx, nil, cfg, fixedNow)
		require.ErrorContains(t, err, "Partial GitHub App configuration")
	})

	t.Run("errors when neither a PAT nor App credentials are configured", func(t *testing.T) {
		_, err := ResolveToken(ctx, nil, base, fixedNow)
		require.ErrorContains(t, err, "GitHub credentials are required")
	})
}
