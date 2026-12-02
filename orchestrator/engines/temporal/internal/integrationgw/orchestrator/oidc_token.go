package orchestrator

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"
)

// TokenSource resolves the bearer token for one orchestrator call.
type TokenSource func(ctx context.Context) (string, error)

// StaticToken is a TokenSource for a fixed GATEWAY_ORCHESTRATOR_TOKEN.
func StaticToken(token string) TokenSource {
	return func(context.Context) (string, error) { return token, nil }
}

// OIDCTokenOptions configures an OIDCTokenProvider.
type OIDCTokenOptions struct {
	// TokenEndpoint, e.g. https://pocket-id.example.com/api/oidc/token.
	TokenEndpoint string
	ClientID      string
	ClientSecret  string
	// Resource is the RFC 8707 `resource` param -- the audience the token is
	// scoped to (agent-orchestrator's own URL). Omitted when empty.
	Resource string
	// RefreshBuffer is subtracted from the token's lifetime so a refresh
	// happens a little early rather than racing exact expiry. Default 60s.
	RefreshBuffer time.Duration
	// DefaultExpiresIn applies when the endpoint omits expires_in. Default 1h
	// (Pocket ID's fixed lifetime).
	DefaultExpiresIn time.Duration
	HTTPClient       *http.Client
	Now              func() time.Time
}

// OIDCTokenProvider fetches an OIDC client_credentials access token on first
// use, caches it in memory, and refetches once it is within RefreshBuffer of
// expiring -- instead of a static, manually-rotated orchestrator token.
// Pocket ID's client_credentials tokens expire in a fixed hour with no
// refresh token, so without this someone had to notice auth had gone stale
// and re-mint the Secret by hand.
//
// Concurrent Token calls during a refresh share one request: a burst of
// webhook events must not stampede the token endpoint.
type OIDCTokenProvider struct {
	o OIDCTokenOptions

	mu        sync.Mutex
	token     string
	expiresAt time.Time
	inFlight  *tokenFetch
}

type tokenFetch struct {
	done  chan struct{}
	token string
	err   error
}

// NewOIDCTokenProvider builds a provider; nothing is fetched until Token.
func NewOIDCTokenProvider(o OIDCTokenOptions) *OIDCTokenProvider {
	if o.RefreshBuffer == 0 {
		o.RefreshBuffer = 60 * time.Second
	}
	if o.DefaultExpiresIn == 0 {
		o.DefaultExpiresIn = time.Hour
	}
	if o.HTTPClient == nil {
		o.HTTPClient = http.DefaultClient
	}
	if o.Now == nil {
		o.Now = time.Now
	}
	return &OIDCTokenProvider{o: o}
}

// Token returns the cached token, fetching or refreshing it as needed. It
// satisfies TokenSource.
func (p *OIDCTokenProvider) Token(ctx context.Context) (string, error) {
	p.mu.Lock()
	now := p.o.Now()
	if p.token != "" && p.expiresAt.After(now) {
		t := p.token
		p.mu.Unlock()
		return t, nil
	}
	f := p.inFlight
	if f == nil {
		f = &tokenFetch{done: make(chan struct{})}
		p.inFlight = f
		// Detached from the first caller's ctx: other callers share this
		// fetch, and one caller giving up must not fail theirs.
		go p.fetch(context.WithoutCancel(ctx), now, f)
	}
	p.mu.Unlock()

	select {
	case <-f.done:
		return f.token, f.err
	case <-ctx.Done():
		return "", ctx.Err()
	}
}

func (p *OIDCTokenProvider) fetch(ctx context.Context, now time.Time, f *tokenFetch) {
	token, lifetime, err := p.request(ctx)
	p.mu.Lock()
	if err == nil {
		p.token = token
		p.expiresAt = now.Add(lifetime - p.o.RefreshBuffer)
	}
	p.inFlight = nil
	p.mu.Unlock()
	f.token, f.err = token, err
	close(f.done)
}

func (p *OIDCTokenProvider) request(ctx context.Context) (string, time.Duration, error) {
	form := url.Values{
		"grant_type":    {"client_credentials"},
		"client_id":     {p.o.ClientID},
		"client_secret": {p.o.ClientSecret},
	}
	if p.o.Resource != "" {
		form.Set("resource", p.o.Resource)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, p.o.TokenEndpoint, strings.NewReader(form.Encode()))
	if err != nil {
		return "", 0, err
	}
	req.Header.Set("content-type", "application/x-www-form-urlencoded")
	res, err := p.o.HTTPClient.Do(req)
	if err != nil {
		return "", 0, err
	}
	defer res.Body.Close()
	body, _ := io.ReadAll(res.Body)
	if res.StatusCode < 200 || res.StatusCode > 299 {
		return "", 0, fmt.Errorf("OIDC token endpoint rejected the client_credentials request: %d %s", res.StatusCode, body)
	}
	var parsed struct {
		AccessToken any `json:"access_token"`
		ExpiresIn   any `json:"expires_in"`
	}
	if err := json.Unmarshal(body, &parsed); err != nil {
		return "", 0, fmt.Errorf("OIDC token endpoint returned non-JSON: %w", err)
	}
	token, _ := parsed.AccessToken.(string)
	if token == "" {
		return "", 0, errors.New("OIDC token endpoint response is missing access_token")
	}
	lifetime := p.o.DefaultExpiresIn
	if secs, ok := parsed.ExpiresIn.(float64); ok {
		lifetime = time.Duration(secs * float64(time.Second))
	}
	return token, lifetime, nil
}
