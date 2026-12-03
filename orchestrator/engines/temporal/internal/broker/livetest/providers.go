package livetest

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"
)

// AtlassianGateway is Atlassian Cloud's OAuth API gateway.
const AtlassianGateway = "https://api.atlassian.com"

// AtlassianScopes are the granular read scopes the sync path needs. The app
// was migrated off classic scopes, whose v1 endpoints are gone.
var AtlassianScopes = []string{
	"read:page:confluence",            // the content itself
	"read:space:confluence",           // resolving a space KEY to the space ID v2 wants
	"read:content-details:confluence", // read restrictions, which the ACL mirror needs
	"offline_access",                  // without it no refresh token is issued at all
}

// AtlassianSearchScopes adds what live search needs.
var AtlassianSearchScopes = append(append([]string{}, AtlassianScopes[:3]...), "search:confluence", "offline_access")

// GoogleScopes is deliberately the narrow read-only scope: drive.readonly
// covers every file the user can see, which is what the corpus walk and the
// per-user probe both need — the probe's whole job is to ask what THIS user
// may open (ADR 0040).
var GoogleScopes = []string{"https://www.googleapis.com/auth/drive.readonly"}

// Grant is a user access token and what it was granted.
type Grant struct {
	AccessToken string
	// Scope is the granted scope string as the provider reported it; "" when
	// it did not say.
	Scope string
	// Fields are the token response's top-level field names (a SHAPE, never
	// values), for the API-shape test.
	Fields []string
	// ExpiresIn is the access token's lifetime in seconds, when reported.
	ExpiresIn float64
	// HasRefresh reports whether the response carried a refresh token.
	HasRefresh bool
}

// oauthProvider is one provider's half of the authorization-code flow: the
// endpoints and the token-request encoding. Everything else is shared.
type oauthProvider struct {
	name         string // also the token-cache key
	clientIDKey  string
	secretKey    string
	authorizeURL string
	tokenURL     string
	// extraAuthorize are provider-specific authorize parameters.
	extraAuthorize map[string]string
	// form: Google's token endpoint wants form encoding (it 400s on JSON
	// with a message that does not mention the encoding); Atlassian wants JSON.
	form bool
}

var (
	atlassian = oauthProvider{
		name:         "atlassian",
		clientIDKey:  "ATLASSIAN_CLIENT_ID",
		secretKey:    "ATLASSIAN_CLIENT_SECRET",
		authorizeURL: "https://auth.atlassian.com/authorize",
		tokenURL:     "https://auth.atlassian.com/oauth/token",
		extraAuthorize: map[string]string{
			"audience": "api.atlassian.com",
			"prompt":   "consent",
		},
	}
	google = oauthProvider{
		name:         "google",
		clientIDKey:  "GOOGLE_CLIENT_ID",
		secretKey:    "GOOGLE_CLIENT_SECRET",
		authorizeURL: "https://accounts.google.com/o/oauth2/v2/auth",
		tokenURL:     "https://oauth2.googleapis.com/token",
		// Without access_type=offline + prompt=consent a second consent
		// returns an access token and no refresh token.
		extraAuthorize: map[string]string{
			"access_type": "offline",
			"prompt":      "consent",
		},
		form: true,
	}
)

// grants memoizes a grant per provider and scope set for one `go test`
// process, so several live tests cost one refresh (and at most one dance).
var (
	grantsMu sync.Mutex
	grants   = map[string]Grant{}
)

// AtlassianToken is an Atlassian 3LO user access token with scopes (nil means
// AtlassianScopes). Skips without ATLASSIAN_CLIENT_ID / _SECRET.
func AtlassianToken(t testing.TB, e *Env, scopes []string) Grant {
	t.Helper()
	if scopes == nil {
		scopes = AtlassianScopes
	}
	return e.userToken(t, atlassian, scopes)
}

// GoogleToken is a Google user access token with drive.readonly. Skips
// without GOOGLE_CLIENT_ID / _SECRET.
func GoogleToken(t testing.TB, e *Env) Grant {
	t.Helper()
	return e.userToken(t, google, GoogleScopes)
}

func (e *Env) userToken(t testing.TB, p oauthProvider, scopes []string) Grant {
	t.Helper()
	e.Require(t, p.clientIDKey, p.secretKey)
	key := p.name + " " + strings.Join(scopes, " ")
	grantsMu.Lock()
	defer grantsMu.Unlock()
	if g, ok := grants[key]; ok {
		return g
	}
	ctx := context.Background()
	clientID, secret := e.Get(p.clientIDKey), e.Get(p.secretKey)

	// A cached refresh token skips the browser. A failure falls through to
	// the dance rather than failing: a revoked grant should cost one
	// approval, not a failed run.
	if cached := e.cachedRefreshToken(p.name); cached != "" {
		g, err := p.exchange(ctx, map[string]string{
			"grant_type":    "refresh_token",
			"client_id":     clientID,
			"client_secret": secret,
			"refresh_token": cached,
		})
		switch {
		case err != nil:
			t.Logf("the cached %s grant no longer works (%v); re-authorizing", p.name, err)
		default:
			// Atlassian rotates: the response carries a NEW refresh token and
			// invalidates the one just spent, so write it back now.
			e.cacheRefreshToken(t, p.name, g.refresh)
			if missing := missingScopes(g.Scope, scopes); len(missing) > 0 {
				// The cache holds one grant per provider, whatever it was
				// asked with; a grant without, say, search:confluence would
				// fail later with an opaque 401.
				t.Logf("the cached %s grant lacks %s; re-authorizing", p.name, strings.Join(missing, ", "))
			} else {
				t.Logf("using the cached %s grant (no browser needed)", p.name)
				grants[key] = g.Grant
				return g.Grant
			}
		}
	}

	state, err := randomState()
	if err != nil {
		t.Fatalf("oauth state: %v", err)
	}
	authorize, _ := url.Parse(p.authorizeURL)
	q := url.Values{
		"client_id":     {clientID},
		"scope":         {strings.Join(scopes, " ")},
		"redirect_uri":  {Redirect},
		"state":         {state},
		"response_type": {"code"},
	}
	for k, v := range p.extraAuthorize {
		q.Set(k, v)
	}
	authorize.RawQuery = q.Encode()

	waiter, err := listenForCode(state)
	if err != nil {
		t.Fatalf("%s authorization: %v", p.name, err)
	}
	openForApproval(t, authorize.String(), p.name)
	code, err := waiter.wait(ctx)
	if err != nil {
		t.Fatalf("%s authorization: %v", p.name, err)
	}
	g, err := p.exchange(ctx, map[string]string{
		"grant_type":    "authorization_code",
		"client_id":     clientID,
		"client_secret": secret,
		"code":          code,
		"redirect_uri":  Redirect,
	})
	if err != nil {
		t.Fatalf("%s token exchange: %v", p.name, err)
	}
	granted := g.Scope
	if granted == "" {
		granted = "(none)"
	}
	t.Logf("%s granted scope: %s", p.name, granted)
	e.cacheRefreshToken(t, p.name, g.refresh)
	grants[key] = g.Grant
	return g.Grant
}

// missingScopes is the requested scopes a granted scope string lacks, or nil
// when the provider did not report one (nothing to judge by).
// offline_access is not judged: it governs the refresh token, not the API.
func missingScopes(granted string, requested []string) []string {
	if granted == "" {
		return nil
	}
	have := map[string]bool{}
	for _, s := range strings.Fields(granted) {
		have[s] = true
	}
	var missing []string
	for _, s := range requested {
		if s != "offline_access" && !have[s] {
			missing = append(missing, s)
		}
	}
	return missing
}

type exchanged struct {
	Grant
	refresh string
}

// exchange calls the token endpoint. The provider's error body is kept (to
// 200 chars): the actionable part — redirect_uri_mismatch, invalid_client —
// is in it, and a bare status sends you to check the wrong thing.
func (p oauthProvider) exchange(ctx context.Context, params map[string]string) (exchanged, error) {
	var body io.Reader
	contentType := "application/json"
	if p.form {
		form := url.Values{}
		for k, v := range params {
			form.Set(k, v)
		}
		body = strings.NewReader(form.Encode())
		contentType = "application/x-www-form-urlencoded"
	} else {
		raw, err := json.Marshal(params)
		if err != nil {
			return exchanged{}, err
		}
		body = bytes.NewReader(raw)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, p.tokenURL, body)
	if err != nil {
		return exchanged{}, err
	}
	req.Header.Set("Content-Type", contentType)
	res, err := (&http.Client{Timeout: 30 * time.Second}).Do(req)
	if err != nil {
		return exchanged{}, err
	}
	defer res.Body.Close()
	raw, _ := io.ReadAll(io.LimitReader(res.Body, 1<<20))
	if res.StatusCode < 200 || res.StatusCode > 299 {
		detail := string(raw)
		if len(detail) > 200 {
			detail = detail[:200]
		}
		return exchanged{}, fmt.Errorf("%d %s", res.StatusCode, detail)
	}
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(raw, &fields); err != nil {
		return exchanged{}, fmt.Errorf("unreadable token response: %w", err)
	}
	var tokens struct {
		AccessToken  string  `json:"access_token"`
		RefreshToken string  `json:"refresh_token"`
		Scope        string  `json:"scope"`
		ExpiresIn    float64 `json:"expires_in"`
	}
	_ = json.Unmarshal(raw, &tokens)
	if tokens.AccessToken == "" {
		return exchanged{}, fmt.Errorf("token response carried no access_token")
	}
	names := make([]string, 0, len(fields))
	for k := range fields {
		names = append(names, k)
	}
	sort.Strings(names)
	return exchanged{
		Grant: Grant{
			AccessToken: tokens.AccessToken,
			Scope:       tokens.Scope,
			Fields:      names,
			ExpiresIn:   tokens.ExpiresIn,
			HasRefresh:  tokens.RefreshToken != "",
		},
		refresh: tokens.RefreshToken,
	}, nil
}

// AtlassianSite is one entry of /oauth/token/accessible-resources: the
// `site.baseURL` (URL) and `site.cloudId` (ID) a Connection carries.
type AtlassianSite struct {
	ID     string   `json:"id"`
	URL    string   `json:"url"`
	Name   string   `json:"name"`
	Scopes []string `json:"scopes"`
}

// AtlassianSites lists the sites a token reaches; fails the test when it
// reaches none (the app may not be installed on a site).
func AtlassianSites(t testing.TB, token string) []AtlassianSite {
	t.Helper()
	var sites []AtlassianSite
	if status, err := GetJSON(context.Background(), AtlassianGateway+"/oauth/token/accessible-resources", token, &sites); err != nil {
		t.Fatalf("accessible-resources: %d %v", status, err)
	}
	if len(sites) == 0 {
		t.Fatal("this credential reaches no Atlassian site; the app may not be installed on one")
	}
	return sites
}

// GetJSON GETs rawURL with a bearer token and decodes a 2xx JSON answer into
// out (nil to discard). A failure returns the status and up to 300 chars of
// the provider's explanation — never the token.
func GetJSON(ctx context.Context, rawURL, token string, out any) (int, error) {
	status, body, err := Get(ctx, rawURL, token)
	if err != nil {
		return status, err
	}
	if status < 200 || status > 299 {
		detail := strings.Join(strings.Fields(string(body)), " ")
		if len(detail) > 300 {
			detail = detail[:300]
		}
		return status, fmt.Errorf("HTTP %d: %s", status, detail)
	}
	if out == nil {
		return status, nil
	}
	if err := json.Unmarshal(body, out); err != nil {
		return status, fmt.Errorf("unreadable JSON: %w", err)
	}
	return status, nil
}

// Get GETs rawURL with a bearer token and returns the status and body (capped
// at 32MB), for the tests that inspect raw provider responses.
func Get(ctx context.Context, rawURL, token string) (int, []byte, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, rawURL, nil)
	if err != nil {
		return 0, nil, err
	}
	req.Header.Set("Authorization", "Bearer "+token)
	req.Header.Set("Accept", "application/json")
	res, err := (&http.Client{Timeout: 60 * time.Second}).Do(req)
	if err != nil {
		return 0, nil, redactErr(err, token)
	}
	defer res.Body.Close()
	body, err := io.ReadAll(io.LimitReader(res.Body, 32<<20))
	return res.StatusCode, body, err
}

func redactErr(err error, token string) error {
	if token == "" {
		return err
	}
	return fmt.Errorf("%s", strings.ReplaceAll(err.Error(), token, "[redacted]"))
}
