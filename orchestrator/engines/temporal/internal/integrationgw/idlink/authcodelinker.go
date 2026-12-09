package idlink

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"strings"
	"time"

	"github.com/aktisai/orchestrator/engines/temporal/internal/githubapp"
)

// refreshSkewAuthCode: refresh this far before expiry, so a token does not
// die mid-request.
const refreshSkewAuthCode = 60 * time.Second

// maxTokenResponseBytes bounds what is read from a provider's token or
// identity endpoint.
const maxTokenResponseBytes = 1 << 20

// AuthCodeLinkerOptions configures AuthCodeLinker.
type AuthCodeLinkerOptions struct {
	Config OAuthProviderConfig
	Store  Store
	// StateSecret is the HMAC secret binding a state to one subject and
	// provider.
	StateSecret string
	// RedirectURI must match the provider app's registered redirect URI
	// exactly.
	RedirectURI string
	HTTPClient  *http.Client
	Now         func() time.Time
	Logf        func(format string, args ...any)
}

type tokenResponse struct {
	accessToken  string
	refreshToken string
	expiresIn    *float64
}

// AuthCodeLinker is the generic OAuth authorization-code (3LO) linker.
//
// GithubLinker already carries an authcode path, but it is GitHub's: GitHub
// endpoints, a GitHub login lookup, a hardcoded provider name. This is the
// same flow driven entirely by an OAuthProviderConfig, so a second provider
// is configuration rather than a fork.
//
// Deliberately a sibling rather than a refactor of that type. The GitHub path
// is the one that works in production today, and the value of generalizing
// it does not exceed the cost of breaking it.
type AuthCodeLinker struct {
	o AuthCodeLinkerOptions
}

// NewAuthCodeLinker builds a linker; it refuses a provider that is not an
// authorization-code provider.
func NewAuthCodeLinker(o AuthCodeLinkerOptions) (*AuthCodeLinker, error) {
	if o.Config.Kind != FlowAuthCode {
		return nil, fmt.Errorf("%s is not an authorization-code provider", o.Config.Name)
	}
	if o.HTTPClient == nil {
		o.HTTPClient = http.DefaultClient
	}
	if o.Now == nil {
		o.Now = time.Now
	}
	if o.Logf == nil {
		o.Logf = log.Printf
	}
	return &AuthCodeLinker{o: o}, nil
}

// Provider is the provider name this linker serves.
func (l *AuthCodeLinker) Provider() string { return l.o.Config.Name }

// StartAuthCode builds the URL the user's browser is sent to, carrying a
// signed state that binds this attempt to one subject and provider.
//
// The state is signed rather than stored, so nothing has to be cleaned up if
// the user abandons the flow, and a gateway restart mid-link does not strand
// them.
func (l *AuthCodeLinker) StartAuthCode(subject string) AuthCodeStart {
	cfg := l.o.Config
	state := githubapp.SignState(githubapp.OAuthStatePayload{Provider: cfg.Name, Subject: subject}, l.o.StateSecret, l.o.Now())

	scopeParam := cfg.ScopeParam
	if scopeParam == "" {
		// Standard OAuth uses `scope`; Slack requests a user token through
		// `user_scope`, so the parameter name comes from the config.
		scopeParam = "scope"
	}
	q := newSearchParams(cfg.AuthorizeURL)
	q.set("client_id", cfg.ClientID)
	q.set("redirect_uri", l.o.RedirectURI)
	q.set("state", state)
	q.set(scopeParam, strings.Join(cfg.Scopes, " "))
	q.set("response_type", "code")
	// Atlassian issues a refresh token only when consent is forced; without
	// it a re-link silently produces an access token that dies in an hour
	// with no way to renew it.
	q.set("prompt", "consent")
	// Provider-required extras, e.g. Atlassian's audience=api.atlassian.com,
	// without which the authorize endpoint rejects the request outright.
	for _, p := range cfg.AuthorizeParams {
		q.set(p.Key, p.Value)
	}
	if cfg.PKCE {
		q.set("code_challenge", l.codeChallenge(state))
		q.set("code_challenge_method", "S256")
	}
	return AuthCodeStart{Flow: "authcode", AuthorizeURL: q.url(), ExpiresInSeconds: AuthCodeStateTTLSeconds}
}

// CompleteAuthCode completes the flow from the provider's redirect.
//
// It returns ok=false rather than an error for every expected bad-request
// outcome -- a tampered, expired or replayed state, or the provider rejecting
// the code -- because those are routine callback abuse and expiry, not bugs.
// Same contract as GithubLinker's.
func (l *AuthCodeLinker) CompleteAuthCode(ctx context.Context, state, code string) (subject string, ok bool, err error) {
	// Same clock that signed it, so the TTL check is meaningful under an
	// injected clock.
	verified, valid := githubapp.VerifyState(state, l.o.StateSecret, AuthCodeStateTTLSeconds, l.o.Now())
	if !valid || verified.Provider != l.Provider() {
		return "", false, nil
	}
	params := []Param{
		{"grant_type", "authorization_code"},
		{"code", code},
		{"redirect_uri", l.o.RedirectURI},
	}
	if l.o.Config.PKCE {
		params = append(params, Param{"code_verifier", l.codeVerifier(state)})
	}
	tokens, err := l.exchange(ctx, params)
	if err != nil || tokens.accessToken == "" {
		return "", false, nil
	}
	if err := l.o.Store.Set(ctx, l.Provider(), verified.Subject, LinkedCredential{
		// Not a GitHub link, so there is no login to record. The field stays
		// on the record for the providers that do have one (docs/adr/0029).
		GithubLogin:  "",
		AccountID:    l.fetchAccountID(ctx, tokens.accessToken),
		Token:        tokens.accessToken,
		ExpiresAt:    l.expiryFrom(tokens.expiresIn),
		RefreshToken: tokens.refreshToken,
	}); err != nil {
		return "", false, err
	}
	return verified.Subject, true, nil
}

// GetValidToken returns a usable access token for subject, refreshing first
// if it is at or near expiry. "" means "not linked, or the link is dead" --
// the caller's cue to ask for a re-link.
func (l *AuthCodeLinker) GetValidToken(ctx context.Context, subject string) (string, error) {
	stored, err := l.o.Store.Get(ctx, l.Provider(), subject)
	if err != nil || stored == nil {
		return "", err
	}
	if exp, ok := parseISO(stored.ExpiresAt); ok && exp.Sub(l.o.Now()) > refreshSkewAuthCode {
		return stored.Token, nil
	}
	if stored.RefreshToken == "" {
		return "", nil
	}
	return l.refresh(ctx, subject, stored.RefreshToken), nil
}

// WaitForCompletion blocks until a credential lands for subject, or returns
// "" once timeout elapses -- letting the orchestrator hold a chat turn open
// across the browser round trip instead of making the user send another
// message.
//
// It reads the store directly, with no refresh logic: this is only ever
// called moments after the callback wrote, so a token it just stored is fresh
// by construction.
func (l *AuthCodeLinker) WaitForCompletion(ctx context.Context, subject string, timeout time.Duration) (string, error) {
	landed, err := l.o.Store.WaitForCompletion(ctx, l.Provider(), subject, timeout)
	if err != nil || landed == nil {
		return "", err
	}
	return landed.Token, nil
}

// GetLinkedAccountID answers WHO this subject linked, without requiring the
// access token to still be usable.
//
// A separate question from GetValidToken, for the reason ADR 0031 records: an
// access token that expired overnight does not unprove which account somebody
// controls, and answering the identity question with a token check made an
// expired link read as "nothing linked" and re-prompted on every turn.
func (l *AuthCodeLinker) GetLinkedAccountID(ctx context.Context, subject string) (string, error) {
	stored, err := l.o.Store.Get(ctx, l.Provider(), subject)
	if err != nil || stored == nil {
		return "", err
	}
	return stored.AccountID, nil
}

// refresh exchanges a refresh token for a new credential.
//
// ONE INVARIANT DOMINATES THIS METHOD, and it is the same one claudeauth's
// credential refresher is written around: for a provider that ROTATES
// (Atlassian does), the instant new tokens come back the old refresh token is
// dead. From that moment the response is the only living copy of the
// credential, so it must be persisted -- or, failing that, still handed to
// the caller and complained about loudly -- rather than dropped.
//
// Dropping it is precisely what produced the claude-remote re-authorization
// loop: the stored copy kept pointing at a spent refresh token, so every
// subsequent turn asked the user to link again.
//
// A refresh we did not complete leaves the stored credential exactly as it
// was, so a transient failure costs one request rather than the link.
func (l *AuthCodeLinker) refresh(ctx context.Context, subject, refreshToken string) string {
	tokens, err := l.exchange(ctx, []Param{{"grant_type", "refresh_token"}, {"refresh_token", refreshToken}})
	if err != nil || tokens.accessToken == "" {
		// Could not reach the provider, or it refused. The stored credential
		// is untouched and still whatever it was.
		return ""
	}

	// Backfills links made while the store dropped this field: they would
	// otherwise carry no account id until the user re-linked by hand.
	accountID := ""
	if existing, err := l.o.Store.Get(ctx, l.Provider(), subject); err == nil && existing != nil {
		accountID = existing.AccountID
	}
	if accountID == "" {
		accountID = l.fetchAccountID(ctx, tokens.accessToken)
	}
	// A provider that rotates returns a new refresh token; one that does not
	// omits it, and the existing one stays valid.
	nextRefresh := tokens.refreshToken
	if nextRefresh == "" && !l.o.Config.RotatesRefreshToken {
		nextRefresh = refreshToken
	}
	cred := LinkedCredential{
		AccountID:    accountID,
		Token:        tokens.accessToken,
		ExpiresAt:    l.expiryFrom(tokens.expiresIn),
		RefreshToken: nextRefresh,
	}
	if err := l.o.Store.Set(ctx, l.Provider(), subject, cred); err != nil {
		// The old refresh token is already spent, so failing quietly here
		// would strand the link. Hand the caller the token that works and
		// make the persistence failure impossible to miss.
		l.o.Logf("[identity-link] CRITICAL: refreshed %s for %s but could not persist it. "+
			"The previous refresh token is now spent, so the stored credential is dead and the user will be "+
			"asked to re-link. Cause: %v", l.Provider(), subject, err)
	}
	return cred.Token
}

func (l *AuthCodeLinker) exchange(ctx context.Context, params []Param) (tokenResponse, error) {
	cfg := l.o.Config
	fields := newOrderedFields()
	fields.set("client_id", cfg.ClientID)
	// A public client (Fastmail) has no secret, and sending an empty one is
	// not the same as sending none: a server may read it as a confidential
	// client presenting the wrong secret.
	if cfg.ClientSecret != "" {
		fields.set("client_secret", cfg.ClientSecret)
	}
	fields.set("redirect_uri", l.o.RedirectURI)
	for _, p := range params {
		fields.set(p.Key, p.Value)
	}
	// Slack's token endpoint accepts ONLY form encoding and rejects JSON; the
	// standard providers take JSON.
	form := cfg.TokenRequestEncoding == TokenEncodingForm
	var body []byte
	contentType := "application/json"
	if form {
		contentType = "application/x-www-form-urlencoded"
		body = []byte(fields.form())
	} else {
		body = fields.json()
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, cfg.TokenURL, bytes.NewReader(body))
	if err != nil {
		return tokenResponse{}, err
	}
	req.Header.Set("Content-Type", contentType)
	req.Header.Set("Accept", "application/json")
	res, err := l.o.HTTPClient.Do(req)
	if err != nil {
		return tokenResponse{}, err
	}
	defer res.Body.Close()
	if res.StatusCode < 200 || res.StatusCode > 299 {
		return tokenResponse{}, fmt.Errorf("%s token endpoint returned %d", cfg.Name, res.StatusCode)
	}
	var raw map[string]any
	if err := json.NewDecoder(io.LimitReader(res.Body, maxTokenResponseBytes)).Decode(&raw); err != nil {
		return tokenResponse{}, err
	}
	// Slack reports a failed exchange as HTTP 200 with ok:false, so a status
	// check alone would read the failure as an empty token.
	if cfg.ResultOkInBody {
		if okv, isBool := raw["ok"].(bool); isBool && !okv {
			errText := "unknown"
			if e, present := raw["error"]; present && e != nil {
				errText = fmt.Sprint(e)
			}
			return tokenResponse{}, fmt.Errorf("%s token endpoint error: %s", cfg.Name, errText)
		}
	}
	// Slack returns the bot token at the top level and the USER token -- the
	// one that searches as the caller -- under authed_user.
	source := raw
	if cfg.UserTokenFromAuthedUser {
		source, _ = raw["authed_user"].(map[string]any)
	}
	var out tokenResponse
	out.accessToken, _ = source["access_token"].(string)
	out.refreshToken, _ = source["refresh_token"].(string)
	if n, isNum := source["expires_in"].(float64); isNum {
		out.expiresIn = &n
	}
	return out, nil
}

// codeVerifier is the PKCE verifier (RFC 7636) for one authorization
// attempt, DERIVED from its signed state rather than stored.
//
// The state is already the one per-attempt value that survives the browser
// round trip, and it is deliberately not stored (see StartAuthCode), so the
// verifier is an HMAC of it under the state secret: the callback recomputes
// the same verifier from the state it is handed, and nobody without the
// secret can compute it from a state seen in a URL. That is the property PKCE
// needs, since the state travels through the browser and the verifier must
// not. 32 bytes of HMAC encode to 43 base64url characters: the RFC's minimum
// length, from its unreserved alphabet.
func (l *AuthCodeLinker) codeVerifier(state string) string {
	mac := hmac.New(sha256.New, []byte(l.o.StateSecret))
	mac.Write([]byte("pkce-verifier\x00" + l.Provider() + "\x00" + state))
	return base64.RawURLEncoding.EncodeToString(mac.Sum(nil))
}

// codeChallenge is the S256 challenge for codeVerifier(state).
func (l *AuthCodeLinker) codeChallenge(state string) string {
	sum := sha256.Sum256([]byte(l.codeVerifier(state)))
	return base64.RawURLEncoding.EncodeToString(sum[:])
}

// fetchAccountID is best-effort: a missing account id costs provenance,
// never the link.
func (l *AuthCodeLinker) fetchAccountID(ctx context.Context, token string) string {
	identity := l.o.Config.Identity
	if identity == nil {
		return ""
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, identity.URL, nil)
	if err != nil {
		return ""
	}
	req.Header.Set("Authorization", "Bearer "+token)
	req.Header.Set("Accept", "application/json")
	res, err := l.o.HTTPClient.Do(req)
	if err != nil {
		return ""
	}
	defer res.Body.Close()
	if res.StatusCode < 200 || res.StatusCode > 299 {
		return ""
	}
	var body map[string]any
	if err := json.NewDecoder(io.LimitReader(res.Body, maxTokenResponseBytes)).Decode(&body); err != nil {
		return ""
	}
	v, _ := body[identity.Field].(string)
	return v
}

// expiryFrom: a provider that omits expires_in is treated as already expired
// rather than as never expiring -- so the next read refreshes instead of
// presenting a token whose lifetime nobody knows.
func (l *AuthCodeLinker) expiryFrom(expiresIn *float64) string {
	now := l.o.Now()
	if (expiresIn == nil || *expiresIn <= 0) && l.o.Config.TokensDoNotExpire {
		// A provider whose tokens do not expire (default Slack user tokens)
		// must not be treated as instantly stale, which would re-prompt for a
		// link on every turn against a credential that still works.
		return isoTime(now.Add(100 * 365 * 24 * time.Hour))
	}
	var seconds float64
	if expiresIn != nil && *expiresIn > 0 {
		seconds = *expiresIn
	}
	return isoTime(time.UnixMilli(now.UnixMilli() + int64(seconds*1000)))
}

// searchParams mirrors `new URL(base)` + `url.searchParams.set(...)`:
// set replaces a key in place (keeping its first position) and the query is
// serialized with application/x-www-form-urlencoded rules, so the URL is
// byte-identical to the TypeScript gateway's.
type searchParams struct {
	base   string
	params orderedFields
}

func newSearchParams(base string) *searchParams {
	sp := &searchParams{base: base, params: newOrderedFields()}
	if i := strings.IndexByte(base, '?'); i >= 0 {
		sp.base = base[:i]
		for _, pair := range strings.Split(base[i+1:], "&") {
			if pair == "" {
				continue
			}
			k, v, _ := strings.Cut(pair, "=")
			sp.params.pairs = append(sp.params.pairs, Param{formUnescape(k), formUnescape(v)})
		}
	}
	return sp
}

func (sp *searchParams) set(k, v string) { sp.params.set(k, v) }

// SetSearchParams is `const u = new URL(base); u.searchParams.set(k, v)...;
// u.toString()` for each param in order.
func SetSearchParams(base string, params ...Param) string {
	sp := newSearchParams(base)
	for _, p := range params {
		sp.set(p.Key, p.Value)
	}
	return sp.url()
}

// FormBody is `new URLSearchParams({...}).toString()` for params in order.
func FormBody(params ...Param) string {
	f := newOrderedFields()
	for _, p := range params {
		f.set(p.Key, p.Value)
	}
	return f.form()
}

func (sp *searchParams) url() string {
	q := sp.params.form()
	if q == "" {
		return sp.base
	}
	return sp.base + "?" + q
}

// orderedFields is an insertion-ordered string map with JS object/
// URLSearchParams.set semantics (a re-set key keeps its first position).
type orderedFields struct{ pairs []Param }

func newOrderedFields() orderedFields { return orderedFields{} }

func (f *orderedFields) set(k, v string) {
	for i := range f.pairs {
		if f.pairs[i].Key == k {
			f.pairs[i].Value = v
			// URLSearchParams.set also removes later duplicates.
			out := f.pairs[:i+1]
			for _, p := range f.pairs[i+1:] {
				if p.Key != k {
					out = append(out, p)
				}
			}
			f.pairs = out
			return
		}
	}
	f.pairs = append(f.pairs, Param{k, v})
}

func (f orderedFields) form() string {
	var b strings.Builder
	for i, p := range f.pairs {
		if i > 0 {
			b.WriteByte('&')
		}
		b.WriteString(FormEscape(p.Key))
		b.WriteByte('=')
		b.WriteString(FormEscape(p.Value))
	}
	return b.String()
}

func (f orderedFields) json() []byte {
	var b bytes.Buffer
	b.WriteByte('{')
	for i, p := range f.pairs {
		if i > 0 {
			b.WriteByte(',')
		}
		k, _ := marshalNoEscape(p.Key)
		v, _ := marshalNoEscape(p.Value)
		b.Write(k)
		b.WriteByte(':')
		b.Write(v)
	}
	b.WriteByte('}')
	return b.Bytes()
}

func marshalNoEscape(v any) ([]byte, error) {
	var b bytes.Buffer
	enc := json.NewEncoder(&b)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(v); err != nil {
		return nil, err
	}
	return bytes.TrimRight(b.Bytes(), "\n"), nil
}

// FormEscape is the WHATWG application/x-www-form-urlencoded byte serializer
// (what URLSearchParams.toString uses): it keeps ASCII alphanumerics and
// `*-._`, turns space into `+` and percent-encodes everything else.
func FormEscape(s string) string {
	const hex = "0123456789ABCDEF"
	var b strings.Builder
	for i := 0; i < len(s); i++ {
		c := s[i]
		switch {
		case c >= 'a' && c <= 'z', c >= 'A' && c <= 'Z', c >= '0' && c <= '9', c == '*', c == '-', c == '.', c == '_':
			b.WriteByte(c)
		case c == ' ':
			b.WriteByte('+')
		default:
			b.WriteByte('%')
			b.WriteByte(hex[c>>4])
			b.WriteByte(hex[c&15])
		}
	}
	return b.String()
}

func formUnescape(s string) string {
	s = strings.ReplaceAll(s, "+", " ")
	var b strings.Builder
	for i := 0; i < len(s); i++ {
		if s[i] == '%' && i+2 < len(s) && isHexDigit(s[i+1]) && isHexDigit(s[i+2]) {
			b.WriteByte(unhex(s[i+1])<<4 | unhex(s[i+2]))
			i += 2
			continue
		}
		b.WriteByte(s[i])
	}
	return b.String()
}

func isHexDigit(c byte) bool {
	return c >= '0' && c <= '9' || c >= 'a' && c <= 'f' || c >= 'A' && c <= 'F'
}

func unhex(c byte) byte {
	switch {
	case c >= '0' && c <= '9':
		return c - '0'
	case c >= 'a' && c <= 'f':
		return c - 'a' + 10
	}
	return c - 'A' + 10
}
