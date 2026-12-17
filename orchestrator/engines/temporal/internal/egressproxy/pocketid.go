package egressproxy

// pocketIDPasskey: a Pocket ID passkey the proxy signs in with, so a browser
// in the agent pod arrives at Pocket ID already signed in and never holds the
// passkey or a session (docs/adr/0065 §5, core-controller's
// api/v1alpha2/egress_pocketidpasskey.go).
//
// The destination's origin is the Pocket ID instance (its APP_URL). The proxy:
//
//   - signs in itself: GET /api/webauthn/login/start (a challenge and the
//     short-lived __Host-session cookie), an ES256 WebAuthn assertion made
//     with the passkey for that challenge and origin, POST
//     /api/webauthn/login/finish. The answer sets __Host-access_token (a JWT)
//     and __Host-known_browser, which the proxy keeps and sends on later
//     logins. One login per passkey and origin at a time (Pocket ID rate
//     limits finish to one per 5s); the session is reused until shortly
//     before the JWT's exp, or until Pocket ID answers 401;
//   - sets __Host-access_token only on the requests an OIDC sign-in needs
//     (pocketIDInjects): GET and POST /authorize, GET /api/users/me, GET
//     /api/oidc/interactions/<id> and POST /api/oidc/interactions/<id>/complete.
//     Never on anything else: a session
//     on /api/webauthn/register/* or /api/api-keys would let the run enrol a
//     passkey of its own or mint an API key, and outlive the run;
//   - drops Pocket ID's session cookies (pocketIDCookies) from every request
//     the pod sends to that origin and every Set-Cookie for them in its
//     answers, so the pod can neither bring a session of its own nor keep
//     the proxy's.

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/sha256"
	"crypto/x509"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"regexp"
	"strings"
	"sync"
	"time"
)

type egressPocketIDPasskey struct {
	SecretKeyRef secretKeySelector `json:"secretKeyRef"`
}

// Pocket ID's cookies.
const (
	pocketIDAccessCookie       = "__Host-access_token"
	pocketIDSessionCookie      = "__Host-session"
	pocketIDKnownBrowserCookie = "__Host-known_browser"
	pocketIDReauthCookie       = "__Secure-reauthentication_token"
)

// pocketIDCookies are the cookies the pod may neither send to Pocket ID nor
// receive from it.
var pocketIDCookies = map[string]bool{
	pocketIDAccessCookie:       true,
	pocketIDSessionCookie:      true,
	pocketIDKnownBrowserCookie: true,
	pocketIDReauthCookie:       true,
}

const (
	pocketIDLoginStartPath  = "/api/webauthn/login/start"
	pocketIDLoginFinishPath = "/api/webauthn/login/finish"
	// pocketIDRefreshMargin: a session expiring sooner is replaced first.
	pocketIDRefreshMargin = 2 * time.Minute
	// pocketIDDefaultTTL is a session's lifetime when its JWT has no exp
	// (Pocket ID's default session is 60 minutes).
	pocketIDDefaultTTL = 55 * time.Minute
	// pocketIDRetryAfter: after a failed login, the same error is returned
	// for this long instead of trying again (finish is rate limited).
	pocketIDRetryAfter = 5 * time.Second
	// pocketIDTrustNewSession: a 401 from any path but /api/users/me does not
	// drop a session signed in less than this long ago. Such a 401 can mean
	// the request is bad (an expired interaction id) rather than the session,
	// and dropping a fresh session for it would sign in on every request
	// until the rate limit on login/finish fails them all.
	pocketIDTrustNewSession = 30 * time.Second
	// pocketIDLoginTimeout bounds one login (both requests).
	pocketIDLoginTimeout = 30 * time.Second
	// maxPocketIDBody bounds a login answer the proxy reads.
	maxPocketIDBody = 64 << 10
)

func pocketIDPasskeyPlaceholder(namespace string, ref secretKeySelector) string {
	return PlaceholderPrefix + "pocketidpasskey-" + placeholderDigest(namespace+"/"+ref.Name+"/"+ref.Key)
}

// pocketIDInteraction is the one path segment of an OIDC interaction id.
var pocketIDInteraction = regexp.MustCompile(`^[A-Za-z0-9_-]{1,128}$`)

// pocketIDInjects reports whether r is one of the requests that get the
// session: built in, not configurable. The path must arrive unescaped
// (RawPath empty), so an encoded slash can't make one path look like another.
//
// The routes are Pocket ID v2's (checked against v2.19.3,
// backend/internal/oidc/module.go): /authorize is a backend handler that
// needs the session, and the consent page completes through
// /api/oidc/interactions. Pocket ID v1's SPA instead called POST
// /api/oidc/authorize and /api/oidc/authorization-required, which v2 no
// longer routes; v1 is not supported. Recheck this list when upgrading
// Pocket ID.
func pocketIDInjects(r *http.Request) bool {
	if r.URL.RawPath != "" {
		return false
	}
	p := r.URL.Path
	switch {
	case p == "/authorize":
		return r.Method == http.MethodGet || r.Method == http.MethodPost
	case p == "/api/users/me":
		return r.Method == http.MethodGet
	case strings.HasPrefix(p, "/api/oidc/interactions/"):
		rest := strings.TrimPrefix(p, "/api/oidc/interactions/")
		// GET <id> loads the interaction (consent) page with optional auth,
		// hiding scopes a signed-in caller can't hold: read-only, and
		// without a session it renders as signed out. POST <id>/complete
		// finishes it.
		if id, ok := strings.CutSuffix(rest, "/complete"); ok {
			return r.Method == http.MethodPost && pocketIDInteraction.MatchString(id)
		}
		return r.Method == http.MethodGet && pocketIDInteraction.MatchString(rest)
	}
	return false
}

// pocketIDCandidate is the rule's pocketIDPasskey credential, if any.
func (r *rule) pocketIDCandidate() *authCandidate {
	for i := range r.auth {
		if r.auth[i].auth.PocketIDPasskey != nil {
			return &r.auth[i]
		}
	}
	return nil
}

// stripPocketIDCookies removes Pocket ID's session cookies from a request's
// Cookie headers, keeping every other cookie as sent, and adds the proxy's
// session when session is set.
func stripPocketIDCookies(h http.Header, session string) {
	var keep []string
	for _, line := range h.Values("Cookie") {
		for _, part := range strings.Split(line, ";") {
			part = strings.TrimSpace(part)
			if part == "" {
				continue
			}
			name, _, _ := strings.Cut(part, "=")
			if pocketIDCookies[strings.TrimSpace(name)] {
				continue
			}
			keep = append(keep, part)
		}
	}
	if session != "" {
		keep = append(keep, pocketIDAccessCookie+"="+session)
	}
	h.Del("Cookie")
	if len(keep) > 0 {
		h.Set("Cookie", strings.Join(keep, "; "))
	}
}

// stripPocketIDSetCookies removes Set-Cookie headers for Pocket ID's session
// cookies from a response.
func stripPocketIDSetCookies(h http.Header) {
	vs := h.Values("Set-Cookie")
	if len(vs) == 0 {
		return
	}
	var keep []string
	for _, v := range vs {
		name, _, _ := strings.Cut(v, "=")
		if !pocketIDCookies[strings.TrimSpace(name)] {
			keep = append(keep, v)
		}
	}
	h.Del("Set-Cookie")
	for _, v := range keep {
		h.Add("Set-Cookie", v)
	}
}

// pocketIDPasskey is a parsed passkey. Never logged.
type pocketIDPasskey struct {
	credentialID []byte
	key          *ecdsa.PrivateKey
	rpID         string
	userHandle   []byte
	signCount    uint32
	backupElig   bool
	backupState  bool
}

// decodeB64 takes standard or URL base64, padded or not.
func decodeB64(s string) ([]byte, error) {
	s = strings.TrimRight(strings.TrimSpace(s), "=")
	if strings.ContainsAny(s, "-_") {
		return base64.RawURLEncoding.DecodeString(s)
	}
	return base64.RawStdEncoding.DecodeString(s)
}

// parsePocketIDPasskey reads a passkey as Chrome's virtual authenticator
// exports it (WebAuthn.getCredentials).
func parsePocketIDPasskey(raw []byte) (*pocketIDPasskey, error) {
	var v struct {
		CredentialID      string `json:"credentialId"`
		PrivateKey        string `json:"privateKey"`
		RPID              string `json:"rpId"`
		UserHandle        string `json:"userHandle"`
		SignCount         uint32 `json:"signCount"`
		BackupEligibility bool   `json:"backupEligibility"`
		BackupState       bool   `json:"backupState"`
	}
	if err := json.Unmarshal(bytes.TrimSpace(raw), &v); err != nil {
		return nil, errors.New("not a passkey JSON object")
	}
	if v.CredentialID == "" || v.PrivateKey == "" || v.RPID == "" || v.UserHandle == "" {
		return nil, errors.New("passkey needs credentialId, privateKey, rpId and userHandle")
	}
	id, err := decodeB64(v.CredentialID)
	if err != nil || len(id) == 0 {
		return nil, errors.New("credentialId is not base64")
	}
	der, err := decodeB64(v.PrivateKey)
	if err != nil {
		return nil, errors.New("privateKey is not base64")
	}
	k, err := x509.ParsePKCS8PrivateKey(der)
	if err != nil {
		return nil, errors.New("privateKey is not a PKCS#8 key")
	}
	ec, ok := k.(*ecdsa.PrivateKey)
	if !ok || ec.Curve != elliptic.P256() {
		return nil, errors.New("privateKey is not an ES256 (P-256) key")
	}
	uh, err := decodeB64(v.UserHandle)
	if err != nil || len(uh) == 0 {
		return nil, errors.New("userHandle is not base64")
	}
	return &pocketIDPasskey{
		credentialID: id, key: ec, rpID: v.RPID, userHandle: uh, signCount: v.SignCount,
		backupElig: v.BackupEligibility,
		// Backup state without eligibility is invalid; Pocket ID refuses it.
		backupState: v.BackupEligibility && v.BackupState,
	}, nil
}

// WebAuthn authenticator data flags.
const (
	webauthnFlagUP = 0x01
	webauthnFlagUV = 0x04
	webauthnFlagBE = 0x08
	webauthnFlagBS = 0x10
)

// assertion is the PublicKeyCredential JSON for a login: the passkey's
// signature over the challenge, for origin.
func (p *pocketIDPasskey) assertion(origin, challenge string, counter uint32) ([]byte, error) {
	clientData, err := json.Marshal(struct {
		Type        string `json:"type"`
		Challenge   string `json:"challenge"`
		Origin      string `json:"origin"`
		CrossOrigin bool   `json:"crossOrigin"`
	}{"webauthn.get", challenge, origin, false})
	if err != nil {
		return nil, err
	}
	rpHash := sha256.Sum256([]byte(p.rpID))
	flags := byte(webauthnFlagUP | webauthnFlagUV)
	if p.backupElig {
		flags |= webauthnFlagBE
	}
	if p.backupState {
		flags |= webauthnFlagBS
	}
	authData := make([]byte, 0, 37)
	authData = append(authData, rpHash[:]...)
	authData = append(authData, flags)
	authData = binary.BigEndian.AppendUint32(authData, counter)
	cdHash := sha256.Sum256(clientData)
	signed := sha256.Sum256(append(append([]byte{}, authData...), cdHash[:]...))
	sig, err := ecdsa.SignASN1(rand.Reader, p.key, signed[:])
	if err != nil {
		return nil, err
	}
	b := base64.RawURLEncoding.EncodeToString
	id := b(p.credentialID)
	return json.Marshal(map[string]any{
		"id":    id,
		"rawId": id,
		"type":  "public-key",
		"response": map[string]string{
			"clientDataJSON":    b(clientData),
			"authenticatorData": b(authData),
			"signature":         b(sig),
			"userHandle":        b(p.userHandle),
		},
		"clientExtensionResults": map[string]any{},
	})
}

// pocketIDSession is a signed-in session. token never leaves the proxy except
// as the injected cookie.
type pocketIDSession struct {
	token        string
	expires      time.Time
	signedIn     time.Time
	knownBrowser string
}

type pocketIDFlight struct {
	done    chan struct{}
	session *pocketIDSession
	err     error
}

type pocketIDFailure struct {
	err error
	at  time.Time
}

// pocketIDLogins signs in with passkeys and caches the sessions, per passkey
// Secret key and Pocket ID origin.
type pocketIDLogins struct {
	store   Store
	now     func() time.Time
	metrics *Metrics
	log     *slog.Logger

	mu       sync.Mutex
	sessions map[string]*pocketIDSession
	browsers map[string]string // key -> __Host-known_browser, kept across sessions
	flights  map[string]*pocketIDFlight
	failed   map[string]pocketIDFailure
}

func newPocketIDLogins(st Store, metrics *Metrics, log *slog.Logger) *pocketIDLogins {
	return &pocketIDLogins{store: st, now: time.Now, metrics: metrics, log: log,
		sessions: map[string]*pocketIDSession{}, browsers: map[string]string{}, flights: map[string]*pocketIDFlight{}, failed: map[string]pocketIDFailure{}}
}

func pocketIDKey(cand *authCandidate, origin string) string {
	ref := cand.auth.PocketIDPasskey.SecretKeyRef
	return cand.namespace + "/" + ref.Name + "/" + ref.Key + "|" + origin
}

// session is a session for cand on origin, signing in when there is none or
// it is about to expire. Concurrent callers share one login. rt carries the
// login requests (the proxy's upstream transport, so the dial guard applies);
// ctx must carry the rule's allowPrivateKey.
func (p *pocketIDLogins) session(ctx context.Context, cand *authCandidate, origin string, rt http.RoundTripper) (string, *pocketIDSession, error) {
	key := pocketIDKey(cand, origin)
	now := p.now()
	p.mu.Lock()
	if s := p.sessions[key]; s != nil && now.Before(s.expires.Add(-pocketIDRefreshMargin)) {
		p.mu.Unlock()
		return key, s, nil
	}
	if f, ok := p.failed[key]; ok && now.Sub(f.at) < pocketIDRetryAfter {
		p.mu.Unlock()
		return key, nil, f.err
	}
	if f, ok := p.flights[key]; ok {
		p.mu.Unlock()
		select {
		case <-f.done:
			return key, f.session, f.err
		case <-ctx.Done():
			return key, nil, ctx.Err()
		}
	}
	f := &pocketIDFlight{done: make(chan struct{})}
	p.flights[key] = f
	browser := p.browsers[key]
	p.mu.Unlock()

	// Detached from the request: a client that goes away must not waste a
	// rate-limited login halfway.
	lctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), pocketIDLoginTimeout)
	f.session, f.err = p.login(lctx, cand, origin, browser, rt)
	cancel()

	p.mu.Lock()
	delete(p.flights, key)
	if f.err == nil {
		p.sessions[key] = f.session
		if f.session.knownBrowser != "" {
			p.browsers[key] = f.session.knownBrowser
		}
		delete(p.failed, key)
	} else {
		delete(p.sessions, key)
		p.failed[key] = pocketIDFailure{err: f.err, at: p.now()}
	}
	p.mu.Unlock()
	close(f.done)
	outcome := "ok"
	if f.err != nil {
		outcome = "error"
	}
	p.metrics.inc("aktis_egress_pocketid_logins_total", "outcome", outcome)
	return key, f.session, f.err
}

// invalidate drops the session for key if it is still token (Pocket ID
// answered 401 to it on path), so the next request signs in again. A 401
// from /api/users/me always drops it: that route answers 401 only for a bad
// session. Any other 401 drops it only once it is pocketIDTrustNewSession
// old, so a route that refuses a valid session cannot force a login per
// request.
func (p *pocketIDLogins) invalidate(key, token, path string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	s := p.sessions[key]
	if s == nil || s.token != token {
		return
	}
	if path != "/api/users/me" && p.now().Sub(s.signedIn) < pocketIDTrustNewSession {
		p.log.Warn("pocketIDPasskey: 401 to a session just signed in; keeping it", "path", path)
		return
	}
	delete(p.sessions, key)
}

func pocketIDErr(format string, args ...any) error {
	return &credentialError{msg: "pocketIDPasskey: " + fmt.Sprintf(format, args...)}
}

// login runs one WebAuthn login against origin.
func (p *pocketIDLogins) login(ctx context.Context, cand *authCandidate, origin, knownBrowser string, rt http.RoundTripper) (*pocketIDSession, error) {
	ref := cand.auth.PocketIDPasskey.SecretKeyRef
	raw, err := p.store.SecretValue(ctx, cand.namespace, ref.Name, ref.Key)
	if err != nil {
		return nil, pocketIDErr("secretKeyRef %s/%s: %v", cand.namespace, ref.Name, err)
	}
	pk, err := parsePocketIDPasskey(raw)
	if err != nil {
		return nil, pocketIDErr("secretKeyRef %s/%s: %v", cand.namespace, ref.Name, err)
	}
	hc := &http.Client{Transport: rt, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	withBrowser := func(req *http.Request) {
		if knownBrowser != "" {
			req.AddCookie(&http.Cookie{Name: pocketIDKnownBrowserCookie, Value: knownBrowser})
		}
	}

	// 1. The challenge.
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, origin+pocketIDLoginStartPath, nil)
	if err != nil {
		return nil, pocketIDErr("%v", err)
	}
	req.Header.Set("Accept", "application/json")
	withBrowser(req)
	res, err := hc.Do(req)
	if err != nil {
		return nil, pocketIDErr("login start: %v", err)
	}
	body, _ := io.ReadAll(io.LimitReader(res.Body, maxPocketIDBody))
	_ = res.Body.Close()
	if res.StatusCode != http.StatusOK {
		return nil, pocketIDErr("login start: %d %s", res.StatusCode, truncate(string(body), 200))
	}
	var opts struct {
		Challenge string `json:"challenge"`
		RPID      string `json:"rpId"`
		PublicKey *struct {
			Challenge string `json:"challenge"`
			RPID      string `json:"rpId"`
		} `json:"publicKey"`
	}
	if err := json.Unmarshal(body, &opts); err != nil {
		return nil, pocketIDErr("login start: not JSON")
	}
	if opts.PublicKey != nil {
		opts.Challenge, opts.RPID = opts.PublicKey.Challenge, opts.PublicKey.RPID
	}
	challenge := strings.TrimRight(opts.Challenge, "=")
	if challenge == "" {
		return nil, pocketIDErr("login start: no challenge")
	}
	if opts.RPID != "" && opts.RPID != pk.rpID {
		return nil, pocketIDErr("Pocket ID's rpId %q is not the passkey's %q", opts.RPID, pk.rpID)
	}
	var session string
	for _, c := range res.Cookies() {
		if c.Name == pocketIDSessionCookie {
			session = c.Value
		}
	}
	if session == "" {
		return nil, pocketIDErr("login start set no %s cookie", pocketIDSessionCookie)
	}

	// 2. The assertion. Pocket ID ignores the counter; a clock keeps it
	// increasing anyway.
	counter := pk.signCount + 1
	if c := uint32(p.now().Unix()); c > counter {
		counter = c
	}
	assertion, err := pk.assertion(origin, challenge, counter)
	if err != nil {
		return nil, pocketIDErr("signing: %v", err)
	}
	req, err = http.NewRequestWithContext(ctx, http.MethodPost, origin+pocketIDLoginFinishPath, bytes.NewReader(assertion))
	if err != nil {
		return nil, pocketIDErr("%v", err)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json")
	req.Header.Set("Origin", origin)
	req.AddCookie(&http.Cookie{Name: pocketIDSessionCookie, Value: session})
	withBrowser(req)
	res, err = hc.Do(req)
	if err != nil {
		return nil, pocketIDErr("login finish: %v", err)
	}
	body, _ = io.ReadAll(io.LimitReader(res.Body, maxPocketIDBody))
	_ = res.Body.Close()
	if res.StatusCode/100 != 2 {
		return nil, pocketIDErr("login finish: %d %s", res.StatusCode, truncate(string(body), 200))
	}
	s := &pocketIDSession{knownBrowser: knownBrowser, signedIn: p.now()}
	for _, c := range res.Cookies() {
		switch c.Name {
		case pocketIDAccessCookie:
			s.token = c.Value
		case pocketIDKnownBrowserCookie:
			s.knownBrowser = c.Value
		}
	}
	if s.token == "" {
		return nil, pocketIDErr("login finish set no %s cookie", pocketIDAccessCookie)
	}
	s.expires = jwtExpiry(s.token)
	if s.expires.IsZero() {
		s.expires = p.now().Add(pocketIDDefaultTTL)
	}
	p.log.Info("pocketIDPasskey: signed in", "origin", origin, "secret", cand.namespace+"/"+ref.Name, "expires", s.expires)
	return s, nil
}

// jwtExpiry is a JWT's exp, read without verifying it (Pocket ID verifies;
// the proxy only needs to know when to sign in again). Zero when absent.
func jwtExpiry(token string) time.Time {
	parts := strings.Split(token, ".")
	if len(parts) != 3 {
		return time.Time{}
	}
	payload, err := base64.RawURLEncoding.DecodeString(strings.TrimRight(parts[1], "="))
	if err != nil {
		return time.Time{}
	}
	var claims struct {
		Exp json.Number `json:"exp"`
	}
	if json.Unmarshal(payload, &claims) != nil || claims.Exp == "" {
		return time.Time{}
	}
	f, err := claims.Exp.Float64()
	if err != nil || f <= 0 {
		return time.Time{}
	}
	return time.Unix(int64(f), 0)
}

// pocketIDResponse strips Pocket ID's session cookies from an answer, and
// after a 401 to an injected session (token non-empty) on path may drop
// that session (see invalidate).
func (s *Server) pocketIDResponse(key, token, path string) func(*http.Response) error {
	return func(res *http.Response) error {
		if token != "" && res.StatusCode == http.StatusUnauthorized {
			s.creds.pocketID.invalidate(key, token, path)
		}
		stripPocketIDSetCookies(res.Header)
		return nil
	}
}

// pocketIDRequest prepares a request to a pocketIDPasskey destination. On the
// paths that get the session it signs in (or reuses the session) and returns
// the token to set; on every request it returns a response hook that strips
// Pocket ID's cookies, run after next. ok false means it has answered the
// request itself (no session could be had).
func (s *Server) pocketIDRequest(w http.ResponseWriter, r *http.Request, id *runIdentity, cand *authCandidate, target *url.URL, rt http.RoundTripper, next func(*http.Response) error) (string, func(*http.Response) error, bool) {
	fail := func(msg string) (string, func(*http.Response) error, bool) {
		s.metrics.inc("aktis_egress_credential_errors_total", "source", cand.auth.sourceKind())
		s.log.Warn("egress credential unavailable", "run", id.name(), "host", target.Hostname(), "source", cand.auth.sourceKind(), "error", msg)
		http.Error(w, "aktis egress proxy: no credential for "+target.Hostname()+": "+msg, http.StatusBadGateway)
		return "", nil, false
	}
	if target.Scheme != "https" {
		return fail("pocketIDPasskey needs an https origin")
	}
	var key, token string
	if pocketIDInjects(r) {
		k, sess, err := s.creds.pocketID.session(r.Context(), cand, "https://"+target.Host, rt)
		if err != nil {
			msg := "credential unavailable"
			var ce *credentialError
			if errors.As(err, &ce) {
				msg = ce.msg
			}
			return fail(msg)
		}
		key, token = k, sess.token
		s.metrics.inc("aktis_egress_injections_total", "source", cand.auth.sourceKind())
		s.log.Info("egress request", "run", id.name(), "host", target.Hostname(), "method", r.Method, "path", r.URL.Path, "auth", cand.auth.sourceKind())
	}
	hook := s.pocketIDResponse(key, token, r.URL.Path)
	if next != nil {
		strip := hook
		hook = func(res *http.Response) error {
			if err := next(res); err != nil {
				return err
			}
			return strip(res)
		}
	}
	return token, hook, true
}
