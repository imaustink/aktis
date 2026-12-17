package egressproxy

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/rsa"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

const (
	testPocketRPID   = "pocket-id.test"
	testPocketUserID = "5f1d1c9e-glyph-agent"
)

// testPasskey is a passkey as Chrome's virtual authenticator exports it, and
// the public key a Pocket ID would have stored for it.
func testPasskey(t *testing.T, extra map[string]any) (string, *ecdsa.PublicKey, []byte) {
	t.Helper()
	k, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	der, err := x509.MarshalPKCS8PrivateKey(k)
	if err != nil {
		t.Fatal(err)
	}
	id := make([]byte, 16)
	_, _ = rand.Read(id)
	v := map[string]any{
		"credentialId":         base64.StdEncoding.EncodeToString(id),
		"isResidentCredential": true,
		"rpId":                 testPocketRPID,
		"privateKey":           base64.StdEncoding.EncodeToString(der),
		"userHandle":           base64.StdEncoding.EncodeToString([]byte(testPocketUserID)),
		"signCount":            3,
	}
	for key, val := range extra {
		v[key] = val
	}
	raw, _ := json.Marshal(v)
	return string(raw), &k.PublicKey, id
}

func testJWT(exp time.Time, n int) string {
	b := base64.RawURLEncoding.EncodeToString
	return b([]byte(`{"alg":"ES256","typ":"JWT"}`)) + "." + b([]byte(fmt.Sprintf(`{"sub":"glyph-agent","exp":%d,"n":%d}`, exp.Unix(), n))) + ".sig"
}

// fakePocketID implements Pocket ID's passkey login closely enough to check
// the proxy's assertion the way go-webauthn does, and records what the other
// endpoints were sent.
type fakePocketID struct {
	*httptest.Server
	t        *testing.T
	pub      *ecdsa.PublicKey
	credID   []byte
	wantBE   bool
	ttl      time.Duration
	finishIn time.Duration // a slow finish, to make logins overlap
	// appURL is Pocket ID's APP_URL, the origin a login must name. Empty:
	// the fake's own address.
	appURL string

	mu           sync.Mutex
	challenges   map[string]string // __Host-session -> challenge
	starts       int
	logins       int
	knownBrowser []string // the __Host-known_browser each login start carried
	revoked      map[string]bool
	refused      map[string]bool // paths that answer 401 whatever the session
	finishStatus int
	seen         []fakePocketRequest
}

type fakePocketRequest struct {
	method, path, cookie string
}

// newFakePocketID starts the fake; configure (optional) runs before it serves.
func newFakePocketID(t *testing.T, pub *ecdsa.PublicKey, credID []byte, configure func(*fakePocketID)) *fakePocketID {
	f := &fakePocketID{t: t, pub: pub, credID: credID, ttl: time.Hour, challenges: map[string]string{}, revoked: map[string]bool{}, refused: map[string]bool{}}
	if configure != nil {
		configure(f)
	}
	f.Server = httptest.NewTLSServer(http.HandlerFunc(f.serve))
	t.Cleanup(f.Close)
	return f
}

func (f *fakePocketID) origin() string {
	if f.appURL != "" {
		return f.appURL
	}
	return "https://" + f.Listener.Addr().String()
}

func (f *fakePocketID) pool() *x509.CertPool {
	p := x509.NewCertPool()
	p.AddCert(f.Certificate())
	return p
}

func (f *fakePocketID) setTTL(d time.Duration) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.ttl = d
}

func (f *fakePocketID) counts() (starts, logins int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.starts, f.logins
}

func (f *fakePocketID) last() fakePocketRequest {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.seen[len(f.seen)-1]
}

func cookieValue(r *http.Request, name string) string {
	if c, err := r.Cookie(name); err == nil {
		return c.Value
	}
	return ""
}

func (f *fakePocketID) serve(w http.ResponseWriter, r *http.Request) {
	switch r.URL.Path {
	case pocketIDLoginStartPath:
		if r.Method != http.MethodGet {
			http.Error(w, "method", http.StatusMethodNotAllowed)
			return
		}
		c := make([]byte, 32)
		_, _ = rand.Read(c)
		challenge := base64.RawURLEncoding.EncodeToString(c)
		sid := base64.RawURLEncoding.EncodeToString(c[:8])
		f.mu.Lock()
		f.starts++
		f.challenges[sid] = challenge
		f.knownBrowser = append(f.knownBrowser, cookieValue(r, pocketIDKnownBrowserCookie))
		f.mu.Unlock()
		http.SetCookie(w, &http.Cookie{Name: pocketIDSessionCookie, Value: sid, Path: "/", Secure: true, HttpOnly: true, MaxAge: 60})
		w.Header().Set("Content-Type", "application/json")
		fmt.Fprintf(w, `{"challenge":%q,"timeout":60000,"rpId":%q,"userVerification":"preferred"}`, challenge, testPocketRPID)
		return
	case pocketIDLoginFinishPath:
		if err := f.verify(r); err != nil {
			f.t.Errorf("fake Pocket ID: login refused: %v", err)
			http.Error(w, `{"error":"`+err.Error()+`"}`, http.StatusBadRequest)
			return
		}
		if f.finishIn > 0 {
			time.Sleep(f.finishIn)
		}
		f.mu.Lock()
		if f.finishStatus != 0 {
			st := f.finishStatus
			f.mu.Unlock()
			http.Error(w, `{"error":"Too many requests"}`, st)
			return
		}
		f.logins++
		n, ttl := f.logins, f.ttl
		f.mu.Unlock()
		http.SetCookie(w, &http.Cookie{Name: pocketIDAccessCookie, Value: testJWT(time.Now().Add(ttl), n), Path: "/", Secure: true, HttpOnly: true})
		http.SetCookie(w, &http.Cookie{Name: pocketIDKnownBrowserCookie, Value: fmt.Sprintf("kb-%d", n), Path: "/", Secure: true, HttpOnly: true})
		w.Header().Set("Content-Type", "application/json")
		fmt.Fprint(w, `{"id":"glyph-agent","username":"glyph-agent"}`)
		return
	}
	f.mu.Lock()
	f.seen = append(f.seen, fakePocketRequest{method: r.Method, path: r.URL.Path, cookie: r.Header.Get("Cookie")})
	revoked := f.revoked[cookieValue(r, pocketIDAccessCookie)] || f.refused[r.URL.Path]
	f.mu.Unlock()
	// Every answer tries to hand the client a session; the proxy must strip
	// those and keep the rest.
	http.SetCookie(w, &http.Cookie{Name: pocketIDAccessCookie, Value: "leaked", Path: "/"})
	http.SetCookie(w, &http.Cookie{Name: pocketIDReauthCookie, Value: "leaked", Path: "/"})
	http.SetCookie(w, &http.Cookie{Name: "theme", Value: "dark", Path: "/"})
	if revoked {
		http.Error(w, "unauthorized", http.StatusUnauthorized)
		return
	}
	fmt.Fprintf(w, "ok %s %s", r.Method, r.URL.Path)
}

func b64url(s string) ([]byte, error) { return base64.RawURLEncoding.DecodeString(s) }

// verify checks an assertion the way go-webauthn (Pocket ID) does.
func (f *fakePocketID) verify(r *http.Request) error {
	if r.Method != http.MethodPost {
		return fmt.Errorf("method %s", r.Method)
	}
	if o := r.Header.Get("Origin"); o != "" && o != f.origin() {
		return fmt.Errorf("origin header %q", o)
	}
	f.mu.Lock()
	challenge, ok := f.challenges[cookieValue(r, pocketIDSessionCookie)]
	delete(f.challenges, cookieValue(r, pocketIDSessionCookie))
	f.mu.Unlock()
	if !ok {
		return fmt.Errorf("no login session")
	}
	var body struct {
		ID       string `json:"id"`
		RawID    string `json:"rawId"`
		Type     string `json:"type"`
		Response struct {
			ClientDataJSON    string `json:"clientDataJSON"`
			AuthenticatorData string `json:"authenticatorData"`
			Signature         string `json:"signature"`
			UserHandle        string `json:"userHandle"`
		} `json:"response"`
		ClientExtensionResults map[string]any `json:"clientExtensionResults"`
	}
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		return err
	}
	if body.Type != "public-key" || body.ClientExtensionResults == nil {
		return fmt.Errorf("type %q", body.Type)
	}
	rawID, err := b64url(body.RawID)
	if err != nil || !bytes.Equal(rawID, f.credID) || body.ID != body.RawID {
		return fmt.Errorf("credential id")
	}
	uh, err := b64url(body.Response.UserHandle)
	if err != nil || string(uh) != testPocketUserID {
		return fmt.Errorf("userHandle %q", uh)
	}
	cdj, err := b64url(body.Response.ClientDataJSON)
	if err != nil {
		return err
	}
	var cd struct {
		Type        string `json:"type"`
		Challenge   string `json:"challenge"`
		Origin      string `json:"origin"`
		CrossOrigin *bool  `json:"crossOrigin"`
	}
	if err := json.Unmarshal(cdj, &cd); err != nil {
		return err
	}
	if cd.Type != "webauthn.get" || cd.Challenge != challenge || cd.Origin != f.origin() || (cd.CrossOrigin != nil && *cd.CrossOrigin) {
		return fmt.Errorf("clientData %s", cdj)
	}
	ad, err := b64url(body.Response.AuthenticatorData)
	if err != nil || len(ad) < 37 {
		return fmt.Errorf("authenticatorData")
	}
	rp := sha256.Sum256([]byte(testPocketRPID))
	if !bytes.Equal(ad[:32], rp[:]) {
		return fmt.Errorf("rpIdHash")
	}
	flags := ad[32]
	if flags&webauthnFlagUP == 0 || flags&webauthnFlagUV == 0 {
		return fmt.Errorf("flags %#x: UP and UV required", flags)
	}
	if (flags&webauthnFlagBE != 0) != f.wantBE {
		return fmt.Errorf("flags %#x: BE differs from the stored credential", flags)
	}
	if flags&webauthnFlagBS != 0 && flags&webauthnFlagBE == 0 {
		return fmt.Errorf("flags %#x: BS without BE", flags)
	}
	_ = binary.BigEndian.Uint32(ad[33:37]) // the counter: ignored, as Pocket ID does
	sig, err := b64url(body.Response.Signature)
	if err != nil {
		return err
	}
	cdHash := sha256.Sum256(cdj)
	digest := sha256.Sum256(append(append([]byte{}, ad...), cdHash[:]...))
	if !ecdsa.VerifyASN1(f.pub, digest[:], sig) {
		return fmt.Errorf("signature does not verify")
	}
	return nil
}

func pocketPolicy(h *harness, f *fakePocketID) {
	h.store.addPolicy("pocket-id", egressDestination{
		Origin: f.origin(),
		Auth:   &egressAuth{PocketIDPasskey: &egressPocketIDPasskey{SecretKeyRef: secretKeySelector{Name: "glyph-agent-passkey", Key: "credential.json"}}},
	})
}

func send(t *testing.T, c *http.Client, method, rawurl, cookie string) (*http.Response, string) {
	t.Helper()
	req, _ := http.NewRequest(method, rawurl, nil)
	if cookie != "" {
		req.Header.Set("Cookie", cookie)
	}
	res, err := c.Do(req)
	if err != nil {
		t.Fatalf("%s %s: %v", method, rawurl, err)
	}
	defer res.Body.Close()
	b, _ := io.ReadAll(res.Body)
	return res, string(b)
}

func setCookieNames(res *http.Response) []string {
	var out []string
	for _, c := range res.Cookies() {
		out = append(out, c.Name)
	}
	return out
}

func TestPocketIDPasskeySignsInAndInjectsOnlyOnItsPaths(t *testing.T) {
	passkey, pub, credID := testPasskey(t, nil)
	f := newFakePocketID(t, pub, credID, nil)
	h := newHarness(t, f.pool(), nil)
	h.store.setSecret("glyph-agent-passkey", "credential.json", passkey)
	pocketPolicy(h, f)
	h.store.addRun("run-a", false, nil, "pocket-id")
	c := h.runClient("run-a")
	podCookies := "__Host-access_token=pod-own; theme=light; __Host-session=pod-session; __Host-known_browser=pod-kb; __Secure-reauthentication_token=pod-reauth"

	var session string
	for _, tc := range []struct{ method, path string }{
		{http.MethodGet, "/api/users/me"},
		{http.MethodGet, "/authorize?client_id=glyph&redirect_uri=https%3A%2F%2Fpr-1.glyph.test%2Fcb"},
		{http.MethodPost, "/authorize"},
		{http.MethodPost, "/api/oidc/interactions/abc-123_x/complete"},
	} {
		res, body := send(t, c, tc.method, f.URL+tc.path, podCookies)
		if res.StatusCode != 200 || !strings.HasPrefix(body, "ok ") {
			t.Fatalf("%s %s: %d %q", tc.method, tc.path, res.StatusCode, body)
		}
		got := f.last().cookie
		if !strings.Contains(got, "theme=light") {
			t.Errorf("%s %s: the pod's other cookies were not kept: %q", tc.method, tc.path, got)
		}
		for _, bad := range []string{"pod-own", "pod-session", "pod-kb", "pod-reauth"} {
			if strings.Contains(got, bad) {
				t.Errorf("%s %s: forwarded the pod's own Pocket ID cookie: %q", tc.method, tc.path, got)
			}
		}
		_, tok, ok := strings.Cut(got, pocketIDAccessCookie+"=")
		if !ok || tok == "" {
			t.Fatalf("%s %s: no session injected: %q", tc.method, tc.path, got)
		}
		if session == "" {
			session = tok
		} else if tok != session {
			t.Errorf("%s %s: a new session instead of the cached one", tc.method, tc.path)
		}
		for _, n := range setCookieNames(res) {
			if pocketIDCookies[n] {
				t.Errorf("%s %s: Set-Cookie %s reached the pod", tc.method, tc.path, n)
			}
		}
		if names := setCookieNames(res); len(names) != 1 || names[0] != "theme" {
			t.Errorf("%s %s: other Set-Cookies not kept: %v", tc.method, tc.path, names)
		}
	}
	if _, logins := f.counts(); logins != 1 {
		t.Fatalf("logins = %d, want 1", logins)
	}
	if h.metrics.Get(`aktis_egress_injections_total{source="pocketIDPasskey"}`) != 4 {
		t.Fatal("injections not counted")
	}

	// Everything else on the origin gets no session, above all what could
	// enrol a passkey or mint an API key, and never the pod's own cookies.
	for _, tc := range []struct{ method, path string }{
		{http.MethodPost, "/api/webauthn/register/start"},
		{http.MethodGet, "/api/webauthn/register/start"},
		{http.MethodPost, "/api/webauthn/register/finish"},
		{http.MethodPost, "/api/api-keys"},
		{http.MethodGet, "/api/api-keys"},
		{http.MethodDelete, "/api/api-keys/1"},
		{http.MethodPut, "/api/users/me"},
		{http.MethodGet, "/api/users/me/"},
		{http.MethodGet, "/authorize/"},
		{http.MethodPut, "/authorize"},
		{http.MethodGet, "/api/oidc/interactions/abc/complete"},
		{http.MethodPost, "/api/oidc/interactions/a%2F..%2F..%2Fapi-keys/complete"},
		{http.MethodPost, "/api/oidc/interactions//complete"},
		{http.MethodGet, "/settings/account"},
	} {
		res, _ := send(t, c, tc.method, f.URL+tc.path, podCookies)
		got := f.last()
		if strings.Contains(got.cookie, pocketIDAccessCookie) || strings.Contains(got.cookie, "pod-") {
			t.Errorf("%s %s: forwarded a Pocket ID session: %q", tc.method, tc.path, got.cookie)
		}
		if got.cookie != "theme=light" {
			t.Errorf("%s %s: cookies %q, want the pod's other cookies only", tc.method, tc.path, got.cookie)
		}
		for _, n := range setCookieNames(res) {
			if pocketIDCookies[n] {
				t.Errorf("%s %s: Set-Cookie %s reached the pod", tc.method, tc.path, n)
			}
		}
	}
	// A request with no cookies at all goes out with none.
	send(t, c, http.MethodGet, f.URL+"/api/application-configuration", "")
	if got := f.last().cookie; got != "" {
		t.Errorf("cookies invented: %q", got)
	}
	if starts, logins := f.counts(); starts != 1 || logins != 1 {
		t.Fatalf("starts, logins = %d, %d, want 1, 1", starts, logins)
	}
}

// On the scheme's default port the origin a login names is APP_URL as a
// browser serializes it, with no ":443" (the intercept drops the default port
// from the target), or Pocket ID refuses the assertion. The other tests run
// the fake on a non-default port, where the port belongs in the origin.
func TestPocketIDPasskeyOriginOnTheDefaultPort(t *testing.T) {
	passkey, pub, credID := testPasskey(t, nil)
	f := newFakePocketID(t, pub, credID, func(f *fakePocketID) { f.appURL = "https://pocket-id.example.com" })
	h := newHarness(t, f.pool(), nil)
	addr := f.Listener.Addr().String()
	h.server.upstream.DialContext = func(ctx context.Context, network, _ string) (net.Conn, error) {
		return (&net.Dialer{}).DialContext(ctx, network, addr)
	}
	h.server.upstream.TLSClientConfig = &tls.Config{RootCAs: f.pool(), ServerName: "example.com"}
	h.store.setSecret("glyph-agent-passkey", "credential.json", passkey)
	pocketPolicy(h, f)
	h.store.addRun("run-a", false, nil, "pocket-id")
	if res, body := send(t, h.runClient("run-a"), http.MethodGet, "https://pocket-id.example.com/api/users/me", ""); res.StatusCode != 200 || !strings.HasPrefix(body, "ok ") {
		t.Fatalf("%d %q", res.StatusCode, body)
	}
	if !strings.Contains(f.last().cookie, pocketIDAccessCookie+"=") {
		t.Fatalf("no session injected: %q", f.last().cookie)
	}
}

func TestPocketIDPasskeySignsInAgainBeforeExpiryAndAfter401(t *testing.T) {
	passkey, pub, credID := testPasskey(t, nil)
	f := newFakePocketID(t, pub, credID, nil)
	h := newHarness(t, f.pool(), nil)
	h.store.setSecret("glyph-agent-passkey", "credential.json", passkey)
	pocketPolicy(h, f)
	h.store.addRun("run-a", false, nil, "pocket-id")
	c := h.runClient("run-a")
	tokenSent := func() string {
		_, tok, _ := strings.Cut(f.last().cookie, pocketIDAccessCookie+"=")
		return tok
	}

	// A session inside the refresh margin is replaced before use.
	f.setTTL(time.Minute)
	send(t, c, http.MethodGet, f.URL+"/api/users/me", "")
	first := tokenSent()
	send(t, c, http.MethodGet, f.URL+"/api/users/me", "")
	second := tokenSent()
	if first == "" || second == "" || first == second {
		t.Fatalf("expected a fresh session: %q then %q", first, second)
	}
	if _, logins := f.counts(); logins != 2 {
		t.Fatalf("logins = %d, want 2", logins)
	}
	// The known-browser cookie of a login goes with the next one.
	f.mu.Lock()
	kb := append([]string(nil), f.knownBrowser...)
	f.mu.Unlock()
	if len(kb) != 2 || kb[0] != "" || kb[1] != "kb-1" {
		t.Fatalf("known browser cookies sent = %q", kb)
	}

	// A long session is reused, until Pocket ID answers 401 to it.
	f.setTTL(time.Hour)
	send(t, c, http.MethodGet, f.URL+"/api/users/me", "")
	long := tokenSent()
	send(t, c, http.MethodGet, f.URL+"/authorize", "")
	if tokenSent() != long {
		t.Fatal("a valid session was not reused")
	}
	f.mu.Lock()
	f.revoked[long] = true
	f.mu.Unlock()
	if res, _ := send(t, c, http.MethodGet, f.URL+"/api/users/me", ""); res.StatusCode != http.StatusUnauthorized {
		t.Fatalf("status %d", res.StatusCode)
	}
	send(t, c, http.MethodGet, f.URL+"/api/users/me", "")
	if got := tokenSent(); got == long || got == "" {
		t.Fatal("did not sign in again after a 401")
	}
	if _, logins := f.counts(); logins != 4 {
		t.Fatalf("logins = %d, want 4", logins)
	}
}

func TestPocketIDPasskeySingleFlight(t *testing.T) {
	passkey, pub, credID := testPasskey(t, nil)
	f := newFakePocketID(t, pub, credID, func(f *fakePocketID) { f.finishIn = 200 * time.Millisecond })
	h := newHarness(t, f.pool(), nil)
	h.store.setSecret("glyph-agent-passkey", "credential.json", passkey)
	pocketPolicy(h, f)
	h.store.addRun("run-a", false, nil, "pocket-id")
	h.store.addRun("run-b", false, nil, "pocket-id")

	var wg sync.WaitGroup
	var ok atomic.Int32
	for i := 0; i < 12; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			run := "run-a"
			if i%2 == 1 {
				run = "run-b"
			}
			req, _ := http.NewRequest(http.MethodGet, f.URL+"/api/users/me", nil)
			res, err := h.runClient(run).Do(req)
			if err != nil {
				t.Error(err)
				return
			}
			_, _ = io.Copy(io.Discard, res.Body)
			res.Body.Close()
			if res.StatusCode == 200 {
				ok.Add(1)
			}
		}(i)
	}
	wg.Wait()
	if ok.Load() != 12 {
		t.Fatalf("%d of 12 requests succeeded", ok.Load())
	}
	if starts, logins := f.counts(); starts != 1 || logins != 1 {
		t.Fatalf("starts, logins = %d, %d: concurrent requests (and runs) must share one login", starts, logins)
	}
	if h.metrics.Get(`aktis_egress_pocketid_logins_total{outcome="ok"}`) != 1 {
		t.Fatal("login not counted")
	}
}

func TestPocketIDPasskeyLoginFailure(t *testing.T) {
	passkey, pub, credID := testPasskey(t, nil)
	f := newFakePocketID(t, pub, credID, func(f *fakePocketID) { f.finishStatus = http.StatusTooManyRequests })
	h := newHarness(t, f.pool(), nil)
	h.store.setSecret("glyph-agent-passkey", "credential.json", passkey)
	pocketPolicy(h, f)
	h.store.addRun("run-a", false, nil, "pocket-id")
	c := h.runClient("run-a")

	res, body := send(t, c, http.MethodGet, f.URL+"/api/users/me", "__Host-access_token=pod-own")
	if res.StatusCode != http.StatusBadGateway || !strings.Contains(body, "pocketIDPasskey: login finish: 429") {
		t.Fatalf("got %d %q", res.StatusCode, body)
	}
	if strings.Contains(body, "privateKey") || strings.Contains(body, "BEGIN") {
		t.Fatalf("error leaks the passkey: %q", body)
	}
	// Nothing reached Pocket ID beyond the login, and a second request within
	// the back-off does not try again (finish is rate limited).
	send(t, c, http.MethodGet, f.URL+"/authorize", "")
	if starts, _ := f.counts(); starts != 1 {
		t.Fatalf("starts = %d, want 1 (back-off)", starts)
	}
	f.mu.Lock()
	seen := len(f.seen)
	f.mu.Unlock()
	if seen != 0 {
		t.Fatal("a request went out without its session")
	}
	// A path that gets no session is not held back by the failed login.
	if res, _ := send(t, c, http.MethodGet, f.URL+"/api/application-configuration", ""); res.StatusCode != 200 {
		t.Fatalf("status %d", res.StatusCode)
	}
	if h.metrics.Get(`aktis_egress_pocketid_logins_total{outcome="error"}`) != 1 {
		t.Fatal("failed login not counted")
	}

	// A bad passkey is a 502 naming the Secret, never its content.
	h.server.creds.pocketID.mu.Lock()
	h.server.creds.pocketID.failed = map[string]pocketIDFailure{}
	h.server.creds.pocketID.mu.Unlock()
	h.store.setSecret("glyph-agent-passkey", "credential.json", `{"credentialId":"AAAA","privateKey":"not-a-key","rpId":"x","userHandle":"dQ=="}`)
	res, body = send(t, c, http.MethodGet, f.URL+"/api/users/me", "")
	if res.StatusCode != http.StatusBadGateway || !strings.Contains(body, "glyph-agent-passkey") || strings.Contains(body, "not-a-key") {
		t.Fatalf("got %d %q", res.StatusCode, body)
	}
}

func TestPocketIDPasskeyBackupFlags(t *testing.T) {
	// A credential enrolled backup-eligible must assert BE (Pocket ID
	// compares it with what it stored), and may assert BS.
	passkey, pub, credID := testPasskey(t, map[string]any{"backupEligibility": true, "backupState": true})
	f := newFakePocketID(t, pub, credID, func(f *fakePocketID) { f.wantBE = true })
	h := newHarness(t, f.pool(), nil)
	h.store.setSecret("glyph-agent-passkey", "credential.json", passkey)
	pocketPolicy(h, f)
	h.store.addRun("run-a", false, nil, "pocket-id")
	if res, body := send(t, h.runClient("run-a"), http.MethodGet, f.URL+"/api/users/me", ""); res.StatusCode != 200 {
		t.Fatalf("got %d %q", res.StatusCode, body)
	}

	// Backup state without eligibility is dropped, not asserted.
	raw, _, _ := testPasskey(t, map[string]any{"backupState": true})
	pk, err := parsePocketIDPasskey([]byte(raw))
	if err != nil {
		t.Fatal(err)
	}
	if pk.backupElig || pk.backupState {
		t.Fatalf("BE %v BS %v", pk.backupElig, pk.backupState)
	}
}

func TestParsePocketIDPasskeyRejects(t *testing.T) {
	rsaKey, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatal(err)
	}
	rsaDER, _ := x509.MarshalPKCS8PrivateKey(rsaKey)
	p384, _ := ecdsa.GenerateKey(elliptic.P384(), rand.Reader)
	p384DER, _ := x509.MarshalPKCS8PrivateKey(p384)
	enc := base64.StdEncoding.EncodeToString
	for name, raw := range map[string]string{
		"not JSON":       "nope",
		"missing fields": `{"credentialId":"AAAA"}`,
		"RSA key":        `{"credentialId":"AAAA","privateKey":"` + enc(rsaDER) + `","rpId":"x","userHandle":"dQ=="}`,
		"P-384 key":      `{"credentialId":"AAAA","privateKey":"` + enc(p384DER) + `","rpId":"x","userHandle":"dQ=="}`,
	} {
		if _, err := parsePocketIDPasskey([]byte(raw)); err == nil {
			t.Errorf("%s: accepted", name)
		}
	}
	// URL-safe base64 is accepted as well as standard.
	good, _, _ := testPasskey(t, nil)
	var v map[string]any
	_ = json.Unmarshal([]byte(good), &v)
	der, _ := base64.StdEncoding.DecodeString(v["privateKey"].(string))
	v["privateKey"] = base64.RawURLEncoding.EncodeToString(der)
	raw, _ := json.Marshal(v)
	if _, err := parsePocketIDPasskey(raw); err != nil {
		t.Fatal(err)
	}
}

func TestJWTExpiry(t *testing.T) {
	exp := time.Unix(2000000000, 0)
	if got := jwtExpiry(testJWT(exp, 1)); !got.Equal(exp) {
		t.Fatalf("got %v", got)
	}
	for _, bad := range []string{"", "a.b", "a.!!!.c", testJWT(time.Unix(0, 0), 1)} {
		if !jwtExpiry(bad).IsZero() {
			t.Errorf("%q: want zero", bad)
		}
	}
}

func TestPocketIDInjectsPaths(t *testing.T) {
	for _, tc := range []struct {
		method, target string
		want           bool
	}{
		{"GET", "/authorize?x=1", true},
		{"POST", "/authorize", true},
		{"GET", "/api/users/me", true},
		{"POST", "/api/oidc/interactions/abc/complete", true},
		{"GET", "/api/oidc/interactions/abc-123_x", true},
		{"POST", "/api/oidc/interactions/abc", false},
		{"GET", "/api/oidc/interactions/abc/complete", false},
		{"GET", "/api/oidc/interactions/a/b", false},
		{"GET", "/api/oidc/interactions/", false},
		{"GET", "/api/oidc/interactions/a%2F..%2F..%2Fapi-keys", false},
		{"HEAD", "/authorize", false},
		{"POST", "/api/users/me", false},
		{"POST", "/api/webauthn/register/start", false},
		{"POST", "/api/webauthn/login/start", false},
		{"POST", "/api/api-keys", false},
		{"POST", "/api/oidc/interactions/a/b/complete", false},
		{"POST", "/api/oidc/interactions/a%2Fb/complete", false},
		{"POST", "/api/oidc/interactions/../../api-keys/complete", false},
		{"GET", "/%61uthorize", false},
	} {
		r := httptest.NewRequest(tc.method, "https://pocket-id.test"+tc.target, nil)
		if got := pocketIDInjects(r); got != tc.want {
			t.Errorf("%s %s: %v, want %v", tc.method, tc.target, got, tc.want)
		}
	}
}

// A route that answers 401 to a valid session (an expired interaction id)
// does not drop a session just signed in, so it cannot force a login per
// request into login/finish's rate limit. /api/users/me still drops it at
// once, and so does any 401 once the session is older.
func TestPocketIDPasskeyKeepsANewSessionAfterA401ElsewhereThanMe(t *testing.T) {
	passkey, pub, credID := testPasskey(t, nil)
	f := newFakePocketID(t, pub, credID, nil)
	h := newHarness(t, f.pool(), nil)
	h.store.setSecret("glyph-agent-passkey", "credential.json", passkey)
	pocketPolicy(h, f)
	h.store.addRun("run-a", false, nil, "pocket-id")
	c := h.runClient("run-a")
	clock := time.Now()
	h.server.creds.pocketID.now = func() time.Time { return clock }
	logins := func() int { _, n := f.counts(); return n }

	stale := f.URL + "/api/oidc/interactions/expired-id"
	f.mu.Lock()
	f.refused["/api/oidc/interactions/expired-id"] = true
	f.mu.Unlock()
	for i := 0; i < 3; i++ {
		if res, _ := send(t, c, http.MethodGet, stale, ""); res.StatusCode != http.StatusUnauthorized {
			t.Fatalf("status %d", res.StatusCode)
		}
	}
	if res, _ := send(t, c, http.MethodGet, f.URL+"/authorize", ""); res.StatusCode != http.StatusOK {
		t.Fatalf("authorize after the refused route: %d", res.StatusCode)
	}
	if n := logins(); n != 1 {
		t.Fatalf("logins = %d, want 1: a 401 on another route dropped a new session", n)
	}

	// Once the session is older, a 401 anywhere drops it.
	clock = clock.Add(pocketIDTrustNewSession)
	send(t, c, http.MethodGet, stale, "")
	send(t, c, http.MethodGet, f.URL+"/authorize", "")
	if n := logins(); n != 2 {
		t.Fatalf("logins = %d, want 2 after a 401 to an older session", n)
	}

	// /api/users/me drops even a new session.
	f.mu.Lock()
	f.refused["/api/users/me"] = true
	f.mu.Unlock()
	send(t, c, http.MethodGet, f.URL+"/api/users/me", "")
	f.mu.Lock()
	delete(f.refused, "/api/users/me")
	f.mu.Unlock()
	send(t, c, http.MethodGet, f.URL+"/api/users/me", "")
	if n := logins(); n != 3 {
		t.Fatalf("logins = %d, want 3 after a 401 from /api/users/me", n)
	}
}
