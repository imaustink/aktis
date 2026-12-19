package egressproxy

import (
	"bufio"
	"compress/gzip"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// writableStore adds resourceVersion-checked Secret writes to fakeStore.
type writableStore struct {
	*fakeStore
	wmu     sync.Mutex
	rv      map[string]int
	annos   map[string]map[string]string
	updates atomic.Int32
	reads   atomic.Int32
	// forbid makes every update fail as the API server does for a Secret
	// outside egress.writableSecrets.
	forbid atomic.Bool
	// failReads makes every Secret read fail, as an API server that is down.
	failReads atomic.Bool
	// failDataWrites makes every update that changes a Secret's data fail
	// (a lease, which changes only annotations, still goes through).
	failDataWrites atomic.Bool
}

func newWritableStore() *writableStore {
	return &writableStore{fakeStore: newFakeStore(), rv: map[string]int{}, annos: map[string]map[string]string{}}
}

func (w *writableStore) SecretObject(_ context.Context, ns, name string) (*corev1.Secret, error) {
	w.reads.Add(1)
	if w.failReads.Load() {
		return nil, apierrors.NewServiceUnavailable("apiserver down")
	}
	w.wmu.Lock()
	defer w.wmu.Unlock()
	k := ns + "/" + name
	w.fakeStore.mu.Lock()
	data := w.fakeStore.secrets[k]
	w.fakeStore.mu.Unlock()
	if data == nil {
		return nil, apierrors.NewNotFound(corev1.Resource("secrets"), name)
	}
	s := &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: ns, ResourceVersion: strconv.Itoa(w.rv[k]), Annotations: map[string]string{}}, Data: map[string][]byte{}}
	for a, v := range w.annos[k] {
		s.Annotations[a] = v
	}
	for dk, dv := range data {
		s.Data[dk] = []byte(dv)
	}
	return s, nil
}

func (w *writableStore) UpdateSecret(ctx context.Context, s *corev1.Secret) (*corev1.Secret, error) {
	if w.forbid.Load() {
		return nil, apierrors.NewForbidden(corev1.Resource("secrets"), s.Name, fmt.Errorf("not in writableSecrets"))
	}
	w.wmu.Lock()
	k := s.Namespace + "/" + s.Name
	if w.failDataWrites.Load() {
		w.fakeStore.mu.Lock()
		cur := w.fakeStore.secrets[k]
		w.fakeStore.mu.Unlock()
		for dk, dv := range s.Data {
			if cur[dk] != string(dv) {
				w.wmu.Unlock()
				return nil, apierrors.NewInternalError(fmt.Errorf("write failed"))
			}
		}
	}
	if s.ResourceVersion != strconv.Itoa(w.rv[k]) {
		w.wmu.Unlock()
		return nil, apierrors.NewConflict(corev1.Resource("secrets"), s.Name, fmt.Errorf("stale resourceVersion"))
	}
	w.rv[k]++
	w.updates.Add(1)
	w.annos[k] = map[string]string{}
	for a, v := range s.Annotations {
		w.annos[k][a] = v
	}
	w.fakeStore.mu.Lock()
	w.fakeStore.secrets[k] = map[string]string{}
	for dk, dv := range s.Data {
		w.fakeStore.secrets[k][dk] = string(dv)
	}
	w.fakeStore.mu.Unlock()
	w.wmu.Unlock()
	return w.SecretObject(ctx, s.Namespace, s.Name)
}

// claudeUpstream stands in for every Anthropic origin: it records what it saw
// and echoes WebSocket upgrades.
type claudeUpstream struct {
	*httptest.Server
	mu   sync.Mutex
	seen []seenRequest
}

type seenRequest struct {
	host, path, auth string
	upgrade          bool
}

func newClaudeUpstream(t *testing.T) *claudeUpstream {
	u := &claudeUpstream{}
	u.Server = httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		u.mu.Lock()
		u.seen = append(u.seen, seenRequest{r.Host, r.URL.Path, r.Header.Get("Authorization"), r.Header.Get("Upgrade") != ""})
		u.mu.Unlock()
		switch {
		case strings.EqualFold(r.Header.Get("Upgrade"), "websocket"):
			conn, rw, err := w.(http.Hijacker).Hijack()
			if err != nil {
				return
			}
			defer conn.Close()
			_, _ = rw.WriteString("HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n\r\n")
			_ = rw.Flush()
			// Echo frames (here: lines) until the client goes away.
			for {
				line, err := rw.ReadString('\n')
				if err != nil {
					return
				}
				_, _ = rw.WriteString("echo " + line)
				_ = rw.Flush()
			}
		case r.URL.Path == "/always-401":
			// A route that wants some other credential than the OAuth token.
			w.WriteHeader(http.StatusUnauthorized)
		case r.URL.Path == "/echo-gzip":
			// Reflects the credential in a compressed body, when asked for one.
			if !strings.Contains(r.Header.Get("Accept-Encoding"), "gzip") {
				fmt.Fprintf(w, "you sent %s", r.Header.Get("Authorization"))
				return
			}
			w.Header().Set("Content-Encoding", "gzip")
			zw := gzip.NewWriter(w)
			fmt.Fprintf(zw, "you sent %s", r.Header.Get("Authorization"))
			_ = zw.Close()
		case r.URL.Path == "/echo-sse":
			// Reflects the credential in an event stream, then keeps it open
			// until the client has read the first event.
			w.Header().Set("Content-Type", "text/event-stream")
			fmt.Fprintf(w, "data: you sent %s\n\n", r.Header.Get("Authorization"))
			w.(http.Flusher).Flush()
			select {
			case <-r.Context().Done():
			case <-time.After(5 * time.Second):
			}
		case r.URL.Path == "/echo":
			// A careless endpoint that reflects the credential.
			w.Header().Set("X-Echo", r.Header.Get("Authorization"))
			fmt.Fprintf(w, "you sent %s", r.Header.Get("Authorization"))
		default:
			fmt.Fprintf(w, "ok %s", r.URL.Path)
		}
	}))
	t.Cleanup(u.Close)
	return u
}

func (u *claudeUpstream) last() seenRequest {
	u.mu.Lock()
	defer u.mu.Unlock()
	return u.seen[len(u.seen)-1]
}

func (u *claudeUpstream) count() int {
	u.mu.Lock()
	defer u.mu.Unlock()
	return len(u.seen)
}

type claudeHarness struct {
	*harness
}

// newClaudeHarness is a proxy over st whose upstream dials always reach up,
// whatever the origin, so real Anthropic host names can be used.
func newClaudeHarness(t *testing.T, st Store, up *claudeUpstream, hc *http.Client, tokenURL string, holder string) *claudeHarness {
	t.Helper()
	certPEM, keyPEM, err := NewCA(time.Now())
	if err != nil {
		t.Fatal(err)
	}
	ca, err := LoadCA(certPEM, keyPEM)
	if err != nil {
		t.Fatal(err)
	}
	pool := x509.NewCertPool()
	pool.AppendCertsFromPEM(certPEM)
	if hc == nil {
		hc = http.DefaultClient
	}
	m := NewMetrics()
	srv := NewServer(Config{Namespace: testNS, Key: testKey, VerifySourceIP: true, AllowPrivateUpstreams: true, ClaudeTokenURL: tokenURL, Holder: holder},
		st, ca, m, slog.New(slog.NewTextHandler(io.Discard, nil)), hc)
	addr := up.Listener.Addr().String()
	srv.upstream.DialContext = func(ctx context.Context, network, _ string) (net.Conn, error) {
		return (&net.Dialer{}).DialContext(ctx, network, addr)
	}
	srv.upstream.TLSClientConfig = &tls.Config{RootCAs: up.pool(), ServerName: "example.com"}
	ps := httptest.NewServer(srv)
	t.Cleanup(ps.Close)
	var fs *fakeStore
	switch s := st.(type) {
	case *fakeStore:
		fs = s
	case *writableStore:
		fs = s.fakeStore
	}
	return &claudeHarness{&harness{t: t, store: fs, ca: ca, caPool: pool, metrics: m, proxy: ps, server: srv}}
}

func (u *claudeUpstream) pool() *x509.CertPool {
	p := x509.NewCertPool()
	p.AddCert(u.Certificate())
	return p
}

func claudeFile(access, refresh string, expires time.Time) string {
	b, _ := json.Marshal(map[string]any{"claudeAiOauth": map[string]any{
		"accessToken": access, "refreshToken": refresh, "expiresAt": expires.UnixMilli(),
		"scopes": []string{"user:inference", "user:profile", "user:sessions:claude_code"}, "subscriptionType": "max",
	}})
	return string(b)
}

func claudePolicy(st *fakeStore, name string, auth egressClaudeOAuth, origins ...string) {
	var dests []egressDestination
	for _, o := range origins {
		a := auth
		dests = append(dests, egressDestination{Origin: o, Auth: &egressAuth{Header: "Authorization", Scheme: "bearer", ClaudeOAuth: &a}})
	}
	st.addPolicy(name, dests...)
}

// The origins Claude Code's Remote Control and CLI reach with the login.
var claudeOrigins = []string{
	"https://api.anthropic.com", "https://claude.ai", "https://platform.claude.com",
	"https://console.anthropic.com", "https://bridge.claudeusercontent.com",
}

func TestClaudeOAuthSwapsOnlyThePlaceholderOnEveryOrigin(t *testing.T) {
	up := newClaudeUpstream(t)
	st := newWritableStore()
	h := newClaudeHarness(t, st, up, nil, "", "")
	login := egressClaudeOAuth{SecretKeyRef: &secretKeySelector{Name: "claude", Key: "login"}}
	st.setSecret("claude", "login", claudeFile("sk-ant-oat-REAL", "sk-ant-ort-REAL", time.Now().Add(8*time.Hour)))
	claudePolicy(st.fakeStore, "claude", login, claudeOrigins...)
	st.addRun("run-a", false, nil, "claude")
	placeholder := claudeOAuthPlaceholder(testNS, login)
	c := h.runClient("run-a")

	for _, o := range claudeOrigins {
		code, body := get(t, c, o+"/v1/x", map[string]string{"Authorization": "Bearer " + placeholder})
		if code != 200 || body != "ok /v1/x" {
			t.Fatalf("%s: %d %q", o, code, body)
		}
		if got := up.last(); got.auth != "Bearer sk-ant-oat-REAL" || got.host != strings.TrimPrefix(o, "https://") {
			t.Fatalf("%s: upstream saw %+v", o, got)
		}
		// Remote Control's own session tokens pass untouched.
		if code, _ := get(t, c, o+"/v1/session", map[string]string{"Authorization": "Bearer eyJsession"}); code != 200 || up.last().auth != "Bearer eyJsession" {
			t.Fatalf("%s: a session token was replaced: %+v", o, up.last())
		}
		// No credential at all: nothing is added.
		if code, _ := get(t, c, o+"/v1/anon", nil); code != 200 || up.last().auth != "" {
			t.Fatalf("%s: a request without the placeholder got %q", o, up.last().auth)
		}
	}
	if s := st.updates.Load(); s != 0 {
		t.Fatalf("a fresh login was written %d times", s)
	}

	// A placeholder in a URL is refused, never forwarded.
	n := up.count()
	code, body := get(t, c, "https://claude.ai/v1/x?token="+placeholder, nil)
	if code != http.StatusBadRequest || up.count() != n || strings.Contains(body, "REAL") {
		t.Fatalf("placeholder in a URL: %d %q", code, body)
	}

	// A reflected credential is redacted in headers and body.
	req, _ := http.NewRequest(http.MethodGet, "https://api.anthropic.com/echo", nil)
	req.Header.Set("Authorization", "Bearer "+placeholder)
	res, err := c.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	b, _ := io.ReadAll(res.Body)
	res.Body.Close()
	if strings.Contains(string(b), "REAL") || strings.Contains(res.Header.Get("X-Echo"), "REAL") || !strings.Contains(string(b), placeholder) {
		t.Fatalf("the real token reached the pod: %q %q", res.Header.Get("X-Echo"), b)
	}
}

func TestClaudeOAuthWebSocketUpgradeThroughInterception(t *testing.T) {
	up := newClaudeUpstream(t)
	st := newWritableStore()
	h := newClaudeHarness(t, st, up, nil, "", "")
	login := egressClaudeOAuth{SecretKeyRef: &secretKeySelector{Name: "claude", Key: "login"}}
	st.setSecret("claude", "login", claudeFile("sk-ant-oat-REAL", "sk-ant-ort-REAL", time.Now().Add(8*time.Hour)))
	claudePolicy(st.fakeStore, "claude", login, "https://bridge.claudeusercontent.com")
	st.addRun("run-a", false, nil, "claude")

	conn, err := net.Dial("tcp", h.proxy.Listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	auth := base64.StdEncoding.EncodeToString([]byte("run-a:" + RunToken(testKey, testNS, "run-a")))
	fmt.Fprintf(conn, "CONNECT bridge.claudeusercontent.com:443 HTTP/1.1\r\nHost: bridge.claudeusercontent.com:443\r\nProxy-Authorization: Basic %s\r\n\r\n", auth)
	br := bufio.NewReader(conn)
	res, err := http.ReadResponse(br, nil)
	if err != nil || res.StatusCode != 200 {
		t.Fatalf("CONNECT: %v %v", res, err)
	}
	tc := tls.Client(conn, &tls.Config{RootCAs: h.caPool, ServerName: "bridge.claudeusercontent.com"})
	fmt.Fprintf(tc, "GET /v1/session_ingress/ws/abc HTTP/1.1\r\nHost: bridge.claudeusercontent.com\r\nConnection: Upgrade\r\nUpgrade: websocket\r\n"+
		"Sec-WebSocket-Version: 13\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\nAuthorization: Bearer %s\r\n\r\n", claudeOAuthPlaceholder(testNS, login))
	tr := bufio.NewReader(tc)
	res, err = http.ReadResponse(tr, nil)
	if err != nil {
		t.Fatal(err)
	}
	if res.StatusCode != http.StatusSwitchingProtocols {
		t.Fatalf("upgrade: %d", res.StatusCode)
	}
	if got := up.last(); !got.upgrade || got.auth != "Bearer sk-ant-oat-REAL" {
		t.Fatalf("upstream saw %+v", got)
	}
	// The connection is spliced: a long-lived stream both ways.
	for i := 0; i < 3; i++ {
		fmt.Fprintf(tc, "frame %d\n", i)
		_ = tc.SetReadDeadline(time.Now().Add(5 * time.Second))
		line, err := tr.ReadString('\n')
		if err != nil || line != fmt.Sprintf("echo frame %d\n", i) {
			t.Fatalf("frame %d: %q %v", i, line, err)
		}
	}
}

func TestClaudeOAuthAnswersTheCLIsRefreshLocally(t *testing.T) {
	up := newClaudeUpstream(t)
	st := newWritableStore()
	h := newClaudeHarness(t, st, up, nil, "", "")
	login := egressClaudeOAuth{SecretKeyRef: &secretKeySelector{Name: "claude", Key: "login"}}
	st.setSecret("claude", "login", claudeFile("sk-ant-oat-REAL", "sk-ant-ort-REAL", time.Now().Add(8*time.Hour)))
	claudePolicy(st.fakeStore, "claude", login, "https://platform.claude.com", "https://console.anthropic.com")
	st.addRun("run-a", false, nil, "claude")
	c := h.runClient("run-a")
	refresh := claudeOAuthRefreshPlaceholder(testNS, login)

	post := func(origin, ctype, body string) (int, string) {
		t.Helper()
		if !strings.Contains(strings.TrimPrefix(origin, "https://"), "/") {
			origin += "/v1/oauth/token"
		}
		res, err := c.Post(origin, ctype, strings.NewReader(body))
		if err != nil {
			t.Fatal(err)
		}
		defer res.Body.Close()
		b, _ := io.ReadAll(res.Body)
		return res.StatusCode, string(b)
	}
	n := up.count()
	for _, tc := range []struct{ origin, ctype, body string }{
		{"https://platform.claude.com", "application/json", `{"grant_type":"refresh_token","refresh_token":"` + refresh + `","client_id":"` + ClaudeClientID + `"}`},
		{"https://console.anthropic.com", "application/x-www-form-urlencoded", "grant_type=refresh_token&refresh_token=" + refresh + "&client_id=" + ClaudeClientID},
		// Matched the way the upstream routes it, not only verbatim.
		{"https://platform.claude.com//v1/oauth/token", "application/json", `{"grant_type":"refresh_token","refresh_token":"` + refresh + `"}`},
		{"https://platform.claude.com/V1/OAuth/Token/", "application/json", `{"grant_type":"refresh_token","refresh_token":"` + refresh + `"}`},
	} {
		code, body := post(tc.origin, tc.ctype, tc.body)
		if code != 200 || strings.Contains(body, "REAL") {
			t.Fatalf("%s: %d %q", tc.origin, code, body)
		}
		var tok map[string]any
		_ = json.Unmarshal([]byte(body), &tok)
		if tok["access_token"] != claudeOAuthPlaceholder(testNS, login) || tok["refresh_token"] != refresh || tok["expires_in"].(float64) < 86400 ||
			tok["scope"] != "user:inference user:profile user:sessions:claude_code" {
			t.Fatalf("%s: answered %v", tc.origin, tok)
		}
	}
	// An unknown placeholder is refused; neither is forwarded.
	if code, _ := post("https://platform.claude.com", "application/json", `{"grant_type":"refresh_token","refresh_token":"aktis-placeholder-claudeoauth-refresh-idp-other"}`); code != http.StatusBadRequest {
		t.Fatalf("unknown placeholder: %d", code)
	}
	if up.count() != n {
		t.Fatal("a refresh carrying a placeholder reached the token endpoint")
	}
	if st.updates.Load() != 0 {
		t.Fatal("answering the CLI's refresh spent the real login")
	}
	// A token request without a placeholder is not the pod's login: forwarded.
	if code, _ := post("https://platform.claude.com", "application/json", `{"grant_type":"authorization_code","code":"c"}`); code != 200 || up.count() != n+1 {
		t.Fatalf("plain token request: %d", code)
	}
}

// tokenEndpoint is Anthropic's token endpoint: it rotates the refresh token on
// every refresh and rejects a spent one.
type tokenEndpoint struct {
	*httptest.Server
	mu      sync.Mutex
	current string // the one live refresh token
	calls   int
	bodies  []map[string]string
	// during, if set, runs while an exchange is in flight, before it answers.
	during func()
	// answer, if set, replaces the answer to a valid exchange (the token is
	// rotated all the same): rotated is the new refresh token.
	answer func(w http.ResponseWriter, rotated string)
}

func newTokenEndpoint(t *testing.T, refresh string) *tokenEndpoint {
	e := &tokenEndpoint{current: refresh}
	e.Server = httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body map[string]string
		if r.URL.Path != "/v1/oauth/token" || r.Header.Get("Content-Type") != "application/json" || json.NewDecoder(r.Body).Decode(&body) != nil {
			http.Error(w, "bad request", 400)
			return
		}
		time.Sleep(100 * time.Millisecond) // widen the race window
		e.mu.Lock()
		during := e.during
		e.mu.Unlock()
		if during != nil {
			during()
		}
		e.mu.Lock()
		defer e.mu.Unlock()
		e.calls++
		e.bodies = append(e.bodies, body)
		if body["grant_type"] != "refresh_token" || body["client_id"] != ClaudeClientID || body["refresh_token"] != e.current {
			w.WriteHeader(400)
			io.WriteString(w, `{"error":"invalid_grant"}`)
			return
		}
		e.current = fmt.Sprintf("sk-ant-ort-ROTATED-%d", e.calls)
		if e.answer != nil {
			e.answer(w, e.current)
			return
		}
		fmt.Fprintf(w, `{"access_token":"sk-ant-oat-NEW-%d","refresh_token":%q,"expires_in":28800,"scope":"user:inference user:profile user:sessions:claude_code"}`, e.calls, e.current)
	}))
	t.Cleanup(e.Close)
	return e
}

func TestClaudeOAuthRefreshIsSingleFlightAcrossRunsAndReplicas(t *testing.T) {
	up := newClaudeUpstream(t)
	te := newTokenEndpoint(t, "sk-ant-ort-1")
	st := newWritableStore()
	// Two proxy replicas over one cluster.
	h1 := newClaudeHarness(t, st, up, te.Client(), te.URL+"/v1/oauth/token", "proxy-1")
	h2 := newClaudeHarness(t, st, up, te.Client(), te.URL+"/v1/oauth/token", "proxy-2")
	login := egressClaudeOAuth{SecretKeyRef: &secretKeySelector{Name: "claude", Key: "login"}}
	st.setSecret("claude", "login", claudeFile("sk-ant-oat-OLD", "sk-ant-ort-1", time.Now().Add(time.Minute)))
	claudePolicy(st.fakeStore, "claude", login, "https://api.anthropic.com")
	st.addRun("run-a", false, nil, "claude")
	st.addRun("run-b", false, nil, "claude")
	placeholder := claudeOAuthPlaceholder(testNS, login)

	var wg sync.WaitGroup
	errs := make(chan string, 8)
	for _, h := range []*claudeHarness{h1, h2} {
		for _, run := range []string{"run-a", "run-b"} {
			wg.Add(1)
			go func(h *claudeHarness, run string) {
				defer wg.Done()
				if code, body := get(t, h.runClient(run), "https://api.anthropic.com/v1/messages", map[string]string{"Authorization": "Bearer " + placeholder}); code != 200 {
					errs <- fmt.Sprintf("%s: %d %q", run, code, body)
				}
			}(h, run)
		}
	}
	wg.Wait()
	close(errs)
	for e := range errs {
		t.Fatal(e)
	}
	te.mu.Lock()
	calls, body := te.calls, te.bodies[0]
	te.mu.Unlock()
	if calls != 1 {
		t.Fatalf("the login was refreshed %d times; the rotating refresh token may be spent once", calls)
	}
	if body["refresh_token"] != "sk-ant-ort-1" || body["client_id"] != ClaudeClientID || body["grant_type"] != "refresh_token" {
		t.Fatalf("refresh request %v", body)
	}
	up.mu.Lock()
	for _, s := range up.seen {
		if s.auth != "Bearer sk-ant-oat-NEW-1" {
			t.Fatalf("upstream got %q", s.auth)
		}
	}
	up.mu.Unlock()

	// Written back: the rotated tokens, every other field kept, lease gone.
	sec, _ := st.SecretObject(context.Background(), testNS, "claude")
	l, err := parseClaudeLogin(string(sec.Data["login"]))
	if err != nil || l.accessToken != "sk-ant-oat-NEW-1" || l.refreshToken != "sk-ant-ort-ROTATED-1" || time.Until(l.expiresAt) < 7*time.Hour {
		t.Fatalf("written back %+v %v", l, err)
	}
	if !strings.Contains(string(sec.Data["login"]), `"subscriptionType":"max"`) {
		t.Fatalf("lost a field: %s", sec.Data["login"])
	}
	if _, ok := sec.Annotations[claudeLeaseAnnotation("login")]; ok {
		t.Fatal("lease not released")
	}
	if h1.metrics.Get(`aktis_egress_claude_refreshes_total{source="secret",outcome="renewed"}`)+
		h2.metrics.Get(`aktis_egress_claude_refreshes_total{source="secret",outcome="renewed"}`) != 1 {
		t.Fatal("refresh not counted once")
	}
}

// A route that answers 401 to a fresh OAuth token (one that wants another
// credential) must not rotate the shared login on every request: a 401
// forces at most one refresh per claudeAskEvery, and none once the stored
// token is no longer the one that was refused.
func TestClaudeOAuthRepeated401sRefreshAtMostOnce(t *testing.T) {
	up := newClaudeUpstream(t)
	te := newTokenEndpoint(t, "sk-ant-ort-1")
	st := newWritableStore()
	h := newClaudeHarness(t, st, up, te.Client(), te.URL+"/v1/oauth/token", "proxy-1")
	login := egressClaudeOAuth{SecretKeyRef: &secretKeySelector{Name: "claude", Key: "login"}}
	st.setSecret("claude", "login", claudeFile("sk-ant-oat-FRESH", "sk-ant-ort-1", time.Now().Add(8*time.Hour)))
	claudePolicy(st.fakeStore, "claude", login, "https://api.anthropic.com")
	st.addRun("run-a", false, nil, "claude")
	placeholder := claudeOAuthPlaceholder(testNS, login)
	c := h.runClient("run-a")

	for i := 0; i < 6; i++ {
		if code, _ := get(t, c, "https://api.anthropic.com/always-401", map[string]string{"Authorization": "Bearer " + placeholder}); code != http.StatusUnauthorized {
			t.Fatalf("request %d: %d", i, code)
		}
	}
	te.mu.Lock()
	calls := te.calls
	te.mu.Unlock()
	if calls > 1 {
		t.Fatalf("repeated 401s refreshed the login %d times", calls)
	}
	// Ordinary requests still work with whatever login is stored.
	if code, _ := get(t, c, "https://api.anthropic.com/v1/x", map[string]string{"Authorization": "Bearer " + placeholder}); code != 200 {
		t.Fatal(code)
	}
}

// A run's linked login is dropped from memory once no request has asked for
// it in claudeLinkedIdle; a Secret login, shared by every run, stays.
func TestClaudeOAuthIdleLinkedLoginsAreEvicted(t *testing.T) {
	c := newClaudeLogins(Config{}, newFakeStore(), nil, NewMetrics(), slog.New(slog.NewTextHandler(io.Discard, nil)))
	t0 := time.Now()
	c.now = func() time.Time { return t0 }
	old, live, shared := "idp|ns/run-done|claude", "idp|ns/run-live|claude", "secret|ns/claude/login"
	for _, k := range []string{old, live, shared} {
		c.cache[k] = &claudeLogin{accessToken: "t", fetched: t0}
		c.used[k] = t0
		c.asked[k] = t0
		c.force[k] = true
		c.rejected[k] = "t"
		c.forcedAt[k] = t0
	}
	c.used[live] = t0.Add(claudeLinkedIdle)

	c.mu.Lock()
	c.sweepLocked(t0.Add(claudeLinkedIdle + time.Minute))
	c.mu.Unlock()

	for name, m := range map[string]int{"cache": len(c.cache), "used": len(c.used), "asked": len(c.asked), "force": len(c.force), "rejected": len(c.rejected), "forcedAt": len(c.forcedAt)} {
		if m != 2 {
			t.Fatalf("%s holds %d entries, want 2", name, m)
		}
	}
	if _, ok := c.cache[old]; ok {
		t.Fatal("a finished run's login was kept")
	}
	if c.cache[live] == nil || c.cache[shared] == nil {
		t.Fatal("evicted a login still in use, or a Secret login")
	}
}

// The pod's own Accept-Encoding is not forwarded with an injected login, so
// a body that reflects the token is decoded before redaction.
func TestClaudeOAuthRedactsCompressedBodies(t *testing.T) {
	up := newClaudeUpstream(t)
	st := newWritableStore()
	h := newClaudeHarness(t, st, up, nil, "", "")
	login := egressClaudeOAuth{SecretKeyRef: &secretKeySelector{Name: "claude", Key: "login"}}
	st.setSecret("claude", "login", claudeFile("sk-ant-oat-REAL", "sk-ant-ort-REAL", time.Now().Add(8*time.Hour)))
	claudePolicy(st.fakeStore, "claude", login, "https://api.anthropic.com")
	st.addRun("run-a", false, nil, "claude")
	placeholder := claudeOAuthPlaceholder(testNS, login)

	tr := h.runClient("run-a").Transport.(*http.Transport).Clone()
	tr.DisableCompression = true // read the bytes as they arrive
	c := &http.Client{Transport: tr}
	for _, enc := range []string{"gzip", "gzip, br"} {
		req, _ := http.NewRequest(http.MethodGet, "https://api.anthropic.com/echo-gzip", nil)
		req.Header.Set("Authorization", "Bearer "+placeholder)
		req.Header.Set("Accept-Encoding", enc)
		res, err := c.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		var body []byte
		if res.Header.Get("Content-Encoding") == "gzip" {
			zr, err := gzip.NewReader(res.Body)
			if err != nil {
				t.Fatal(err)
			}
			body, _ = io.ReadAll(zr)
		} else {
			body, _ = io.ReadAll(res.Body)
		}
		res.Body.Close()
		if strings.Contains(string(body), "REAL") || !strings.Contains(string(body), placeholder) {
			t.Fatalf("%s: the pod got %q", enc, body)
		}
	}
}

// A streamed body is redacted as it streams: the first event arrives, with
// the placeholder in place of the token, while the stream is still open.
func TestClaudeOAuthRedactsEventStreams(t *testing.T) {
	up := newClaudeUpstream(t)
	st := newWritableStore()
	h := newClaudeHarness(t, st, up, nil, "", "")
	login := egressClaudeOAuth{SecretKeyRef: &secretKeySelector{Name: "claude", Key: "login"}}
	st.setSecret("claude", "login", claudeFile("sk-ant-oat-REAL", "sk-ant-ort-REAL", time.Now().Add(8*time.Hour)))
	claudePolicy(st.fakeStore, "claude", login, "https://api.anthropic.com")
	st.addRun("run-a", false, nil, "claude")
	placeholder := claudeOAuthPlaceholder(testNS, login)

	req, _ := http.NewRequest(http.MethodGet, "https://api.anthropic.com/echo-sse", nil)
	req.Header.Set("Authorization", "Bearer "+placeholder)
	res, err := h.runClient("run-a").Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	got := make(chan string, 1)
	go func() {
		line, _ := bufio.NewReader(res.Body).ReadString('\n')
		got <- line
	}()
	select {
	case line := <-got:
		if strings.Contains(line, "REAL") || !strings.Contains(line, placeholder) {
			t.Fatalf("the pod got %q", line)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("the first event was held back")
	}
}

// A route that answers 401 to every fresh token forces one refresh, not one
// per claudeAskEvery for as long as the run keeps calling it.
func TestClaudeOAuth401OnAForcedTokenForcesNothingMore(t *testing.T) {
	up := newClaudeUpstream(t)
	te := newTokenEndpoint(t, "sk-ant-ort-1")
	st := newWritableStore()
	h := newClaudeHarness(t, st, up, te.Client(), te.URL+"/v1/oauth/token", "proxy-1")
	var mu sync.Mutex
	now := time.Now()
	h.server.creds.claude.now = func() time.Time { mu.Lock(); defer mu.Unlock(); return now }
	login := egressClaudeOAuth{SecretKeyRef: &secretKeySelector{Name: "claude", Key: "login"}}
	st.setSecret("claude", "login", claudeFile("sk-ant-oat-FRESH", "sk-ant-ort-1", now.Add(8*time.Hour)))
	claudePolicy(st.fakeStore, "claude", login, "https://api.anthropic.com")
	st.addRun("run-a", false, nil, "claude")
	hdr := map[string]string{"Authorization": "Bearer " + claudeOAuthPlaceholder(testNS, login)}
	c := h.runClient("run-a")

	for i := 0; i < 6; i++ {
		get(t, c, "https://api.anthropic.com/always-401", hdr)
		get(t, c, "https://api.anthropic.com/always-401", hdr)
		mu.Lock()
		now = now.Add(claudeAskEvery)
		mu.Unlock()
	}
	te.mu.Lock()
	calls := te.calls
	te.mu.Unlock()
	if calls != 1 {
		t.Fatalf("401s on the fresh token kept forcing refreshes: %d exchanges, want 1", calls)
	}
	if code, _ := get(t, c, "https://api.anthropic.com/v1/x", hdr); code != 200 || up.last().auth != "Bearer sk-ant-oat-NEW-1" {
		t.Fatalf("got %d with %q", code, up.last().auth)
	}
}

// A login refreshed but not written back is not lost at the next reload: the
// Secret, still holding the spent refresh token, gets the login from memory
// instead of a refresh with that token.
func TestClaudeOAuthUnwrittenLoginIsWrittenBackNotReplaced(t *testing.T) {
	up := newClaudeUpstream(t)
	te := newTokenEndpoint(t, "sk-ant-ort-1")
	st := newWritableStore()
	h := newClaudeHarness(t, st, up, te.Client(), te.URL+"/v1/oauth/token", "proxy-1")
	var mu sync.Mutex
	now := time.Now()
	h.server.creds.claude.now = func() time.Time { mu.Lock(); defer mu.Unlock(); return now }
	advance := func(d time.Duration) { mu.Lock(); now = now.Add(d); mu.Unlock() }
	login := egressClaudeOAuth{SecretKeyRef: &secretKeySelector{Name: "claude", Key: "login"}}
	st.setSecret("claude", "login", claudeFile("sk-ant-oat-OLD", "sk-ant-ort-1", now.Add(time.Minute)))
	claudePolicy(st.fakeStore, "claude", login, "https://api.anthropic.com")
	st.addRun("run-a", false, nil, "claude")
	hdr := map[string]string{"Authorization": "Bearer " + claudeOAuthPlaceholder(testNS, login)}
	c := h.runClient("run-a")
	stored := func() *claudeLogin {
		sec, err := st.SecretObject(context.Background(), testNS, "claude")
		if err != nil {
			t.Fatal(err)
		}
		l, err := parseClaudeLogin(string(sec.Data["login"]))
		if err != nil {
			t.Fatal(err)
		}
		return l
	}
	exchanges := func() int { te.mu.Lock(); defer te.mu.Unlock(); return te.calls }

	st.failDataWrites.Store(true)
	if code, _ := get(t, c, "https://api.anthropic.com/v1/x", hdr); code != 200 || up.last().auth != "Bearer sk-ant-oat-NEW-1" {
		t.Fatalf("first request: %d with %q", code, up.last().auth)
	}
	if l := stored(); l.refreshToken != "sk-ant-ort-1" {
		t.Fatalf("the write-back was meant to fail, Secret holds %q", l.refreshToken)
	}

	// Reload while writes still fail: the login in memory is served, and the
	// spent token is not refreshed.
	advance(claudeRecheck)
	if code, _ := get(t, c, "https://api.anthropic.com/v1/x", hdr); code != 200 || up.last().auth != "Bearer sk-ant-oat-NEW-1" {
		t.Fatalf("reload with writes failing: %d with %q", code, up.last().auth)
	}
	if n := exchanges(); n != 1 {
		t.Fatalf("the spent refresh token was exchanged again: %d exchanges", n)
	}

	// Writes work again: the next reload puts the login back in the Secret.
	st.failDataWrites.Store(false)
	advance(claudeRecheck)
	if code, _ := get(t, c, "https://api.anthropic.com/v1/x", hdr); code != 200 || up.last().auth != "Bearer sk-ant-oat-NEW-1" {
		t.Fatalf("reload after writes recovered: %d with %q", code, up.last().auth)
	}
	if l := stored(); l.accessToken != "sk-ant-oat-NEW-1" || l.refreshToken != "sk-ant-ort-ROTATED-1" {
		t.Fatalf("the Secret was not repaired: %q / %q", l.accessToken, l.refreshToken)
	}
	if n := exchanges(); n != 1 {
		t.Fatalf("%d exchanges, want 1", n)
	}
}

// A replica that refreshed a login but could not write it back keeps the
// Secret's lease past claudeLeaseDuration, so another replica does not
// refresh the spent token (invalid_grant, or the whole token family revoked
// as a reuse). It writes the login back after claudeAskEvery, not after
// claudeRecheck.
func TestClaudeOAuthUnwrittenLoginKeepsTheLease(t *testing.T) {
	up := newClaudeUpstream(t)
	te := newTokenEndpoint(t, "sk-ant-ort-1")
	st := newWritableStore()
	h1 := newClaudeHarness(t, st, up, te.Client(), te.URL+"/v1/oauth/token", "proxy-1")
	h2 := newClaudeHarness(t, st, up, te.Client(), te.URL+"/v1/oauth/token", "proxy-2")
	var mu sync.Mutex
	now := time.Now()
	clock := func() time.Time { mu.Lock(); defer mu.Unlock(); return now }
	h1.server.creds.claude.now = clock
	h2.server.creds.claude.now = clock
	advance := func(d time.Duration) { mu.Lock(); now = now.Add(d); mu.Unlock() }
	login := egressClaudeOAuth{SecretKeyRef: &secretKeySelector{Name: "claude", Key: "login"}}
	st.setSecret("claude", "login", claudeFile("sk-ant-oat-OLD", "sk-ant-ort-1", now.Add(time.Minute)))
	claudePolicy(st.fakeStore, "claude", login, "https://api.anthropic.com")
	st.addRun("run-a", false, nil, "claude")
	hdr := map[string]string{"Authorization": "Bearer " + claudeOAuthPlaceholder(testNS, login)}
	exchanges := func() int { te.mu.Lock(); defer te.mu.Unlock(); return te.calls }
	secret := func() (*claudeLogin, string) {
		sec, err := st.SecretObject(context.Background(), testNS, "claude")
		if err != nil {
			t.Fatal(err)
		}
		l, err := parseClaudeLogin(string(sec.Data["login"]))
		if err != nil {
			t.Fatal(err)
		}
		return l, sec.Annotations[claudeLeaseAnnotation("login")]
	}

	st.failDataWrites.Store(true)
	if code, _ := get(t, h1.runClient("run-a"), "https://api.anthropic.com/v1/x", hdr); code != 200 || up.last().auth != "Bearer sk-ant-oat-NEW-1" {
		t.Fatalf("proxy-1: %d with %q", code, up.last().auth)
	}
	if l, lease := secret(); l.refreshToken != "sk-ant-ort-1" || !strings.HasPrefix(lease, h1.server.creds.claude.holder+" ") {
		t.Fatalf("after the failed write-back the Secret holds %q, lease %q", l.refreshToken, lease)
	}

	// Past claudeLeaseDuration proxy-2 sees the spent login, still due. It
	// serves what the Secret holds without refreshing it.
	advance(claudeLeaseDuration + 30*time.Second)
	if code, _ := get(t, h2.runClient("run-a"), "https://api.anthropic.com/v1/x", hdr); code != 200 {
		t.Fatalf("proxy-2: %d", code)
	}
	if n := exchanges(); n != 1 {
		t.Fatalf("another replica exchanged the spent refresh token: %d exchanges", n)
	}

	// Writes work again: proxy-1's next request writes the login back
	// (claudeAskEvery has passed, claudeRecheck has not) and frees the lease.
	st.failDataWrites.Store(false)
	if code, _ := get(t, h1.runClient("run-a"), "https://api.anthropic.com/v1/x", hdr); code != 200 || up.last().auth != "Bearer sk-ant-oat-NEW-1" {
		t.Fatalf("proxy-1 after writes recovered: %d with %q", code, up.last().auth)
	}
	if l, lease := secret(); l.refreshToken != "sk-ant-ort-ROTATED-1" || lease != "" {
		t.Fatalf("the Secret was not repaired: %q, lease %q", l.refreshToken, lease)
	}
	if n := exchanges(); n != 1 {
		t.Fatalf("%d exchanges, want 1", n)
	}
}

// The refresh lease outlasts everything a refresh does under it, with room
// for clock skew, so it cannot lapse while the Secret still holds the
// refresh token being spent. Waiting on another replica's lease stays
// shorter than the lease, and a repair lease outlasts the retries that
// extend it.
func TestClaudeOAuthLeaseCoversTheRefresh(t *testing.T) {
	if work := claudeExchangeBudget + claudeWriteBackBudget; claudeLeaseDuration < work+time.Minute {
		t.Fatalf("claudeLeaseDuration %v leaves under a minute of skew margin over the exchange and write-back (%v)", claudeLeaseDuration, work)
	}
	if claudeLeaseWait >= claudeLeaseDuration {
		t.Fatalf("claudeLeaseWait %v is not shorter than claudeLeaseDuration %v", claudeLeaseWait, claudeLeaseDuration)
	}
	if claudeRepairLease < 3*claudeAskEvery {
		t.Fatalf("claudeRepairLease %v could lapse between two background retries (every %v)", claudeRepairLease, claudeAskEvery)
	}
}

// A login written to the Secret while this replica's exchange is in flight
// (here an operator re-linking by hand) is newer than the token the exchange
// spent: the write-back's Conflict retry keeps it rather than overwriting it.
func TestClaudeOAuthWriteBackKeepsALoginWrittenMeanwhile(t *testing.T) {
	up := newClaudeUpstream(t)
	te := newTokenEndpoint(t, "sk-ant-ort-1")
	st := newWritableStore()
	h := newClaudeHarness(t, st, up, te.Client(), te.URL+"/v1/oauth/token", "proxy-1")
	login := egressClaudeOAuth{SecretKeyRef: &secretKeySelector{Name: "claude", Key: "login"}}
	st.setSecret("claude", "login", claudeFile("sk-ant-oat-OLD", "sk-ant-ort-1", time.Now().Add(time.Minute)))
	claudePolicy(st.fakeStore, "claude", login, "https://api.anthropic.com")
	st.addRun("run-a", false, nil, "claude")
	relinked := claudeFile("sk-ant-oat-RELINKED", "sk-ant-ort-RELINKED", time.Now().Add(8*time.Hour))
	te.during = func() {
		sec, err := st.SecretObject(context.Background(), testNS, "claude")
		if err != nil {
			t.Error(err)
			return
		}
		sec.Data["login"] = []byte(relinked)
		if _, err := st.UpdateSecret(context.Background(), sec); err != nil {
			t.Error(err)
		}
	}

	hdr := map[string]string{"Authorization": "Bearer " + claudeOAuthPlaceholder(testNS, login)}
	if code, _ := get(t, h.runClient("run-a"), "https://api.anthropic.com/v1/x", hdr); code != 200 || up.last().auth != "Bearer sk-ant-oat-RELINKED" {
		t.Fatalf("got %d with %q, want the re-linked login", code, up.last().auth)
	}
	sec, err := st.SecretObject(context.Background(), testNS, "claude")
	if err != nil {
		t.Fatal(err)
	}
	if string(sec.Data["login"]) != relinked {
		t.Fatalf("the write-back overwrote the re-linked login: %s", sec.Data["login"])
	}
	if lease := sec.Annotations[claudeLeaseAnnotation("login")]; lease != "" {
		t.Fatalf("the lease was left behind: %q", lease)
	}
}

func TestClaudeOAuthRejectedRefreshKeepsTheStoredLogin(t *testing.T) {
	up := newClaudeUpstream(t)
	te := newTokenEndpoint(t, "sk-ant-ort-someone-elses")
	st := newWritableStore()
	h := newClaudeHarness(t, st, up, te.Client(), te.URL+"/v1/oauth/token", "proxy-1")
	login := egressClaudeOAuth{SecretKeyRef: &secretKeySelector{Name: "claude", Key: "login"}}
	stored := claudeFile("sk-ant-oat-OLD", "sk-ant-ort-1", time.Now().Add(time.Minute))
	st.setSecret("claude", "login", stored)
	claudePolicy(st.fakeStore, "claude", login, "https://api.anthropic.com")
	st.addRun("run-a", false, nil, "claude")
	if code, _ := get(t, h.runClient("run-a"), "https://api.anthropic.com/v1/x", map[string]string{"Authorization": "Bearer " + claudeOAuthPlaceholder(testNS, login)}); code != 200 {
		t.Fatal(code)
	}
	if up.last().auth != "Bearer sk-ant-oat-OLD" {
		t.Fatalf("upstream got %q", up.last().auth)
	}
	sec, _ := st.SecretObject(context.Background(), testNS, "claude")
	if string(sec.Data["login"]) != stored || sec.Annotations[claudeLeaseAnnotation("login")] != "" {
		t.Fatalf("a failed refresh changed the Secret: %v", sec.Annotations)
	}
}

// A Secret login whose refresh fails (a dead refresh token) is not refreshed
// again on every request: the stored login is served, and the next attempt
// waits claudeAskEvery, 401s included.
func TestClaudeOAuthFailedRefreshBacksOff(t *testing.T) {
	up := newClaudeUpstream(t)
	te := newTokenEndpoint(t, "sk-ant-ort-someone-elses")
	st := newWritableStore()
	h := newClaudeHarness(t, st, up, te.Client(), te.URL+"/v1/oauth/token", "proxy-1")
	var mu sync.Mutex
	now := time.Now()
	h.server.creds.claude.now = func() time.Time { mu.Lock(); defer mu.Unlock(); return now }
	login := egressClaudeOAuth{SecretKeyRef: &secretKeySelector{Name: "claude", Key: "login"}}
	st.setSecret("claude", "login", claudeFile("sk-ant-oat-OLD", "sk-ant-ort-1", now.Add(time.Minute)))
	claudePolicy(st.fakeStore, "claude", login, "https://api.anthropic.com")
	st.addRun("run-a", false, nil, "claude")
	placeholder := claudeOAuthPlaceholder(testNS, login)
	c := h.runClient("run-a")
	calls := func() int { te.mu.Lock(); defer te.mu.Unlock(); return te.calls }

	for i := 0; i < 4; i++ {
		get(t, c, "https://api.anthropic.com/v1/x", map[string]string{"Authorization": "Bearer " + placeholder})
		get(t, c, "https://api.anthropic.com/always-401", map[string]string{"Authorization": "Bearer " + placeholder})
	}
	if n := calls(); n != 1 {
		t.Fatalf("a failing refresh was tried %d times within claudeAskEvery", n)
	}
	if up.last().auth != "Bearer sk-ant-oat-OLD" {
		t.Fatalf("upstream got %q", up.last().auth)
	}
	writes := st.updates.Load()

	mu.Lock()
	now = now.Add(claudeAskEvery)
	mu.Unlock()
	get(t, c, "https://api.anthropic.com/v1/x", map[string]string{"Authorization": "Bearer " + placeholder})
	if n := calls(); n != 2 {
		t.Fatalf("after claudeAskEvery the refresh was tried %d times in all, want 2", n)
	}
	if st.updates.Load() == writes {
		t.Fatal("the retry did not take the lease")
	}
}

// A refresh whose answer is lost after the token endpoint may have rotated
// the token (a cut-off connection, a 5xx, a 2xx without a usable login) does
// not release the lease for a retry: the Secret holds a token that may be
// spent, so no replica, this one included, spends it again before the repair
// lease lapses. A clean 4xx (TestClaudeOAuthFailedRefreshBacksOff) does.
func TestClaudeOAuthUnknownRefreshOutcomeHoldsTheLease(t *testing.T) {
	answers := map[string]func(w http.ResponseWriter, rotated string){
		"reset": func(w http.ResponseWriter, _ string) {
			conn, _, err := w.(http.Hijacker).Hijack()
			if err == nil {
				_ = conn.Close()
			}
		},
		"5xx": func(w http.ResponseWriter, _ string) { w.WriteHeader(http.StatusBadGateway) },
		"2xx without a login": func(w http.ResponseWriter, _ string) {
			io.WriteString(w, `{"token_type":"bearer"}`)
		},
	}
	for name, answer := range answers {
		t.Run(name, func(t *testing.T) {
			up := newClaudeUpstream(t)
			te := newTokenEndpoint(t, "sk-ant-ort-1")
			te.answer = answer
			st := newWritableStore()
			h1 := newClaudeHarness(t, st, up, te.Client(), te.URL+"/v1/oauth/token", "proxy-1")
			h2 := newClaudeHarness(t, st, up, te.Client(), te.URL+"/v1/oauth/token", "proxy-2")
			var mu sync.Mutex
			now := time.Now()
			clock := func() time.Time { mu.Lock(); defer mu.Unlock(); return now }
			h1.server.creds.claude.now, h2.server.creds.claude.now = clock, clock
			login := egressClaudeOAuth{SecretKeyRef: &secretKeySelector{Name: "claude", Key: "login"}}
			stored := claudeFile("sk-ant-oat-OLD", "sk-ant-ort-1", now.Add(time.Minute))
			st.setSecret("claude", "login", stored)
			claudePolicy(st.fakeStore, "claude", login, "https://api.anthropic.com")
			st.addRun("run-a", false, nil, "claude")
			hdr := map[string]string{"Authorization": "Bearer " + claudeOAuthPlaceholder(testNS, login)}
			calls := func() int { te.mu.Lock(); defer te.mu.Unlock(); return te.calls }

			if code, _ := get(t, h1.runClient("run-a"), "https://api.anthropic.com/v1/x", hdr); code != 200 {
				t.Fatal(code)
			}
			if up.last().auth != "Bearer sk-ant-oat-OLD" {
				t.Fatalf("upstream got %q", up.last().auth)
			}
			sec, _ := st.SecretObject(context.Background(), testNS, "claude")
			if lease := leaseOf(sec, "login"); lease.holder != h1.server.creds.claude.holder || !lease.repair {
				t.Fatalf("lease after an unknown outcome: %+v, want proxy-1's repair lease", lease)
			}
			if h1.metrics.Get(`aktis_egress_claude_refreshes_total{source="secret",outcome="unknown"}`) == 0 {
				t.Fatal("the unknown outcome was not counted")
			}

			// Past claudeAskEvery, neither replica spends the token again.
			mu.Lock()
			now = now.Add(claudeAskEvery + time.Second)
			mu.Unlock()
			for _, h := range []*claudeHarness{h1, h2} {
				get(t, h.runClient("run-a"), "https://api.anthropic.com/v1/x", hdr)
				get(t, h.runClient("run-a"), "https://api.anthropic.com/always-401", hdr)
			}
			if n := calls(); n != 1 {
				t.Fatalf("a token that may be spent was exchanged %d times, want 1", n)
			}

			// Once the repair lease lapses, a refresh may be tried again.
			mu.Lock()
			now = now.Add(claudeRepairLease)
			mu.Unlock()
			get(t, h2.runClient("run-a"), "https://api.anthropic.com/v1/x", hdr)
			if n := calls(); n != 2 {
				t.Fatalf("after the lease lapsed the refresh was tried %d times in all, want 2", n)
			}
		})
	}
}

// A 2xx that is not a usable login but carries a rotated refresh token keeps
// that token: the old one is spent.
func TestClaudeOAuthRotatedTokenInAPartialAnswerIsKept(t *testing.T) {
	up := newClaudeUpstream(t)
	te := newTokenEndpoint(t, "sk-ant-ort-1")
	te.answer = func(w http.ResponseWriter, rotated string) {
		fmt.Fprintf(w, `{"access_token":"sk-ant-oat-PARTIAL","refresh_token":%q}`, rotated)
	}
	st := newWritableStore()
	h := newClaudeHarness(t, st, up, te.Client(), te.URL+"/v1/oauth/token", "proxy-1")
	login := egressClaudeOAuth{SecretKeyRef: &secretKeySelector{Name: "claude", Key: "login"}}
	st.setSecret("claude", "login", claudeFile("sk-ant-oat-OLD", "sk-ant-ort-1", time.Now().Add(time.Minute)))
	claudePolicy(st.fakeStore, "claude", login, "https://api.anthropic.com")
	st.addRun("run-a", false, nil, "claude")
	hdr := map[string]string{"Authorization": "Bearer " + claudeOAuthPlaceholder(testNS, login)}
	if code, _ := get(t, h.runClient("run-a"), "https://api.anthropic.com/v1/x", hdr); code != 200 {
		t.Fatal(code)
	}
	if up.last().auth != "Bearer sk-ant-oat-PARTIAL" {
		t.Fatalf("upstream got %q", up.last().auth)
	}
	sec, _ := st.SecretObject(context.Background(), testNS, "claude")
	held, err := parseClaudeLogin(string(sec.Data["login"]))
	if err != nil || held.refreshToken != "sk-ant-ort-ROTATED-1" {
		t.Fatalf("the Secret holds %+v (%v), want the rotated refresh token", held, err)
	}
	if !held.due(time.Now()) {
		t.Fatal("a login without a known lifetime was not due for a proper refresh")
	}
}

// A Secret the proxy may read but not write (outside egress.writableSecrets)
// is served unrefreshed while it works, the lease is not tried again on every
// request, and once it expires the request fails naming the fix.
func TestClaudeOAuthUnleasableSecretBacksOff(t *testing.T) {
	up := newClaudeUpstream(t)
	te := newTokenEndpoint(t, "sk-ant-ort-someone-elses")
	st := newWritableStore()
	st.forbid.Store(true)
	h := newClaudeHarness(t, st, up, te.Client(), te.URL+"/v1/oauth/token", "proxy-1")
	var mu sync.Mutex
	now := time.Now()
	h.server.creds.claude.now = func() time.Time { mu.Lock(); defer mu.Unlock(); return now }
	login := egressClaudeOAuth{SecretKeyRef: &secretKeySelector{Name: "claude", Key: "login"}}
	st.setSecret("claude", "login", claudeFile("sk-ant-oat-OLD", "sk-ant-ort-1", now.Add(time.Minute)))
	claudePolicy(st.fakeStore, "claude", login, "https://api.anthropic.com")
	st.addRun("run-a", false, nil, "claude")
	placeholder := claudeOAuthPlaceholder(testNS, login)
	c := h.runClient("run-a")

	for i := 0; i < 4; i++ {
		get(t, c, "https://api.anthropic.com/v1/x", map[string]string{"Authorization": "Bearer " + placeholder})
		get(t, c, "https://api.anthropic.com/always-401", map[string]string{"Authorization": "Bearer " + placeholder})
	}
	if n := st.reads.Load(); n != 1 {
		t.Fatalf("the unleasable Secret was read %d times within claudeAskEvery, want 1", n)
	}
	if up.last().auth != "Bearer sk-ant-oat-OLD" {
		t.Fatalf("upstream got %q", up.last().auth)
	}
	te.mu.Lock()
	exchanges := te.calls
	te.mu.Unlock()
	if exchanges != 0 {
		t.Fatalf("refreshed %d times without the lease", exchanges)
	}

	mu.Lock()
	now = now.Add(claudeAskEvery)
	mu.Unlock()
	get(t, c, "https://api.anthropic.com/v1/x", map[string]string{"Authorization": "Bearer " + placeholder})
	if n := st.reads.Load(); n != 2 {
		t.Fatalf("after claudeAskEvery the Secret was read %d times in all, want 2", n)
	}
	if h.metrics.Get(`aktis_egress_claude_refreshes_total{source="secret",outcome="forbidden"}`) == 0 {
		t.Fatal("the refused lease was not counted")
	}

	// Once the login has expired, the run is told why it can't have one.
	mu.Lock()
	now = now.Add(2 * time.Minute)
	mu.Unlock()
	code, body := get(t, c, "https://api.anthropic.com/v1/x", map[string]string{"Authorization": "Bearer " + placeholder})
	if code != http.StatusBadGateway || !strings.Contains(body, "egress.writableSecrets") {
		t.Fatalf("with an expired login the proxy may not renew: %d %q, want a 502 naming egress.writableSecrets", code, body)
	}
}

func TestClaudeOAuthFailedReloadServesTheCachedLogin(t *testing.T) {
	up := newClaudeUpstream(t)
	te := newTokenEndpoint(t, "sk-ant-ort-unused")
	st := newWritableStore()
	h := newClaudeHarness(t, st, up, te.Client(), te.URL+"/v1/oauth/token", "proxy-1")
	var mu sync.Mutex
	now := time.Now()
	h.server.creds.claude.now = func() time.Time { mu.Lock(); defer mu.Unlock(); return now }
	advance := func(d time.Duration) { mu.Lock(); now = now.Add(d); mu.Unlock() }
	login := egressClaudeOAuth{SecretKeyRef: &secretKeySelector{Name: "claude", Key: "login"}}
	st.setSecret("claude", "login", claudeFile("sk-ant-oat-OK", "sk-ant-ort-1", now.Add(8*time.Hour)))
	claudePolicy(st.fakeStore, "claude", login, "https://api.anthropic.com")
	st.addRun("run-a", false, nil, "claude")
	placeholder := claudeOAuthPlaceholder(testNS, login)
	c := h.runClient("run-a")
	hdr := map[string]string{"Authorization": "Bearer " + placeholder}

	if code, _ := get(t, c, "https://api.anthropic.com/v1/x", hdr); code != 200 {
		t.Fatalf("first request: %d", code)
	}
	st.failReads.Store(true)
	advance(claudeRecheck)
	for i := 0; i < 4; i++ {
		if code, _ := get(t, c, "https://api.anthropic.com/v1/x", hdr); code != 200 {
			t.Fatalf("request %d while the API server is down: %d, want the cached login served", i, code)
		}
	}
	if up.last().auth != "Bearer sk-ant-oat-OK" {
		t.Fatalf("upstream got %q", up.last().auth)
	}
	if n := st.reads.Load(); n != 2 {
		t.Fatalf("the Secret was read %d times, want 2 (one load, one failed reload, then a pause)", n)
	}

	// Once the cached login has expired there is nothing left to serve.
	advance(9 * time.Hour)
	if code, _ := get(t, c, "https://api.anthropic.com/v1/x", hdr); code != http.StatusBadGateway {
		t.Fatalf("with an expired login and no API server: %d, want 502", code)
	}
}

func TestClaudeOAuthLinkedLoginIsRenewedByTheGateway(t *testing.T) {
	up := newClaudeUpstream(t)
	var calls atomic.Int32
	gw := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || r.URL.Path != "/claude-auth/api/credential" || r.Header.Get("Authorization") != "Bearer grant-1" {
			w.WriteHeader(401)
			return
		}
		calls.Add(1)
		time.Sleep(100 * time.Millisecond)
		_ = json.NewEncoder(w).Encode(map[string]string{"credentialsJson": claudeFile("sk-ant-oat-GW", "sk-ant-ort-GW", time.Now().Add(8*time.Hour))})
	}))
	defer gw.Close()
	st := newFakeStore()
	h := newClaudeHarness(t, st, up, gw.Client(), "", "")
	st.mu.Lock()
	st.idps[testNS+"/claude-remote"] = &identityProvider{}
	st.idps[testNS+"/claude-remote"].Spec.EnvVar = "CLAUDE_LOGIN_CREDENTIALS_JSON"
	st.mu.Unlock()
	login := egressClaudeOAuth{IdentityProvider: "claude-remote"}
	claudePolicy(st, "claude", login, "https://api.anthropic.com")
	st.setSecret("run-creds", "login", claudeFile("sk-ant-oat-OLD", "sk-ant-ort-OLD", time.Now().Add(2*time.Minute)))
	st.setSecret("run-creds", "url", gw.URL+"/claude-auth/api/credential")
	st.setSecret("run-creds", "grant", "grant-1")
	run := st.addRun("run-a", false, nil, "claude")
	run.Spec.SecretEnv = []secretEnvVar{
		{Name: "CLAUDE_LOGIN_CREDENTIALS_JSON", SecretRef: secretKeySelector{Name: "run-creds", Key: "login"}},
		{Name: claudeGrantURLEnv, SecretRef: secretKeySelector{Name: "run-creds", Key: "url"}},
		{Name: claudeGrantTokenEnv, SecretRef: secretKeySelector{Name: "run-creds", Key: "grant"}},
	}
	placeholder := claudeOAuthPlaceholder(testNS, login)
	if placeholder != "aktis-placeholder-claudeoauth-idp-claude-remote" {
		t.Fatal(placeholder)
	}

	var wg sync.WaitGroup
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if code, _ := get(t, h.runClient("run-a"), "https://api.anthropic.com/v1/x", map[string]string{"Authorization": "Bearer " + placeholder}); code != 200 {
				t.Error(code)
			}
		}()
	}
	wg.Wait()
	if calls.Load() != 1 {
		t.Fatalf("asked the gateway %d times", calls.Load())
	}
	up.mu.Lock()
	for _, s := range up.seen {
		if s.auth != "Bearer sk-ant-oat-GW" {
			t.Fatalf("upstream got %q", s.auth)
		}
	}
	up.mu.Unlock()

	// A run without the login: a 502 naming the source, nothing forwarded.
	run.Spec.SecretEnv = nil
	h.server.creds.claude.invalidate(claudeKey(run, &authCandidate{auth: egressAuth{ClaudeOAuth: &login}, namespace: testNS}), "")
	n := up.count()
	code, body := get(t, h.runClient("run-a"), "https://api.anthropic.com/v1/x", map[string]string{"Authorization": "Bearer " + placeholder})
	if code != http.StatusBadGateway || !strings.Contains(body, "CLAUDE_LOGIN_CREDENTIALS_JSON") || up.count() != n {
		t.Fatalf("got %d %q", code, body)
	}
}

func TestClaudeOAuthPlaceholderVectors(t *testing.T) {
	// Pinned on both sides (core-controller agentrun_egress_test.go).
	if got := claudeOAuthPlaceholder("aktis", egressClaudeOAuth{IdentityProvider: "claude-remote"}); got != "aktis-placeholder-claudeoauth-idp-claude-remote" {
		t.Fatal(got)
	}
	if got := claudeOAuthRefreshPlaceholder("aktis", egressClaudeOAuth{IdentityProvider: "claude-remote"}); got != "aktis-placeholder-claudeoauth-refresh-idp-claude-remote" {
		t.Fatal(got)
	}
	if got := claudeOAuthPlaceholder("aktis", egressClaudeOAuth{SecretKeyRef: &secretKeySelector{Name: "swe", Key: "CLAUDE_LOGIN_CREDENTIALS_JSON"}}); got != "aktis-placeholder-claudeoauth-secret-c23d6cc90b83f858" {
		t.Fatal(got)
	}
}

func TestRedactReaderAcrossReads(t *testing.T) {
	secret := "sk-ant-oat-REALTOKEN"
	src := strings.Repeat("a", 32<<10-5) + secret + " and " + secret
	r := &redactReader{src: io.NopCloser(&slowReader{s: src, n: 7}), secret: []byte(secret), repl: []byte("X")}
	out, _ := io.ReadAll(r)
	if strings.Contains(string(out), "REAL") || !strings.HasSuffix(string(out), "X and X") {
		t.Fatalf("got %q", out[len(out)-20:])
	}
}

type slowReader struct {
	s string
	n int
}

func (r *slowReader) Read(p []byte) (int, error) {
	if r.s == "" {
		return 0, io.EOF
	}
	n := min(r.n, len(p), len(r.s))
	copy(p, r.s[:n])
	r.s = r.s[n:]
	return n, nil
}

// The login is never injected into a request that would turn it into a
// credential the pod keeps (an API key) or into another OAuth grant.
func TestClaudeOAuthRefusesCredentialMintingPaths(t *testing.T) {
	up := newClaudeUpstream(t)
	st := newWritableStore()
	h := newClaudeHarness(t, st, up, nil, "", "")
	login := egressClaudeOAuth{SecretKeyRef: &secretKeySelector{Name: "claude", Key: "login"}}
	st.setSecret("claude", "login", claudeFile("sk-ant-oat-REAL", "sk-ant-ort-REAL", time.Now().Add(8*time.Hour)))
	claudePolicy(st.fakeStore, "claude", login, "https://api.anthropic.com", "https://claude.ai")
	st.addRun("run-a", false, nil, "claude")
	hdr := map[string]string{"Authorization": "Bearer " + claudeOAuthPlaceholder(testNS, login)}
	c := h.runClient("run-a")

	for _, u := range []string{
		"https://api.anthropic.com/api/oauth/claude_cli/create_api_key",
		"https://api.anthropic.com/API/OAuth/claude_cli/Create-Api-Key",
		"https://api.anthropic.com//api/oauth/claude_cli/./create_api_key",
		"https://api.anthropic.com/api/oauth/claude_cli/create%5Fapi%5Fkey",
		"https://claude.ai/api/organizations/org-1/api_keys",
		"https://api.anthropic.com/v1/oauth/authorize",
		"https://api.anthropic.com/api/oauth/token",
		"https://claude.ai/oauth/token",
	} {
		n := up.count()
		code, body := get(t, c, u, hdr)
		if code != http.StatusForbidden || up.count() != n || strings.Contains(body, "REAL") {
			t.Fatalf("%s: %d %q, upstream saw %d new requests", u, code, body, up.count()-n)
		}
	}
	// What Remote Control and inference call still gets the login.
	for _, u := range []string{"https://api.anthropic.com/v1/messages", "https://api.anthropic.com/api/oauth/profile", "https://claude.ai/v1/sessions/s-1/events"} {
		if code, _ := get(t, c, u, hdr); code != 200 || up.last().auth != "Bearer sk-ant-oat-REAL" {
			t.Fatalf("%s: %d with %q", u, code, up.last().auth)
		}
	}
	// A request without the placeholder is not the proxy's to refuse.
	if code, _ := get(t, c, "https://api.anthropic.com/api/oauth/claude_cli/create_api_key", map[string]string{"Authorization": "Bearer eyJsession"}); code != 200 || up.last().auth != "Bearer eyJsession" {
		t.Fatalf("a request without the placeholder: %d %+v", code, up.last())
	}
}

// A 401 on a linked login that isn't due asks the gateway to refresh it,
// naming the refused token, rather than caching the same token again until
// it nears expiry. A 401 on the token that produced asks for nothing more.
func TestClaudeOAuthLinked401ForcesTheGateway(t *testing.T) {
	up := newClaudeUpstream(t)
	var mu sync.Mutex
	current, forced, asks := "sk-ant-oat-OLD", 0, 0
	gw := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body struct {
			Rejected string `json:"rejectedAccessToken"`
		}
		_ = json.NewDecoder(r.Body).Decode(&body)
		mu.Lock()
		asks++
		if body.Rejected != "" && body.Rejected == current {
			forced++
			current = fmt.Sprintf("sk-ant-oat-NEW-%d", forced)
		}
		tok := current
		mu.Unlock()
		_ = json.NewEncoder(w).Encode(map[string]string{"credentialsJson": claudeFile(tok, "", time.Now().Add(8*time.Hour+time.Duration(forced)*time.Minute))})
	}))
	defer gw.Close()
	st := newFakeStore()
	h := newClaudeHarness(t, st, up, gw.Client(), "", "")
	var cmu sync.Mutex
	now := time.Now()
	h.server.creds.claude.now = func() time.Time { cmu.Lock(); defer cmu.Unlock(); return now }
	advance := func(d time.Duration) { cmu.Lock(); now = now.Add(d); cmu.Unlock() }
	st.mu.Lock()
	st.idps[testNS+"/claude-remote"] = &identityProvider{}
	st.idps[testNS+"/claude-remote"].Spec.EnvVar = "CLAUDE_LOGIN_CREDENTIALS_JSON"
	st.mu.Unlock()
	login := egressClaudeOAuth{IdentityProvider: "claude-remote"}
	claudePolicy(st, "claude", login, "https://api.anthropic.com")
	st.setSecret("run-creds", "login", claudeFile("sk-ant-oat-OLD", "sk-ant-ort-OLD", time.Now().Add(8*time.Hour)))
	st.setSecret("run-creds", "url", gw.URL+"/claude-auth/api/credential")
	st.setSecret("run-creds", "grant", "grant-1")
	run := st.addRun("run-a", false, nil, "claude")
	run.Spec.SecretEnv = []secretEnvVar{
		{Name: "CLAUDE_LOGIN_CREDENTIALS_JSON", SecretRef: secretKeySelector{Name: "run-creds", Key: "login"}},
		{Name: claudeGrantURLEnv, SecretRef: secretKeySelector{Name: "run-creds", Key: "url"}},
		{Name: claudeGrantTokenEnv, SecretRef: secretKeySelector{Name: "run-creds", Key: "grant"}},
	}
	hdr := map[string]string{"Authorization": "Bearer " + claudeOAuthPlaceholder(testNS, login)}
	c := h.runClient("run-a")

	if code, _ := get(t, c, "https://api.anthropic.com/v1/x", hdr); code != 200 || up.last().auth != "Bearer sk-ant-oat-OLD" {
		t.Fatalf("got %d with %q", code, up.last().auth)
	}
	get(t, c, "https://api.anthropic.com/always-401", hdr)
	if code, _ := get(t, c, "https://api.anthropic.com/v1/x", hdr); code != 200 || up.last().auth != "Bearer sk-ant-oat-NEW-1" {
		t.Fatalf("after a 401: %d with %q", code, up.last().auth)
	}
	// The route keeps answering 401 to the token the forced ask produced:
	// nothing more is forced, however long it goes on.
	for i := 0; i < 4; i++ {
		advance(claudeAskEvery)
		get(t, c, "https://api.anthropic.com/always-401", hdr)
		get(t, c, "https://api.anthropic.com/v1/x", hdr)
	}
	mu.Lock()
	defer mu.Unlock()
	if forced != 1 {
		t.Fatalf("%d forced refreshes, want 1 (%d asks)", forced, asks)
	}
	if up.last().auth != "Bearer sk-ant-oat-NEW-1" {
		t.Fatalf("upstream got %q", up.last().auth)
	}
}

// An expired linked login the gateway can't renew is refused, not a stale
// copy injected for upstream 401s, and the CLI's own refresh fails too instead
// of being answered with placeholders it would retry with (ADR 0065). Both
// answers say "logged out" (a 401 authentication_error, an invalid_grant),
// not "upstream down": a 502 made the CLI retry for minutes and then hand the
// error back as a successful turn, and the human was never asked to link again.
func TestClaudeOAuthExpiredLinkedLoginTheGatewayCantRenewFails(t *testing.T) {
	up := newClaudeUpstream(t)
	gw := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, "refresh is off", http.StatusServiceUnavailable)
	}))
	defer gw.Close()
	st := newFakeStore()
	h := newClaudeHarness(t, st, up, gw.Client(), "", "")
	st.mu.Lock()
	st.idps[testNS+"/claude-remote"] = &identityProvider{}
	st.idps[testNS+"/claude-remote"].Spec.EnvVar = "CLAUDE_LOGIN_CREDENTIALS_JSON"
	st.mu.Unlock()
	login := egressClaudeOAuth{IdentityProvider: "claude-remote"}
	claudePolicy(st, "claude", login, "https://api.anthropic.com", "https://platform.claude.com")
	st.setSecret("run-creds", "login", claudeFile("sk-ant-oat-EXPIRED", "sk-ant-ort-EXPIRED", time.Now().Add(-time.Minute)))
	st.setSecret("run-creds", "url", gw.URL+"/claude-auth/api/credential")
	st.setSecret("run-creds", "grant", "grant-1")
	run := st.addRun("run-a", false, nil, "claude")
	run.Spec.SecretEnv = []secretEnvVar{
		{Name: "CLAUDE_LOGIN_CREDENTIALS_JSON", SecretRef: secretKeySelector{Name: "run-creds", Key: "login"}},
		{Name: claudeGrantURLEnv, SecretRef: secretKeySelector{Name: "run-creds", Key: "url"}},
		{Name: claudeGrantTokenEnv, SecretRef: secretKeySelector{Name: "run-creds", Key: "grant"}},
	}
	hdr := map[string]string{"Authorization": "Bearer " + claudeOAuthPlaceholder(testNS, login)}
	c := h.runClient("run-a")

	n := up.count()
	// The first asks the gateway; the second is inside claudeAskEvery.
	for i := 0; i < 2; i++ {
		code, body := get(t, c, "https://api.anthropic.com/v1/x", hdr)
		if code != http.StatusUnauthorized || !strings.Contains(body, `"authentication_error"`) || !strings.Contains(body, "OAuth token has expired") || up.count() != n {
			t.Fatalf("request %d: %d %q, upstream saw %d", i, code, body, up.count()-n)
		}
	}
	res, err := c.Post("https://platform.claude.com/v1/oauth/token", "application/json",
		strings.NewReader(`{"grant_type":"refresh_token","refresh_token":"`+claudeOAuthRefreshPlaceholder(testNS, login)+`"}`))
	if err != nil {
		t.Fatal(err)
	}
	b, _ := io.ReadAll(res.Body)
	res.Body.Close()
	if res.StatusCode != http.StatusBadRequest || !strings.Contains(string(b), "invalid_grant") || strings.Contains(string(b), "aktis-placeholder") || up.count() != n {
		t.Fatalf("CLI refresh: %d %q", res.StatusCode, b)
	}
}

// A chunk that does not end in the start of the secret goes out at once, not
// with the next one: a streamed response is not held back.
func TestRedactReaderDoesNotHoldBackStreamedChunks(t *testing.T) {
	secret := "sk-ant-oat-REALTOKEN"
	pr, pw := io.Pipe()
	defer pw.Close()
	r := &redactReader{src: pr, secret: []byte(secret), repl: []byte("X")}
	readOne := func(write, want string) {
		t.Helper()
		go func() { _, _ = pw.Write([]byte(write)) }()
		got := make(chan string, 1)
		go func() {
			buf := make([]byte, 64)
			n, _ := r.Read(buf)
			got <- string(buf[:n])
		}()
		select {
		case g := <-got:
			if g != want {
				t.Fatalf("read %q, want %q", g, want)
			}
		case <-time.After(2 * time.Second):
			t.Fatalf("%q was held back", write)
		}
	}
	readOne(`{"event":"a"}`+"\n", `{"event":"a"}`+"\n")
	// A tail that may begin the secret waits for the next chunk ...
	readOne(`{"t":"`+secret+`"} sk-ant`, `{"t":"X"} `)
	// ... which completes it, or shows it was not the secret.
	readOne(`-oat-REALTOKEN!`, `X!`)
}

// Leases are per Secret key: a replica that holds the lease on one login
// still takes its own on another login in the same Secret, and releasing
// either leaves the other alone.
func TestClaudeOAuthLeasesArePerKey(t *testing.T) {
	up := newClaudeUpstream(t)
	te := newTokenEndpoint(t, "sk-ant-ort-1")
	st := newWritableStore()
	h := newClaudeHarness(t, st, up, te.Client(), te.URL+"/v1/oauth/token", "proxy-1")
	login := egressClaudeOAuth{SecretKeyRef: &secretKeySelector{Name: "claude", Key: "b.json"}}
	st.setSecret("claude", "a.json", claudeFile("sk-ant-oat-A", "sk-ant-ort-A", time.Now().Add(time.Minute)))
	st.setSecret("claude", "b.json", claudeFile("sk-ant-oat-OLD", "sk-ant-ort-1", time.Now().Add(time.Minute)))
	// proxy-1 is refreshing a.json (its lease, its exchange elsewhere).
	sec, _ := st.SecretObject(context.Background(), testNS, "claude")
	leaseA := h.server.creds.claude.leaseValue(time.Now().Add(claudeLeaseDuration), false)
	sec.Annotations[claudeLeaseAnnotation("a.json")] = leaseA
	if _, err := st.UpdateSecret(context.Background(), sec); err != nil {
		t.Fatal(err)
	}
	claudePolicy(st.fakeStore, "claude", login, "https://api.anthropic.com")
	st.addRun("run-a", false, nil, "claude")
	var during string
	te.during = func() {
		sec, err := st.SecretObject(context.Background(), testNS, "claude")
		if err != nil {
			t.Error(err)
			return
		}
		during = sec.Annotations[claudeLeaseAnnotation("b.json")]
	}

	hdr := map[string]string{"Authorization": "Bearer " + claudeOAuthPlaceholder(testNS, login)}
	if code, _ := get(t, h.runClient("run-a"), "https://api.anthropic.com/v1/x", hdr); code != 200 || up.last().auth != "Bearer sk-ant-oat-NEW-1" {
		t.Fatalf("got %d with %q", code, up.last().auth)
	}
	if !strings.HasPrefix(during, h.server.creds.claude.holder+" ") {
		t.Fatalf("b.json was refreshed without its own lease (held %q)", during)
	}
	sec, _ = st.SecretObject(context.Background(), testNS, "claude")
	if got := sec.Annotations[claudeLeaseAnnotation("a.json")]; got != leaseA {
		t.Fatalf("b.json's write-back touched a.json's lease: %q", got)
	}
	if got := sec.Annotations[claudeLeaseAnnotation("b.json")]; got != "" {
		t.Fatalf("b.json's lease was left behind: %q", got)
	}
}

// A refresh lease is told from a repair lease by its flag, not its expiry: a
// load waits on another replica's refresh lease, however late it was taken,
// and does not wait on a repair lease.
func TestClaudeOAuthRepairLeaseIsMarked(t *testing.T) {
	for _, tc := range []struct {
		other  string
		repair bool
	}{{"proxy-2", false}, {"proxy-2", true}, {"proxy-1", false}} {
		repair := tc.repair
		t.Run(fmt.Sprintf("other=%s/repair=%v", tc.other, repair), func(t *testing.T) {
			up := newClaudeUpstream(t)
			te := newTokenEndpoint(t, "sk-ant-ort-1")
			st := newWritableStore()
			h := newClaudeHarness(t, st, up, te.Client(), te.URL+"/v1/oauth/token", "proxy-1")
			login := egressClaudeOAuth{SecretKeyRef: &secretKeySelector{Name: "claude", Key: "login"}}
			st.setSecret("claude", "login", claudeFile("sk-ant-oat-OLD", "sk-ant-ort-1", time.Now().Add(time.Minute)))
			// Another replica's lease, taken well after this load could have
			// started: it ends past now+claudeLeaseDuration. "proxy-1" is this
			// pod's previous process (a container restart keeps the pod
			// name), which may have died mid-exchange: still not ours.
			sec, _ := st.SecretObject(context.Background(), testNS, "claude")
			other := newClaudeLogins(Config{Holder: tc.other}, st, nil, nil, nil)
			sec.Annotations[claudeLeaseAnnotation("login")] = other.leaseValue(time.Now().Add(claudeLeaseDuration+time.Minute), repair)
			if _, err := st.UpdateSecret(context.Background(), sec); err != nil {
				t.Fatal(err)
			}
			claudePolicy(st.fakeStore, "claude", login, "https://api.anthropic.com")
			st.addRun("run-a", false, nil, "claude")
			if !repair {
				// The other holder finishes its refresh shortly.
				go func() {
					time.Sleep(500 * time.Millisecond)
					sec, err := st.SecretObject(context.Background(), testNS, "claude")
					if err != nil {
						t.Error(err)
						return
					}
					sec.Data["login"] = []byte(claudeFile("sk-ant-oat-BY-2", "sk-ant-ort-BY-2", time.Now().Add(8*time.Hour)))
					delete(sec.Annotations, claudeLeaseAnnotation("login"))
					if _, err := st.UpdateSecret(context.Background(), sec); err != nil {
						t.Error(err)
					}
				}()
			}
			hdr := map[string]string{"Authorization": "Bearer " + claudeOAuthPlaceholder(testNS, login)}
			start := time.Now()
			if code, _ := get(t, h.runClient("run-a"), "https://api.anthropic.com/v1/x", hdr); code != 200 {
				t.Fatal(code)
			}
			want, waited := "Bearer sk-ant-oat-BY-2", time.Since(start) >= 400*time.Millisecond
			if repair {
				want = "Bearer sk-ant-oat-OLD"
				if waited {
					t.Fatal("waited on a repair lease")
				}
			}
			if got := up.last().auth; got != want {
				t.Fatalf("upstream got %q, want %q", got, want)
			}
			te.mu.Lock()
			defer te.mu.Unlock()
			if te.calls != 0 {
				t.Fatalf("refreshed under another replica's lease: %d exchanges", te.calls)
			}
		})
	}
}

// A login refreshed but not written back is written back in the background,
// with no further request, and its repair lease is kept up meanwhile.
func TestClaudeOAuthUnwrittenLoginIsRepairedInTheBackground(t *testing.T) {
	up := newClaudeUpstream(t)
	te := newTokenEndpoint(t, "sk-ant-ort-1")
	st := newWritableStore()
	h := newClaudeHarness(t, st, up, te.Client(), te.URL+"/v1/oauth/token", "proxy-1")
	cl := h.server.creds.claude
	cl.repairEvery = 20 * time.Millisecond
	var mu sync.Mutex
	now := time.Now()
	cl.now = func() time.Time { mu.Lock(); defer mu.Unlock(); return now }
	login := egressClaudeOAuth{SecretKeyRef: &secretKeySelector{Name: "claude", Key: "login"}}
	st.setSecret("claude", "login", claudeFile("sk-ant-oat-OLD", "sk-ant-ort-1", now.Add(time.Minute)))
	claudePolicy(st.fakeStore, "claude", login, "https://api.anthropic.com")
	st.addRun("run-a", false, nil, "claude")
	secret := func() (*claudeLogin, claudeLease) {
		sec, err := st.SecretObject(context.Background(), testNS, "claude")
		if err != nil {
			t.Fatal(err)
		}
		l, err := parseClaudeLogin(string(sec.Data["login"]))
		if err != nil {
			t.Fatal(err)
		}
		return l, leaseOf(sec, "login")
	}

	st.failDataWrites.Store(true)
	hdr := map[string]string{"Authorization": "Bearer " + claudeOAuthPlaceholder(testNS, login)}
	if code, _ := get(t, h.runClient("run-a"), "https://api.anthropic.com/v1/x", hdr); code != 200 || up.last().auth != "Bearer sk-ant-oat-NEW-1" {
		t.Fatalf("%d with %q", code, up.last().auth)
	}
	if _, lease := secret(); lease.holder != cl.holder || !lease.repair {
		t.Fatalf("no repair lease after the failed write-back: %+v", lease)
	}

	// No traffic, and the repair lease's first term runs out: the retries
	// keep extending it.
	mu.Lock()
	now = now.Add(claudeRepairLease + time.Minute)
	mu.Unlock()
	deadline := time.Now().Add(5 * time.Second)
	for {
		_, lease := secret()
		if lease.holder == cl.holder && lease.repair && lease.until.After(cl.now()) {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("the repair lease lapsed with no traffic: %+v", lease)
		}
		time.Sleep(10 * time.Millisecond)
	}

	// Writes work again: the login lands with no request to carry it.
	st.failDataWrites.Store(false)
	deadline = time.Now().Add(5 * time.Second)
	for {
		l, lease := secret()
		if l.refreshToken == "sk-ant-ort-ROTATED-1" && lease.holder == "" {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("not written back in the background: %q, lease %+v", l.refreshToken, lease)
		}
		time.Sleep(10 * time.Millisecond)
	}
	te.mu.Lock()
	defer te.mu.Unlock()
	if te.calls != 1 {
		t.Fatalf("%d exchanges, want 1", te.calls)
	}
}

func TestClaudeOAuthExpiredSecretLoginWithRefusedRefreshIsAnError(t *testing.T) {
	up := newClaudeUpstream(t)
	te := newTokenEndpoint(t, "sk-ant-ort-CURRENT")
	st := newWritableStore()
	h := newClaudeHarness(t, st, up, te.Client(), te.URL+"/v1/oauth/token", "proxy-1")
	login := egressClaudeOAuth{SecretKeyRef: &secretKeySelector{Name: "claude", Key: "login"}}
	// Expired, and its refresh token is dead: the endpoint answers invalid_grant.
	st.setSecret("claude", "login", claudeFile("sk-ant-oat-OLD", "sk-ant-ort-DEAD", time.Now().Add(-time.Minute)))
	claudePolicy(st.fakeStore, "claude", login, "https://api.anthropic.com")
	st.addRun("run-a", false, nil, "claude")
	placeholder := claudeOAuthPlaceholder(testNS, login)

	code, body := get(t, h.runClient("run-a"), "https://api.anthropic.com/v1/messages", map[string]string{"Authorization": "Bearer " + placeholder})
	if code != http.StatusBadGateway || !strings.Contains(body, "replace the login") {
		t.Fatalf("got %d %q; want a 502 saying the Secret's login needs replacing", code, body)
	}
	up.mu.Lock()
	defer up.mu.Unlock()
	if len(up.seen) != 0 {
		t.Fatalf("an expired login was forwarded: %v", up.seen)
	}
}

func TestClaudeOAuthStuckRepairIsEscalatedOnce(t *testing.T) {
	st := newWritableStore()
	m := NewMetrics()
	c := newClaudeLogins(Config{Holder: "proxy-1"}, st, http.DefaultClient, m, slog.New(slog.NewTextHandler(io.Discard, nil)))
	c.repairEvery = time.Millisecond
	ref := secretKeySelector{Name: "claude", Key: "login"}
	st.setSecret("claude", "login", claudeFile("sk-ant-oat-OLD", "sk-ant-ort-SPENT", time.Now().Add(time.Hour)))
	st.failDataWrites.Store(true)
	l, err := parseClaudeLogin(claudeFile("sk-ant-oat-NEW", "sk-ant-ort-NEW", time.Now().Add(8*time.Hour)))
	if err != nil {
		t.Fatal(err)
	}
	l.from = "sk-ant-ort-SPENT"
	c.startRepair("k", testNS, ref, l)
	deadline := time.Now().Add(5 * time.Second)
	for m.Get("aktis_egress_claude_repairs_stuck_total") == 0 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	time.Sleep(50 * time.Millisecond) // many more attempts
	if got := m.Get("aktis_egress_claude_repairs_stuck_total"); got != 1 {
		t.Fatalf("stuck repairs counted %d times; want once", got)
	}
	st.failDataWrites.Store(false)
}
