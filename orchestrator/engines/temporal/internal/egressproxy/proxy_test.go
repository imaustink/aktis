package egressproxy

import (
	"bufio"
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
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes/fake"
)

const testNS = "aktis"

var testKey = []byte("0123456789abcdef0123456789abcdef")

// fakeStore is an in-memory Store.
type fakeStore struct {
	mu        sync.Mutex
	runs      map[string]*agentRun
	revisions map[string]*agentRevision
	policies  map[string]*egressPolicy
	idps      map[string]*identityProvider
	podIPs    map[string][]string
	secrets   map[string]map[string]string // ns/name -> key -> value
	pods      map[string]*runPod           // ns/run -> its pod
	// tokenRequests records each TokenRequest (ns/sa/pod name/pod uid ttl).
	tokenRequests []string
}

func newFakeStore() *fakeStore {
	return &fakeStore{runs: map[string]*agentRun{}, revisions: map[string]*agentRevision{}, policies: map[string]*egressPolicy{},
		idps: map[string]*identityProvider{}, podIPs: map[string][]string{}, secrets: map[string]map[string]string{}, pods: map[string]*runPod{}}
}

func (f *fakeStore) RunPod(ns, run string) *runPod {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.pods[ns+"/"+run]
}

func (f *fakeStore) ServiceAccountToken(_ context.Context, ns string, pod *runPod, ttl time.Duration) (string, time.Time, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.tokenRequests = append(f.tokenRequests, fmt.Sprintf("%s/%s/%s/%s %s", ns, pod.ServiceAccount, pod.Name, pod.UID, ttl))
	return fmt.Sprintf("sa-token-%s-%d", pod.ServiceAccount, len(f.tokenRequests)), time.Now().Add(ttl), nil
}

func (f *fakeStore) mints() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]string(nil), f.tokenRequests...)
}

func (f *fakeStore) AgentRun(ns, name string) (*agentRun, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if r, ok := f.runs[ns+"/"+name]; ok {
		return r, nil
	}
	return nil, &errNotFound{name}
}
func (f *fakeStore) Revision(ns, name string) (*agentRevision, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if r, ok := f.revisions[ns+"/"+name]; ok {
		return r, nil
	}
	return nil, &errNotFound{name}
}
func (f *fakeStore) Policy(ns, name string) (*egressPolicy, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.policies[ns+"/"+name], nil
}
func (f *fakeStore) IdentityProvider(ns, name string) (*identityProvider, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.idps[ns+"/"+name], nil
}
func (f *fakeStore) PodIPs(ns, run string) []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.podIPs[ns+"/"+run]
}
func (f *fakeStore) SecretValue(_ context.Context, ns, name, key string) ([]byte, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if v, ok := f.secrets[ns+"/"+name][key]; ok {
		return []byte(v), nil
	}
	return nil, fmt.Errorf("Secret %s/%s has no key %q", ns, name, key)
}
func (f *fakeStore) setSecret(name, key, value string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.secrets[testNS+"/"+name] == nil {
		f.secrets[testNS+"/"+name] = map[string]string{}
	}
	f.secrets[testNS+"/"+name][key] = value
}

func (f *fakeStore) addRun(name string, readOnly bool, origins []string, policies ...string) *agentRun {
	run := &agentRun{Metadata: objectMeta{Name: name, Namespace: testNS}}
	run.Spec.RevisionRef = name + "-rev"
	run.Spec.ReadOnly = readOnly
	rev := &agentRevision{Metadata: objectMeta{Name: name + "-rev", Namespace: testNS}}
	rev.Spec.Egress.Origins = origins
	for _, p := range policies {
		rev.Spec.Egress.PolicyRefs = append(rev.Spec.Egress.PolicyRefs, struct {
			Name string `json:"name"`
		}{p})
	}
	f.mu.Lock()
	f.runs[testNS+"/"+name] = run
	f.revisions[testNS+"/"+rev.Metadata.Name] = rev
	f.podIPs[testNS+"/"+name] = []string{"127.0.0.1"}
	f.mu.Unlock()
	return run
}

func (f *fakeStore) addPolicy(name string, dests ...egressDestination) {
	p := &egressPolicy{Metadata: objectMeta{Name: name, Namespace: testNS}}
	p.Spec.Destinations = dests
	f.mu.Lock()
	f.policies[testNS+"/"+name] = p
	f.mu.Unlock()
}

type harness struct {
	t       *testing.T
	store   *fakeStore
	ca      *CA
	caPool  *x509.CertPool
	metrics *Metrics
	proxy   *httptest.Server
	server  *Server
}

func newHarness(t *testing.T, upstreamRoots *x509.CertPool, githubClient *http.Client) *harness {
	t.Helper()
	return newHarnessWith(t, Config{UpstreamRoots: upstreamRoots}, githubClient)
}

// newHarnessWith takes the Config's roots from cfg.
func newHarnessWith(t *testing.T, cfg Config, githubClient *http.Client) *harness {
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
	st := newFakeStore()
	m := NewMetrics()
	if githubClient == nil {
		githubClient = http.DefaultClient
	}
	srv := NewServer(Config{Namespace: testNS, Key: testKey, VerifySourceIP: true, UpstreamRoots: cfg.UpstreamRoots, ClusterRoots: cfg.ClusterRoots, AllowPrivateUpstreams: true},
		st, ca, m, slog.New(slog.NewTextHandler(io.Discard, nil)), githubClient)
	ps := httptest.NewServer(srv)
	t.Cleanup(ps.Close)
	return &harness{t: t, store: st, ca: ca, caPool: pool, metrics: m, proxy: ps, server: srv}
}

// client is an HTTP client using the proxy as run, trusting the egress CA.
func (h *harness) client(run, token string) *http.Client {
	pu, _ := url.Parse(h.proxy.URL)
	pu.User = url.UserPassword(run, token)
	return &http.Client{Timeout: 10 * time.Second, Transport: &http.Transport{
		Proxy:           http.ProxyURL(pu),
		TLSClientConfig: &tls.Config{RootCAs: h.caPool},
	}}
}

func (h *harness) runClient(run string) *http.Client {
	return h.client(run, RunToken(testKey, testNS, run))
}

// upstream is a TLS server recording the headers it saw.
type upstream struct {
	*httptest.Server
	mu   sync.Mutex
	seen []http.Header
}

func newUpstream(t *testing.T) *upstream {
	u := &upstream{}
	u.Server = httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		u.mu.Lock()
		u.seen = append(u.seen, r.Header.Clone())
		u.mu.Unlock()
		fmt.Fprintf(w, "hello %s", r.URL.Path)
	}))
	t.Cleanup(u.Close)
	return u
}

func (u *upstream) last() http.Header {
	u.mu.Lock()
	defer u.mu.Unlock()
	if len(u.seen) == 0 {
		return nil
	}
	return u.seen[len(u.seen)-1]
}

func (u *upstream) origin() string { return "https://" + u.Listener.Addr().String() }

func (u *upstream) pool() *x509.CertPool {
	p := x509.NewCertPool()
	p.AddCert(u.Certificate())
	return p
}

func get(t *testing.T, c *http.Client, rawurl string, hdr map[string]string) (int, string) {
	t.Helper()
	req, _ := http.NewRequest(http.MethodGet, rawurl, nil)
	for k, v := range hdr {
		req.Header.Set(k, v)
	}
	res, err := c.Do(req)
	if err != nil {
		return 0, err.Error()
	}
	defer res.Body.Close()
	b, _ := io.ReadAll(res.Body)
	return res.StatusCode, string(b)
}

func TestProxyAuthentication(t *testing.T) {
	up := newUpstream(t)
	h := newHarness(t, up.pool(), nil)
	h.caPool.AddCert(up.Certificate()) // a tunnel: the client sees the upstream's own cert
	h.store.addRun("run-a", false, []string{up.origin()})

	// No credentials: 407 with a challenge.
	conn, err := net.Dial("tcp", h.proxy.Listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	fmt.Fprintf(conn, "CONNECT %s HTTP/1.1\r\nHost: %s\r\n\r\n", up.Listener.Addr(), up.Listener.Addr())
	res, err := http.ReadResponse(bufio.NewReader(conn), nil)
	if err != nil {
		t.Fatal(err)
	}
	conn.Close()
	if res.StatusCode != http.StatusProxyAuthRequired || res.Header.Get("Proxy-Authenticate") == "" {
		t.Fatalf("no credentials: got %d %v", res.StatusCode, res.Header)
	}

	// Wrong token, and another run's token, are both rejected.
	for _, c := range []*http.Client{h.client("run-a", "nope"), h.client("run-a", RunToken(testKey, testNS, "run-b"))} {
		if _, body := get(t, c, up.URL+"/x", nil); !strings.Contains(body, "Proxy Authentication Required") && !strings.Contains(body, "407") {
			t.Fatalf("bad token accepted: %s", body)
		}
	}
	if got := h.metrics.Get(`aktis_egress_auth_failures_total{reason="invalid proxy credentials"}`); got < 2 {
		t.Fatalf("auth failure metric = %d", got)
	}

	// The right token works.
	if code, body := get(t, h.runClient("run-a"), up.URL+"/ok", nil); code != 200 || body != "hello /ok" {
		t.Fatalf("got %d %q", code, body)
	}

	// From an IP that is not the run's pod: refused.
	h.store.mu.Lock()
	h.store.podIPs[testNS+"/run-a"] = []string{"10.9.9.9"}
	h.store.mu.Unlock()
	if _, body := get(t, h.runClient("run-a"), up.URL+"/ok", nil); !strings.Contains(body, "Forbidden") && !strings.Contains(body, "403") {
		t.Fatalf("foreign source IP accepted: %s", body)
	}
	h.store.mu.Lock()
	h.store.podIPs[testNS+"/run-a"] = []string{"127.0.0.1"}
	h.store.runs[testNS+"/run-a"].Status.Phase = "Succeeded"
	h.store.mu.Unlock()
	if _, body := get(t, h.runClient("run-a"), up.URL+"/ok", nil); !strings.Contains(body, "Forbidden") && !strings.Contains(body, "403") {
		t.Fatalf("finished run accepted: %s", body)
	}
}

func TestDenyAndTunnel(t *testing.T) {
	up := newUpstream(t)
	other := newUpstream(t)
	pool := up.pool()
	pool.AddCert(other.Certificate())
	h := newHarness(t, pool, nil)
	h.store.addRun("run-a", false, []string{up.origin()})

	// Not allowed: the CONNECT is refused with a clear 403 body.
	conn, _ := net.Dial("tcp", h.proxy.Listener.Addr().String())
	auth := base64.StdEncoding.EncodeToString([]byte("run-a:" + RunToken(testKey, testNS, "run-a")))
	fmt.Fprintf(conn, "CONNECT %s HTTP/1.1\r\nHost: %s\r\nProxy-Authorization: Basic %s\r\n\r\n", other.Listener.Addr(), other.Listener.Addr(), auth)
	res, err := http.ReadResponse(bufio.NewReader(conn), nil)
	if err != nil {
		t.Fatal(err)
	}
	body, _ := io.ReadAll(res.Body)
	conn.Close()
	if res.StatusCode != http.StatusForbidden || !strings.Contains(string(body), "is not allowed for run run-a") {
		t.Fatalf("got %d %q", res.StatusCode, body)
	}
	if h.metrics.Get(`aktis_egress_requests_total{decision="deny",mode="tunnel"}`) != 1 {
		t.Fatal("deny not counted")
	}

	// Allowed without auth: a plain tunnel. The client sees the upstream's
	// own certificate, not the egress CA's.
	c := h.runClient("run-a")
	c.Transport.(*http.Transport).TLSClientConfig = &tls.Config{RootCAs: up.pool()}
	if code, body := get(t, c, up.URL+"/t", map[string]string{"Authorization": "Bearer aktis-placeholder-x"}); code != 200 || body != "hello /t" {
		t.Fatalf("tunnel: %d %q", code, body)
	}
	if h.metrics.Get(`aktis_egress_requests_total{decision="allow",mode="tunnel"}`) != 1 {
		t.Fatal("tunnel not counted")
	}
	// No interception: the upstream saw exactly what the client sent.
	if got := up.last().Get("Authorization"); got != "Bearer aktis-placeholder-x" {
		t.Fatalf("tunnel altered the request: %q", got)
	}
}

func TestDeniedOriginRefused(t *testing.T) {
	up := newUpstream(t)
	h := newHarness(t, up.pool(), nil)
	h.store.setSecret("s", "k", "real")
	// Both an implied origin and an EgressPolicy with auth name the bound
	// MCP server's origin; deniedOrigins still wins.
	h.store.addPolicy("p", egressDestination{Origin: up.origin(), Auth: &egressAuth{Header: "Authorization", Scheme: "bearer", SecretKeyRef: &secretKeySelector{Name: "s", Key: "k"}}})
	run := h.store.addRun("run-a", false, []string{up.origin()}, "p")
	rev, _ := h.store.Revision(testNS, run.Spec.RevisionRef)
	rev.Spec.Egress.DeniedOrigins = []string{up.origin()}

	conn, err := net.Dial("tcp", h.proxy.Listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	auth := base64.StdEncoding.EncodeToString([]byte("run-a:" + RunToken(testKey, testNS, "run-a")))
	fmt.Fprintf(conn, "CONNECT %s HTTP/1.1\r\nHost: %s\r\nProxy-Authorization: Basic %s\r\n\r\n", up.Listener.Addr(), up.Listener.Addr(), auth)
	res, err := http.ReadResponse(bufio.NewReader(conn), nil)
	if err != nil {
		t.Fatal(err)
	}
	body, _ := io.ReadAll(res.Body)
	if res.StatusCode != http.StatusForbidden || !strings.Contains(string(body), "is not allowed for run run-a") {
		t.Fatalf("got %d %q", res.StatusCode, body)
	}
	up.mu.Lock()
	reached := len(up.seen)
	up.mu.Unlock()
	if reached != 0 {
		t.Fatal("upstream reached")
	}
}

func TestInterceptInjectsCredential(t *testing.T) {
	up := newUpstream(t)
	h := newHarness(t, up.pool(), nil)
	h.store.setSecret("swe", "ANTHROPIC_API_KEY", "sk-real-1")
	h.store.addPolicy("anthropic", egressDestination{
		Origin: up.origin(),
		Auth:   &egressAuth{Header: "x-api-key", SecretKeyRef: &secretKeySelector{Name: "swe", Key: "ANTHROPIC_API_KEY"}},
	})
	h.store.addRun("run-a", false, nil, "anthropic")
	placeholder := secretKeyPlaceholder(testNS, "swe", "ANTHROPIC_API_KEY")

	c := h.runClient("run-a")
	code, body := get(t, c, up.URL+"/v1/messages", map[string]string{"x-api-key": placeholder, "X-Other": "carry " + placeholder})
	if code != 200 || body != "hello /v1/messages" {
		t.Fatalf("got %d %q", code, body)
	}
	seen := up.last()
	if seen.Get("x-api-key") != "sk-real-1" {
		t.Fatalf("credential not injected: %q", seen.Get("x-api-key"))
	}
	if seen.Get("X-Other") != "" {
		t.Fatal("a header carrying a placeholder was forwarded")
	}
	if seen.Get("Proxy-Authorization") != "" {
		t.Fatal("proxy credentials forwarded upstream")
	}
	if h.metrics.Get(`aktis_egress_injections_total{source="secretKeyRef"}`) != 1 {
		t.Fatal("injection not counted")
	}

	// Rotation: the next request reads the new value, no restart.
	h.store.setSecret("swe", "ANTHROPIC_API_KEY", "sk-real-2")
	c = h.runClient("run-a") // a new connection
	if code, _ := get(t, c, up.URL+"/again", nil); code != 200 {
		t.Fatal(code)
	}
	if got := up.last().Get("x-api-key"); got != "sk-real-2" {
		t.Fatalf("rotated credential not used: %q", got)
	}

	// A credential that cannot be read is a 502 naming the source, not a
	// request sent without it.
	h.store.mu.Lock()
	delete(h.store.secrets, testNS+"/swe")
	h.store.mu.Unlock()
	code, body = get(t, h.runClient("run-a"), up.URL+"/x", nil)
	if code != http.StatusBadGateway || !strings.Contains(body, "secretKeyRef") || strings.Contains(body, "sk-real") {
		t.Fatalf("got %d %q", code, body)
	}
}

func TestAlternateAuthByPlaceholder(t *testing.T) {
	up := newUpstream(t)
	h := newHarness(t, up.pool(), nil)
	h.store.setSecret("app", "token", "app-token")
	h.store.setSecret("run-creds", "GITHUB_TOKEN", "user-token")
	h.store.mu.Lock()
	h.store.idps[testNS+"/github"] = &identityProvider{}
	h.store.idps[testNS+"/github"].Spec.EnvVar = "GITHUB_TOKEN"
	h.store.mu.Unlock()
	h.store.addPolicy("github", egressDestination{
		Origin:        up.origin(),
		Auth:          &egressAuth{Header: "Authorization", Scheme: "basic-x-access-token", SecretKeyRef: &secretKeySelector{Name: "app", Key: "token"}},
		AlternateAuth: []egressAuth{{Header: "Authorization", Scheme: "bearer", IdentityProvider: "github"}},
	})
	run := h.store.addRun("run-a", false, nil, "github")
	run.Spec.SecretEnv = []secretEnvVar{{Name: "GITHUB_TOKEN", SecretRef: secretKeySelector{Name: "run-creds", Key: "GITHUB_TOKEN"}}}
	c := h.runClient("run-a")

	basic := func(s string) string { return "Basic " + base64.StdEncoding.EncodeToString([]byte(s)) }
	cases := []struct {
		name, sent, want string
	}{
		{"nothing presented: default", "", basic("x-access-token:app-token")},
		{"gh's token form selects the user's credential", "token aktis-placeholder-idp-github", "Bearer user-token"},
		{"git's Basic form selects it too", basic("x-access-token:aktis-placeholder-idp-github"), "Bearer user-token"},
		{"the default's own placeholder", "Bearer " + secretKeyPlaceholder(testNS, "app", "token"), basic("x-access-token:app-token")},
		{"an unknown placeholder: default", "Bearer aktis-placeholder-idp-nope", basic("x-access-token:app-token")},
	}
	for _, tc := range cases {
		hdr := map[string]string{}
		if tc.sent != "" {
			hdr["Authorization"] = tc.sent
		}
		if code, _ := get(t, c, up.URL+"/", hdr); code != 200 {
			t.Fatalf("%s: %d", tc.name, code)
		}
		if got := up.last().Get("Authorization"); got != tc.want {
			t.Fatalf("%s: upstream got %q, want %q", tc.name, got, tc.want)
		}
	}

	// A run without the user's credential asking for it: 502, nothing sent.
	run.Spec.SecretEnv = nil
	n := len(up.seen)
	code, body := get(t, c, up.URL+"/", map[string]string{"Authorization": "token aktis-placeholder-idp-github"})
	if code != http.StatusBadGateway || !strings.Contains(body, "no GITHUB_TOKEN credential") || len(up.seen) != n {
		t.Fatalf("got %d %q", code, body)
	}
}

func TestPlainHTTPForward(t *testing.T) {
	var seen atomic.Value
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		seen.Store(r.Header.Get("Authorization"))
		io.WriteString(w, "plain")
	}))
	defer up.Close()
	h := newHarness(t, nil, nil)
	h.store.setSecret("s", "k", "secret")
	h.store.addPolicy("p", egressDestination{Origin: "http://" + up.Listener.Addr().String(), Auth: &egressAuth{Header: "Authorization", Scheme: "bearer", SecretKeyRef: &secretKeySelector{Name: "s", Key: "k"}}})
	h.store.addRun("run-a", false, nil, "p")
	code, body := get(t, h.runClient("run-a"), up.URL+"/p", nil)
	if code != 200 || body != "plain" || seen.Load() != "Bearer secret" {
		t.Fatalf("got %d %q %v", code, body, seen.Load())
	}
	// Another http origin: denied.
	if code, _ := get(t, h.runClient("run-a"), "http://127.0.0.2:1/", nil); code != http.StatusForbidden {
		t.Fatalf("got %d", code)
	}
}

func TestGitHubAppTokens(t *testing.T) {
	type mintReq struct {
		path string
		body map[string]any
	}
	var mu sync.Mutex
	var mints []mintReq
	gh := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !strings.HasPrefix(r.Header.Get("Authorization"), "Bearer ey") {
			http.Error(w, "no app jwt", 401)
			return
		}
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/repos/acme/widgets/installation":
			io.WriteString(w, `{"id": 77}`)
		case r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/access_tokens"):
			var body map[string]any
			_ = json.NewDecoder(r.Body).Decode(&body)
			mu.Lock()
			mints = append(mints, mintReq{r.URL.Path, body})
			n := len(mints)
			mu.Unlock()
			fmt.Fprintf(w, `{"token":"ghs_%d","expires_at":%q}`, n, time.Now().Add(time.Hour).UTC().Format(time.RFC3339))
		default:
			http.NotFound(w, r)
		}
	}))
	defer gh.Close()
	up := newUpstream(t)
	ghClient := gh.Client()
	h := newHarness(t, up.pool(), ghClient)
	h.store.setSecret("app", "id", "123")
	h.store.setSecret("app", "key", testRSAKey(t))
	app := &egressGitHubApp{
		AppIDSecretKeyRef:      secretKeySelector{Name: "app", Key: "id"},
		PrivateKeySecretKeyRef: secretKeySelector{Name: "app", Key: "key"},
		APIURL:                 gh.URL,
	}
	h.store.addPolicy("github", egressDestination{Origin: up.origin(), Auth: &egressAuth{Header: "Authorization", Scheme: "bearer", GitHubApp: app}})

	// A read-only run with a target repository: the installation is looked
	// up from the repository, the token scoped to it and read-only.
	ro := h.store.addRun("run-ro", true, nil, "github")
	ro.Spec.Launch = &struct {
		TargetRepository string `json:"targetRepository"`
	}{"acme/widgets"}
	if code, _ := get(t, h.runClient("run-ro"), up.URL+"/", nil); code != 200 {
		t.Fatal(code)
	}
	if got := up.last().Get("Authorization"); got != "Bearer ghs_1" {
		t.Fatalf("upstream got %q", got)
	}
	if mints[0].path != "/app/installations/77/access_tokens" {
		t.Fatalf("minted at %s", mints[0].path)
	}
	perms, _ := mints[0].body["permissions"].(map[string]any)
	if perms["contents"] != "read" || perms["metadata"] != "read" {
		t.Fatalf("read-only run got permissions %v", mints[0].body)
	}
	if repos, _ := mints[0].body["repositories"].([]any); len(repos) != 1 || repos[0] != "widgets" {
		t.Fatalf("token not scoped to the target repository: %v", mints[0].body)
	}

	// Cached: a second request mints nothing.
	if code, _ := get(t, h.runClient("run-ro"), up.URL+"/", nil); code != 200 {
		t.Fatal(code)
	}
	if len(mints) != 1 {
		t.Fatalf("minted %d times", len(mints))
	}

	// A write run with an explicit installation: the installation's full grant.
	app.InstallationID = "42"
	h.store.addRun("run-rw", false, nil, "github")
	if code, _ := get(t, h.runClient("run-rw"), up.URL+"/", nil); code != 200 {
		t.Fatal(code)
	}
	if len(mints) != 2 || mints[1].path != "/app/installations/42/access_tokens" || mints[1].body != nil {
		t.Fatalf("write run mint: %+v", mints[len(mints)-1])
	}
	if got := up.last().Get("Authorization"); got != "Bearer ghs_2" {
		t.Fatalf("upstream got %q", got)
	}
	if h.metrics.Get("aktis_egress_github_tokens_minted_total") != 2 {
		t.Fatal("mints not counted")
	}

	// No installation and no target repository: refused.
	app.InstallationID = ""
	h.store.addRun("run-none", false, nil, "github")
	if code, body := get(t, h.runClient("run-none"), up.URL+"/", nil); code != http.StatusBadGateway || !strings.Contains(body, "no installationId") {
		t.Fatalf("got %d %q", code, body)
	}
}

func TestEnsureCAIsStableAcrossReplicas(t *testing.T) {
	cs := fake.NewSimpleClientset()
	ctx := context.Background()
	a, err := EnsureCA(ctx, cs, testNS, "ca", "ca", []byte("ROOTS"))
	if err != nil {
		t.Fatal(err)
	}
	b, err := EnsureCA(ctx, cs, testNS, "ca", "ca", []byte("ROOTS"))
	if err != nil {
		t.Fatal(err)
	}
	if string(a.CertPEM()) != string(b.CertPEM()) {
		t.Fatal("second replica generated another CA")
	}
	cm, err := cs.CoreV1().ConfigMaps(testNS).Get(ctx, "ca", metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if cm.Data["ca.crt"] != string(a.CertPEM()) || !strings.HasPrefix(cm.Data["bundle.crt"], "ROOTS\n") || !strings.HasSuffix(cm.Data["bundle.crt"], string(a.CertPEM())) {
		t.Fatalf("bad CA ConfigMap: %v", cm.Data)
	}
	leaf, err := a.leaf("api.example.com")
	if err != nil {
		t.Fatal(err)
	}
	pool := x509.NewCertPool()
	pool.AppendCertsFromPEM(a.CertPEM())
	if _, err := leaf.Leaf.Verify(x509.VerifyOptions{DNSName: "api.example.com", Roots: pool}); err != nil {
		t.Fatal(err)
	}
}

func TestSecretCacheRotation(t *testing.T) {
	cs := fake.NewSimpleClientset(&corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: "s", Namespace: testNS}, Data: map[string][]byte{"k": []byte("v1")}})
	c := &secretCache{ttl: 50 * time.Millisecond, entries: map[string]secretEntry{}}
	ctx := context.Background()
	if v, _ := c.value(ctx, cs, testNS, "s", "k"); string(v) != "v1" {
		t.Fatal(string(v))
	}
	_, _ = cs.CoreV1().Secrets(testNS).Update(ctx, &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: "s", Namespace: testNS}, Data: map[string][]byte{"k": []byte("v2")}}, metav1.UpdateOptions{})
	if v, _ := c.value(ctx, cs, testNS, "s", "k"); string(v) != "v1" {
		t.Fatal("cache not used within ttl")
	}
	time.Sleep(60 * time.Millisecond)
	if v, _ := c.value(ctx, cs, testNS, "s", "k"); string(v) != "v2" {
		t.Fatal("rotation not picked up after ttl")
	}
	if _, err := c.value(ctx, cs, testNS, "missing", "k"); err == nil || strings.Contains(err.Error(), "v2") {
		t.Fatalf("missing secret: %v", err)
	}
}

func TestDialGuard(t *testing.T) {
	s := &Server{cfg: Config{DialTimeout: time.Second}}
	for _, addr := range []string{"127.0.0.1:80", "169.254.169.254:80", "[::1]:80"} {
		if _, err := s.dial(context.Background(), "tcp", addr); err == nil || !strings.Contains(err.Error(), "refusing") {
			t.Fatalf("%s: %v", addr, err)
		}
	}
	ctx := context.WithValue(context.Background(), allowPrivateKey, false)
	if _, err := s.dial(ctx, "tcp", "10.255.255.1:80"); err == nil || !strings.Contains(err.Error(), "wildcard origin") {
		t.Fatalf("private address via wildcard: %v", err)
	}
}

func TestEnsureKeyCreatesOnceAndReuses(t *testing.T) {
	cs := fake.NewSimpleClientset()
	ctx := context.Background()
	a, err := EnsureKey(ctx, cs, testNS, "key", "key")
	if err != nil {
		t.Fatal(err)
	}
	if len(a) < 32 {
		t.Fatalf("generated key is %d bytes", len(a))
	}
	b, err := EnsureKey(ctx, cs, testNS, "key", "key")
	if err != nil {
		t.Fatal(err)
	}
	if string(a) != string(b) {
		t.Fatal("second replica generated another key")
	}

	// An operator-managed Secret is read, never replaced.
	if _, err := cs.CoreV1().Secrets(testNS).Create(ctx, &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: "mine", Namespace: testNS},
		Data:       map[string][]byte{"hmac": []byte("operator-managed-key-0123456789abcdef")},
	}, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	got, err := EnsureKey(ctx, cs, testNS, "mine", "hmac")
	if err != nil || string(got) != "operator-managed-key-0123456789abcdef" {
		t.Fatalf("got %q, %v", got, err)
	}
	// A short key is refused, not silently used.
	if _, err := cs.CoreV1().Secrets(testNS).Create(ctx, &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: "short", Namespace: testNS},
		Data:       map[string][]byte{"key": []byte("short")},
	}, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	if _, err := EnsureKey(ctx, cs, testNS, "short", "key"); err == nil {
		t.Fatal("short key accepted")
	}
}

// connectHTTP sends one plain-HTTP request through a CONNECT tunnel, as
// Node's fetch (undici's ProxyAgent) does for an http:// target behind
// HTTPS_PROXY.
func connectHTTP(t *testing.T, h *harness, run, target, path string, hdr map[string]string) (int, string) {
	t.Helper()
	conn, err := net.Dial("tcp", h.proxy.Listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	br := bufio.NewReader(conn)
	auth := base64.StdEncoding.EncodeToString([]byte(run + ":" + RunToken(testKey, testNS, run)))
	fmt.Fprintf(conn, "CONNECT %s HTTP/1.1\r\nHost: %s\r\nProxy-Authorization: Basic %s\r\n\r\n", target, target, auth)
	res, err := http.ReadResponse(br, &http.Request{Method: http.MethodConnect})
	if err != nil {
		t.Fatal(err)
	}
	if res.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(res.Body)
		return res.StatusCode, string(body)
	}
	req, _ := http.NewRequest(http.MethodGet, "http://"+target+path, nil)
	for k, v := range hdr {
		req.Header.Set(k, v)
	}
	if err := req.Write(conn); err != nil {
		t.Fatal(err)
	}
	res, err = http.ReadResponse(br, req)
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	body, _ := io.ReadAll(res.Body)
	return res.StatusCode, string(body)
}

func TestConnectToHTTPOrigin(t *testing.T) {
	var seen atomic.Value
	plain := func() *httptest.Server {
		s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			seen.Store(r.Header.Get("Authorization"))
			io.WriteString(w, "plain "+r.URL.Path)
		}))
		t.Cleanup(s.Close)
		return s
	}
	open, authed, other := plain(), plain(), plain()
	h := newHarness(t, nil, nil)
	h.store.setSecret("s", "k", "secret")
	h.store.addPolicy("p", egressDestination{Origin: "http://" + authed.Listener.Addr().String(), Auth: &egressAuth{Header: "Authorization", Scheme: "bearer", SecretKeyRef: &secretKeySelector{Name: "s", Key: "k"}}})
	h.store.addRun("run-a", false, []string{"http://" + open.Listener.Addr().String()}, "p")

	// No auth: tunnelled untouched.
	code, body := connectHTTP(t, h, "run-a", open.Listener.Addr().String(), "/o", map[string]string{"Authorization": "Bearer mine"})
	if code != 200 || body != "plain /o" || seen.Load() != "Bearer mine" {
		t.Fatalf("tunnel: %d %q %v", code, body, seen.Load())
	}
	// With auth: served as plain HTTP on the tunnel, credential injected.
	placeholder := secretKeyPlaceholder(testNS, "s", "k")
	code, body = connectHTTP(t, h, "run-a", authed.Listener.Addr().String(), "/a", map[string]string{"Authorization": "Bearer " + placeholder})
	if code != 200 || body != "plain /a" || seen.Load() != "Bearer secret" {
		t.Fatalf("intercept: %d %q %v", code, body, seen.Load())
	}
	// Not allowed: still a 403.
	if code, body := connectHTTP(t, h, "run-a", other.Listener.Addr().String(), "/", nil); code != http.StatusForbidden {
		t.Fatalf("deny: %d %q", code, body)
	}
}

func TestDrainWaitsForTunnelsThenCloses(t *testing.T) {
	up := newUpstream(t)
	h := newHarness(t, up.pool(), nil)
	h.store.addRun("run-a", false, []string{up.origin()})
	addr := up.Listener.Addr().String()
	open := func() net.Conn {
		t.Helper()
		conn, err := net.Dial("tcp", h.proxy.Listener.Addr().String())
		if err != nil {
			t.Fatal(err)
		}
		auth := base64.StdEncoding.EncodeToString([]byte("run-a:" + RunToken(testKey, testNS, "run-a")))
		fmt.Fprintf(conn, "CONNECT %s HTTP/1.1\r\nHost: %s\r\nProxy-Authorization: Basic %s\r\n\r\n", addr, addr, auth)
		res, err := http.ReadResponse(bufio.NewReader(conn), &http.Request{Method: http.MethodConnect})
		if err != nil || res.StatusCode != 200 {
			t.Fatalf("CONNECT: %v %v", res, err)
		}
		return conn
	}

	// A tunnel that closes on its own: Drain returns once it has.
	conn := open()
	drained := make(chan struct{})
	go func() {
		h.server.Drain(context.Background())
		close(drained)
	}()
	select {
	case <-drained:
		t.Fatal("Drain returned with a tunnel open")
	case <-time.After(100 * time.Millisecond):
	}
	conn.Close()
	select {
	case <-drained:
	case <-time.After(5 * time.Second):
		t.Fatal("Drain did not return after the tunnel closed")
	}

	// Draining: a new tunnel is refused.
	c2, err := net.Dial("tcp", h.proxy.Listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer c2.Close()
	auth := base64.StdEncoding.EncodeToString([]byte("run-a:" + RunToken(testKey, testNS, "run-a")))
	fmt.Fprintf(c2, "CONNECT %s HTTP/1.1\r\nHost: %s\r\nProxy-Authorization: Basic %s\r\n\r\n", addr, addr, auth)
	res, err := http.ReadResponse(bufio.NewReader(c2), &http.Request{Method: http.MethodConnect})
	if err != nil || res.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("CONNECT while draining: %v %v", res, err)
	}
}

func TestDrainTimeoutClosesTunnels(t *testing.T) {
	up := newUpstream(t)
	h := newHarness(t, up.pool(), nil)
	h.store.addRun("run-a", false, []string{up.origin()})
	addr := up.Listener.Addr().String()
	conn, err := net.Dial("tcp", h.proxy.Listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	auth := base64.StdEncoding.EncodeToString([]byte("run-a:" + RunToken(testKey, testNS, "run-a")))
	fmt.Fprintf(conn, "CONNECT %s HTTP/1.1\r\nHost: %s\r\nProxy-Authorization: Basic %s\r\n\r\n", addr, addr, auth)
	br := bufio.NewReader(conn)
	if res, err := http.ReadResponse(br, &http.Request{Method: http.MethodConnect}); err != nil || res.StatusCode != 200 {
		t.Fatalf("CONNECT: %v %v", res, err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	h.server.Drain(ctx)
	_ = conn.SetReadDeadline(time.Now().Add(5 * time.Second))
	if _, err := br.ReadByte(); err == nil {
		t.Fatal("tunnel still open after the drain timed out")
	} else if ne, ok := err.(net.Error); ok && ne.Timeout() {
		t.Fatal("tunnel not closed by the drain timeout")
	}
}

func TestClientCredentialPassesThrough(t *testing.T) {
	up := newUpstream(t)
	h := newHarness(t, up.pool(), nil)
	h.store.setSecret("swe", "ANTHROPIC_API_KEY", "sk-policy")
	h.store.addPolicy("anthropic", egressDestination{
		Origin: up.origin(),
		Auth:   &egressAuth{Header: "x-api-key", SecretKeyRef: &secretKeySelector{Name: "swe", Key: "ANTHROPIC_API_KEY"}},
	})
	h.store.addRun("run-a", false, nil, "anthropic")
	c := h.runClient("run-a")

	// Remote Control's own login: sent as is, nothing added alongside.
	if code, _ := get(t, c, up.URL+"/v1/messages", map[string]string{"Authorization": "Bearer sk-ant-oat-own"}); code != 200 {
		t.Fatal(code)
	}
	if seen := up.last(); seen.Get("Authorization") != "Bearer sk-ant-oat-own" || seen.Get("x-api-key") != "" {
		t.Fatalf("client credential altered: %v", seen)
	}
	// A real value in the rule's own header is kept too.
	if code, _ := get(t, c, up.URL+"/v1/messages", map[string]string{"x-api-key": "sk-own"}); code != 200 {
		t.Fatal(code)
	}
	if got := up.last().Get("x-api-key"); got != "sk-own" {
		t.Fatalf("got %q", got)
	}
	// The placeholder, or nothing, still gets the policy's credential.
	for _, hdr := range []map[string]string{{"x-api-key": secretKeyPlaceholder(testNS, "swe", "ANTHROPIC_API_KEY")}, nil} {
		if code, _ := get(t, c, up.URL+"/v1/messages", hdr); code != 200 {
			t.Fatal(code)
		}
		if got := up.last().Get("x-api-key"); got != "sk-policy" {
			t.Fatalf("%v: got %q", hdr, got)
		}
	}
}
