package egressproxy

import (
	"crypto/rand"
	"crypto/rsa"
	"crypto/x509"
	"encoding/pem"
	"net/http"
	"strings"
	"testing"
)

func testRSAKey(t *testing.T) string {
	t.Helper()
	k, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatal(err)
	}
	return string(pem.EncodeToMemory(&pem.Block{Type: "RSA PRIVATE KEY", Bytes: x509.MarshalPKCS1PrivateKey(k)}))
}

func TestPlaceholderVectors(t *testing.T) {
	// Pinned on both sides (core-controller agentrun_egress_test.go).
	for got, want := range map[string]string{
		secretKeyPlaceholder("aktis", "swe", "ANTHROPIC_API_KEY"):                                    "aktis-placeholder-secret-cfb050a8e3a3201c",
		identityProviderPlaceholder("github"):                                                        "aktis-placeholder-idp-github",
		gitHubAppPlaceholder("aktis", secretKeySelector{Name: "swe", Key: "GITHUB_APP_PRIVATE_KEY"}): "aktis-placeholder-githubapp-a503108330782586",
		placeholderFor("aktis", egressAuth{ServiceAccountToken: &struct{}{}}):                        "aktis-placeholder-serviceaccount-token",
		placeholderFor("aktis", egressAuth{PocketIDPasskey: &egressPocketIDPasskey{SecretKeyRef: secretKeySelector{Name: "glyph-agent-passkey", Key: "credential.json"}}}): "aktis-placeholder-pocketidpasskey-703055cc3e07e8d5",
	} {
		if got != want {
			t.Errorf("got %s, want %s", got, want)
		}
	}
}

func TestOriginMatching(t *testing.T) {
	cases := []struct {
		origin, scheme, host string
		port                 int
		want                 bool
	}{
		{"https://api.github.com", "https", "api.github.com", 443, true},
		{"https://api.github.com", "https", "API.GitHub.com.", 443, true},
		{"https://api.github.com", "https", "api.github.com", 8443, false},
		{"https://api.github.com", "http", "api.github.com", 80, false},
		{"https://api.github.com:8443", "https", "api.github.com", 8443, true},
		{"http://example.com", "http", "example.com", 80, true},
		{"https://*.githubusercontent.com", "https", "raw.githubusercontent.com", 443, true},
		{"https://*.githubusercontent.com", "https", "a.b.githubusercontent.com", 443, true},
		{"https://*.githubusercontent.com", "https", "githubusercontent.com", 443, false},
		{"https://*.githubusercontent.com", "https", "evilgithubusercontent.com", 443, false},
		{"https://10.43.0.1", "https", "10.43.0.1", 443, true},
	}
	for _, c := range cases {
		o, err := parseOrigin(c.origin)
		if err != nil {
			t.Fatalf("%s: %v", c.origin, err)
		}
		if got := o.matches(c.scheme, c.host, c.port); got != c.want {
			t.Errorf("%s vs %s://%s:%d = %v", c.origin, c.scheme, c.host, c.port, got)
		}
	}
	for _, bad := range []string{"ftp://x.com", "https://a.*.com", "https://*.*.com", "https://x.com/path?q=1", "https://u@x.com"} {
		if _, err := parseOrigin(bad); err == nil {
			t.Errorf("%s accepted", bad)
		}
	}
}

func TestResolvePolicy(t *testing.T) {
	st := newFakeStore()
	st.addPolicy("github",
		egressDestination{Origin: "https://*.github.com"},
		egressDestination{Origin: "https://api.github.com", Auth: &egressAuth{Header: "Authorization", Scheme: "bearer", IdentityProvider: "github"}},
	)
	run := st.addRun("r", false, []string{"https://mcp.example.com"}, "github", "missing")
	rev, _ := st.Revision(testNS, run.Spec.RevisionRef)
	rev.Spec.Model = &struct {
		ConfigRef struct {
			Name      string `json:"name"`
			Namespace string `json:"namespace"`
		} `json:"configRef"`
		Provider   string           `json:"provider"`
		Endpoint   string           `json:"endpoint"`
		Credential *modelCredential `json:"credential"`
	}{Provider: "anthropic", Credential: &modelCredential{SecretKeyRef: &secretKeySelector{Name: "m", Key: "k"}}}
	run.Spec.Telemetry = &struct {
		OTLPEndpoint string `json:"otlpEndpoint"`
	}{"http://otel-collector.aktis.svc:4318"}

	p, problems := resolvePolicy(st, run, rev)
	if len(problems) != 1 {
		t.Fatalf("problems: %v", problems)
	}
	if p.match("https", "mcp.example.com", 443) == nil || p.match("http", "otel-collector.aktis.svc", 4318) == nil {
		t.Fatal("implied origins not allowed")
	}
	if p.match("https", "evil.com", 443) != nil {
		t.Fatal("unlisted origin allowed")
	}
	// The model's default origin, with x-api-key from the ModelConfig.
	m := p.match("https", "api.anthropic.com", 443)
	if m == nil || len(m.auth) != 1 || m.auth[0].auth.Header != "x-api-key" || m.auth[0].placeholder != secretKeyPlaceholder(testNS, "m", "k") {
		t.Fatalf("model rule: %+v", m)
	}
	// The exact origin wins over the wildcard and carries the auth.
	if r := p.match("https", "api.github.com", 443); r == nil || len(r.auth) != 1 {
		t.Fatalf("api.github.com rule: %+v", r)
	}
	if r := p.match("https", "uploads.github.com", 443); r == nil || len(r.auth) != 0 || !r.origin.wildcard || r.allowsPrivate() {
		t.Fatalf("wildcard rule: %+v", r)
	}
}

func TestDeniedOrigins(t *testing.T) {
	st := newFakeStore()
	st.addPolicy("p",
		egressDestination{Origin: "https://mcp.example.com", Auth: &egressAuth{Header: "Authorization", Scheme: "bearer", IdentityProvider: "github"}},
		egressDestination{Origin: "https://*.internal.example"},
	)
	run := st.addRun("r", false, []string{"https://mcp.example.com", "https://api.example.com"}, "p")
	rev, _ := st.Revision(testNS, run.Spec.RevisionRef)
	rev.Spec.Egress.DeniedOrigins = []string{"https://mcp.example.com", "https://tools.internal.example", "not an origin"}

	p, problems := resolvePolicy(st, run, rev)
	if len(problems) != 1 || !strings.Contains(problems[0], "denied origin") {
		t.Fatalf("problems: %v", problems)
	}
	// Denied whether an implied origin or an EgressPolicy (with auth) names it.
	if r := p.match("https", "mcp.example.com", 443); r != nil {
		t.Fatalf("denied origin allowed: %+v", r)
	}
	// A wildcard covering a denied host still allows its other hosts.
	if p.match("https", "tools.internal.example", 443) != nil {
		t.Fatal("denied host allowed by a wildcard")
	}
	if p.match("https", "other.internal.example", 443) == nil {
		t.Fatal("wildcard's other hosts denied")
	}
	// Only the denied scheme://host:port: another port, and unrelated
	// origins, are unaffected.
	if p.match("https", "api.example.com", 443) == nil {
		t.Fatal("unrelated origin denied")
	}
}

func TestHeaderValueAndPresented(t *testing.T) {
	if got := headerValue(egressAuth{Scheme: "basic-x-access-token"}, "t"); got != "Basic eC1hY2Nlc3MtdG9rZW46dA==" {
		t.Fatal(got)
	}
	if got := headerValue(egressAuth{Prefix: "Token "}, "t"); got != "Token t" {
		t.Fatal(got)
	}
	if got := headerValue(egressAuth{Scheme: "bearer"}, "t"); got != "Bearer t" {
		t.Fatal(got)
	}
	h := http.Header{}
	h.Set("x-api-key", "aktis-placeholder-secret-abc")
	r := &rule{auth: []authCandidate{
		{auth: egressAuth{Header: "Authorization"}, placeholder: "aktis-placeholder-idp-claude"},
		{auth: egressAuth{Header: "x-api-key"}, placeholder: "aktis-placeholder-secret-abc"},
	}}
	if c := r.selectAuth(h); c != &r.auth[1] {
		t.Fatal("selection by the candidate's own header failed")
	}
}
