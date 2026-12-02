package orchestrator

import (
	"context"
	"net/http"
	"net/http/httptest"
	"net/url"
	"regexp"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/aktisai/orchestrator/engines/temporal/internal/rbac"
)

// --- traceparent (docs/adr/0050 §4) ---

const inboundTP = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"

var tpRE = regexp.MustCompile(`^00-[0-9a-f]{32}-[0-9a-f]{16}-01$`)

func TestNextTraceparentContinuesAValidTrace(t *testing.T) {
	next := NextTraceparent(inboundTP)
	assert.Equal(t, "4bf92f3577b34da6a3ce929d0e0e4736", TraceIDOf(next))
	assert.NotEqual(t, inboundTP, next)
	assert.Regexp(t, tpRE, next)
}

func TestNextTraceparentStartsANewTraceForInvalidInput(t *testing.T) {
	for _, bad := range []string{
		"", "garbage",
		"00-00000000000000000000000000000000-00f067aa0ba902b7-01",
		"00-4bf92f3577b34da6a3ce929d0e0e4736-0000000000000000-01",
		"01-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01",
		"00-4BF92F3577B34DA6A3CE929D0E0E4736-00f067aa0ba902b7-01",
	} {
		next := NextTraceparent(bad)
		assert.NotEmpty(t, TraceIDOf(next), bad)
		assert.NotEqual(t, "4bf92f3577b34da6a3ce929d0e0e4736", TraceIDOf(next), bad)
		assert.Regexp(t, tpRE, next)
	}
}

func TestParseTraceparent(t *testing.T) {
	tp, ok := ParseTraceparent("  " + "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-00" + "\n")
	require.True(t, ok)
	assert.Equal(t, Traceparent{TraceID: "4bf92f3577b34da6a3ce929d0e0e4736", SpanID: "00f067aa0ba902b7", Flags: 0}, tp)
	_, ok = ParseTraceparent("00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-1")
	assert.False(t, ok)
}

// --- sender assertion (docs/adr/0030 §6) ---

// Vectors minted by the TypeScript gateway's sender-assertion.ts (secret
// "s3cret", now 1700000000000 ms, default 300s TTL): the Go minter must produce
// the same bytes, including key order and unescaped <, >, &.
func TestMintSenderAssertionMatchesTypeScriptBytes(t *testing.T) {
	now := time.UnixMilli(1700000000000)
	cases := []struct {
		claims SenderClaims
		want   string
	}{
		{SenderClaims{Login: "alice"},
			"eyJsb2dpbiI6ImFsaWNlIiwiZXhwIjoxNzAwMDAwMzAwfQ.ylyb_yfBL8n5GQj7ZEjqp5SzIixw1ClxRAo2B5Q8tFY"},
		{SenderClaims{Login: "alice", AccountID: "583231", SubjectStatus: rbac.SenderSubjectLinked, Subject: "openwebui:a&b<c>"},
			"eyJsb2dpbiI6ImFsaWNlIiwiYWNjb3VudElkIjoiNTgzMjMxIiwic3ViamVjdFN0YXR1cyI6ImxpbmtlZCIsInN1YmplY3QiOiJvcGVud2VidWk6YSZiPGM-IiwiZXhwIjoxNzAwMDAwMzAwfQ.tzzF_xi8iHdc1VXrgZxkf0Asa1JHWcl030h9nVPcC1s"},
		// A subject next to a non-linked status is never vouched for.
		{SenderClaims{Login: "alice", AccountID: "583231", SubjectStatus: rbac.SenderSubjectAmbiguous, Subject: "openwebui:x"},
			"eyJsb2dpbiI6ImFsaWNlIiwiYWNjb3VudElkIjoiNTgzMjMxIiwic3ViamVjdFN0YXR1cyI6ImFtYmlndW91cyIsImV4cCI6MTcwMDAwMDMwMH0.rS9fMw0f3MACv432NWmFuikfsOXap-E4uzPZ90AInnM"},
	}
	for _, c := range cases {
		assert.Equal(t, c.want, MintSenderAssertion("s3cret", c.claims, 0, now))
	}
}

// What actually has to hold across the hop: the engine's verifier
// (internal/rbac, used by agent-orchestrator's /invoke) accepts what this
// gateway mints, with every claim intact.
func TestRBACVerifierAcceptsWhatTheGatewayMints(t *testing.T) {
	now := time.Now()
	claims := SenderClaims{Login: "alice", AccountID: "583231", Subject: "openwebui:a", SubjectStatus: rbac.SenderSubjectLinked}
	got := rbac.VerifySenderClaims("s3cret", MintSenderAssertion("s3cret", claims, time.Minute, now), now)
	require.NotNil(t, got)
	assert.Equal(t, claims, *got)

	assert.Nil(t, rbac.VerifySenderClaims("other", MintSenderAssertion("s3cret", claims, time.Minute, now), now), "wrong secret")
	assert.Nil(t, rbac.VerifySenderClaims("s3cret", MintSenderAssertion("s3cret", claims, time.Minute, now), now.Add(2*time.Minute)), "expired")

	// And rbac's own minter, for the login-only claim set the TS also minted,
	// is byte-identical -- the two only differ in key order once linkage
	// claims are present.
	assert.Equal(t, rbac.MintSenderAssertion("s3cret", "alice", rbac.DefaultAssertionTTL, now),
		MintSenderAssertion("s3cret", SenderClaims{Login: "alice"}, 0, now))
}

// --- OIDC client_credentials token provider ---

type tokenServer struct {
	*httptest.Server
	mu       sync.Mutex
	hits     int
	forms    []url.Values
	status   int
	body     func(n int) string
	gate     chan struct{}
	inflight atomic.Int32
}

func newTokenServer(t *testing.T, body func(n int) string) *tokenServer {
	ts := &tokenServer{status: 200, body: body}
	ts.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = r.ParseForm()
		ts.mu.Lock()
		ts.hits++
		n := ts.hits
		ts.forms = append(ts.forms, r.PostForm)
		gate, status := ts.gate, ts.status
		ts.mu.Unlock()
		if gate != nil {
			<-gate
		}
		w.WriteHeader(status)
		_, _ = w.Write([]byte(ts.body(n)))
	}))
	t.Cleanup(ts.Close)
	return ts
}

func (ts *tokenServer) Hits() int { ts.mu.Lock(); defer ts.mu.Unlock(); return ts.hits }

func TestOIDCFetchesViaClientCredentials(t *testing.T) {
	ts := newTokenServer(t, func(int) string { return `{"access_token":"tok-1","expires_in":3600}` })
	p := NewOIDCTokenProvider(OIDCTokenOptions{
		TokenEndpoint: ts.URL + "/api/oidc/token", ClientID: "integration-gateway", ClientSecret: "s3cret",
		Resource: "https://agent-orchestrator.internal",
	})
	tok, err := p.Token(context.Background())
	require.NoError(t, err)
	assert.Equal(t, "tok-1", tok)
	require.Equal(t, 1, ts.Hits())
	f := ts.forms[0]
	assert.Equal(t, "client_credentials", f.Get("grant_type"))
	assert.Equal(t, "integration-gateway", f.Get("client_id"))
	assert.Equal(t, "s3cret", f.Get("client_secret"))
	assert.Equal(t, "https://agent-orchestrator.internal", f.Get("resource"))
}

func TestOIDCOmitsResourceWhenUnset(t *testing.T) {
	ts := newTokenServer(t, func(int) string { return `{"access_token":"tok-1"}` })
	_, err := NewOIDCTokenProvider(OIDCTokenOptions{TokenEndpoint: ts.URL, ClientID: "c", ClientSecret: "s"}).Token(context.Background())
	require.NoError(t, err)
	_, has := ts.forms[0]["resource"]
	assert.False(t, has)
}

func TestOIDCCachesWhileValidAndRefreshesWithinTheBuffer(t *testing.T) {
	ts := newTokenServer(t, func(n int) string {
		return map[int]string{1: `{"access_token":"tok-1","expires_in":3600}`}[n] + map[bool]string{true: `{"access_token":"tok-2","expires_in":3600}`}[n > 1]
	})
	now := time.Unix(0, 0)
	p := NewOIDCTokenProvider(OIDCTokenOptions{TokenEndpoint: ts.URL, ClientID: "c", ClientSecret: "s",
		RefreshBuffer: 60 * time.Second, Now: func() time.Time { return now }})
	ctx := context.Background()

	tok, _ := p.Token(ctx)
	assert.Equal(t, "tok-1", tok)
	now = now.Add(30 * time.Minute) // well within the 1h lifetime
	tok, _ = p.Token(ctx)
	assert.Equal(t, "tok-1", tok)
	assert.Equal(t, 1, ts.Hits())

	now = time.Unix(0, 0).Add(time.Hour - 30*time.Second) // 30s inside the 60s buffer
	tok, _ = p.Token(ctx)
	assert.Equal(t, "tok-2", tok)
	assert.Equal(t, 2, ts.Hits())
}

func TestOIDCDefaultsTheLifetimeWhenExpiresInIsMissing(t *testing.T) {
	ts := newTokenServer(t, func(int) string { return `{"access_token":"tok"}` })
	now := time.Unix(0, 0)
	p := NewOIDCTokenProvider(OIDCTokenOptions{TokenEndpoint: ts.URL, ClientID: "c", ClientSecret: "s", Now: func() time.Time { return now }})
	_, _ = p.Token(context.Background())
	now = now.Add(58 * time.Minute)
	_, _ = p.Token(context.Background())
	assert.Equal(t, 1, ts.Hits())
	now = now.Add(time.Minute + time.Second)
	_, _ = p.Token(context.Background())
	assert.Equal(t, 2, ts.Hits())
}

// A burst of webhook events must not stampede the token endpoint.
func TestOIDCDedupesConcurrentCalls(t *testing.T) {
	ts := newTokenServer(t, func(int) string { return `{"access_token":"tok-1","expires_in":3600}` })
	ts.gate = make(chan struct{})
	p := NewOIDCTokenProvider(OIDCTokenOptions{TokenEndpoint: ts.URL, ClientID: "c", ClientSecret: "s"})
	var wg sync.WaitGroup
	results := make([]string, 10)
	for i := range results {
		wg.Add(1)
		go func() {
			defer wg.Done()
			results[i], _ = p.Token(context.Background())
		}()
	}
	require.Eventually(t, func() bool { return ts.Hits() == 1 }, time.Second, time.Millisecond)
	time.Sleep(20 * time.Millisecond) // let every caller join the in-flight fetch
	close(ts.gate)
	wg.Wait()
	for _, r := range results {
		assert.Equal(t, "tok-1", r)
	}
	assert.Equal(t, 1, ts.Hits())
}

func TestOIDCRejectedRequest(t *testing.T) {
	ts := newTokenServer(t, func(int) string { return "invalid_client" })
	ts.status = 401
	_, err := NewOIDCTokenProvider(OIDCTokenOptions{TokenEndpoint: ts.URL, ClientID: "c", ClientSecret: "wrong"}).Token(context.Background())
	require.ErrorContains(t, err, "401")
	require.ErrorContains(t, err, "invalid_client")
}

func TestOIDCMissingAccessToken(t *testing.T) {
	for _, body := range []string{`{}`, `{"access_token":""}`, `{"access_token":7}`} {
		ts := newTokenServer(t, func(int) string { return body })
		_, err := NewOIDCTokenProvider(OIDCTokenOptions{TokenEndpoint: ts.URL, ClientID: "c", ClientSecret: "s"}).Token(context.Background())
		require.ErrorContains(t, err, "access_token", body)
	}
}

func TestOIDCFailureIsNotCached(t *testing.T) {
	ts := newTokenServer(t, func(n int) string {
		if n == 1 {
			return "nope"
		}
		return `{"access_token":"tok"}`
	})
	p := NewOIDCTokenProvider(OIDCTokenOptions{TokenEndpoint: ts.URL, ClientID: "c", ClientSecret: "s"})
	_, err := p.Token(context.Background())
	require.Error(t, err)
	tok, err := p.Token(context.Background())
	require.NoError(t, err)
	assert.Equal(t, "tok", tok)
}
