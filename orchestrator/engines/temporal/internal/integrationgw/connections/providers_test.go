package connections

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/aktisai/orchestrator/engines/temporal/internal/integrationgw/claudeauth"
	"github.com/aktisai/orchestrator/engines/temporal/internal/integrationgw/idlink"
)

var provNow = time.Date(2026, 10, 3, 12, 0, 0, 0, time.UTC)

func iso(offset time.Duration) string {
	return provNow.Add(offset).UTC().Format("2006-01-02T15:04:05.000Z")
}

func cred(mod func(*idlink.LinkedCredential)) *idlink.LinkedCredential {
	c := &idlink.LinkedCredential{Token: "t", ExpiresAt: iso(time.Hour)}
	if mod != nil {
		mod(c)
	}
	return c
}

type memCreds struct {
	mu      sync.Mutex
	records map[string]idlink.LinkedCredential
}

func newMemCreds() *memCreds { return &memCreds{records: map[string]idlink.LinkedCredential{}} }

func (m *memCreds) Get(_ context.Context, p, s string) (*idlink.LinkedCredential, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	c, ok := m.records[p+"/"+s]
	if !ok {
		return nil, nil
	}
	return &c, nil
}
func (m *memCreds) Delete(_ context.Context, p, s string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	delete(m.records, p+"/"+s)
	return nil
}
func (m *memCreds) set(p, s string, c *idlink.LinkedCredential) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.records[p+"/"+s] = *c
}

type memClaude struct {
	mu  sync.Mutex
	m   map[string]claudeauth.Record
	del []string
}

func newMemClaude(initial map[string]claudeauth.Record) *memClaude {
	if initial == nil {
		initial = map[string]claudeauth.Record{}
	}
	return &memClaude{m: initial}
}

func (c *memClaude) Get(_ context.Context, s string, k claudeauth.Kind) (*claudeauth.Record, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	r, ok := c.m[s+"/"+string(k)]
	if !ok {
		return nil, nil
	}
	return &r, nil
}
func (c *memClaude) Delete(_ context.Context, s string, k claudeauth.Kind) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.del = append(c.del, s+"/"+string(k))
	delete(c.m, s+"/"+string(k))
	return nil
}

func TestCredentialStatus(t *testing.T) {
	assert.Equal(t, ConnectionStatus{State: StateNotConnected}, CredentialStatus(nil, provNow))
	assert.Equal(t, ConnectionStatus{State: StateConnected, Account: "acc-1"}, CredentialStatus(cred(func(c *idlink.LinkedCredential) { c.AccountID = "acc-1" }), provNow))
	// Stays connected past access expiry while a refresh token can renew it.
	assert.Equal(t, StateConnected, CredentialStatus(cred(func(c *idlink.LinkedCredential) {
		c.ExpiresAt, c.RefreshToken, c.RefreshExpiresAt = iso(-time.Millisecond), "r", iso(time.Second)
	}), provNow).State)
	assert.Equal(t, StateConnected, CredentialStatus(cred(func(c *idlink.LinkedCredential) {
		c.ExpiresAt, c.RefreshToken = iso(-time.Millisecond), "r"
	}), provNow).State, "a refresh token with no expiry")
	// Needs reconnecting once nothing can produce a token.
	assert.Equal(t, StateNeedsReconnect, CredentialStatus(cred(func(c *idlink.LinkedCredential) { c.ExpiresAt = iso(-time.Millisecond) }), provNow).State)
	assert.Equal(t, StateNeedsReconnect, CredentialStatus(cred(func(c *idlink.LinkedCredential) {
		c.ExpiresAt, c.RefreshToken, c.RefreshExpiresAt = iso(-time.Millisecond), "r", iso(-time.Millisecond)
	}), provNow).State)
	assert.Equal(t, StateNeedsReconnect, CredentialStatus(cred(func(c *idlink.LinkedCredential) { c.ExpiresAt = "garbage" }), provNow).State, "unparseable is never alive")
	// Slack user tokens do not expire; the store records that as an empty expiry.
	assert.Equal(t, StateConnected, CredentialStatus(cred(func(c *idlink.LinkedCredential) { c.ExpiresAt = "" }), provNow).State)
	assert.Equal(t, "octocat", CredentialStatus(cred(func(c *idlink.LinkedCredential) { c.GithubLogin, c.AccountID = "octocat", "x" }), provNow).Account)
}

type fakeGithub struct{ calls []string }

func (g *fakeGithub) StartAuthCode(_ context.Context, s string) (idlink.AuthCodeStart, error) {
	g.calls = append(g.calls, s)
	return idlink.AuthCodeStart{AuthorizeURL: "https://github.test/authorize"}, nil
}

type fakeAuthCode struct {
	id    string
	calls []string
}

func (a *fakeAuthCode) Provider() string { return a.id }
func (a *fakeAuthCode) StartAuthCode(s string) idlink.AuthCodeStart {
	a.calls = append(a.calls, s)
	return idlink.AuthCodeStart{AuthorizeURL: "https://accounts.google.test/auth", ExpiresInSeconds: 600}
}

type startRec struct {
	calls [][2]string
	url   string
}

func (s *startRec) start(_ context.Context, subject string, kind claudeauth.Kind) (string, error) {
	s.calls = append(s.calls, [2]string{subject, string(kind)})
	return s.url, nil
}

func ids(ps []ConnectionProvider) []string {
	out := []string{}
	for _, p := range ps {
		out = append(out, p.ID)
	}
	return out
}

func TestBuildConnectionProvidersOrder(t *testing.T) {
	ps := BuildConnectionProviders(BuildProvidersOptions{
		Store:           newMemCreds(),
		AuthCodeLinkers: []AuthCodeStarter{&fakeAuthCode{id: "google"}},
		GithubLinker:    &fakeGithub{},
		Claude:          &ClaudeProviders{Store: newMemClaude(nil), Start: (&startRec{}).start, LoginEnabled: true},
	})
	assert.Equal(t, []string{"github", "claude", "claude-remote", "google"}, ids(ps))
	assert.Equal(t, "Google Drive", ps[3].Label)
	assert.Equal(t, "https://myaccount.google.com/connections", ps[3].RevokeURL)

	assert.Empty(t, ids(BuildConnectionProviders(BuildProvidersOptions{Store: newMemCreds()})), "GitHub omitted without its authcode flow")

	unknown := BuildConnectionProviders(BuildProvidersOptions{Store: newMemCreds(), AuthCodeLinkers: []AuthCodeStarter{&fakeAuthCode{id: "notion"}, &fakeAuthCode{id: "slack"}}})
	assert.Equal(t, []string{"slack", "notion"}, ids(unknown))
	assert.Equal(t, "Notion", unknown[1].Label)
	assert.Equal(t, "Lets agents act on this service as you.", unknown[1].Description)
}

func TestIdentityLinkProviderConnectsAndDisconnectsUnderTheChatSubject(t *testing.T) {
	ctx := context.Background()
	store := newMemCreds()
	google := &fakeAuthCode{id: "google"}
	ps := BuildConnectionProviders(BuildProvidersOptions{Store: store, AuthCodeLinkers: []AuthCodeStarter{google}, Now: func() time.Time { return provNow }})
	p := ps[0]
	start, err := p.Connect(ctx, "openwebui:1")
	require.NoError(t, err)
	assert.Equal(t, ConnectStart{Redirect: "https://accounts.google.test/auth"}, start)
	assert.Equal(t, []string{"openwebui:1"}, google.calls)

	store.set("google", "openwebui:1", cred(nil))
	st, _ := p.Status(ctx, "openwebui:1")
	assert.Equal(t, StateConnected, st.State)
	require.NoError(t, p.Disconnect(ctx, "openwebui:1"))
	assert.Empty(t, store.records)
}

func TestClaudeIsBlockedUntilGithubEstablishesThePrincipal(t *testing.T) {
	ctx := context.Background()
	s := &startRec{}
	ps := BuildConnectionProviders(BuildProvidersOptions{Store: newMemCreds(), GithubLinker: &fakeGithub{}, Claude: &ClaudeProviders{Store: newMemClaude(nil), Start: s.start}})
	claude := ps[1]
	st, _ := claude.Status(ctx, "openwebui:1")
	assert.Equal(t, ConnectionStatus{State: StateBlocked, Detail: "Connect GitHub first."}, st)
	start, _ := claude.Connect(ctx, "openwebui:1")
	assert.Equal(t, ConnectStart{Blocked: "Connect GitHub first."}, start)
	assert.Empty(t, s.calls)
}

// Must match agent-orchestrator's canonical principal exactly, or the page
// would file a credential no agent run ever looks up.
func TestClaudeFilesUnderTheLowerCasedGithubPrincipal(t *testing.T) {
	ctx := context.Background()
	store := newMemCreds()
	store.set("github", "openwebui:1", cred(func(c *idlink.LinkedCredential) { c.GithubLogin = "OctoCat" }))
	s := &startRec{url: "https://gw.test/claude-auth/flow"}
	cs := newMemClaude(nil)
	claude := BuildConnectionProviders(BuildProvidersOptions{Store: store, GithubLinker: &fakeGithub{}, Claude: &ClaudeProviders{Store: cs, Start: s.start}})[1]

	start, _ := claude.Connect(ctx, "openwebui:1")
	assert.Equal(t, ConnectStart{Redirect: "https://gw.test/claude-auth/flow"}, start)
	assert.Equal(t, [][2]string{{"github:octocat", "setup-token"}}, s.calls)

	cs.m["github:octocat/setup-token"] = claudeauth.Record{Kind: claudeauth.KindSetupToken, Token: "t"}
	st, _ := claude.Status(ctx, "openwebui:1")
	assert.Equal(t, ConnectionStatus{State: StateConnected}, st)

	require.NoError(t, claude.Disconnect(ctx, "openwebui:1"))
	assert.Empty(t, cs.m)
	assert.Equal(t, []string{"github:octocat/setup-token", "openwebui:1/setup-token"}, cs.del)
}

// Remote Control needs the credentials file a real `claude auth login`
// produces. The page must use the SAME login flow chat does, never the
// setup-token one.
func TestRemoteControlLinksThroughTheFullLoginFlow(t *testing.T) {
	store := newMemCreds()
	store.set("github", "openwebui:1", cred(func(c *idlink.LinkedCredential) { c.GithubLogin = "octocat" }))
	s := &startRec{url: "https://gw.test/claude-auth/flow?mode=login"}
	ps := BuildConnectionProviders(BuildProvidersOptions{Store: store, GithubLinker: &fakeGithub{}, Claude: &ClaudeProviders{Store: newMemClaude(nil), Start: s.start, LoginEnabled: true}})
	var remote ConnectionProvider
	for _, p := range ps {
		if p.ID == "claude-remote" {
			remote = p
		}
	}
	_, _ = remote.Connect(context.Background(), "openwebui:1")
	assert.Equal(t, [][2]string{{"github:octocat", "login"}}, s.calls)

	assert.NotContains(t, ids(BuildConnectionProviders(BuildProvidersOptions{Store: store, Claude: &ClaudeProviders{Store: newMemClaude(nil), Start: s.start}})), "claude-remote")
}

func TestClaudeStillSeesARecordFiledUnderTheRawSubject(t *testing.T) {
	store := newMemCreds()
	store.set("github", "openwebui:1", cred(func(c *idlink.LinkedCredential) { c.GithubLogin = "octocat" }))
	cs := newMemClaude(map[string]claudeauth.Record{"openwebui:1/setup-token": {Kind: claudeauth.KindSetupToken, Token: "t"}})
	claude := BuildConnectionProviders(BuildProvidersOptions{Store: store, GithubLinker: &fakeGithub{}, Claude: &ClaudeProviders{Store: cs, Start: (&startRec{}).start}})[1]
	st, _ := claude.Status(context.Background(), "openwebui:1")
	assert.Equal(t, StateConnected, st.State)
}
