package identity

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/aktisai/orchestrator/engines/temporal/internal/githubapp"
)

var ctx = context.Background()

func TestLoadGithubIdentities(t *testing.T) {
	t.Run("returns an empty map when unset", func(t *testing.T) {
		assert.Empty(t, LoadGithubIdentities(""))
	})
	t.Run("returns an empty map on invalid JSON", func(t *testing.T) {
		assert.Empty(t, LoadGithubIdentities("not json"))
		assert.Empty(t, LoadGithubIdentities(`{"alice":{"subject":"alice","roles":[]}} trailing`))
		assert.Empty(t, LoadGithubIdentities(`null`))
	})
	t.Run("parses a valid identities map", func(t *testing.T) {
		m := LoadGithubIdentities(`{"alice":{"subject":"alice","roles":["reporter"]}}`)
		assert.Equal(t, map[string]Identity{"alice": {Subject: "alice", Roles: []string{"reporter"}}}, m)
	})
	t.Run("drops malformed entries and non-string roles", func(t *testing.T) {
		assert.Empty(t, LoadGithubIdentities(`{"alice":{"subject":"alice"},"bob":"not-an-object","carol":{"subject":5,"roles":[]},"dan":{"subject":"d","roles":"x"}}`))
		m := LoadGithubIdentities(`{"erin":{"subject":"erin","roles":["a",1,null,"b"]}}`)
		assert.Equal(t, []string{"a", "b"}, m["erin"].Roles)
	})
}

func TestStaticResolver(t *testing.T) {
	r := NewStaticResolver(map[string]Identity{
		"alice":                 {Subject: "alice", Roles: []string{"reporter"}},
		"agent-controller[bot]": {Subject: "bot", Roles: []string{"admin"}},
	}, "agent-controller[bot]")

	t.Run("resolves a known login", func(t *testing.T) {
		assert.Equal(t, &Identity{Subject: "alice", Roles: []string{"reporter"}}, r.Resolve(ctx, "alice", false, nil))
	})
	t.Run("fails closed for an unknown login", func(t *testing.T) {
		assert.Nil(t, r.Resolve(ctx, "mallory", false, nil))
	})
	t.Run("fails closed for a Bot sender", func(t *testing.T) {
		assert.Nil(t, r.Resolve(ctx, "some-other-bot", true, nil))
		assert.Nil(t, r.Resolve(ctx, "alice", true, nil))
	})
	t.Run("fails closed for the gateway's own bot login even if listed", func(t *testing.T) {
		assert.Nil(t, r.Resolve(ctx, "agent-controller[bot]", false, nil))
	})
}

func TestLoadTeamRoles(t *testing.T) {
	t.Run("returns nothing when unset or invalid", func(t *testing.T) {
		assert.Empty(t, LoadTeamRoles(""))
		assert.Empty(t, LoadTeamRoles("not json"))
	})
	t.Run("parses a valid team-roles map, keeping its order", func(t *testing.T) {
		assert.Equal(t, []TeamRoles{{Team: "acme/writers", Roles: []string{"writer"}}, {Team: "acme/admins", Roles: []string{"admin", "writer"}}},
			LoadTeamRoles(`{"acme/writers":["writer"],"acme/admins":["admin","writer"]}`))
	})
	t.Run("drops entries without a slash", func(t *testing.T) {
		assert.Empty(t, LoadTeamRoles(`{"writers":["writer"]}`))
	})
	t.Run("drops entries whose value isn't a non-empty string array", func(t *testing.T) {
		assert.Empty(t, LoadTeamRoles(`{"acme/writers":"writer","acme/empty":[],"acme/nums":[1,2]}`))
	})
	t.Run("a repeated key keeps its first position and its last value", func(t *testing.T) {
		assert.Equal(t, []TeamRoles{{Team: "a/x", Roles: []string{"2"}}, {Team: "a/y", Roles: []string{"y"}}},
			LoadTeamRoles(`{"a/x":["1"],"a/y":["y"],"a/x":["2"]}`))
	})
}

func TestLoadPermissionRoles(t *testing.T) {
	t.Run("returns an empty map when unset or invalid", func(t *testing.T) {
		assert.Empty(t, LoadPermissionRoles(""))
		assert.Empty(t, LoadPermissionRoles("not json"))
	})
	t.Run("parses a valid permission-roles map", func(t *testing.T) {
		assert.Equal(t, map[string][]string{"admin": {"writer"}, "write": {"writer"}}, LoadPermissionRoles(`{"admin":["writer"],"write":["writer"]}`))
	})
	t.Run("drops entries whose value isn't a non-empty string array", func(t *testing.T) {
		assert.Empty(t, LoadPermissionRoles(`{"admin":"writer","read":[],"":["x"]}`))
	})
}

// fakeGitHub answers every request with handler and records request URLs.
type fakeGitHub struct {
	server  *httptest.Server
	mu      sync.Mutex
	paths   []string
	headers []http.Header
}

func newFakeGitHub(t *testing.T, handler func(r *http.Request) (int, string)) *fakeGitHub {
	t.Helper()
	f := &fakeGitHub{}
	f.server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		f.mu.Lock()
		f.paths = append(f.paths, r.URL.Path)
		f.headers = append(f.headers, r.Header.Clone())
		f.mu.Unlock()
		status, body := handler(r)
		w.WriteHeader(status)
		_, _ = io.WriteString(w, body)
	}))
	t.Cleanup(f.server.Close)
	return f
}

func (f *fakeGitHub) calls() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.paths)
}

func respond(status int, body string) func(*http.Request) (int, string) {
	return func(*http.Request) (int, string) { return status, body }
}

type failingTransport struct{}

func (failingTransport) RoundTrip(*http.Request) (*http.Response, error) {
	return nil, errors.New("network down")
}

type clock struct{ now time.Time }

func (c *clock) Now() time.Time { return c.now }

func apiOpts(apiURL string, c *clock) APIResolverOptions {
	return APIResolverOptions{
		Auth:         githubapp.AuthConfig{GithubToken: "pat_123", GithubAPIURL: apiURL},
		GithubAPIURL: apiURL,
		BotLogin:     "agent-controller[bot]",
		Now:          c.Now,
	}
}

func TestTeamMembershipResolver(t *testing.T) {
	teams := []TeamRoles{{Team: "acme/writers", Roles: []string{"writer"}}}
	newResolver := func(gh *fakeGitHub, c *clock) *TeamMembershipResolver {
		return NewTeamMembershipResolver(teams, apiOpts(gh.server.URL, c))
	}

	t.Run("resolves an active team member to the configured roles", func(t *testing.T) {
		gh := newFakeGitHub(t, respond(200, `{"state":"active"}`))
		assert.Equal(t, &Identity{Subject: "alice", Roles: []string{"writer"}}, newResolver(gh, &clock{}).Resolve(ctx, "alice", false, nil))
		assert.Equal(t, []string{"/orgs/acme/teams/writers/memberships/alice"}, gh.paths)
		assert.Equal(t, "Bearer pat_123", gh.headers[0].Get("Authorization"))
		assert.Equal(t, "2022-11-28", gh.headers[0].Get("X-GitHub-Api-Version"))
	})

	t.Run("accumulates roles across teams, deduplicated, in configured order", func(t *testing.T) {
		gh := newFakeGitHub(t, respond(200, `{"state":"active"}`))
		r := NewTeamMembershipResolver([]TeamRoles{
			{Team: "acme/admins", Roles: []string{"admin", "writer"}},
			{Team: "acme/writers", Roles: []string{"writer", "reader"}},
		}, apiOpts(gh.server.URL, &clock{}))
		assert.Equal(t, &Identity{Subject: "alice", Roles: []string{"admin", "writer", "reader"}}, r.Resolve(ctx, "alice", false, nil))
		assert.Equal(t, []string{"/orgs/acme/teams/admins/memberships/alice", "/orgs/acme/teams/writers/memberships/alice"}, gh.paths)
	})

	t.Run("fails closed for a 404 (not a member)", func(t *testing.T) {
		gh := newFakeGitHub(t, respond(404, ""))
		assert.Nil(t, newResolver(gh, &clock{}).Resolve(ctx, "mallory", false, nil))
	})

	t.Run("fails closed for a pending (not yet accepted) membership", func(t *testing.T) {
		gh := newFakeGitHub(t, respond(200, `{"state":"pending"}`))
		assert.Nil(t, newResolver(gh, &clock{}).Resolve(ctx, "bob", false, nil))
	})

	t.Run("fails closed on an API error, a 5xx or an undecodable body", func(t *testing.T) {
		opts := apiOpts("http://unused.invalid", &clock{})
		opts.HTTPClient = &http.Client{Transport: failingTransport{}}
		assert.Nil(t, NewTeamMembershipResolver(teams, opts).Resolve(ctx, "alice", false, nil))
		for _, resp := range []func(*http.Request) (int, string){respond(500, "boom"), respond(200, "not json")} {
			gh := newFakeGitHub(t, resp)
			assert.Nil(t, newResolver(gh, &clock{}).Resolve(ctx, "alice", false, nil))
		}
	})

	t.Run("fails closed when no token can be resolved", func(t *testing.T) {
		gh := newFakeGitHub(t, respond(200, `{"state":"active"}`))
		opts := apiOpts(gh.server.URL, &clock{})
		opts.Auth = githubapp.AuthConfig{GithubAppID: "1"}
		assert.Nil(t, NewTeamMembershipResolver(teams, opts).Resolve(ctx, "alice", false, nil))
		assert.Zero(t, gh.calls())
	})

	t.Run("fails closed for a Bot sender, the gateway's own bot login, or no configured teams, without calling GitHub", func(t *testing.T) {
		gh := newFakeGitHub(t, respond(200, `{"state":"active"}`))
		r := newResolver(gh, &clock{})
		assert.Nil(t, r.Resolve(ctx, "some-bot", true, nil))
		assert.Nil(t, r.Resolve(ctx, "agent-controller[bot]", false, nil))
		assert.Nil(t, NewTeamMembershipResolver(nil, apiOpts(gh.server.URL, &clock{})).Resolve(ctx, "alice", false, nil))
		assert.Zero(t, gh.calls())
	})

	t.Run("caches a positive result and does not re-check GitHub within the TTL", func(t *testing.T) {
		gh := newFakeGitHub(t, respond(200, `{"state":"active"}`))
		c := &clock{}
		r := newResolver(gh, c)
		r.Resolve(ctx, "alice", false, nil)
		c.now = c.now.Add(time.Second)
		assert.NotNil(t, r.Resolve(ctx, "alice", false, nil))
		assert.Equal(t, 1, gh.calls())
		c.now = c.now.Add(5 * time.Minute)
		r.Resolve(ctx, "alice", false, nil)
		assert.Equal(t, 2, gh.calls(), "re-checks once the positive TTL expires")
	})

	t.Run("re-checks GitHub after a negative result's (shorter) TTL expires", func(t *testing.T) {
		gh := newFakeGitHub(t, respond(404, ""))
		c := &clock{}
		r := newResolver(gh, c)
		r.Resolve(ctx, "alice", false, nil)
		c.now = c.now.Add(30 * time.Second)
		r.Resolve(ctx, "alice", false, nil)
		assert.Equal(t, 1, gh.calls())
		c.now = c.now.Add(31 * time.Second)
		r.Resolve(ctx, "alice", false, nil)
		assert.Equal(t, 2, gh.calls())
	})
}

func TestCollaboratorPermissionResolver(t *testing.T) {
	roles := map[string][]string{"admin": {"writer"}, "write": {"writer"}}
	repo := &RepoContext{Owner: "acme", Repo: "widgets"}
	newResolver := func(gh *fakeGitHub, c *clock) *CollaboratorPermissionResolver {
		return NewCollaboratorPermissionResolver(roles, apiOpts(gh.server.URL, c))
	}

	t.Run("resolves a collaborator with a configured permission level to the granted roles", func(t *testing.T) {
		gh := newFakeGitHub(t, respond(200, `{"permission":"write"}`))
		assert.Equal(t, &Identity{Subject: "alice", Roles: []string{"writer"}}, newResolver(gh, &clock{}).Resolve(ctx, "alice", false, repo))
		assert.Equal(t, []string{"/repos/acme/widgets/collaborators/alice/permission"}, gh.paths)
		assert.Equal(t, "Bearer pat_123", gh.headers[0].Get("Authorization"))
	})

	t.Run("fails closed for a permission level not in the configured map", func(t *testing.T) {
		gh := newFakeGitHub(t, respond(200, `{"permission":"read"}`))
		assert.Nil(t, newResolver(gh, &clock{}).Resolve(ctx, "bob", false, repo))
	})

	t.Run("fails closed for a 404 (not a collaborator)", func(t *testing.T) {
		gh := newFakeGitHub(t, respond(404, ""))
		assert.Nil(t, newResolver(gh, &clock{}).Resolve(ctx, "mallory", false, repo))
	})

	t.Run("fails closed on an API error", func(t *testing.T) {
		opts := apiOpts("http://unused.invalid", &clock{})
		opts.HTTPClient = &http.Client{Transport: failingTransport{}}
		assert.Nil(t, NewCollaboratorPermissionResolver(roles, opts).Resolve(ctx, "alice", false, repo))
		gh := newFakeGitHub(t, respond(502, "bad gateway"))
		assert.Nil(t, newResolver(gh, &clock{}).Resolve(ctx, "alice", false, repo))
	})

	t.Run("fails closed when no repo context is provided", func(t *testing.T) {
		gh := newFakeGitHub(t, respond(200, `{"permission":"admin"}`))
		assert.Nil(t, newResolver(gh, &clock{}).Resolve(ctx, "alice", false, nil))
		assert.Zero(t, gh.calls())
	})

	t.Run("fails closed for a Bot sender and the gateway's own bot login", func(t *testing.T) {
		gh := newFakeGitHub(t, respond(200, `{"permission":"admin"}`))
		r := newResolver(gh, &clock{})
		assert.Nil(t, r.Resolve(ctx, "some-bot", true, repo))
		assert.Nil(t, r.Resolve(ctx, "agent-controller[bot]", false, repo))
		assert.Zero(t, gh.calls())
	})

	t.Run("caches a positive result per owner/repo/login and does not re-check GitHub within the TTL", func(t *testing.T) {
		gh := newFakeGitHub(t, respond(200, `{"permission":"admin"}`))
		c := &clock{}
		r := newResolver(gh, c)
		r.Resolve(ctx, "alice", false, repo)
		c.now = c.now.Add(time.Second)
		r.Resolve(ctx, "alice", false, repo)
		assert.Equal(t, 1, gh.calls())
	})

	t.Run("checks separately for the same login on a different repo", func(t *testing.T) {
		gh := newFakeGitHub(t, respond(200, `{"permission":"admin"}`))
		r := newResolver(gh, &clock{})
		r.Resolve(ctx, "alice", false, repo)
		r.Resolve(ctx, "alice", false, &RepoContext{Owner: "acme", Repo: "other-repo"})
		assert.Equal(t, 2, gh.calls())
	})
}

// stubResolver returns a fixed identity and records its calls.
type stubResolver struct {
	id    *Identity
	calls []*RepoContext
}

func (s *stubResolver) Resolve(_ context.Context, _ string, _ bool, repo *RepoContext) *Identity {
	s.calls = append(s.calls, repo)
	return s.id
}

func TestCompositeResolver(t *testing.T) {
	writer := &Identity{Subject: "alice", Roles: []string{"writer"}}
	staticAlice := NewStaticResolver(map[string]Identity{"alice": {Subject: "alice", Roles: []string{"reporter"}}}, "bot")
	empty := NewStaticResolver(nil, "bot")

	t.Run("prefers the first primary resolver's identity", func(t *testing.T) {
		r := NewCompositeResolver([]Resolver{&stubResolver{id: writer}}, staticAlice)
		assert.Equal(t, writer, r.Resolve(ctx, "alice", false, nil))
	})

	t.Run("falls through to a later primary when an earlier one finds nothing", func(t *testing.T) {
		r := NewCompositeResolver([]Resolver{&stubResolver{}, &stubResolver{id: writer}}, empty)
		assert.Equal(t, writer, r.Resolve(ctx, "alice", false, nil))
	})

	t.Run("falls back to the static resolver when no primary finds anything", func(t *testing.T) {
		r := NewCompositeResolver([]Resolver{&stubResolver{}}, staticAlice)
		assert.Equal(t, &Identity{Subject: "alice", Roles: []string{"reporter"}}, r.Resolve(ctx, "alice", false, nil))
	})

	t.Run("falls back to the static resolver when there are no primaries configured (nil entries are skipped)", func(t *testing.T) {
		var team *TeamMembershipResolver
		r := NewCompositeResolver([]Resolver{nil, team}, staticAlice)
		assert.Equal(t, &Identity{Subject: "alice", Roles: []string{"reporter"}}, r.Resolve(ctx, "alice", false, nil))
	})

	t.Run("passes the repo context through to primary resolvers", func(t *testing.T) {
		p := &stubResolver{id: writer}
		repo := &RepoContext{Owner: "acme", Repo: "widgets"}
		NewCompositeResolver([]Resolver{p}, empty).Resolve(ctx, "alice", false, repo)
		require.Len(t, p.calls, 1)
		assert.Equal(t, repo, p.calls[0])
	})

	t.Run("fails closed when neither resolver grants an identity", func(t *testing.T) {
		assert.Nil(t, NewCompositeResolver([]Resolver{&stubResolver{}}, empty).Resolve(ctx, "mallory", false, nil))
		assert.Nil(t, NewCompositeResolver(nil, nil).Resolve(ctx, "mallory", false, nil))
	})
}
