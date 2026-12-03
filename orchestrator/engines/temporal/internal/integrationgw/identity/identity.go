// Package identity maps an already-webhook-signature-verified GitHub sender
// to the caller identity the integration gateway forwards to
// agent-orchestrator's /invoke. Every resolver fails closed: no identity
// means the event is dropped.
package identity

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/aktisai/orchestrator/engines/temporal/internal/githubapp"
)

// Identity is a resolved caller identity, forwarded to agent-orchestrator's
// /invoke as the bearer subject/role context.
type Identity struct {
	Subject string   `json:"subject"`
	Roles   []string `json:"roles"`
}

// RepoContext is the repo a webhook event fired on, needed by resolvers that
// check per-repo access (collaborator permission) rather than org-wide
// membership.
type RepoContext struct {
	Owner string
	Repo  string
}

// Resolver maps a GitHub sender login to an identity, or nil to drop the
// event (fail closed). repo may be nil when the event has no repository.
type Resolver interface {
	Resolve(ctx context.Context, login string, isBot bool, repo *RepoContext) *Identity
}

const (
	// DefaultCacheTTL is how long a positive lookup is cached.
	DefaultCacheTTL = 5 * time.Minute
	// DefaultNegativeCacheTTL is how long a negative lookup is cached:
	// shorter, so a newly added person isn't stuck waiting on a long TTL.
	DefaultNegativeCacheTTL = time.Minute
)

func isOwnOrBot(login string, isBot bool, botLogin string) bool {
	return isBot || (botLogin != "" && login == botLogin)
}

// StaticResolver is DEV/TEST-GRADE identity mapping: a static allowlist of
// GitHub logins, configured via GATEWAY_GITHUB_IDENTITIES. There is no
// verification beyond "GitHub's webhook signature was valid" (checked
// upstream); this only maps an already-authenticated sender's login to a
// role.
//
// It is kept as an explicit override/fallback (e.g. a service login that
// isn't and shouldn't be a member of any GitHub team) behind
// CompositeResolver. TeamMembershipResolver is the prod-grade primary path:
// adding or removing a person needs no commit/redeploy, only an org/team
// change on GitHub's side.
//
// Fails closed: an unknown login, a bot sender, or the gateway's own bot login
// resolves to nil rather than a default role.
type StaticResolver struct {
	identities map[string]Identity
	botLogin   string
}

// NewStaticResolver returns a StaticResolver over identities (login ->
// identity), never resolving botLogin.
func NewStaticResolver(identities map[string]Identity, botLogin string) *StaticResolver {
	return &StaticResolver{identities: identities, botLogin: botLogin}
}

// Resolve implements Resolver; the repo context is ignored.
func (r *StaticResolver) Resolve(_ context.Context, login string, isBot bool, _ *RepoContext) *Identity {
	if isOwnOrBot(login, isBot, r.botLogin) {
		return nil
	}
	id, ok := r.identities[login]
	if !ok {
		return nil
	}
	return &Identity{Subject: id.Subject, Roles: append([]string(nil), id.Roles...)}
}

// orderedObject parses a JSON object keeping its key order (last value wins
// for a repeated key, at the key's first position, as Object.entries does).
// Anything but an object yields ok=false.
func orderedObject(raw string) (keys []string, values map[string]json.RawMessage, ok bool) {
	// json.Valid first: trailing garbage makes JSON.parse throw, so it must
	// fail here too (the token stream below would stop before it).
	if !json.Valid([]byte(raw)) {
		return nil, nil, false
	}
	dec := json.NewDecoder(strings.NewReader(raw))
	tok, err := dec.Token()
	if err != nil || tok != json.Delim('{') {
		return nil, nil, false
	}
	values = map[string]json.RawMessage{}
	for dec.More() {
		keyTok, err := dec.Token()
		if err != nil {
			return nil, nil, false
		}
		key := keyTok.(string)
		var v json.RawMessage
		if err := dec.Decode(&v); err != nil {
			return nil, nil, false
		}
		if _, seen := values[key]; !seen {
			keys = append(keys, key)
		}
		values[key] = v
	}
	return keys, values, true
}

// stringArray decodes raw as a JSON array, keeping only its string elements.
func stringArray(raw json.RawMessage) ([]string, bool) {
	var elems []json.RawMessage
	if len(bytes.TrimSpace(raw)) == 0 || bytes.TrimSpace(raw)[0] != '[' || json.Unmarshal(raw, &elems) != nil {
		return nil, false
	}
	out := []string{}
	for _, e := range elems {
		var s string
		if len(e) > 0 && e[0] == '"' && json.Unmarshal(e, &s) == nil {
			out = append(out, s)
		}
	}
	return out, true
}

// LoadGithubIdentities parses GATEWAY_GITHUB_IDENTITIES: a JSON object of
// {"<github-login>": {"subject": "...", "roles": ["..."]}}. Missing or
// invalid input yields an empty map, and malformed entries are dropped (fail
// closed).
func LoadGithubIdentities(raw string) map[string]Identity {
	out := map[string]Identity{}
	keys, values, ok := orderedObject(raw)
	if !ok {
		return out
	}
	for _, login := range keys {
		_, fields, ok := orderedObject(string(values[login]))
		if !ok {
			continue
		}
		var subject string
		if s := fields["subject"]; len(s) == 0 || s[0] != '"' || json.Unmarshal(s, &subject) != nil {
			continue
		}
		roles, ok := stringArray(fields["roles"])
		if !ok {
			continue
		}
		out[login] = Identity{Subject: subject, Roles: roles}
	}
	return out
}

// TeamRoles grants Roles to any active member of Team ("<org>/<team-slug>").
type TeamRoles struct {
	Team  string
	Roles []string
}

// LoadTeamRoles parses GATEWAY_GITHUB_TEAM_ROLES: a JSON object of
// {"<org>/<team-slug>": ["role", ...]}. It keeps the configured order (which
// is the order teams are checked and roles accumulated in). Missing or
// invalid input yields nil; entries without a slash or without a non-empty
// string array are dropped (fail closed).
func LoadTeamRoles(raw string) []TeamRoles {
	keys, values, ok := orderedObject(raw)
	if !ok {
		return nil
	}
	var out []TeamRoles
	for _, team := range keys {
		if !strings.Contains(team, "/") {
			continue
		}
		roles, ok := stringArray(values[team])
		if ok && len(roles) > 0 {
			out = append(out, TeamRoles{Team: team, Roles: roles})
		}
	}
	return out
}

// LoadPermissionRoles parses GATEWAY_GITHUB_COLLABORATOR_ROLES: a JSON object
// of {"<permission-level>": ["role", ...]}, where the level is one of
// GitHub's repo permission levels (admin, maintain, write, triage, read).
// Missing or invalid input yields an empty map; malformed entries are dropped
// (fail closed).
func LoadPermissionRoles(raw string) map[string][]string {
	out := map[string][]string{}
	keys, values, ok := orderedObject(raw)
	if !ok {
		return out
	}
	for _, permission := range keys {
		if permission == "" {
			continue
		}
		roles, ok := stringArray(values[permission])
		if ok && len(roles) > 0 {
			out[permission] = roles
		}
	}
	return out
}

// ttlCache is the per-key lookup cache both API-backed resolvers use. Like
// the TS original it is unbounded: keys are logins (or repo#login), a set
// bounded by the people who can trigger events.
type ttlCache struct {
	mu      sync.Mutex
	entries map[string]cacheEntry
}

type cacheEntry struct {
	identity  *Identity
	expiresAt time.Time
}

func (c *ttlCache) get(key string, now time.Time) (*Identity, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	e, ok := c.entries[key]
	if !ok || !e.expiresAt.After(now) {
		return nil, false
	}
	return e.identity, true
}

func (c *ttlCache) put(key string, id *Identity, now time.Time, positive, negative time.Duration) {
	ttl := negative
	if id != nil {
		ttl = positive
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.entries == nil {
		c.entries = map[string]cacheEntry{}
	}
	c.entries[key] = cacheEntry{identity: id, expiresAt: now.Add(ttl)}
}

// APIResolverOptions is the configuration shared by the GitHub-API-backed
// resolvers.
type APIResolverOptions struct {
	// Auth is used to call GitHub; same shape/precedence as the reply
	// client's (an App installation token is minted per uncached lookup, or
	// the PAT used).
	Auth githubapp.AuthConfig
	// GithubAPIURL is the REST base URL the lookups call.
	GithubAPIURL string
	// BotLogin is the gateway's own bot login, never resolved.
	BotLogin string
	// HTTPClient defaults to http.DefaultClient.
	HTTPClient *http.Client
	// Now defaults to time.Now.
	Now func() time.Time
	// CacheTTL is how long a positive result is cached (0 = DefaultCacheTTL).
	CacheTTL time.Duration
	// NegativeCacheTTL is how long a negative result is cached
	// (0 = DefaultNegativeCacheTTL).
	NegativeCacheTTL time.Duration
}

func (o *APIResolverOptions) defaults() {
	if o.HTTPClient == nil {
		o.HTTPClient = http.DefaultClient
	}
	if o.Now == nil {
		o.Now = time.Now
	}
	if o.CacheTTL <= 0 {
		o.CacheTTL = DefaultCacheTTL
	}
	if o.NegativeCacheTTL <= 0 {
		o.NegativeCacheTTL = DefaultNegativeCacheTTL
	}
}

// getJSON GETs url with the given token, returning the status and, on a
// 2xx, the decoded body.
func getJSON(ctx context.Context, hc *http.Client, url, token string, out any) (int, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return 0, err
	}
	req.Header.Set("Authorization", "Bearer "+token)
	req.Header.Set("Accept", "application/vnd.github+json")
	req.Header.Set("X-GitHub-Api-Version", "2022-11-28")
	res, err := hc.Do(req)
	if err != nil {
		return 0, err
	}
	defer res.Body.Close()
	if res.StatusCode < 200 || res.StatusCode >= 300 {
		return res.StatusCode, nil
	}
	if err := json.NewDecoder(res.Body).Decode(out); err != nil {
		return res.StatusCode, fmt.Errorf("decode response: %w", err)
	}
	return res.StatusCode, nil
}

// TeamMembershipResolver is PROD-GRADE identity mapping: it resolves a login
// by checking active membership in one or more GitHub teams
// (GET /orgs/:org/teams/:team_slug/memberships/:username) rather than a
// static allowlist that needs a commit+redeploy to change. Membership is
// managed entirely on GitHub's side and takes effect on the next uncached
// lookup.
//
// The per-login cache bounds API calls / rate-limit exposure across the many
// webhook events one active issue thread can generate; the shorter negative
// TTL means a person just added to a team isn't stuck waiting.
//
// Fails closed: a bot sender, the gateway's own bot login, an API error, a
// non-"active" membership (e.g. "pending": invited, not yet accepted), or a
// login in no configured team all resolve to nil.
type TeamMembershipResolver struct {
	teamRoles []TeamRoles
	opts      APIResolverOptions
	cache     ttlCache
}

// NewTeamMembershipResolver returns a TeamMembershipResolver checking
// teamRoles in order.
func NewTeamMembershipResolver(teamRoles []TeamRoles, opts APIResolverOptions) *TeamMembershipResolver {
	opts.defaults()
	return &TeamMembershipResolver{teamRoles: teamRoles, opts: opts}
}

// Resolve implements Resolver; the repo context is ignored.
func (r *TeamMembershipResolver) Resolve(ctx context.Context, login string, isBot bool, _ *RepoContext) *Identity {
	if isOwnOrBot(login, isBot, r.opts.BotLogin) || len(r.teamRoles) == 0 {
		return nil
	}
	now := r.opts.Now()
	if id, ok := r.cache.get(login, now); ok {
		return id
	}
	id := r.lookup(ctx, login, now)
	r.cache.put(login, id, now, r.opts.CacheTTL, r.opts.NegativeCacheTTL)
	return id
}

func (r *TeamMembershipResolver) lookup(ctx context.Context, login string, now time.Time) *Identity {
	token, err := githubapp.ResolveToken(ctx, r.opts.HTTPClient, r.opts.Auth, now)
	if err != nil {
		log.Printf("GithubTeamMembershipResolver: failed to resolve GitHub token: %v", err)
		return nil
	}
	var roles []string
	seen := map[string]bool{}
	for _, tr := range r.teamRoles {
		// As TS's split("/", 2): "org/team/extra" checks org/team.
		parts := strings.SplitN(tr.Team, "/", 3)
		if len(parts) < 2 || parts[0] == "" || parts[1] == "" {
			continue
		}
		org, slug := parts[0], parts[1]
		if !r.isActiveMember(ctx, token, org, slug, login) {
			continue
		}
		for _, role := range tr.Roles {
			if !seen[role] {
				seen[role] = true
				roles = append(roles, role)
			}
		}
	}
	if len(roles) == 0 {
		return nil
	}
	return &Identity{Subject: login, Roles: roles}
}

func (r *TeamMembershipResolver) isActiveMember(ctx context.Context, token, org, slug, login string) bool {
	var body struct {
		State string `json:"state"`
	}
	status, err := getJSON(ctx, r.opts.HTTPClient, fmt.Sprintf("%s/orgs/%s/teams/%s/memberships/%s", r.opts.GithubAPIURL, org, slug, login), token, &body)
	if err != nil {
		log.Printf("GithubTeamMembershipResolver: membership check for %s in %s/%s errored: %v", login, org, slug, err)
		return false
	}
	if status == http.StatusNotFound {
		return false
	}
	if status < 200 || status >= 300 {
		log.Printf("GithubTeamMembershipResolver: membership check for %s in %s/%s failed: %d", login, org, slug, status)
		return false
	}
	return body.State == "active"
}

// CollaboratorPermissionResolver is PROD-GRADE identity mapping for setups
// with no GitHub Organization to hang teams off (e.g. a personal-account
// repo, where the org/team API has nothing to query). It resolves a login by
// its collaborator permission on the specific repo the event fired on
// (GET /repos/:owner/:repo/collaborators/:username/permission): adding or
// removing a person is a "manage access" change on that repo, no redeploy.
//
// It needs a RepoContext; without one it fails closed, since there is no
// per-repo permission to check. Same cache/fail-closed discipline as
// TeamMembershipResolver, cached per owner/repo/login: a bot sender, the
// gateway's own bot login, an API error, or a permission level not in the
// configured map all resolve to nil.
type CollaboratorPermissionResolver struct {
	permissionRoles map[string][]string
	opts            APIResolverOptions
	cache           ttlCache
}

// NewCollaboratorPermissionResolver returns a CollaboratorPermissionResolver
// granting permissionRoles[level] to a collaborator with that level.
func NewCollaboratorPermissionResolver(permissionRoles map[string][]string, opts APIResolverOptions) *CollaboratorPermissionResolver {
	opts.defaults()
	return &CollaboratorPermissionResolver{permissionRoles: permissionRoles, opts: opts}
}

// Resolve implements Resolver.
func (r *CollaboratorPermissionResolver) Resolve(ctx context.Context, login string, isBot bool, repo *RepoContext) *Identity {
	if isOwnOrBot(login, isBot, r.opts.BotLogin) || repo == nil || len(r.permissionRoles) == 0 {
		return nil
	}
	key := repo.Owner + "/" + repo.Repo + "#" + login
	now := r.opts.Now()
	if id, ok := r.cache.get(key, now); ok {
		return id
	}
	id := r.lookup(ctx, login, *repo, now)
	r.cache.put(key, id, now, r.opts.CacheTTL, r.opts.NegativeCacheTTL)
	return id
}

func (r *CollaboratorPermissionResolver) lookup(ctx context.Context, login string, repo RepoContext, now time.Time) *Identity {
	token, err := githubapp.ResolveToken(ctx, r.opts.HTTPClient, r.opts.Auth, now)
	if err != nil {
		log.Printf("GithubCollaboratorPermissionResolver: failed to resolve GitHub token: %v", err)
		return nil
	}
	var body struct {
		Permission string `json:"permission"`
	}
	status, err := getJSON(ctx, r.opts.HTTPClient, fmt.Sprintf("%s/repos/%s/%s/collaborators/%s/permission", r.opts.GithubAPIURL, repo.Owner, repo.Repo, login), token, &body)
	if err != nil {
		log.Printf("GithubCollaboratorPermissionResolver: permission check for %s on %s/%s errored: %v", login, repo.Owner, repo.Repo, err)
		return nil
	}
	if status == http.StatusNotFound {
		return nil
	}
	if status < 200 || status >= 300 {
		log.Printf("GithubCollaboratorPermissionResolver: permission check for %s on %s/%s failed: %d", login, repo.Owner, repo.Repo, status)
		return nil
	}
	roles := r.permissionRoles[body.Permission]
	if body.Permission == "" || len(roles) == 0 {
		return nil
	}
	return &Identity{Subject: login, Roles: append([]string(nil), roles...)}
}

// CompositeResolver tries each primary resolver in order (e.g.
// TeamMembershipResolver for org-based deployments,
// CollaboratorPermissionResolver for personal-account repos: real,
// no-redeploy verification either way) and returns the first identity
// granted. It falls back to the static allowlist only when none of them
// grants anything (a service account that shouldn't be a team member or
// collaborator, or a person mid-migration). Naming a login in the static map
// is never a way to bypass the primaries; it only fires when every primary
// found nothing.
type CompositeResolver struct {
	primaries []Resolver
	fallback  *StaticResolver
}

// NewCompositeResolver returns a CompositeResolver. nil primaries (an
// unconfigured resolver) are skipped.
func NewCompositeResolver(primaries []Resolver, fallback *StaticResolver) *CompositeResolver {
	return &CompositeResolver{primaries: primaries, fallback: fallback}
}

// Resolve implements Resolver.
func (r *CompositeResolver) Resolve(ctx context.Context, login string, isBot bool, repo *RepoContext) *Identity {
	for _, p := range r.primaries {
		if isNilResolver(p) {
			continue
		}
		if id := p.Resolve(ctx, login, isBot, repo); id != nil {
			return id
		}
	}
	if r.fallback == nil {
		return nil
	}
	return r.fallback.Resolve(ctx, login, isBot, repo)
}

// isNilResolver catches both a nil interface and a typed nil pointer (e.g. a
// *TeamMembershipResolver left nil because no teams are configured).
func isNilResolver(r Resolver) bool {
	switch v := r.(type) {
	case nil:
		return true
	case *TeamMembershipResolver:
		return v == nil
	case *CollaboratorPermissionResolver:
		return v == nil
	case *StaticResolver:
		return v == nil
	case *CompositeResolver:
		return v == nil
	}
	return false
}
