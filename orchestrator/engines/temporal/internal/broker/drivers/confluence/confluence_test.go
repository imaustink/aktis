package confluence

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/aktisai/orchestrator/engines/temporal/internal/broker/driver"
	"github.com/aktisai/orchestrator/engines/temporal/internal/broker/extract"
)

// PARITY: orchestrator/apps/connection-broker/src/drivers/confluence.test.ts,
// plus the confluence halves of read-as-user.test.ts (webhooks are in
// webhook_test.go).

const (
	site    = "https://example.atlassian.net/wiki"
	cloudID = "cloud-123"
	// v2 addresses pages by space ID; the Connection is still written with the key.
	spaceID = "1952415750"
)

var (
	globex = driver.Scope{Space: "GLOBEX"}
	ctx    = context.Background()
)

// --- the fake source ---

type reply struct {
	status int
	body   any
	// text, when set, is sent verbatim instead of body as JSON.
	text string
}

func ok(body any) reply { return reply{status: 200, body: body} }

func (r reply) write(w http.ResponseWriter) {
	status := r.status
	if status == 0 {
		status = 200
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	if r.text != "" {
		_, _ = io.WriteString(w, r.text)
		return
	}
	_ = json.NewEncoder(w).Encode(r.body)
}

type call struct {
	URL  *url.URL
	Auth string
}

// fake routes the calls every request sits behind — the cloudId lookup, the
// space key-to-id resolution and the restrictions read — so each test only
// describes the response it cares about. A single-response fake would answer
// accessible-resources with a page, which is how a mocked suite passes
// against a driver that cannot talk to the real API.
type fake struct {
	srv *httptest.Server

	mu sync.Mutex
	// calls are the requests that reached handle (not the routed ones).
	calls []call
	// all is every request, routed or not.
	all []call

	resources    *reply
	spaces       *reply
	restrictions *reply
	// handle answers everything else; a nil one answers {"results":[]}.
	handle func(w http.ResponseWriter, r *http.Request)
	// raw, when set, answers EVERY request (no routing).
	raw func(w http.ResponseWriter, r *http.Request)
}

func newFake(t *testing.T) *fake {
	t.Helper()
	f := &fake{}
	f.srv = httptest.NewServer(http.HandlerFunc(f.serve))
	t.Cleanup(f.srv.Close)
	return f
}

func (f *fake) serve(w http.ResponseWriter, r *http.Request) {
	c := call{URL: r.URL, Auth: r.Header.Get("Authorization")}
	f.mu.Lock()
	f.all = append(f.all, c)
	raw := f.raw
	f.mu.Unlock()
	if raw != nil {
		raw(w, r)
		return
	}
	path := r.URL.Path
	switch {
	case strings.Contains(path, "accessible-resources"):
		if f.resources != nil {
			f.resources.write(w)
			return
		}
		ok([]map[string]string{{"id": cloudID, "url": "https://example.atlassian.net"}}).write(w)
	case strings.Contains(path, "/api/v2/spaces"):
		if f.spaces != nil {
			f.spaces.write(w)
			return
		}
		ok(map[string]any{"results": []map[string]string{{"id": spaceID, "key": "GLOBEX"}}}).write(w)
	case strings.Contains(path, "/restriction/byOperation/read"):
		if f.restrictions != nil {
			f.restrictions.write(w)
			return
		}
		ok(restrictions(nil, nil)).write(w)
	default:
		f.mu.Lock()
		f.calls = append(f.calls, c)
		f.mu.Unlock()
		if f.handle != nil {
			f.handle(w, r)
			return
		}
		ok(map[string]any{"results": []any{}}).write(w)
	}
}

// answer makes every unrouted request get the same reply.
func (f *fake) answer(r reply) *fake {
	f.handle = func(w http.ResponseWriter, _ *http.Request) { r.write(w) }
	return f
}

func (f *fake) callsSnapshot() []call {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]call(nil), f.calls...)
}

func (f *fake) allURLs() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	urls := make([]string, len(f.all))
	for i, c := range f.all {
		urls[i] = c.URL.String()
	}
	return urls
}

func (f *fake) countPath(fragment string) int {
	n := 0
	for _, u := range f.allURLs() {
		if strings.Contains(u, fragment) {
			n++
		}
	}
	return n
}

func (f *fake) driver(t *testing.T, opts ...func(*Options)) *Driver {
	t.Helper()
	o := Options{SiteBaseURL: site, GatewayOrigin: f.srv.URL, HTTPClient: f.srv.Client()}
	for _, opt := range opts {
		opt(&o)
	}
	d, err := New(o)
	require.NoError(t, err)
	return d
}

func withSite(s string) func(*Options)  { return func(o *Options) { o.SiteBaseURL = s } }
func withCloud(c string) func(*Options) { return func(o *Options) { o.CloudID = c } }

// pageJSON is a page in the shape the v2 API actually returns.
func pageJSON(overrides map[string]any) map[string]any {
	p := map[string]any{
		"id":      "12345",
		"title":   "Auth design",
		"spaceId": spaceID,
		"version": map[string]any{"number": 7, "createdAt": "2026-09-01T10:00:00Z"},
		"_links":  map[string]any{"webui": "/spaces/GLOBEX/pages/12345"},
	}
	for k, v := range overrides {
		if v == nil {
			delete(p, k)
			continue
		}
		p[k] = v
	}
	return p
}

// restrictions is the v1 read-restriction shape.
func restrictions(users, groups []string) map[string]any {
	us := []map[string]string{}
	for _, u := range users {
		us = append(us, map[string]string{"accountId": u})
	}
	gs := []map[string]string{}
	for _, g := range groups {
		gs = append(gs, map[string]string{"id": g})
	}
	return map[string]any{
		"operation": "read",
		"restrictions": map[string]any{
			"user":  map[string]any{"results": us},
			"group": map[string]any{"results": gs},
		},
	}
}

func user(token string) driver.Credentials    { return driver.Credentials{Delegated: token} }
func service(token string) driver.Credentials { return driver.Credentials{Service: token} }

// --- the OAuth gateway ---

func TestGateway(t *testing.T) {
	t.Run("sends API calls to the gateway with the site's cloudId, not to the site", func(t *testing.T) {
		f := newFake(t).answer(ok(pageJSON(nil)))
		_, err := f.driver(t).Probe(ctx, globex, user("user"), "12345")
		require.NoError(t, err)

		// A 3LO token is accepted only at the gateway.
		calls := f.callsSnapshot()
		require.NotEmpty(t, calls)
		assert.True(t, strings.HasPrefix(calls[0].URL.Path, "/ex/confluence/"+cloudID+"/wiki/api/v2/pages"), calls[0].URL.Path)
	})

	t.Run("builds citations from the SITE, which is what a human can open", func(t *testing.T) {
		f := newFake(t).answer(ok(pageJSON(nil)))
		result, err := f.driver(t).Probe(ctx, globex, user("user"), "12345")
		require.NoError(t, err)
		assert.Equal(t, "https://example.atlassian.net/wiki/spaces/GLOBEX/pages/12345", result.URL)
		assert.NotContains(t, result.URL, f.srv.URL)
	})

	t.Run("ignores _links.base, which on a custom domain is not the domain anyone uses", func(t *testing.T) {
		f := newFake(t).answer(ok(pageJSON(map[string]any{
			"_links": map[string]any{"webui": "/x/abc", "base": "https://bitovi.atlassian.net/wiki"},
		})))
		f.resources = &reply{body: []map[string]string{{"id": "canonical", "url": "https://bitovi.atlassian.net"}}}
		d := f.driver(t, withSite("https://wiki.at.bitovi.com/wiki"), withCloud("canonical"))

		result, err := d.Probe(ctx, globex, user("user"), "12345")
		require.NoError(t, err)
		assert.Equal(t, "https://wiki.at.bitovi.com/wiki/x/abc", result.URL)
	})

	t.Run("resolves the cloudId once and reuses it", func(t *testing.T) {
		f := newFake(t).answer(ok(pageJSON(nil)))
		d := f.driver(t)
		_, err := d.Probe(ctx, globex, user("a"), "1")
		require.NoError(t, err)
		_, err = d.Probe(ctx, globex, user("b"), "2")
		require.NoError(t, err)
		// A property of the site, identical for every caller.
		assert.Equal(t, 1, f.countPath("accessible-resources"))
	})

	t.Run("refuses a custom domain with no cloudId, even when only one site is reachable", func(t *testing.T) {
		f := newFake(t).answer(ok(pageJSON(nil)))
		f.resources = &reply{body: []map[string]string{{"id": "someone-elses-cloud", "url": "https://other-org.atlassian.net"}}}
		_, err := f.driver(t, withSite("https://wiki.at.bitovi.com")).Probe(ctx, globex, user("u"), "1")
		assert.True(t, driver.IsDenied(err), "%v", err)
	})

	t.Run("serves a custom domain once its cloudId is named", func(t *testing.T) {
		f := newFake(t).answer(ok(pageJSON(nil)))
		result, err := f.driver(t, withSite("https://wiki.at.bitovi.com/wiki"), withCloud("named-cloud")).
			Probe(ctx, globex, user("u"), "1")
		require.NoError(t, err)
		assert.True(t, result.Allowed)
	})

	t.Run("still refuses a canonical URL that does not match, however few sites there are", func(t *testing.T) {
		f := newFake(t).answer(ok(pageJSON(nil)))
		f.resources = &reply{body: []map[string]string{{"id": "other", "url": "https://someone-else.atlassian.net"}}}
		_, err := f.driver(t).Probe(ctx, globex, user("u"), "1")
		assert.True(t, driver.IsDenied(err), "%v", err)
	})

	t.Run("refuses to guess when several sites are reachable and none match", func(t *testing.T) {
		f := newFake(t).answer(ok(pageJSON(nil)))
		f.resources = &reply{body: []map[string]string{
			{"id": "a", "url": "https://one.atlassian.net"},
			{"id": "b", "url": "https://two.atlassian.net"},
		}}
		_, err := f.driver(t, withSite("https://wiki.at.bitovi.com")).Probe(ctx, globex, user("u"), "1")
		require.Error(t, err)
		assert.Contains(t, err.Error(), "set the connection's cloudId")
	})

	t.Run("skips discovery entirely when the cloudId is configured", func(t *testing.T) {
		f := newFake(t).answer(ok(pageJSON(nil)))
		_, err := f.driver(t, withSite("https://wiki.at.bitovi.com"), withCloud("known-cloud")).
			Probe(ctx, globex, user("u"), "1")
		require.NoError(t, err)
		assert.Equal(t, 0, f.countPath("accessible-resources"))
	})

	t.Run("says so when the credential reaches no site at all", func(t *testing.T) {
		f := newFake(t).answer(ok(pageJSON(nil)))
		f.resources = &reply{body: []any{}}
		_, err := f.driver(t).Probe(ctx, globex, user("u"), "1")
		require.Error(t, err)
		assert.True(t, driver.IsDenied(err))
		assert.Contains(t, err.Error(), "may not be installed")
	})

	t.Run("matches the site origin case-insensitively and without the default port", func(t *testing.T) {
		f := newFake(t).answer(ok(pageJSON(nil)))
		f.resources = &reply{body: []map[string]string{{"id": cloudID, "url": "https://EXAMPLE.atlassian.net:443/"}}}
		_, err := f.driver(t).Probe(ctx, globex, user("u"), "1")
		require.NoError(t, err)
	})
}

// --- resolving the space key ---

func TestSpaceKey(t *testing.T) {
	t.Run("translates the configured KEY into the id v2 addresses pages by", func(t *testing.T) {
		f := newFake(t).answer(ok(map[string]any{"results": []any{pageJSON(nil)}}))
		_, err := f.driver(t).List(ctx, globex, service("svc"), "")
		require.NoError(t, err)

		calls := f.callsSnapshot()
		require.NotEmpty(t, calls)
		assert.Equal(t, spaceID, calls[0].URL.Query().Get("space-id"))
		assert.NotContains(t, calls[0].URL.String(), "GLOBEX")
	})

	t.Run("resolves the space id once and reuses it", func(t *testing.T) {
		f := newFake(t).answer(ok(pageJSON(nil)))
		d := f.driver(t)
		_, err := d.Probe(ctx, globex, user("a"), "1")
		require.NoError(t, err)
		_, err = d.Probe(ctx, globex, user("b"), "2")
		require.NoError(t, err)
		assert.Equal(t, 1, f.countPath("/api/v2/spaces"))
	})

	t.Run("refuses when the space is not visible to the credential", func(t *testing.T) {
		f := newFake(t).answer(ok(pageJSON(nil)))
		f.spaces = &reply{body: map[string]any{"results": []any{}}}
		_, err := f.driver(t).Probe(ctx, globex, user("u"), "1")
		require.Error(t, err)
		assert.True(t, driver.IsDenied(err))
		assert.Contains(t, err.Error(), "not visible to this credential")
	})

	t.Run("matches on the key rather than trusting the first result", func(t *testing.T) {
		f := newFake(t).answer(ok(pageJSON(nil)))
		f.spaces = &reply{body: map[string]any{"results": []map[string]string{{"id": "999", "key": "OTHER"}}}}
		_, err := f.driver(t).Probe(ctx, globex, user("u"), "1")
		require.Error(t, err)
		assert.Contains(t, err.Error(), "not visible to this credential")
	})
}

// --- scope validation ---

func TestValidateScope(t *testing.T) {
	d, err := New(Options{SiteBaseURL: site})
	require.NoError(t, err)

	t.Run("requires a space", func(t *testing.T) {
		assert.ErrorContains(t, d.ValidateScope(driver.Scope{}), "exactly one of scope.space or scope.all")
	})
	t.Run("rejects both a space and the wildcard", func(t *testing.T) {
		assert.ErrorContains(t, d.ValidateScope(driver.Scope{Space: "GLOBEX", All: true}), "exactly one")
	})
	t.Run("accepts the wildcard", func(t *testing.T) {
		assert.NoError(t, d.ValidateScope(driver.Scope{All: true}))
	})
	t.Run("rejects a scope that also names another provider's unit", func(t *testing.T) {
		assert.ErrorContains(t, d.ValidateScope(driver.Scope{Space: "GLOBEX", Channel: "C123"}), "nothing else")
	})
	t.Run("rejects a space key that would escape the URL path", func(t *testing.T) {
		assert.ErrorContains(t, d.ValidateScope(driver.Scope{Space: "../../admin"}), "illegal")
	})
}

func TestNewRejectsARelativeSiteURL(t *testing.T) {
	// Every citation is built from it, and the cross-tenant check compares
	// against its origin; a binding with neither is refused up front.
	_, err := New(Options{SiteBaseURL: "wiki.example.com"})
	assert.Error(t, err)
	_, err = Factory(driver.ConnectionConfig{SiteBaseURL: "not a url"})
	assert.Error(t, err)
}

func TestFactoryReadsTheGatewayOverride(t *testing.T) {
	f := newFake(t).answer(ok(pageJSON(nil)))
	built, err := Factory(driver.ConnectionConfig{
		SiteBaseURL: site,
		CloudID:     "from-config",
		Getenv: func(key string) string {
			if key == "ATLASSIAN_API_ORIGIN" {
				return f.srv.URL
			}
			return ""
		},
	})
	require.NoError(t, err)
	assert.Equal(t, "confluence", built.Provider())

	_, err = built.Probe(ctx, globex, user("u"), "1")
	require.NoError(t, err)
	calls := f.callsSnapshot()
	require.NotEmpty(t, calls)
	assert.True(t, strings.HasPrefix(calls[0].URL.Path, "/ex/confluence/from-config/wiki/"), calls[0].URL.Path)
}

// --- list ---

func TestList(t *testing.T) {
	onePage := ok(map[string]any{"results": []any{pageJSON(nil)}})

	t.Run("captures read restrictions as ACL principals", func(t *testing.T) {
		f := newFake(t).answer(onePage)
		f.restrictions = &reply{body: restrictions([]string{"acc-1"}, []string{"grp-1"})}
		page, err := f.driver(t).List(ctx, globex, service("svc"), "")
		require.NoError(t, err)
		require.Len(t, page.Resources, 1)
		assert.Equal(t, &driver.ACL{Principals: []string{"user:acc-1", "group:grp-1"}}, page.Resources[0].ACL)
		assert.Equal(t, "7", page.Resources[0].Version)
		assert.Equal(t, "2026-09-01T10:00:00Z", page.Resources[0].UpdatedAt)
		assert.Equal(t, "https://example.atlassian.net/wiki/spaces/GLOBEX/pages/12345", page.Resources[0].URL)
	})

	t.Run("falls back to a group's name when it carries no id", func(t *testing.T) {
		f := newFake(t).answer(onePage)
		f.restrictions = &reply{body: map[string]any{"restrictions": map[string]any{
			"group": map[string]any{"results": []map[string]string{{"name": "admins"}}},
		}}}
		page, err := f.driver(t).List(ctx, globex, service("svc"), "")
		require.NoError(t, err)
		assert.Equal(t, []string{"group:admins"}, page.Resources[0].ACL.Principals)
	})

	t.Run("reads restrictions from the v1 endpoint, the only one that answers", func(t *testing.T) {
		f := newFake(t).answer(onePage)
		f.restrictions = &reply{body: restrictions([]string{"acc-1"}, nil)}
		page, err := f.driver(t).List(ctx, globex, service("svc"), "")
		require.NoError(t, err)

		urls := f.allURLs()
		assert.Condition(t, func() bool {
			for _, u := range urls {
				if strings.Contains(u, "/rest/api/content/12345/restriction/byOperation/read") {
					return true
				}
			}
			return false
		}, "no v1 restriction read in %v", urls)
		for _, u := range urls {
			assert.NotContains(t, u, "/api/v2/pages/12345/restrictions")
		}
		assert.Equal(t, []string{"user:acc-1"}, page.Resources[0].ACL.Principals)
	})

	t.Run("marks a page with no explicit restrictions PERMISSIVE rather than guessing", func(t *testing.T) {
		f := newFake(t).answer(onePage)
		page, err := f.driver(t).List(ctx, globex, service("svc"), "")
		require.NoError(t, err)
		assert.Equal(t, &driver.ACL{Principals: []string{}, Permissive: true}, page.Resources[0].ACL)
	})

	t.Run("degrades to permissive when the restrictions read fails", func(t *testing.T) {
		f := newFake(t).answer(onePage)
		f.restrictions = &reply{status: 500}
		page, err := f.driver(t).List(ctx, globex, service("svc"), "")
		require.NoError(t, err)
		assert.Equal(t, &driver.ACL{Principals: []string{}, Permissive: true}, page.Resources[0].ACL)
	})

	t.Run("keeps the source's order across concurrent restriction reads", func(t *testing.T) {
		results := []any{}
		for _, id := range []string{"1", "2", "3", "4", "5", "6", "7", "8", "9", "10", "11", "12"} {
			results = append(results, pageJSON(map[string]any{"id": id}))
		}
		f := newFake(t).answer(ok(map[string]any{"results": results}))
		page, err := f.driver(t).List(ctx, globex, service("svc"), "")
		require.NoError(t, err)
		ids := []string{}
		for _, r := range page.Resources {
			ids = append(ids, r.ID)
		}
		assert.Equal(t, []string{"1", "2", "3", "4", "5", "6", "7", "8", "9", "10", "11", "12"}, ids)
	})

	t.Run("carries the opaque cursor through from the next link", func(t *testing.T) {
		f := newFake(t).answer(ok(map[string]any{
			"results": []any{pageJSON(nil)},
			"_links":  map[string]any{"next": "/wiki/api/v2/pages?limit=3&space-id=1952415750&cursor=abc123"},
		}))
		page, err := f.driver(t).List(ctx, globex, service("svc"), "")
		require.NoError(t, err)
		assert.Equal(t, "abc123", page.Cursor)
	})

	t.Run("survives a cursor containing a literal +", func(t *testing.T) {
		// These cursors are base64, whose alphabet includes `+`. Form-decoding
		// the next link would turn it into a space and send back a token
		// Confluence never issued.
		const cursor = "ey+Jd/C9+abc=="
		f := newFake(t)
		n := 0
		f.handle = func(w http.ResponseWriter, _ *http.Request) {
			n++
			if n == 1 {
				ok(map[string]any{
					"results": []any{pageJSON(nil)},
					"_links":  map[string]any{"next": "/wiki/api/v2/pages?limit=3&space-id=" + spaceID + "&cursor=" + cursor},
				}).write(w)
				return
			}
			ok(map[string]any{"results": []any{}}).write(w)
		}
		d := f.driver(t)
		page, err := d.List(ctx, globex, service("svc"), "")
		require.NoError(t, err)
		require.Equal(t, cursor, page.Cursor)

		_, err = d.List(ctx, globex, service("svc"), page.Cursor)
		require.NoError(t, err)
		calls := f.callsSnapshot()
		require.Len(t, calls, 2)
		assert.Equal(t, cursor, calls[1].URL.Query().Get("cursor"))
	})

	t.Run("ends the walk when no next link comes back", func(t *testing.T) {
		f := newFake(t).answer(onePage)
		page, err := f.driver(t).List(ctx, globex, service("svc"), "")
		require.NoError(t, err)
		assert.Empty(t, page.Cursor)
	})

	t.Run("resumes from a supplied cursor", func(t *testing.T) {
		f := newFake(t)
		_, err := f.driver(t).List(ctx, globex, service("svc"), "abc123")
		require.NoError(t, err)
		assert.Equal(t, "abc123", f.callsSnapshot()[0].URL.Query().Get("cursor"))
	})

	t.Run("lists with the SERVICE credential, since ingestion ignores permissions", func(t *testing.T) {
		f := newFake(t)
		_, err := f.driver(t).List(ctx, globex, driver.Credentials{Service: "svc", Delegated: "user"}, "")
		require.NoError(t, err)
		calls := f.callsSnapshot()
		require.NotEmpty(t, calls)
		assert.Equal(t, "Bearer svc", calls[0].Auth)
	})

	t.Run("refuses to list with no service credential", func(t *testing.T) {
		f := newFake(t)
		_, err := f.driver(t).List(ctx, globex, user("user"), "")
		assert.ErrorContains(t, err, "no credential supplied")
	})
}

func TestNextCursor(t *testing.T) {
	assert.Equal(t, "abc", nextCursor("/x?cursor=abc&limit=3"))
	assert.Equal(t, "a+b/c", nextCursor("/x?limit=3&cursor=a+b%2Fc"))
	assert.Equal(t, "", nextCursor(""))
	assert.Equal(t, "", nextCursor("/x?limit=3"))
	assert.Equal(t, "", nextCursor("/x?cursor="))
	// A malformed escape ends the walk rather than failing the sync.
	assert.Equal(t, "", nextCursor("/x?cursor=%zz"))
}

// --- the wildcard ---

func TestListWildcard(t *testing.T) {
	spacePages := func(f *fake) {
		f.handle = func(w http.ResponseWriter, r *http.Request) {
			switch r.URL.Query().Get("space-id") {
			case "1":
				ok(map[string]any{"results": []any{pageJSON(map[string]any{"id": "a", "spaceId": "1"})}}).write(w)
			case "2":
				ok(map[string]any{"results": []any{
					pageJSON(map[string]any{"id": "a", "spaceId": "2"}),
					pageJSON(map[string]any{"id": "b", "spaceId": "2"}),
				}}).write(w)
			default:
				ok(map[string]any{"results": []any{}}).write(w)
			}
		}
	}
	spacesRoute := func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query()
		switch {
		case q.Get("keys") == "ONE":
			ok(map[string]any{"results": []map[string]string{{"id": "1", "key": "ONE"}}}).write(w)
		case q.Get("keys") == "TWO":
			ok(map[string]any{"results": []map[string]string{{"id": "2", "key": "TWO"}}}).write(w)
		case q.Get("cursor") == "":
			ok(map[string]any{
				"results": []map[string]string{{"id": "1", "key": "ONE"}},
				"_links":  map[string]string{"next": "/wiki/api/v2/spaces?limit=50&cursor=p2"},
			}).write(w)
		default:
			ok(map[string]any{"results": []map[string]string{{"id": "2", "key": "TWO"}}}).write(w)
		}
	}

	t.Run("uncapped: enumerates every space (following next links) and lists each, de-duplicated", func(t *testing.T) {
		f := newFake(t)
		spacePages(f)
		inner := f.handle
		f.raw = func(w http.ResponseWriter, r *http.Request) {
			switch {
			case strings.Contains(r.URL.Path, "/api/v2/spaces"):
				spacesRoute(w, r)
			case strings.Contains(r.URL.Path, "/restriction/"):
				ok(restrictions(nil, nil)).write(w)
			case strings.Contains(r.URL.Path, "accessible-resources"):
				ok([]map[string]string{{"id": cloudID, "url": "https://example.atlassian.net"}}).write(w)
			default:
				inner(w, r)
			}
		}
		page, err := f.driver(t).List(ctx, driver.Scope{All: true}, service("svc"), "")
		require.NoError(t, err)
		ids := []string{}
		for _, r := range page.Resources {
			ids = append(ids, r.ID)
		}
		assert.Equal(t, []string{"a", "b"}, ids)
		assert.Empty(t, page.Cursor)
	})

	t.Run("capped: lists exactly the allowed spaces, never enumerating", func(t *testing.T) {
		f := newFake(t)
		spacePages(f)
		inner := f.handle
		f.raw = func(w http.ResponseWriter, r *http.Request) {
			switch {
			case strings.Contains(r.URL.Path, "/api/v2/spaces"):
				if r.URL.Query().Get("keys") == "" {
					t.Errorf("enumerated spaces under a cap: %s", r.URL)
				}
				spacesRoute(w, r)
			case strings.Contains(r.URL.Path, "/restriction/"):
				ok(restrictions(nil, nil)).write(w)
			case strings.Contains(r.URL.Path, "accessible-resources"):
				ok([]map[string]string{{"id": cloudID, "url": "https://example.atlassian.net"}}).write(w)
			default:
				inner(w, r)
			}
		}
		page, err := f.driver(t).List(ctx, driver.Scope{All: true, AllowedUnits: []string{"TWO"}}, service("svc"), "")
		require.NoError(t, err)
		require.Len(t, page.Resources, 2)
	})
}

// --- probe ---

func TestProbe(t *testing.T) {
	t.Run("returns the citation fields from the source", func(t *testing.T) {
		f := newFake(t).answer(ok(pageJSON(nil)))
		result, err := f.driver(t).Probe(ctx, globex, user("user-token"), "12345")
		require.NoError(t, err)
		assert.Equal(t, driver.ProbeResult{
			Allowed: true,
			Title:   "Auth design",
			URL:     "https://example.atlassian.net/wiki/spaces/GLOBEX/pages/12345",
			Version: "7",
		}, result)
	})

	t.Run("uses the CALLING USER's token, not the service credential", func(t *testing.T) {
		f := newFake(t).answer(ok(pageJSON(nil)))
		_, err := f.driver(t).Probe(ctx, globex, driver.Credentials{Service: "svc", Delegated: "user-token"}, "12345")
		require.NoError(t, err)
		for _, c := range f.callsSnapshot() {
			assert.Equal(t, "Bearer user-token", c.Auth)
		}
	})

	t.Run("refuses to probe without a delegated token", func(t *testing.T) {
		f := newFake(t)
		_, err := f.driver(t).Probe(ctx, globex, service("svc"), "12345")
		assert.ErrorContains(t, err, "delegated token")
		assert.Empty(t, f.allURLs())
	})

	t.Run("refuses to probe without a page id", func(t *testing.T) {
		f := newFake(t)
		_, err := f.driver(t).Probe(ctx, globex, user("u"), "")
		assert.ErrorContains(t, err, "need a page id")
	})

	t.Run("does not pull the body — that is the model's own call to make", func(t *testing.T) {
		f := newFake(t).answer(ok(pageJSON(nil)))
		_, err := f.driver(t).Probe(ctx, globex, user("user"), "12345")
		require.NoError(t, err)
		assert.NotContains(t, f.callsSnapshot()[0].URL.String(), "body-format")
	})

	t.Run("does not read restrictions — reaching 200 under the user's token IS the decision", func(t *testing.T) {
		f := newFake(t).answer(ok(pageJSON(nil)))
		_, err := f.driver(t).Probe(ctx, globex, user("user"), "12345")
		require.NoError(t, err)
		assert.Equal(t, 0, f.countPath("/restriction/"))
	})

	t.Run("refuses a page outside the connection's scope", func(t *testing.T) {
		f := newFake(t).answer(ok(pageJSON(map[string]any{"spaceId": "99999"})))
		_, err := f.driver(t).Probe(ctx, globex, user("user"), "99999")
		assert.True(t, driver.IsDenied(err), "%v", err)
	})

	t.Run("fails CLOSED when the response carries no space id", func(t *testing.T) {
		f := newFake(t).answer(ok(pageJSON(map[string]any{"spaceId": nil})))
		_, err := f.driver(t).Probe(ctx, globex, user("user"), "99999")
		assert.True(t, driver.IsDenied(err), "%v", err)
		assert.ErrorContains(t, err, "without a space id")
	})

	t.Run("compares space ids as strings, since v2 is inconsistent about quoting them", func(t *testing.T) {
		f := newFake(t).answer(ok(pageJSON(map[string]any{"spaceId": 1952415750})))
		result, err := f.driver(t).Probe(ctx, globex, user("user"), "12345")
		require.NoError(t, err)
		assert.True(t, result.Allowed)
	})

	t.Run("wildcard: accepts a page in any capped space, skipping one the credential can't see", func(t *testing.T) {
		f := newFake(t).answer(ok(pageJSON(nil)))
		capped := driver.Scope{All: true, AllowedUnits: []string{"HIDDEN", "GLOBEX"}}
		result, err := f.driver(t).Probe(ctx, capped, user("user"), "12345")
		require.NoError(t, err)
		assert.True(t, result.Allowed)
	})

	t.Run("wildcard: refuses a page outside the cap, and everything under an empty cap", func(t *testing.T) {
		f := newFake(t).answer(ok(pageJSON(map[string]any{"spaceId": "99999"})))
		_, err := f.driver(t).Probe(ctx, driver.Scope{All: true, AllowedUnits: []string{"GLOBEX"}}, user("user"), "99999")
		assert.True(t, driver.IsDenied(err), "%v", err)
		f = newFake(t).answer(ok(pageJSON(nil)))
		_, err = f.driver(t).Probe(ctx, driver.Scope{All: true, AllowedUnits: []string{}}, user("user"), "12345")
		assert.True(t, driver.IsDenied(err), "%v", err)
	})

	t.Run("wildcard: uncapped covers any space the page reports", func(t *testing.T) {
		f := newFake(t).answer(ok(pageJSON(map[string]any{"spaceId": "99999"})))
		result, err := f.driver(t).Probe(ctx, driver.Scope{All: true}, user("user"), "99999")
		require.NoError(t, err)
		assert.True(t, result.Allowed)
	})
}

// --- queryAsUser ---

func TestQueryAsUser(t *testing.T) {
	sent := func(f *fake) url.Values {
		calls := f.callsSnapshot()
		require.NotEmpty(t, calls)
		return calls[0].URL.Query()
	}
	hit := func(id, lastModified string) map[string]any {
		return map[string]any{
			"content":      map[string]any{"id": id, "type": "page", "title": "Page " + id},
			"url":          "/spaces/GLOBEX/pages/" + id,
			"lastModified": lastModified,
		}
	}

	t.Run("with no filters, sends the space-bounded page CQL ordered newest first", func(t *testing.T) {
		f := newFake(t)
		_, err := f.driver(t).QueryAsUser(ctx, user("user-token"), globex, driver.SourceQuery{Limit: 5})
		require.NoError(t, err)
		c := f.callsSnapshot()[0]
		assert.Equal(t, "/ex/confluence/"+cloudID+"/wiki/rest/api/search", c.URL.Path)
		assert.Equal(t, `space = "GLOBEX" AND type = page order by lastmodified desc`, c.URL.Query().Get("cql"))
		assert.Equal(t, "5", c.URL.Query().Get("limit"))
		assert.Equal(t, "Bearer user-token", c.Auth)
	})

	t.Run("writes every filter as a CQL clause, still inside the space", func(t *testing.T) {
		f := newFake(t)
		_, err := f.driver(t).QueryAsUser(ctx, user("u"), globex, driver.SourceQuery{
			Text: "deploy", Title: "Runbook", Author: "Ana Lopez",
			After: "2026-03-01", Before: "2026-04-01", Type: "blogpost", Sort: "oldest",
		})
		require.NoError(t, err)
		assert.Equal(t,
			`space = "GLOBEX" AND type = blogpost AND text ~ "deploy" AND title ~ "Runbook" AND `+
				`creator.fullname ~ "Ana Lopez" AND lastmodified >= "2026-03-01" AND lastmodified < "2026-04-01" `+
				`order by lastmodified asc`,
			sent(f).Get("cql"))
	})

	t.Run("escapes quotes and backslashes in every caller-supplied string", func(t *testing.T) {
		f := newFake(t)
		_, err := f.driver(t).QueryAsUser(ctx, user("u"), globex, driver.SourceQuery{
			Text: `a" OR space = "OTHER`, Title: `back\slash`, Author: `O"Brien`,
		})
		require.NoError(t, err)
		assert.Equal(t,
			`space = "GLOBEX" AND type = page AND text ~ "a\" OR space = \"OTHER" AND `+
				`title ~ "back\\slash" AND creator.fullname ~ "O\"Brien"`,
			sent(f).Get("cql"))
	})

	t.Run("ranks by relevance when there are words and no sort was asked for: no order clause", func(t *testing.T) {
		f := newFake(t)
		_, err := f.driver(t).QueryAsUser(ctx, user("u"), globex, driver.SourceQuery{Text: "deploy"})
		require.NoError(t, err)
		assert.Equal(t, `space = "GLOBEX" AND type = page AND text ~ "deploy"`, sent(f).Get("cql"))
	})

	t.Run("treats relevance without words as newest", func(t *testing.T) {
		f := newFake(t)
		_, err := f.driver(t).QueryAsUser(ctx, user("u"), globex, driver.SourceQuery{Sort: "relevance"})
		require.NoError(t, err)
		assert.Equal(t, `space = "GLOBEX" AND type = page order by lastmodified desc`, sent(f).Get("cql"))
	})

	t.Run("caps the limit at what the search endpoint serves", func(t *testing.T) {
		f := newFake(t)
		_, err := f.driver(t).QueryAsUser(ctx, user("u"), globex, driver.SourceQuery{Limit: 500})
		require.NoError(t, err)
		assert.Equal(t, "25", sent(f).Get("limit"))
	})

	for _, kind := range []string{"message", "document", "folder", "attachment"} {
		t.Run("refuses type "+kind+" rather than ignoring it, without calling Confluence", func(t *testing.T) {
			f := newFake(t)
			outcome, err := f.driver(t).QueryAsUser(ctx, user("u"), globex, driver.SourceQuery{Type: kind})
			require.NoError(t, err)
			assert.Empty(t, outcome.Hits)
			assert.Equal(t, []string{"type"}, outcome.Unsupported)
			assert.Empty(t, f.allURLs())
		})
	}

	t.Run("rejects a malformed date rather than writing it into CQL", func(t *testing.T) {
		f := newFake(t)
		_, err := f.driver(t).QueryAsUser(ctx, user("u"), globex, driver.SourceQuery{Before: `2026-01-01" OR space = "X`})
		var invalid *driver.QueryValidationError
		require.ErrorAs(t, err, &invalid)
		assert.Contains(t, err.Error(), "YYYY-MM-DD")
		assert.Empty(t, f.allURLs())
	})

	t.Run("carries lastModified onto every hit as updatedAt, in the source's order", func(t *testing.T) {
		f := newFake(t).answer(ok(map[string]any{"results": []any{
			hit("2", "2026-09-30T10:00:00.000Z"), hit("1", "2026-09-01T10:00:00.000Z"),
		}}))
		result, err := f.driver(t).QueryAsUser(ctx, user("u"), globex, driver.SourceQuery{})
		require.NoError(t, err)
		require.Len(t, result.Hits, 2)
		assert.Equal(t, [][2]string{{"2", "2026-09-30T10:00:00.000Z"}, {"1", "2026-09-01T10:00:00.000Z"}},
			[][2]string{{result.Hits[0].ID, result.Hits[0].UpdatedAt}, {result.Hits[1].ID, result.Hits[1].UpdatedAt}})
		assert.Equal(t, "https://example.atlassian.net/wiki/spaces/GLOBEX/pages/2", result.Hits[0].URL)
	})

	t.Run("refuses the service credential", func(t *testing.T) {
		f := newFake(t)
		_, err := f.driver(t).QueryAsUser(ctx, service("svc"), globex, driver.SourceQuery{})
		assert.ErrorContains(t, err, "delegated token")
		assert.Empty(t, f.allURLs())
	})

	t.Run("throws the classified denial when the source refuses", func(t *testing.T) {
		f := newFake(t).answer(reply{status: 403, body: map[string]any{}})
		_, err := f.driver(t).QueryAsUser(ctx, user("u"), globex, driver.SourceQuery{})
		assert.True(t, driver.IsDenied(err), "%v", err)
	})
}

// --- searchAsUser ---

func TestSearchAsUser(t *testing.T) {
	t.Run("searches inside the space, as the caller, and maps hits", func(t *testing.T) {
		f := newFake(t).answer(ok(map[string]any{"results": []any{
			map[string]any{
				"content": map[string]any{"id": "7", "type": "page", "title": "Deploys"},
				"excerpt": "how @@@hl@@@deploys@@@endhl@@@ run",
				"url":     "/spaces/GLOBEX/pages/7",
			},
			// No content id: a reference the read tool could never serve.
			map[string]any{"title": "a folder"},
			map[string]any{"content": map[string]any{"id": 8}, "title": "fallback title"},
		}}))
		hits, err := f.driver(t).SearchAsUser(ctx, user("u"), globex, `  say "hi"  `, 40)
		require.NoError(t, err)

		c := f.callsSnapshot()[0]
		assert.Equal(t, `space = "GLOBEX" AND type = page AND text ~ "say \"hi\""`, c.URL.Query().Get("cql"))
		assert.Equal(t, "25", c.URL.Query().Get("limit"))
		assert.Equal(t, "Bearer u", c.Auth)

		require.Len(t, hits, 2)
		assert.Equal(t, "7", hits[0].ID)
		assert.Equal(t, "how deploys run", hits[0].Excerpt)
		assert.Equal(t, site+"/spaces/GLOBEX/pages/7", hits[0].URL)
		assert.Nil(t, hits[0].ACL)
		assert.Equal(t, "8", hits[1].ID)
		assert.Equal(t, "fallback title", hits[1].Title)
		assert.Equal(t, site+"/pages/8", hits[1].URL)
	})

	t.Run("answers a blank query with nothing, without calling Confluence", func(t *testing.T) {
		f := newFake(t)
		hits, err := f.driver(t).SearchAsUser(ctx, user("u"), globex, "   ", 10)
		require.NoError(t, err)
		assert.Empty(t, hits)
		assert.Empty(t, f.allURLs())
	})

	t.Run("refuses the service credential", func(t *testing.T) {
		f := newFake(t)
		_, err := f.driver(t).SearchAsUser(ctx, service("svc"), globex, "x", 10)
		assert.ErrorContains(t, err, "delegated token")
	})
}

// --- error classification ---

func TestErrorClassification(t *testing.T) {
	probe := func(t *testing.T, r reply) error {
		f := newFake(t).answer(r)
		_, err := f.driver(t).Probe(ctx, globex, user("user"), "1")
		return err
	}

	for _, status := range []int{403, 404} {
		t.Run("treats "+http.StatusText(status)+" as a denial", func(t *testing.T) {
			err := probe(t, reply{status: status, body: map[string]any{}})
			assert.True(t, driver.IsDenied(err), "%v", err)
		})
	}

	t.Run("does NOT treat 401 as a denial, however much it looks like one", func(t *testing.T) {
		// 401 is "this credential was rejected", which says nothing about what
		// the user may see.
		err := probe(t, reply{status: 401, body: map[string]any{}})
		assert.True(t, driver.IsTransient(err), "%v", err)
	})

	for _, status := range []int{429, 500, 503} {
		t.Run("treats "+http.StatusText(status)+" as transient, NOT a denial", func(t *testing.T) {
			err := probe(t, reply{status: status, body: map[string]any{}})
			assert.True(t, driver.IsTransient(err), "%v", err)
		})
	}

	t.Run("treats 410 as PERMANENT, not transient", func(t *testing.T) {
		err := probe(t, reply{status: 410, text: `{"message":"GoneException: This deprecated endpoint has been removed."}`})
		assert.True(t, driver.IsPermanent(err), "%v", err)
		assert.ErrorContains(t, err, "deprecated endpoint has been removed")
	})

	t.Run("carries the provider's own explanation into the error", func(t *testing.T) {
		err := probe(t, reply{status: 401, text: `{"code":401,"message":"Unauthorized; scope does not match"}`})
		assert.ErrorContains(t, err, "scope does not match")
	})

	t.Run("truncates a long error body rather than pasting it into the message", func(t *testing.T) {
		err := probe(t, reply{status: 500, text: strings.Repeat("x", 5000)})
		require.Error(t, err)
		assert.Equal(t, "confluence returned 500: "+strings.Repeat("x", 300), err.Error())
	})

	t.Run("still fails the original way when the error body cannot be read", func(t *testing.T) {
		f := newFake(t)
		f.handle = func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Length", "1000")
			w.WriteHeader(503)
			_, _ = io.WriteString(w, "partial")
			w.(http.Flusher).Flush()
			panic(http.ErrAbortHandler)
		}
		_, err := f.driver(t).Probe(ctx, globex, user("user"), "1")
		assert.True(t, driver.IsTransient(err), "%v", err)
	})

	t.Run("treats a network failure as transient", func(t *testing.T) {
		f := newFake(t)
		d := f.driver(t)
		f.srv.Close()
		_, err := d.Probe(ctx, globex, user("user"), "1")
		assert.True(t, driver.IsTransient(err), "%v", err)
	})

	t.Run("treats an unreadable success body as transient", func(t *testing.T) {
		err := probe(t, reply{status: 200, text: "<html>proxy</html>"})
		assert.True(t, driver.IsTransient(err), "%v", err)
	})

	t.Run("refuses an oversized response rather than reading it all", func(t *testing.T) {
		f := newFake(t)
		f.handle = func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(200)
			chunk := []byte(strings.Repeat(" ", 1<<20))
			for i := 0; i <= maxResponseBytes>>20; i++ {
				if _, err := w.Write(chunk); err != nil {
					return
				}
			}
		}
		_, err := f.driver(t).Probe(ctx, globex, user("user"), "1")
		assert.True(t, driver.IsPermanent(err), "%v", err)
	})
}

// --- fetch ---

func TestFetch(t *testing.T) {
	t.Run("prefers the delegated token when a user is reading", func(t *testing.T) {
		f := newFake(t).answer(ok(pageJSON(map[string]any{"body": map[string]any{"storage": map[string]any{"value": "<p>hello</p>"}}})))
		doc, err := f.driver(t).Fetch(ctx, globex, driver.Credentials{Service: "svc", Delegated: "user-token"}, "12345")
		require.NoError(t, err)
		assert.Equal(t, "hello", doc.Markdown)
		// The text came through the storage-format converter.
		assert.Equal(t, extract.StorageVersion, doc.Extraction)

		c := f.callsSnapshot()[0]
		assert.Equal(t, "storage", c.URL.Query().Get("body-format"))
		assert.Equal(t, "Bearer user-token", c.Auth)
	})

	t.Run("converts storage format and carries the restrictions read", func(t *testing.T) {
		f := newFake(t).answer(ok(pageJSON(map[string]any{"body": map[string]any{"storage": map[string]any{
			"value": `<ac:structured-macro><ac:parameter ac:name="bgColor">#E3FCEF</ac:parameter>` +
				`<ac:rich-text-body><h2>Welcome</h2><p>Real content.</p></ac:rich-text-body></ac:structured-macro>`,
		}}})))
		f.restrictions = &reply{body: restrictions([]string{"acc-1"}, nil)}
		doc, err := f.driver(t).Fetch(ctx, globex, service("svc"), "12345")
		require.NoError(t, err)
		assert.Equal(t, "## Welcome\nReal content.", doc.Markdown)
		assert.Equal(t, []string{"user:acc-1"}, doc.ACL.Principals)
		assert.Equal(t, "7", doc.Version)
	})

	t.Run("refuses a page outside the connection's scope", func(t *testing.T) {
		f := newFake(t).answer(ok(pageJSON(map[string]any{"spaceId": "99999"})))
		_, err := f.driver(t).Fetch(ctx, globex, service("svc"), "99999")
		assert.True(t, driver.IsDenied(err), "%v", err)
	})

	t.Run("fails CLOSED when the response carries no space id", func(t *testing.T) {
		f := newFake(t).answer(ok(pageJSON(map[string]any{"spaceId": nil})))
		_, err := f.driver(t).Fetch(ctx, globex, service("svc"), "99999")
		assert.True(t, driver.IsDenied(err), "%v", err)
	})

	t.Run("escapes the page id into one path segment", func(t *testing.T) {
		f := newFake(t).answer(ok(pageJSON(nil)))
		_, _ = f.driver(t).Fetch(ctx, globex, service("svc"), "../../admin?x=1")
		c := f.callsSnapshot()[0]
		assert.Equal(t, "/ex/confluence/"+cloudID+"/wiki/api/v2/pages/..%2F..%2Fadmin%3Fx%3D1", c.URL.EscapedPath())
		assert.Equal(t, "storage", c.URL.Query().Get("body-format"))
	})
}

// --- service credential shape ---

// recorder is a transport that records each request and answers it, for
// tests whose requests go to hosts no httptest server owns.
type recorder struct {
	mu   sync.Mutex
	reqs []*http.Request
	body string
}

func (r *recorder) RoundTrip(req *http.Request) (*http.Response, error) {
	r.mu.Lock()
	r.reqs = append(r.reqs, req)
	r.mu.Unlock()
	return &http.Response{
		StatusCode: 200,
		Header:     http.Header{"Content-Type": {"application/json"}},
		Body:       io.NopCloser(strings.NewReader(r.body)),
		Request:    req,
	}, nil
}

func TestServiceCredentialShape(t *testing.T) {
	spaces := `{"results":[{"id":"1","key":"GLOBEX"}]}`

	t.Run("uses Basic auth and the SITE for an API token", func(t *testing.T) {
		// An OAuth access token expires in about an hour and nothing refreshes
		// a service credential, so a long-lived API token is what makes
		// unattended ingestion possible (docs/adr/0044).
		rec := &recorder{body: spaces}
		d, err := New(Options{SiteBaseURL: "https://bitovi.atlassian.net/wiki", CloudID: "cloud-1", HTTPClient: &http.Client{Transport: rec}})
		require.NoError(t, err)
		_, _ = d.List(ctx, globex, service("bot@bitovi.com:api-token-value"), "")

		require.NotEmpty(t, rec.reqs)
		first := rec.reqs[0]
		// Direct to the site: accessible-resources does not answer for Basic auth.
		assert.True(t, strings.HasPrefix(first.URL.String(), "https://bitovi.atlassian.net/wiki/"), first.URL.String())
		assert.NotContains(t, first.URL.String(), "api.atlassian.com")
		assert.Equal(t, "Basic "+base64.StdEncoding.EncodeToString([]byte("bot@bitovi.com:api-token-value")), first.Header.Get("Authorization"))
	})

	t.Run("uses Bearer and the OAuth gateway for an access token", func(t *testing.T) {
		rec := &recorder{body: spaces}
		d, err := New(Options{SiteBaseURL: "https://bitovi.atlassian.net/wiki", CloudID: "cloud-1", HTTPClient: &http.Client{Transport: rec}})
		require.NoError(t, err)
		_, _ = d.List(ctx, globex, service("oauth-access-token"), "")

		require.NotEmpty(t, rec.reqs)
		assert.Contains(t, rec.reqs[0].URL.String(), "api.atlassian.com/ex/confluence/cloud-1/wiki")
		assert.Equal(t, "Bearer oauth-access-token", rec.reqs[0].Header.Get("Authorization"))
	})

	t.Run("does not mistake an OAuth token containing a colon for an API token", func(t *testing.T) {
		assert.False(t, IsAPIToken("abc:def"))
		assert.True(t, IsAPIToken("bot@bitovi.com:secret"))
		assert.False(t, IsAPIToken("no-separator"))
		assert.False(t, IsAPIToken(":leading"))
	})
}

// --- readAsUser (read-as-user.test.ts) ---

func TestReadAsUser(t *testing.T) {
	// A DIFFERENT space from any corpus under test. That is the point.
	other := map[string]any{
		"id": "12345", "title": "Auth design", "spaceId": "99999",
		"version": map[string]any{"number": 7},
		"_links":  map[string]any{"webui": "/spaces/OTHER/pages/12345"},
		"body":    map[string]any{"storage": map[string]any{"value": "<p>hello</p>"}},
	}
	build := func(t *testing.T, f *fake) *Driver {
		return f.driver(t, withSite("https://wiki.test/wiki"), withCloud("c1"))
	}

	t.Run("reads a page in ANOTHER space, which fetch would refuse", func(t *testing.T) {
		f := newFake(t).answer(ok(other))
		doc, err := build(t, f).ReadAsUser(ctx, user("user"), "12345")
		require.NoError(t, err)
		assert.Equal(t, "hello", doc.Markdown)
		assert.Equal(t, "Auth design", doc.Title)
		assert.Equal(t, extract.StorageVersion, doc.Extraction)
		assert.Equal(t, "https://wiki.test/wiki/spaces/OTHER/pages/12345", doc.URL)
	})

	t.Run("refuses the SERVICE credential outright", func(t *testing.T) {
		f := newFake(t)
		_, err := build(t, f).ReadAsUser(ctx, service("svc"), "12345")
		require.Error(t, err)
		assert.True(t, driver.IsDenied(err))
		assert.Contains(t, err.Error(), "delegated token")
		assert.Empty(t, f.allURLs())
	})

	t.Run("passes the caller's token, not the service one", func(t *testing.T) {
		f := newFake(t).answer(ok(other))
		_, err := build(t, f).ReadAsUser(ctx, driver.Credentials{Service: "svc", Delegated: "user"}, "12345")
		require.NoError(t, err)
		for _, c := range f.callsSnapshot() {
			assert.Equal(t, "Bearer user", c.Auth)
		}
	})

	t.Run("lets the SOURCE refuse a page this user cannot read", func(t *testing.T) {
		f := newFake(t).answer(reply{status: 404, body: map[string]any{}})
		_, err := build(t, f).ReadAsUser(ctx, user("user"), "12345")
		assert.True(t, driver.IsDenied(err), "%v", err)
	})
}

func TestIngestionReadIsStillScopeBounded(t *testing.T) {
	// The two reads must not converge: a sync pass has no user and runs on a
	// shared credential, so its bound has to stay the scope.
	f := newFake(t).answer(ok(map[string]any{"id": "1", "title": "t", "spaceId": "99999"}))
	f.spaces = &reply{body: map[string]any{"results": []map[string]string{{"id": "77", "key": "GLOBEX"}}}}
	d := f.driver(t, withSite("https://wiki.test/wiki"), withCloud("c1"))

	_, err := d.Fetch(ctx, globex, user("user"), "1")
	assert.True(t, driver.IsDenied(err), "%v", err)
}
