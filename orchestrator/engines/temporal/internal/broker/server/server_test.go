package server

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"sort"
	"strings"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/aktisai/orchestrator/engines/temporal/internal/broker/corpus"
	"github.com/aktisai/orchestrator/engines/temporal/internal/broker/driver"
	"github.com/aktisai/orchestrator/engines/temporal/internal/corpussync"
)

// call is one recorded driver call.
type call struct {
	method string
	scope  driver.Scope
	creds  driver.Credentials
	arg    string
	limit  int
	query  driver.SourceQuery
}

type fakeDriver struct {
	provider string
	probeErr error

	mu    sync.Mutex
	calls []call
}

func (d *fakeDriver) record(c call) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.calls = append(d.calls, c)
}

func (d *fakeDriver) called(method string) []call {
	d.mu.Lock()
	defer d.mu.Unlock()
	var out []call
	for _, c := range d.calls {
		if c.method == method {
			out = append(out, c)
		}
	}
	return out
}

func (d *fakeDriver) Provider() string {
	if d.provider == "" {
		return "confluence"
	}
	return d.provider
}
func (d *fakeDriver) ValidateScope(driver.Scope) error          { return nil }
func (d *fakeDriver) ProbeGranularity() driver.ProbeGranularity { return driver.GranularityResource }
func (d *fakeDriver) List(_ context.Context, s driver.Scope, c driver.Credentials, since string) (driver.ListPage, error) {
	d.record(call{method: "list", scope: s, creds: c, arg: since})
	return driver.ListPage{Resources: []driver.ResourceRef{{ID: "1", Title: "t", URL: "u"}}}, nil
}
func (d *fakeDriver) Fetch(_ context.Context, s driver.Scope, c driver.Credentials, id string) (driver.Document, error) {
	d.record(call{method: "fetch", scope: s, creds: c, arg: id})
	return driver.Document{ResourceRef: driver.ResourceRef{ID: id, Title: "Runbook", URL: "u"}, Markdown: "body", Extraction: "pdftotext/1"}, nil
}
func (d *fakeDriver) Probe(_ context.Context, s driver.Scope, c driver.Credentials, id string) (driver.ProbeResult, error) {
	d.record(call{method: "probe", scope: s, creds: c, arg: id})
	if d.probeErr != nil {
		return driver.ProbeResult{}, d.probeErr
	}
	return driver.ProbeResult{Allowed: true, Title: "t", URL: "u", Version: "v1"}, nil
}

type searchingDriver struct {
	*fakeDriver
	hits []driver.SearchHit
}

func (d *searchingDriver) SearchAsUser(_ context.Context, c driver.Credentials, s driver.Scope, q string, limit int) ([]driver.SearchHit, error) {
	d.record(call{method: "search", scope: s, creds: c, arg: q, limit: limit})
	return d.hits, nil
}

type queryingDriver struct {
	*fakeDriver
	result driver.QueryResult
	err    error
}

func (d *queryingDriver) QueryAsUser(_ context.Context, c driver.Credentials, s driver.Scope, q driver.SourceQuery) (driver.QueryResult, error) {
	d.record(call{method: "query", scope: s, creds: c, query: q})
	return d.result, d.err
}

type readingDriver struct{ *fakeDriver }

func (d *readingDriver) ReadAsUser(_ context.Context, c driver.Credentials, id string) (driver.Document, error) {
	d.record(call{method: "read", creds: c, arg: id})
	return driver.Document{ResourceRef: driver.ResourceRef{ID: id}, Markdown: "b"}, nil
}

// harness is one broker server over one corpus ("globex-confluence", scoped
// to space GLOBEX) with sync token "sync" and orchestrator token "orch".
type harness struct {
	base string
	t    *testing.T
}

func start(t *testing.T, d driver.Driver, opts ...func(*Options)) harness {
	t.Helper()
	reg, err := corpus.NewStatic(&corpus.Binding{
		Name: "globex-confluence", Connection: "bitovi-confluence", Driver: d,
		Scope: driver.Scope{Space: "GLOBEX"}, ServiceToken: "service-cred",
	})
	require.NoError(t, err)
	o := Options{
		Auth:     AuthConfig{OrchestratorToken: "orch", SyncTokens: map[string]string{"globex-confluence": "sync"}},
		Registry: reg,
		Logf:     t.Logf,
	}
	for _, opt := range opts {
		opt(&o)
	}
	srv := httptest.NewServer(New(o))
	t.Cleanup(srv.Close)
	return harness{base: srv.URL, t: t}
}

type response struct {
	status int
	header http.Header
	body   map[string]any
	raw    string
}

func (h harness) do(method, path string, headers map[string]string, body string) response {
	h.t.Helper()
	var reader io.Reader
	if body != "" {
		reader = strings.NewReader(body)
	}
	req, err := http.NewRequest(method, h.base+path, reader)
	require.NoError(h.t, err)
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	res, err := http.DefaultClient.Do(req)
	require.NoError(h.t, err)
	defer res.Body.Close()
	raw, _ := io.ReadAll(res.Body)
	out := response{status: res.StatusCode, header: res.Header, raw: string(raw)}
	_ = json.Unmarshal(raw, &out.body)
	return out
}

var (
	syncHeaders = map[string]string{"Authorization": "Bearer sync"}
	userHeaders = map[string]string{"Authorization": "Bearer orch", DelegatedTokenHeader: "user"}
	orchOnly    = map[string]string{"Authorization": "Bearer orch"}
)

func TestBrokerServer(t *testing.T) {
	t.Run("serves health without a token", func(t *testing.T) {
		h := start(t, &fakeDriver{})
		res := h.do("GET", "/healthz", nil, "")
		assert.Equal(t, 200, res.status)
		assert.Equal(t, `{"ok":true}`, res.raw)
		assert.Equal(t, "application/json", res.header.Get("Content-Type"))
	})

	t.Run("rejects an unauthenticated caller", func(t *testing.T) {
		h := start(t, &fakeDriver{})
		assert.Equal(t, 401, h.do("GET", "/corpora/globex-confluence/resources", nil, "").status)
	})

	t.Run("lets a sync worker list with the SERVICE credential", func(t *testing.T) {
		d := &fakeDriver{}
		h := start(t, d)
		res := h.do("GET", "/corpora/globex-confluence/resources", syncHeaders, "")
		assert.Equal(t, 200, res.status)
		assert.Equal(t, `{"resources":[{"id":"1","title":"t","url":"u"}]}`, res.raw)
		assert.Equal(t, []call{{method: "list", scope: driver.Scope{Space: "GLOBEX"}, creds: driver.Credentials{Service: "service-cred"}}}, d.called("list"))
	})

	t.Run("passes the listing cursor through", func(t *testing.T) {
		d := &fakeDriver{}
		h := start(t, d)
		h.do("GET", "/corpora/globex-confluence/resources?cursor=abc%2F1", syncHeaders, "")
		assert.Equal(t, "abc/1", d.called("list")[0].arg)
	})

	t.Run("refuses to let the orchestrator list", func(t *testing.T) {
		// Listing is ingestion; a request-path caller driving it would gain
		// corpus-wide enumeration under the ingestion credential.
		d := &fakeDriver{}
		h := start(t, d)
		assert.Equal(t, 403, h.do("GET", "/corpora/globex-confluence/resources", userHeaders, "").status)
		assert.Empty(t, d.called("list"))
	})

	t.Run("refuses an orchestrator fetch with no delegated token", func(t *testing.T) {
		d := &fakeDriver{}
		h := start(t, d)
		assert.Equal(t, 403, h.do("GET", "/corpora/globex-confluence/resources/1", orchOnly, "").status)
		assert.Empty(t, d.called("fetch"))
	})

	t.Run("passes ONLY the delegated token to the driver for an orchestrator read", func(t *testing.T) {
		d := &fakeDriver{}
		h := start(t, d)
		res := h.do("GET", "/corpora/globex-confluence/resources/1", map[string]string{"Authorization": "Bearer orch", DelegatedTokenHeader: "user-token"}, "")
		assert.Equal(t, 200, res.status)
		// The service credential must not be reachable from the request path
		// at all — not merely unused, but never handed over.
		assert.Equal(t, []call{{method: "fetch", scope: driver.Scope{Space: "GLOBEX"}, creds: driver.Credentials{Delegated: "user-token"}, arg: "1"}}, d.called("fetch"))
	})

	t.Run("answers a fetch with the document, extraction version included", func(t *testing.T) {
		h := start(t, &fakeDriver{})
		res := h.do("GET", "/corpora/globex-confluence/resources/1", syncHeaders, "")
		assert.Equal(t, `{"id":"1","title":"Runbook","url":"u","markdown":"body","extraction":"pdftotext/1"}`, res.raw)
	})

	t.Run("decodes an id carrying an encoded slash", func(t *testing.T) {
		d := &fakeDriver{}
		h := start(t, d)
		h.do("GET", "/corpora/globex-confluence/resources/C1%2F1.1", syncHeaders, "")
		assert.Equal(t, "C1/1.1", d.called("fetch")[0].arg)
	})

	t.Run("scopes a sync worker to its own corpus", func(t *testing.T) {
		h := start(t, &fakeDriver{})
		assert.Equal(t, 403, h.do("GET", "/corpora/other/resources", syncHeaders, "").status)
	})

	t.Run("probes with the calling user's token", func(t *testing.T) {
		d := &fakeDriver{}
		h := start(t, d)
		res := h.do("POST", "/corpora/globex-confluence/probe",
			map[string]string{"Authorization": "Bearer orch", DelegatedTokenHeader: "user-token", "Content-Type": "application/json"},
			`{"sourceId":"page-1"}`)
		assert.Equal(t, 200, res.status)
		assert.Equal(t, `{"allowed":true,"title":"t","url":"u","version":"v1"}`, res.raw)
		assert.Equal(t, []call{{method: "probe", scope: driver.Scope{Space: "GLOBEX"}, creds: driver.Credentials{Delegated: "user-token"}, arg: "page-1"}}, d.called("probe"))
	})

	t.Run("probes with no sourceId when the body has none or is not JSON", func(t *testing.T) {
		d := &fakeDriver{}
		h := start(t, d)
		h.do("POST", "/corpora/globex-confluence/probe", userHeaders, "")
		h.do("POST", "/corpora/globex-confluence/probe", userHeaders, "{nope")
		h.do("POST", "/corpora/globex-confluence/probe", userHeaders, `{"sourceId":7}`)
		for _, c := range d.called("probe") {
			assert.Equal(t, "", c.arg)
		}
		assert.Len(t, d.called("probe"), 3)
	})

	t.Run("maps a denial to 403 and a transient failure to 503, never the reverse", func(t *testing.T) {
		denied := start(t, &fakeDriver{probeErr: driver.Denied("403 from source")})
		res := denied.do("POST", "/corpora/globex-confluence/probe", userHeaders, "{}")
		assert.Equal(t, 403, res.status)
		assert.Equal(t, "403 from source", res.body["error"])

		// A busy source must be distinguishable from a denial, or the caller
		// silently drops evidence it should have surfaced (ADR 0040).
		busy := start(t, &fakeDriver{probeErr: driver.Transient("429")})
		assert.Equal(t, 503, busy.do("POST", "/corpora/globex-confluence/probe", userHeaders, "{}").status)
	})

	t.Run("maps a permanent failure to 500 with the provider's explanation, and hides anything unclassified", func(t *testing.T) {
		gone := start(t, &fakeDriver{probeErr: driver.Permanent("410 Gone: v1 content API removed")})
		res := gone.do("POST", "/corpora/globex-confluence/probe", userHeaders, "{}")
		assert.Equal(t, 500, res.status)
		assert.Equal(t, "410 Gone: v1 content API removed", res.body["error"])

		broken := start(t, &fakeDriver{probeErr: errors.New("secret internals")})
		res = broken.do("POST", "/corpora/globex-confluence/probe", userHeaders, "{}")
		assert.Equal(t, 500, res.status)
		assert.Equal(t, "internal error", res.body["error"])
	})

	t.Run("404s an unknown corpus", func(t *testing.T) {
		h := start(t, &fakeDriver{})
		res := h.do("GET", "/corpora/nope/resources/1", userHeaders, "")
		assert.Equal(t, 404, res.status)
		assert.Equal(t, "no such corpus: nope", res.body["error"])
	})

	t.Run("404s an unknown route", func(t *testing.T) {
		h := start(t, &fakeDriver{})
		for _, path := range []string{"/corpora/globex-confluence/secrets", "/corpora/globex-confluence", "/", "/corpora/globex-confluence/resources/1/2", "/connections/x/other"} {
			assert.Equal(t, 404, h.do("GET", path, orchOnly, "").status, path)
		}
	})

	t.Run("refuses a SYNC worker the user-read route", func(t *testing.T) {
		// A sync worker passes the fetch check — fetch is a legitimate
		// ingestion operation — and would arrive holding the service
		// credential. The route refuses it rather than leaving the driver to
		// notice.
		d := &readingDriver{&fakeDriver{}}
		h := start(t, d)
		res := h.do("GET", "/corpora/globex-confluence/documents/1", syncHeaders, "")
		assert.Equal(t, 403, res.status)
		assert.Equal(t, "documents is a read on a user's behalf and requires a delegated token", res.body["error"])
		assert.Empty(t, d.called("read"))
	})

	t.Run("reads as the user, without the scope", func(t *testing.T) {
		d := &readingDriver{&fakeDriver{}}
		h := start(t, d)
		res := h.do("GET", "/corpora/globex-confluence/documents/C9%2F1.1", userHeaders, "")
		assert.Equal(t, 200, res.status)
		assert.Equal(t, []call{{method: "read", creds: driver.Credentials{Delegated: "user"}, arg: "C9/1.1"}}, d.called("read"))
	})

	t.Run("says so when the provider has no user read", func(t *testing.T) {
		h := start(t, &fakeDriver{})
		res := h.do("GET", "/corpora/globex-confluence/documents/1", userHeaders, "")
		assert.Equal(t, 404, res.status)
		assert.Equal(t, "confluence has no user read", res.body["error"])
	})
}

func TestLiveSearch(t *testing.T) {
	searching := func() *searchingDriver {
		return &searchingDriver{fakeDriver: &fakeDriver{}, hits: []driver.SearchHit{
			{ResourceRef: driver.ResourceRef{ID: "9", Title: "Runbook", URL: "https://wiki/9"}, Excerpt: "deploy steps"},
		}}
	}

	t.Run("searches with the caller's token, bounded by the corpus scope", func(t *testing.T) {
		d := searching()
		h := start(t, d)
		res := h.do("GET", "/corpora/globex-confluence/search?q=deploy", userHeaders, "")
		assert.Equal(t, 200, res.status)
		assert.Equal(t, `{"hits":[{"id":"9","title":"Runbook","url":"https://wiki/9","excerpt":"deploy steps"}]}`, res.raw)
		// Both bounds, in one call: the delegated credential and the scope.
		assert.Equal(t, []call{{method: "search", scope: driver.Scope{Space: "GLOBEX"}, creds: driver.Credentials{Delegated: "user"}, arg: "deploy", limit: 10}}, d.called("search"))
	})

	t.Run("answers an empty array, not null, for no hits", func(t *testing.T) {
		d := &searchingDriver{fakeDriver: &fakeDriver{}}
		h := start(t, d)
		assert.Equal(t, `{"hits":[]}`, h.do("GET", "/corpora/globex-confluence/search?q=x", userHeaders, "").raw)
	})

	t.Run("never reaches the ingestion credential", func(t *testing.T) {
		// A search runs on the caller's behalf. Authorizing it as a fetch is
		// what stops a sync worker — which has no user — from driving it.
		d := searching()
		h := start(t, d)
		assert.Equal(t, 403, h.do("GET", "/corpora/globex-confluence/search?q=deploy", syncHeaders, "").status)
		assert.Empty(t, d.called("search"))
	})

	t.Run("refuses an orchestrator search with no delegated token", func(t *testing.T) {
		d := searching()
		h := start(t, d)
		assert.Equal(t, 403, h.do("GET", "/corpora/globex-confluence/search?q=deploy", orchOnly, "").status)
		assert.Empty(t, d.called("search"))
	})

	t.Run("caps the limit a caller can ask for, and defaults a nonsense one", func(t *testing.T) {
		d := searching()
		h := start(t, d)
		for _, limit := range []string{"5000", "abc", "0", "-3", "7", "2.9"} {
			h.do("GET", "/corpora/globex-confluence/search?q=deploy&limit="+limit, userHeaders, "")
		}
		var limits []int
		for _, c := range d.called("search") {
			limits = append(limits, c.limit)
		}
		assert.Equal(t, []int{25, 10, 10, 10, 7, 2}, limits)
	})

	t.Run("says so when the provider has no live search", func(t *testing.T) {
		// Optional on the interface: a provider whose search needs a scope or
		// token type we do not hold keeps vector search and nothing breaks.
		h := start(t, &fakeDriver{})
		res := h.do("GET", "/corpora/globex-confluence/search?q=deploy", userHeaders, "")
		assert.Equal(t, 404, res.status)
		assert.Contains(t, res.body["error"], "no live search")
	})
}

func TestStructuredQuery(t *testing.T) {
	hit := driver.SearchHit{ResourceRef: driver.ResourceRef{ID: "9", Title: "Runbook", URL: "https://wiki/9", UpdatedAt: "2026-10-01T12:00:00.000Z"}}
	querying := func(result driver.QueryResult) *queryingDriver {
		return &queryingDriver{fakeDriver: &fakeDriver{}, result: result}
	}
	post := func(h harness, body string, headers map[string]string) response {
		withType := map[string]string{"Content-Type": "application/json"}
		for k, v := range headers {
			withType[k] = v
		}
		return h.do("POST", "/corpora/globex-confluence/query", withType, body)
	}

	t.Run("runs the query with the caller's token, bounded by the corpus scope", func(t *testing.T) {
		d := querying(driver.QueryResult{Hits: []driver.SearchHit{hit}})
		h := start(t, d)
		res := post(h, `{"author":"Ana Lopez","after":"2026-09-01","sort":"newest","limit":3}`, userHeaders)
		assert.Equal(t, 200, res.status)
		assert.Equal(t, `{"hits":[{"id":"9","title":"Runbook","url":"https://wiki/9","updatedAt":"2026-10-01T12:00:00.000Z"}]}`, res.raw)
		assert.Equal(t, []call{{method: "query", scope: driver.Scope{Space: "GLOBEX"}, creds: driver.Credentials{Delegated: "user"},
			query: driver.SourceQuery{Author: "Ana Lopez", After: "2026-09-01", Sort: "newest", Limit: 3}}}, d.called("query"))
	})

	t.Run("passes the driver's refusal through, unsupported filters and all", func(t *testing.T) {
		h := start(t, querying(driver.QueryResult{Unsupported: []string{"title"}}))
		res := post(h, `{"title":"Runbook"}`, userHeaders)
		assert.Equal(t, 200, res.status)
		assert.Equal(t, `{"hits":[],"unsupported":["title"]}`, res.raw)
	})

	t.Run("defaults and caps the limit", func(t *testing.T) {
		d := querying(driver.QueryResult{})
		h := start(t, d)
		post(h, `{}`, userHeaders)
		post(h, `{"limit":5000}`, userHeaders)
		post(h, ``, userHeaders)
		var limits []int
		for _, c := range d.called("query") {
			limits = append(limits, c.query.Limit)
		}
		assert.Equal(t, []int{10, 25, 10}, limits)
	})

	for _, c := range []struct{ label, body string }{
		{"a non-object body", `[1,2]`},
		{"a scalar body", `42`},
		{"malformed JSON", `{not json`},
		{"a non-string field", `{"author":7}`},
		{"a date in the wrong form", `{"after":"10/01/2026"}`},
		{"a date that is not on the calendar", `{"before":"2026-02-30"}`},
		{"an unknown sort", `{"sort":"popular"}`},
		{"a fractional limit", `{"limit":2.5}`},
		{"a zero limit", `{"limit":0}`},
		{"a string limit", `{"limit":"5"}`},
		{"an unknown field", `{"space":"OTHER"}`},
	} {
		t.Run("400s "+c.label+" before the driver sees it", func(t *testing.T) {
			d := querying(driver.QueryResult{})
			h := start(t, d)
			res := post(h, c.body, userHeaders)
			assert.Equal(t, 400, res.status)
			assert.IsType(t, "", res.body["error"])
			assert.Empty(t, d.called("query"))
		})
	}

	t.Run("refuses a GET, which would carry no filters", func(t *testing.T) {
		d := querying(driver.QueryResult{})
		h := start(t, d)
		assert.Equal(t, 405, h.do("GET", "/corpora/globex-confluence/query", userHeaders, "").status)
		assert.Empty(t, d.called("query"))
	})

	t.Run("never reaches the ingestion credential", func(t *testing.T) {
		// A sync worker would otherwise authorize as a fetch and arrive
		// holding the service credential; the route refuses it before the
		// driver.
		d := querying(driver.QueryResult{})
		h := start(t, d)
		assert.Equal(t, 403, post(h, `{}`, syncHeaders).status)
		assert.Empty(t, d.called("query"))
	})

	t.Run("refuses an orchestrator request with no delegated token", func(t *testing.T) {
		d := querying(driver.QueryResult{})
		h := start(t, d)
		assert.Equal(t, 403, post(h, `{}`, orchOnly).status)
		assert.Empty(t, d.called("query"))
	})

	t.Run("says so when the provider has no structured query", func(t *testing.T) {
		h := start(t, &fakeDriver{})
		res := post(h, `{}`, userHeaders)
		assert.Equal(t, 404, res.status)
		assert.Equal(t, "confluence has no structured query", res.body["error"])
	})

	t.Run("maps a driver denial to 403 and a driver's own validation to 400", func(t *testing.T) {
		h := start(t, &queryingDriver{fakeDriver: &fakeDriver{}, err: driver.Denied("no")})
		assert.Equal(t, 403, post(h, `{}`, userHeaders).status)
		h = start(t, &queryingDriver{fakeDriver: &fakeDriver{}, err: &driver.QueryValidationError{Message: "bad"}})
		assert.Equal(t, 400, post(h, `{}`, userHeaders).status)
	})

	t.Run("refuses an oversized body", func(t *testing.T) {
		h := start(t, querying(driver.QueryResult{}))
		assert.Equal(t, 500, post(h, `{"text":"`+strings.Repeat("x", 70<<10)+`"}`, userHeaders).status)
	})
}

func TestRunSync(t *testing.T) {
	serve := func(t *testing.T, runSync func(context.Context, string) (*SyncReport, error)) response {
		h := start(t, &fakeDriver{}, func(o *Options) { o.RunSync = runSync })
		return h.do("POST", "/corpora/globex-confluence/sync", syncHeaders, "")
	}

	t.Run("answers with the pass it ran", func(t *testing.T) {
		var asked string
		res := serve(t, func(_ context.Context, corpus string) (*SyncReport, error) {
			asked = corpus
			return &SyncReport{Indexed: 2, Removed: 1, Full: true}, nil
		})
		assert.Equal(t, 200, res.status)
		assert.Equal(t, `{"indexed":2,"removed":1,"full":true}`, res.raw)
		assert.Equal(t, "globex-confluence", asked)
	})

	t.Run("is a 404 for a corpus nothing syncs, and on a broker that does not index", func(t *testing.T) {
		assert.Equal(t, 404, serve(t, func(context.Context, string) (*SyncReport, error) { return nil, nil }).status)
		assert.Equal(t, 404, serve(t, nil).status)
	})

	t.Run("is a 502 naming the failure when the pass failed", func(t *testing.T) {
		res := serve(t, func(context.Context, string) (*SyncReport, error) {
			return nil, &SyncFailedError{Message: "qdrant unreachable"}
		})
		assert.Equal(t, 502, res.status)
		assert.Contains(t, res.body["error"], "qdrant unreachable")
	})

	t.Run("is only the sync worker's to ask for", func(t *testing.T) {
		h := start(t, &fakeDriver{}, func(o *Options) {
			o.RunSync = func(context.Context, string) (*SyncReport, error) { return &SyncReport{}, nil }
		})
		assert.Equal(t, 403, h.do("POST", "/corpora/globex-confluence/sync", userHeaders, "").status)
	})
}

// TestCorpusSyncReadsThisBroker drives corpus-sync's real HTTP client against
// this server — the same agreement e2e/specs/broker-contract.e2e.ts checks
// against the TypeScript broker, now checked in-process.
func TestCorpusSyncReadsThisBroker(t *testing.T) {
	h := start(t, &fakeDriver{})
	ctx := context.Background()
	source := corpussync.NewHTTPSource(h.base, "sync")

	refs, next, err := source.List(ctx, "globex-confluence", "")
	require.NoError(t, err)
	require.Len(t, refs, 1)
	assert.Equal(t, "1", refs[0].ID)
	assert.Empty(t, next)

	doc, err := source.Fetch(ctx, "globex-confluence", "1")
	require.NoError(t, err)
	assert.Equal(t, "body", doc.Markdown)
	assert.Equal(t, "Runbook", doc.Title)

	// A wrong token is the worker's misconfiguration, never "the resource is
	// inaccessible".
	_, _, err = corpussync.NewHTTPSource(h.base, "not-the-token").List(ctx, "globex-confluence", "")
	var se *corpussync.SourceError
	require.ErrorAs(t, err, &se)
	assert.Equal(t, corpussync.SourcePermanent, se.Kind)
}

// webhookDriver parses webhooks with a test-supplied function.
type webhookDriver struct {
	*fakeDriver
	parse func(driver.WebhookRequest, string) (*driver.WebhookEvent, error)
}

func (d *webhookDriver) ParseWebhook(req driver.WebhookRequest, secret string) (*driver.WebhookEvent, error) {
	return d.parse(req, secret)
}

type changes struct {
	mu    sync.Mutex
	calls map[string][]string
}

func (c *changes) record(corpus string, ids []string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.calls == nil {
		c.calls = map[string][]string{}
	}
	c.calls[corpus] = ids
}

func (c *changes) corpora() []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := []string{}
	for name := range c.calls {
		out = append(out, name)
	}
	sort.Strings(out)
	return out
}

// A provider signs and delivers per INTEGRATION — one Slack app, one
// Confluence site — so a delivery has to reach however many Corpora cover what
// changed (ADR 0043 §4). The driver reports which subset it is about; the
// routing tested here is the broker's.
func TestWebhookFanOut(t *testing.T) {
	// Two Corpora over ONE Connection on the same channel, one on another
	// channel, plus a fourth over a different Connection.
	startWebhooks := func(t *testing.T, d driver.Driver, webhooks *Webhooks) (harness, *changes) {
		t.Helper()
		seen := &changes{}
		if webhooks != nil && webhooks.OnChange == nil {
			webhooks.OnChange = seen.record
		}
		reg, err := corpus.NewStatic(
			&corpus.Binding{Name: "eng", Connection: "bitovi-slack", Driver: d, Scope: driver.Scope{Channel: "C_ENG"}, ServiceToken: "s"},
			&corpus.Binding{Name: "eng-mirror", Connection: "bitovi-slack", Driver: d, Scope: driver.Scope{Channel: "C_ENG"}, ServiceToken: "s"},
			&corpus.Binding{Name: "general", Connection: "bitovi-slack", Driver: d, Scope: driver.Scope{Channel: "C_GEN"}, ServiceToken: "s"},
			&corpus.Binding{Name: "elsewhere", Connection: "other-slack", Driver: d, Scope: driver.Scope{Channel: "C_ENG"}, ServiceToken: "s"},
		)
		require.NoError(t, err)
		srv := httptest.NewServer(New(Options{Auth: AuthConfig{OrchestratorToken: "orch"}, Registry: reg, Webhooks: webhooks, Logf: t.Logf}))
		t.Cleanup(srv.Close)
		return harness{base: srv.URL, t: t}, seen
	}
	parser := func(fn func(driver.WebhookRequest, string) (*driver.WebhookEvent, error)) driver.Driver {
		return &webhookDriver{fakeDriver: &fakeDriver{provider: "slack"}, parse: fn}
	}
	event := func(scopeKey string, ids ...string) func(driver.WebhookRequest, string) (*driver.WebhookEvent, error) {
		return func(driver.WebhookRequest, string) (*driver.WebhookEvent, error) {
			return &driver.WebhookEvent{ScopeKey: scopeKey, SourceIDs: ids}, nil
		}
	}
	signing := func() *Webhooks { return &Webhooks{SecretFor: func(string) string { return "signing-secret" }} }
	deliver := func(h harness, connection string) response {
		return h.do("POST", "/connections/"+connection+"/webhook", nil, "{}")
	}

	t.Run("routes a delivery to every Corpus covering the reported subset", func(t *testing.T) {
		h, seen := startWebhooks(t, parser(event("C_ENG", "1.1")), signing())
		res := deliver(h, "bitovi-slack")
		assert.Equal(t, 202, res.status)
		assert.Equal(t, `{"ok":true,"acted":true,"corpora":2,"resources":1}`, res.raw)
		// Both Corpora over this channel, and neither of the others: two
		// Corpora may legitimately overlap, and both need the update.
		assert.Equal(t, []string{"eng", "eng-mirror"}, seen.corpora())
	})

	t.Run("hands the driver the exact bytes, headers and secret", func(t *testing.T) {
		var got driver.WebhookRequest
		var gotSecret string
		h, _ := startWebhooks(t, parser(func(req driver.WebhookRequest, secret string) (*driver.WebhookEvent, error) {
			got, gotSecret = req, secret
			return nil, nil
		}), signing())
		h.do("POST", "/connections/bitovi-slack/webhook", map[string]string{"X-Slack-Signature": "v0=abc"}, "{ \"a\" :1}")
		assert.Equal(t, "{ \"a\" :1}", string(got.RawBody))
		assert.Equal(t, "v0=abc", got.Headers.Get("x-slack-signature"))
		assert.Equal(t, "signing-secret", gotSecret)
	})

	t.Run("does not cross Connections, even for the same channel id", func(t *testing.T) {
		// elsewhere is scoped to C_ENG too, but over a different Slack app. A
		// delivery signed by one workspace must not touch another's material.
		h, seen := startWebhooks(t, parser(event("C_ENG", "1.1")), signing())
		deliver(h, "bitovi-slack")
		assert.NotContains(t, seen.corpora(), "elsewhere")
	})

	t.Run("accepts a delivery about a subset nobody indexed", func(t *testing.T) {
		// The ORDINARY case: most events in a workspace concern channels no
		// Corpus covers. Answered 200 because providers disable endpoints that
		// keep returning errors.
		h, seen := startWebhooks(t, parser(event("C_NOBODY", "1.1")), signing())
		res := deliver(h, "bitovi-slack")
		assert.Equal(t, 200, res.status)
		assert.Equal(t, false, res.body["acted"])
		assert.Empty(t, seen.corpora())
	})

	t.Run("escalates a delivery with no scope key to EVERY Corpus on the Connection", func(t *testing.T) {
		// "Something changed, we do not know where." Doing nothing would let a
		// deletion whose event never named a subset go unnoticed forever.
		h, seen := startWebhooks(t, parser(event("")), signing())
		deliver(h, "bitovi-slack")
		assert.Equal(t, []string{"eng", "eng-mirror", "general"}, seen.corpora())
		// An empty id list is what makes the sync workflow run a FULL pass.
		for _, ids := range seen.calls {
			assert.NotNil(t, ids)
			assert.Empty(t, ids)
		}
	})

	t.Run("rejects a delivery whose signature does not verify", func(t *testing.T) {
		// This endpoint takes no bearer token, so the signature is the whole
		// boundary between a stranger and spending a client's credential.
		h, seen := startWebhooks(t, parser(func(driver.WebhookRequest, string) (*driver.WebhookEvent, error) {
			return nil, driver.Denied("signature did not verify")
		}), signing())
		res := deliver(h, "bitovi-slack")
		assert.Equal(t, 401, res.status)
		assert.Equal(t, "signature verification failed", res.body["error"])
		assert.Empty(t, seen.corpora())
	})

	t.Run("accepts a verified delivery the driver says is not actionable", func(t *testing.T) {
		// A Slack URL-verification handshake, say.
		h, seen := startWebhooks(t, parser(func(driver.WebhookRequest, string) (*driver.WebhookEvent, error) { return nil, nil }), signing())
		res := deliver(h, "bitovi-slack")
		assert.Equal(t, 200, res.status)
		assert.Equal(t, `{"ok":true,"acted":false}`, res.raw)
		assert.Empty(t, seen.corpora())
	})

	t.Run("answers the same for an unknown connection as for one it cannot serve", func(t *testing.T) {
		// A distinguishable response would let an unauthenticated caller
		// enumerate which connections exist.
		h, _ := startWebhooks(t, parser(event("C_ENG")), signing())
		assert.Equal(t, 404, deliver(h, "never-heard-of-it").status)

		noSecret, _ := startWebhooks(t, parser(event("C_ENG")), &Webhooks{SecretFor: func(string) string { return "" }})
		assert.Equal(t, 404, deliver(noSecret, "bitovi-slack").status)

		off, _ := startWebhooks(t, parser(event("C_ENG")), nil)
		assert.Equal(t, 404, deliver(off, "bitovi-slack").status)
	})

	t.Run("is not reachable when the driver cannot parse webhooks", func(t *testing.T) {
		h, _ := startWebhooks(t, &fakeDriver{provider: "slack"}, signing())
		assert.Equal(t, 404, deliver(h, "bitovi-slack").status)
	})

	t.Run("refuses an oversized anonymous body", func(t *testing.T) {
		h, seen := startWebhooks(t, parser(event("C_ENG", "1")), signing())
		res := h.do("POST", "/connections/bitovi-slack/webhook", nil, strings.Repeat("x", 300<<10))
		assert.Equal(t, 500, res.status)
		assert.Empty(t, seen.corpora())
	})
}

// A wildcard Corpus covers every unit of its Connection (held to the
// Connection's cap), and is told about the change in its own id form.
func TestWebhookReachesWildcardCorpora(t *testing.T) {
	d := &webhookDriver{fakeDriver: &fakeDriver{provider: "slack"}, parse: func(driver.WebhookRequest, string) (*driver.WebhookEvent, error) {
		return &driver.WebhookEvent{ScopeKey: "C_ENG", SourceIDs: []string{"1.1"}, WildcardSourceIDs: []string{"C_ENG/1.1"}}, nil
	}}
	seen := &changes{}
	reg, err := corpus.NewStatic(
		&corpus.Binding{Name: "eng", Connection: "bitovi-slack", Driver: d, Scope: driver.Scope{Channel: "C_ENG"}, ServiceToken: "s"},
		&corpus.Binding{Name: "everything", Connection: "bitovi-slack", Driver: d, Scope: driver.Scope{All: true}, ServiceToken: "s"},
		&corpus.Binding{Name: "capped-in", Connection: "bitovi-slack", Driver: d, Scope: driver.Scope{All: true, AllowedUnits: []string{"C_ENG"}}, ServiceToken: "s"},
		&corpus.Binding{Name: "capped-out", Connection: "bitovi-slack", Driver: d, Scope: driver.Scope{All: true, AllowedUnits: []string{"C_GEN"}}, ServiceToken: "s"},
		&corpus.Binding{Name: "capped-empty", Connection: "bitovi-slack", Driver: d, Scope: driver.Scope{All: true, AllowedUnits: []string{}}, ServiceToken: "s"},
	)
	require.NoError(t, err)
	srv := httptest.NewServer(New(Options{
		Auth:     AuthConfig{OrchestratorToken: "orch"},
		Registry: reg,
		Webhooks: &Webhooks{SecretFor: func(string) string { return "signing-secret" }, OnChange: seen.record},
		Logf:     t.Logf,
	}))
	t.Cleanup(srv.Close)

	res := harness{base: srv.URL, t: t}.do("POST", "/connections/bitovi-slack/webhook", nil, "{}")
	assert.Equal(t, 202, res.status)
	assert.Equal(t, []string{"capped-in", "eng", "everything"}, seen.corpora())
	seen.mu.Lock()
	defer seen.mu.Unlock()
	assert.Equal(t, []string{"1.1"}, seen.calls["eng"])
	assert.Equal(t, []string{"C_ENG/1.1"}, seen.calls["everything"])
	assert.Equal(t, []string{"C_ENG/1.1"}, seen.calls["capped-in"])
}

func TestMalformedPathIsTheCallersFault(t *testing.T) {
	// A segment that will not percent-decode is a bad request, not a broker
	// failure. Sent over a raw connection: Go's HTTP client refuses to build
	// such a URL at all.
	h := start(t, &fakeDriver{})
	c, err := net.Dial("tcp", strings.TrimPrefix(h.base, "http://"))
	require.NoError(t, err)
	defer c.Close()
	_, err = c.Write([]byte("GET /corpora/%zz/resources HTTP/1.1\r\nHost: x\r\nAuthorization: Bearer sync\r\n\r\n"))
	require.NoError(t, err)
	res, err := http.ReadResponse(bufio.NewReader(c), nil)
	require.NoError(t, err)
	defer res.Body.Close()
	assert.Equal(t, http.StatusBadRequest, res.StatusCode)
}
