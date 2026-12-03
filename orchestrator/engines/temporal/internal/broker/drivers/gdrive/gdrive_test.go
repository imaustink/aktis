package gdrive

import (
	"archive/zip"
	"bytes"
	"context"
	"crypto/rand"
	"crypto/rsa"
	"crypto/x509"
	"encoding/json"
	"encoding/pem"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"regexp"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/aktisai/orchestrator/engines/temporal/internal/broker/driver"
	"github.com/aktisai/orchestrator/engines/temporal/internal/broker/extract"
	"github.com/aktisai/orchestrator/engines/temporal/internal/broker/googleauth"
)

var scope = driver.Scope{FolderID: "FOLDER1"}

type obj = map[string]any

// request is one call the fake Drive received.
type request struct {
	path  string
	query url.Values
	auth  string
}

// q is the request's Drive query, "" for none.
func (r request) q() string { return r.query.Get("q") }

func (r request) isFolderWalk() bool {
	return strings.Contains(r.q(), "mimeType = 'application/vnd.google-apps.folder'")
}

// reply is a fake answer: JSON (body) unless raw is set.
type reply struct {
	status int
	body   any
	raw    []byte
}

func ok(body any) reply               { return reply{status: 200, body: body} }
func text(s string) reply             { return reply{status: 200, raw: []byte(s)} }
func status(code int, s string) reply { return reply{status: code, raw: []byte(s)} }

// fakeDrive is an httptest server answering with handle, recording requests.
type fakeDrive struct {
	srv *httptest.Server

	mu       sync.Mutex
	requests []request
}

func newFake(t *testing.T, handle func(r request) reply) *fakeDrive {
	t.Helper()
	f := &fakeDrive{}
	f.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		req := request{path: r.URL.Path, query: r.URL.Query(), auth: r.Header.Get("Authorization")}
		f.mu.Lock()
		f.requests = append(f.requests, req)
		f.mu.Unlock()
		res := handle(req)
		if res.raw != nil {
			w.WriteHeader(res.status)
			_, _ = w.Write(res.raw)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(res.status)
		_ = json.NewEncoder(w).Encode(res.body)
	}))
	t.Cleanup(f.srv.Close)
	return f
}

func always(t *testing.T, r reply) *fakeDrive { return newFake(t, func(request) reply { return r }) }

func (f *fakeDrive) calls() []request {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]request(nil), f.requests...)
}

// fileQueries are the listing calls that are not folder walks.
func (f *fakeDrive) fileQueries() []request {
	var out []request
	for _, r := range f.calls() {
		if r.path == "/files" && !r.isFolderWalk() {
			out = append(out, r)
		}
	}
	return out
}

func (f *fakeDrive) downloaded() bool {
	for _, r := range f.calls() {
		if r.query.Get("alt") == "media" {
			return true
		}
	}
	return false
}

func (f *fakeDrive) driver(o Options) *Driver {
	o.APIOrigin = f.srv.URL
	if o.Logf == nil {
		o.Logf = func(string, ...any) {}
	}
	return New(o)
}

func unreachable(t *testing.T) (*Driver, *fakeDrive) {
	f := newFake(t, func(r request) reply {
		t.Errorf("unexpected call to %s", r.path)
		return status(500, "")
	})
	return f.driver(Options{}), f
}

func file(over ...obj) obj {
	m := obj{
		"id":           "FILE1",
		"name":         "Architecture decisions",
		"mimeType":     "application/vnd.google-apps.document",
		"modifiedTime": "2026-09-01T10:00:00Z",
		"version":      "12",
		"webViewLink":  "https://docs.google.com/document/d/FILE1/edit",
		"parents":      []string{"FOLDER1"},
	}
	for _, o := range over {
		for k, v := range o {
			if v == nil {
				delete(m, k)
				continue
			}
			m[k] = v
		}
	}
	return m
}

func files(fs ...obj) obj { return obj{"files": fs} }

func ids(refs []driver.ResourceRef) []string {
	out := []string{}
	for _, r := range refs {
		out = append(out, r.ID)
	}
	return out
}

func hitIDs(hits []driver.SearchHit) []string {
	out := []string{}
	for _, h := range hits {
		out = append(out, h.ID)
	}
	return out
}

var (
	ctx     = context.Background()
	service = driver.Credentials{Service: "t"}
	user    = driver.Credentials{Delegated: "u"}
)

// fakePDF stands in for pdftotext: it "extracts" whatever follows a
// "TEXT:" marker, and refuses anything without one.
type fakePDF struct{ calls atomic.Int32 }

func (p *fakePDF) ExtractPDF(_ context.Context, pdf []byte) (string, error) {
	p.calls.Add(1)
	_, after, found := bytes.Cut(pdf, []byte("TEXT:"))
	if !bytes.HasPrefix(pdf, []byte("%PDF")) || !found {
		return "", errors.New("syntax error: not a PDF")
	}
	return "  " + string(after) + "\n", nil
}

func TestFactory(t *testing.T) {
	f := always(t, ok(file()))
	d, err := Factory(driver.ConnectionConfig{Getenv: func(k string) string {
		if k == "GDRIVE_API_ORIGIN" {
			return f.srv.URL + "/"
		}
		return ""
	}})
	require.NoError(t, err)
	assert.Equal(t, "gdrive", d.Provider())
	_, err = d.Probe(ctx, scope, user, "FILE1")
	require.NoError(t, err)
	assert.NotEmpty(t, f.calls())

	d, err = Factory(driver.ConnectionConfig{})
	require.NoError(t, err)
	assert.Equal(t, DefaultAPIOrigin, d.(*Driver).apiOrigin)
	assert.IsType(t, &extract.Pdftotext{}, d.(*Driver).pdf)
}

func TestFileTypes(t *testing.T) {
	t.Run("indexes XML, which is already text and needs no parser", func(t *testing.T) {
		f := always(t, ok(files(file(obj{"id": "X", "mimeType": "text/xml"}))))
		page, err := f.driver(Options{}).List(ctx, scope, service, "")
		require.NoError(t, err)
		assert.Contains(t, ids(page.Resources), "X")
	})

	t.Run("indexes Office formats (docx/xlsx/xlsm), which the extractor parses", func(t *testing.T) {
		f := always(t, ok(files(
			file(obj{"id": "O0", "mimeType": "application/vnd.openxmlformats-officedocument.wordprocessingml.document"}),
			file(obj{"id": "O1", "mimeType": "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet"}),
			file(obj{"id": "O2", "mimeType": "application/vnd.ms-excel.sheet.macroEnabled.12"}),
		)))
		page, err := f.driver(Options{}).List(ctx, scope, service, "")
		require.NoError(t, err)
		assert.Equal(t, []string{"O0", "O1", "O2"}, ids(page.Resources))
	})
}

func TestSharedDriveSupport(t *testing.T) {
	t.Run("sends supportsAllDrives on every call and includeItemsFromAllDrives on list queries", func(t *testing.T) {
		f := always(t, ok(files(file())))
		_, err := f.driver(Options{}).List(ctx, scope, service, "")
		require.NoError(t, err)
		calls := f.calls()
		require.NotEmpty(t, calls)
		listed := 0
		for _, c := range calls {
			// Without supportsAllDrives the API refuses Shared Drive items.
			assert.Equal(t, "true", c.query.Get("supportsAllDrives"), c.path)
			if c.path == "/files" {
				listed++
				assert.Equal(t, "true", c.query.Get("includeItemsFromAllDrives"))
			}
		}
		assert.Positive(t, listed)
	})
}

func TestIngestionCredential(t *testing.T) {
	t.Run("mints and uses an access token when the service credential is an SA key", func(t *testing.T) {
		pk, err := rsa.GenerateKey(rand.Reader, 2048)
		require.NoError(t, err)
		der, err := x509.MarshalPKCS8PrivateKey(pk)
		require.NoError(t, err)
		var minted atomic.Int32
		tokens := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			minted.Add(1)
			_, _ = w.Write([]byte(`{"access_token":"ya29.minted","expires_in":3600}`))
		}))
		t.Cleanup(tokens.Close)
		key, _ := json.Marshal(obj{
			"type":         "service_account",
			"client_email": "svc@p.iam.gserviceaccount.com",
			"private_key":  string(pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: der})),
			"token_uri":    tokens.URL,
		})

		f := always(t, ok(files(file())))
		d := f.driver(Options{})
		for range 2 {
			_, err := d.List(ctx, scope, driver.Credentials{Service: string(key)}, "")
			require.NoError(t, err)
		}

		// The key was exchanged for a token ONCE (cached), and Drive was
		// called with the MINTED token — never the key.
		assert.Equal(t, int32(1), minted.Load())
		require.NotEmpty(t, f.calls())
		for _, c := range f.calls() {
			assert.Equal(t, "Bearer ya29.minted", c.auth)
		}
	})

	t.Run("uses a raw access token as-is", func(t *testing.T) {
		f := always(t, ok(files()))
		_, err := f.driver(Options{}).List(ctx, scope, driver.Credentials{Service: "ya29.raw"}, "")
		require.NoError(t, err)
		assert.Equal(t, "Bearer ya29.raw", f.calls()[0].auth)
	})

	t.Run("refuses to list with no credential", func(t *testing.T) {
		d, _ := unreachable(t)
		_, err := d.List(ctx, scope, driver.Credentials{}, "")
		assert.ErrorContains(t, err, "no credential")
	})

	t.Run("accepts an injected credential", func(t *testing.T) {
		f := always(t, ok(files()))
		d := f.driver(Options{Credential: &googleauth.ServiceCredential{}})
		_, err := d.List(ctx, scope, driver.Credentials{Service: "tok"}, "")
		require.NoError(t, err)
	})
}

func TestScopeValidation(t *testing.T) {
	d := New(Options{})
	t.Run("requires a folder", func(t *testing.T) {
		assert.ErrorContains(t, d.ValidateScope(driver.Scope{}), "exactly one of scope.folderID or scope.all")
	})
	t.Run("rejects an id that would break out of the query term", func(t *testing.T) {
		// An apostrophe would end the quote and let the rest read as syntax.
		assert.ErrorContains(t, d.ValidateScope(driver.Scope{FolderID: "x' or '1'='1"}), "illegal")
	})
	t.Run("rejects another provider's unit", func(t *testing.T) {
		assert.ErrorContains(t, d.ValidateScope(driver.Scope{FolderID: "F", Channel: "C"}), "nothing else")
	})
	t.Run("accepts a folder or the wildcard", func(t *testing.T) {
		assert.NoError(t, d.ValidateScope(driver.Scope{FolderID: "a-Z_0"}))
		assert.NoError(t, d.ValidateScope(driver.Scope{All: true}))
	})
}

func TestProbeGranularity(t *testing.T) {
	assert.Equal(t, driver.GranularityResource, New(Options{}).ProbeGranularity())
}

func TestList(t *testing.T) {
	t.Run("skips folders and binaries, which embed as noise", func(t *testing.T) {
		f := always(t, ok(files(
			file(),
			file(obj{"id": "SUB", "mimeType": "application/vnd.google-apps.folder"}),
			file(obj{"id": "IMG", "mimeType": "image/png"}),
			file(obj{"id": "TXT", "mimeType": "text/plain"}),
		)))
		page, err := f.driver(Options{}).List(ctx, scope, service, "")
		require.NoError(t, err)
		assert.Equal(t, []string{"FILE1", "TXT"}, ids(page.Resources))
	})

	t.Run("uses Drive's own revision counter as the version", func(t *testing.T) {
		f := always(t, ok(files(file())))
		page, err := f.driver(Options{}).List(ctx, scope, service, "")
		require.NoError(t, err)
		ref := page.Resources[0]
		assert.Equal(t, "12", ref.Version)
		assert.Equal(t, "2026-09-01T10:00:00Z", ref.UpdatedAt)
		assert.Equal(t, "Architecture decisions", ref.Title)
		assert.Equal(t, "https://docs.google.com/document/d/FILE1/edit", ref.URL)
		assert.Equal(t, &driver.ACL{Principals: []string{}, Permissive: true}, ref.ACL)
	})

	t.Run("accepts a numeric version", func(t *testing.T) {
		f := always(t, ok(files(file(obj{"version": 7, "size": 12}))))
		page, err := f.driver(Options{}).List(ctx, scope, service, "")
		require.NoError(t, err)
		assert.Equal(t, "7", page.Resources[0].Version)
	})

	t.Run("falls back to the id and a built link", func(t *testing.T) {
		f := always(t, ok(files(file(obj{"name": nil, "webViewLink": nil}))))
		page, err := f.driver(Options{}).List(ctx, scope, service, "")
		require.NoError(t, err)
		assert.Equal(t, "FILE1", page.Resources[0].Title)
		assert.Equal(t, "https://drive.google.com/file/d/FILE1/view", page.Resources[0].URL)
	})

	t.Run("carries the page token through as the cursor", func(t *testing.T) {
		f := always(t, ok(obj{"files": []obj{}, "nextPageToken": "tok-2"}))
		page, err := f.driver(Options{}).List(ctx, scope, service, "")
		require.NoError(t, err)
		assert.Equal(t, "tok-2", page.Cursor)
	})

	t.Run("passes the cursor back as the page token", func(t *testing.T) {
		f := always(t, ok(files()))
		_, err := f.driver(Options{PageSize: 9}).List(ctx, scope, service, "tok-2")
		require.NoError(t, err)
		fq := f.fileQueries()
		require.Len(t, fq, 1)
		assert.Equal(t, "tok-2", fq[0].query.Get("pageToken"))
		assert.Equal(t, "9", fq[0].query.Get("pageSize"))
		assert.Equal(t, "('FOLDER1' in parents) and trashed = false", fq[0].q())
	})

	t.Run("returns an empty listing as an empty array", func(t *testing.T) {
		f := always(t, ok(files()))
		page, err := f.driver(Options{}).List(ctx, scope, service, "")
		require.NoError(t, err)
		assert.NotNil(t, page.Resources)
	})
}

func TestScopeEnforcement(t *testing.T) {
	t.Run("accepts a file whose parent IS the folder", func(t *testing.T) {
		f := always(t, ok(file()))
		result, err := f.driver(Options{}).Probe(ctx, scope, user, "FILE1")
		require.NoError(t, err)
		assert.Equal(t, driver.ProbeResult{Allowed: true, Title: "Architecture decisions", URL: "https://docs.google.com/document/d/FILE1/edit", Version: "12"}, result)
		assert.Equal(t, "Bearer u", f.calls()[0].auth)
	})

	t.Run("accepts a file nested deeper, by walking parents up", func(t *testing.T) {
		f := newFake(t, func(r request) reply {
			switch {
			case strings.Contains(r.path, "FILE1"):
				return ok(file(obj{"parents": []string{"MID"}}))
			case strings.Contains(r.path, "MID"):
				return ok(obj{"id": "MID", "parents": []string{"FOLDER1"}})
			}
			return ok(obj{})
		})
		result, err := f.driver(Options{}).Probe(ctx, scope, user, "FILE1")
		require.NoError(t, err)
		assert.True(t, result.Allowed)
	})

	t.Run("refuses a file in another folder", func(t *testing.T) {
		f := always(t, ok(file(obj{"parents": []string{"SOMEONE_ELSE"}})))
		_, err := f.driver(Options{}).Probe(ctx, scope, user, "FILE1")
		assert.True(t, driver.IsDenied(err))
	})

	t.Run("wildcard: accepts a file under any capped folder", func(t *testing.T) {
		f := newFake(t, func(r request) reply {
			switch {
			case strings.Contains(r.path, "FILE1"):
				return ok(file(obj{"parents": []string{"MID"}}))
			case strings.Contains(r.path, "MID"):
				return ok(obj{"id": "MID", "parents": []string{"F2"}})
			}
			return ok(obj{})
		})
		result, err := f.driver(Options{}).Probe(ctx, driver.Scope{All: true, AllowedUnits: []string{"F1", "F2"}}, user, "FILE1")
		require.NoError(t, err)
		assert.True(t, result.Allowed)
	})

	t.Run("wildcard: refuses a file outside the cap, and an uncapped wildcard", func(t *testing.T) {
		f := always(t, ok(file(obj{"parents": []string{"SOMEONE_ELSE"}})))
		_, err := f.driver(Options{}).Probe(ctx, driver.Scope{All: true, AllowedUnits: []string{"F1"}}, user, "FILE1")
		assert.True(t, driver.IsDenied(err), "%v", err)
		f = always(t, ok(file(obj{"parents": []string{"F1"}})))
		_, err = f.driver(Options{}).Probe(ctx, driver.Scope{All: true}, user, "FILE1")
		assert.ErrorContains(t, err, "requires the Connection to cap it")
	})

	t.Run("fails CLOSED when a file reports no parents", func(t *testing.T) {
		f := always(t, ok(file(obj{"parents": nil})))
		_, err := f.driver(Options{}).Probe(ctx, scope, user, "FILE1")
		assert.True(t, driver.IsDenied(err))
	})

	t.Run("fails CLOSED when a parent cannot be read", func(t *testing.T) {
		f := newFake(t, func(r request) reply {
			if strings.Contains(r.path, "FILE1") {
				return ok(file(obj{"parents": []string{"MID"}}))
			}
			return status(500, "")
		})
		_, err := f.driver(Options{}).Probe(ctx, scope, user, "FILE1")
		assert.True(t, driver.IsDenied(err))
	})

	t.Run("terminates on a parent cycle instead of walking forever", func(t *testing.T) {
		f := newFake(t, func(r request) reply {
			switch {
			case strings.Contains(r.path, "FILE1"):
				return ok(file(obj{"parents": []string{"A"}}))
			case strings.HasSuffix(r.path, "/files/A"):
				return ok(obj{"id": "A", "parents": []string{"B"}})
			}
			return ok(obj{"id": "B", "parents": []string{"A"}})
		})
		_, err := f.driver(Options{}).Probe(ctx, scope, user, "FILE1")
		assert.True(t, driver.IsDenied(err))
		// Each folder read once: the cycle is noticed, not walked to the bound.
		assert.Len(t, f.calls(), 3)
	})

	t.Run("gives up past the depth bound", func(t *testing.T) {
		// An endless chain of distinct folders: P0 -> P1 -> P2 ...
		f := newFake(t, func(r request) reply {
			if strings.Contains(r.path, "FILE1") {
				return ok(file(obj{"parents": []string{"P0"}}))
			}
			var n int
			_, _ = fmt.Sscanf(strings.TrimPrefix(r.path, "/files/P"), "%d", &n)
			return ok(obj{"id": fmt.Sprint("P", n), "parents": []string{fmt.Sprint("P", n+1)}})
		})
		_, err := f.driver(Options{}).Probe(ctx, scope, user, "FILE1")
		assert.True(t, driver.IsDenied(err))
		assert.LessOrEqual(t, len(f.calls()), 1+maxFolderDepth)
	})

	t.Run("refuses a probe without a file id or a delegated token", func(t *testing.T) {
		d, _ := unreachable(t)
		_, err := d.Probe(ctx, scope, user, "")
		assert.ErrorContains(t, err, "need a file id")
		_, err = d.Probe(ctx, scope, service, "FILE1")
		assert.ErrorContains(t, err, "delegated token")
	})
}

func TestFetch(t *testing.T) {
	t.Run("EXPORTS a Google Doc, which has no bytes to download", func(t *testing.T) {
		f := newFake(t, func(r request) reply {
			if strings.HasSuffix(r.path, "/export") {
				return text("The decision was to use OIDC.\n")
			}
			return ok(file())
		})
		doc, err := f.driver(Options{}).Fetch(ctx, scope, service, "FILE1")
		require.NoError(t, err)
		assert.Equal(t, "The decision was to use OIDC.", doc.Markdown)
		// Exported text is used verbatim: no extractor ran.
		assert.Empty(t, doc.Extraction)
		var exported bool
		for _, c := range f.calls() {
			if strings.HasSuffix(c.path, "/export") {
				exported = true
				assert.Equal(t, "text/plain", c.query.Get("mimeType"))
			}
		}
		assert.True(t, exported)
	})

	t.Run("exports a spreadsheet as CSV", func(t *testing.T) {
		f := newFake(t, func(r request) reply {
			if strings.HasSuffix(r.path, "/export") {
				return text("a,b")
			}
			return ok(file(obj{"mimeType": "application/vnd.google-apps.spreadsheet"}))
		})
		_, err := f.driver(Options{}).Fetch(ctx, scope, service, "FILE1")
		require.NoError(t, err)
		assert.Equal(t, "text/csv", f.calls()[len(f.calls())-1].query.Get("mimeType"))
	})

	t.Run("downloads a plain text file directly", func(t *testing.T) {
		f := newFake(t, func(r request) reply {
			if r.query.Get("alt") == "media" {
				return text("plain contents")
			}
			return ok(file(obj{"mimeType": "text/plain"}))
		})
		doc, err := f.driver(Options{}).Fetch(ctx, scope, service, "FILE1")
		require.NoError(t, err)
		assert.Equal(t, "plain contents", doc.Markdown)
		assert.Empty(t, doc.Extraction)
	})

	t.Run("prefers the delegated token when a user is reading", func(t *testing.T) {
		f := newFake(t, func(r request) reply {
			if strings.HasSuffix(r.path, "/export") {
				return text("x")
			}
			return ok(file())
		})
		_, err := f.driver(Options{}).Fetch(ctx, scope, driver.Credentials{Service: "svc", Delegated: "user"}, "FILE1")
		require.NoError(t, err)
		for _, c := range f.calls() {
			assert.Equal(t, "Bearer user", c.auth)
		}
	})

	t.Run("refuses a file outside the folder before reading it", func(t *testing.T) {
		f := always(t, ok(file(obj{"parents": []string{"ELSEWHERE"}})))
		_, err := f.driver(Options{}).Fetch(ctx, scope, service, "FILE1")
		assert.True(t, driver.IsDenied(err))
		for _, c := range f.calls() {
			assert.False(t, strings.HasSuffix(c.path, "/export"))
		}
	})

	t.Run("refuses an export past the size bound rather than buffering it", func(t *testing.T) {
		f := newFake(t, func(r request) reply {
			if strings.HasSuffix(r.path, "/export") {
				return text(strings.Repeat("x", MaxTextBytes+1))
			}
			return ok(file())
		})
		_, err := f.driver(Options{}).Fetch(ctx, scope, service, "FILE1")
		assert.True(t, driver.IsPermanent(err), "%v", err)
	})

	t.Run("escapes the file id into the path", func(t *testing.T) {
		f := always(t, status(404, ""))
		_, err := f.driver(Options{}).Fetch(ctx, scope, service, "a/../b")
		assert.True(t, driver.IsDenied(err))
		assert.Equal(t, "/files/a/../b", f.calls()[0].path) // decoded by the server
	})
}

func TestErrorClassification(t *testing.T) {
	probe := func(t *testing.T, r reply) error {
		f := always(t, r)
		_, err := f.driver(Options{}).Probe(ctx, scope, user, "FILE1")
		return err
	}
	t.Run("treats a quota 403 as TRANSIENT, not a denial", func(t *testing.T) {
		// 403 is overloaded in Drive. Reading a quota exhaustion as "you may
		// not" would silently shrink an answer and make retries disagree.
		for _, reason := range []string{"userRateLimitExceeded", "rateLimitExceeded", "quotaExceeded"} {
			err := probe(t, status(403, `{"error":{"errors":[{"reason":"`+reason+`"}]}}`))
			assert.True(t, driver.IsTransient(err), "%s: %v", reason, err)
		}
	})
	t.Run("treats a permission 403 as a denial", func(t *testing.T) {
		err := probe(t, status(403, `{"error":{"errors":[{"reason":"insufficientPermissions"}]}}`))
		assert.True(t, driver.IsDenied(err))
		assert.ErrorContains(t, err, "insufficientPermissions")
	})
	t.Run("bounds the 403 detail it quotes", func(t *testing.T) {
		err := probe(t, status(403, strings.Repeat("y", 5000)))
		assert.Less(t, len(err.Error()), 300)
	})
	t.Run("treats 404 as a denial", func(t *testing.T) {
		assert.True(t, driver.IsDenied(probe(t, status(404, ""))))
	})
	t.Run("treats 401 as permanent", func(t *testing.T) {
		assert.True(t, driver.IsPermanent(probe(t, status(401, ""))))
	})
	t.Run("treats 5xx as transient", func(t *testing.T) {
		assert.True(t, driver.IsTransient(probe(t, status(503, ""))))
	})
	t.Run("treats 429 as transient", func(t *testing.T) {
		assert.True(t, driver.IsTransient(probe(t, status(429, ""))))
	})
	t.Run("treats an unreadable body as transient", func(t *testing.T) {
		assert.True(t, driver.IsTransient(probe(t, text("<html>"))))
	})
	t.Run("treats an unreachable Drive as transient, without echoing the token", func(t *testing.T) {
		srv := httptest.NewServer(http.NotFoundHandler())
		origin := srv.URL
		srv.Close()
		_, err := New(Options{APIOrigin: origin}).Probe(ctx, scope, driver.Credentials{Delegated: "secret-token"}, "FILE1")
		assert.True(t, driver.IsTransient(err))
		assert.NotContains(t, err.Error(), "secret-token")
	})
	t.Run("refuses a metadata response past the size bound", func(t *testing.T) {
		err := probe(t, text(`{"id":"`+strings.Repeat("x", MaxJSONBytes)+`"}`))
		assert.True(t, driver.IsPermanent(err), "%v", err)
	})
}

func TestSearchAsUser(t *testing.T) {
	f1 := driver.Scope{FolderID: "F1"}

	t.Run("escapes an apostrophe rather than letting it close the query literal", func(t *testing.T) {
		f := always(t, ok(files()))
		_, err := f.driver(Options{}).SearchAsUser(ctx, user, f1, `the client's brief \ end`, 10)
		require.NoError(t, err)
		q := f.calls()[0].q()
		assert.Equal(t, `fullText contains 'the client\'s brief \\ end' and trashed = false`, q)
		assert.Equal(t, "100", f.calls()[0].query.Get("pageSize"))
		assert.Equal(t, "true", f.calls()[0].query.Get("includeItemsFromAllDrives"))
	})

	t.Run("keeps only files whose parent chain reaches the scoped folder", func(t *testing.T) {
		// `'<id>' in parents` is one level and the corpus is recursive, so the
		// query cannot express the bound; the walk does.
		f := newFake(t, func(r request) reply {
			switch {
			case strings.Contains(r.q(), "fullText"):
				return ok(files(
					obj{"id": "inside", "name": "Brief", "mimeType": "text/plain", "parents": []string{"SUB"}},
					obj{"id": "outside", "name": "Other", "mimeType": "text/plain", "parents": []string{"ELSEWHERE"}},
					obj{"id": "binary", "name": "Pic", "mimeType": "image/png", "parents": []string{"F1"}},
				))
			case strings.HasSuffix(r.path, "/files/SUB"):
				return ok(obj{"id": "SUB", "parents": []string{"F1"}})
			case strings.HasSuffix(r.path, "/files/ELSEWHERE"):
				return ok(obj{"id": "ELSEWHERE", "parents": []string{}})
			}
			return ok(obj{})
		})
		hits, err := f.driver(Options{}).SearchAsUser(ctx, user, f1, "brief", 10)
		require.NoError(t, err)
		assert.Equal(t, []string{"inside"}, hitIDs(hits))
		for _, c := range f.calls() {
			assert.Equal(t, "Bearer u", c.auth)
		}
	})

	t.Run("stops at the limit", func(t *testing.T) {
		f := always(t, ok(files(
			obj{"id": "a", "mimeType": "text/plain", "parents": []string{"F1"}},
			obj{"id": "b", "mimeType": "text/plain", "parents": []string{"F1"}},
		)))
		hits, err := f.driver(Options{}).SearchAsUser(ctx, user, f1, "x", 1)
		require.NoError(t, err)
		assert.Equal(t, []string{"a"}, hitIDs(hits))
		assert.Equal(t, "10", f.calls()[0].query.Get("pageSize"))
	})

	t.Run("refuses the service credential", func(t *testing.T) {
		d, _ := unreachable(t)
		_, err := d.SearchAsUser(ctx, service, f1, "x", 10)
		assert.ErrorContains(t, err, "delegated token")
		assert.True(t, driver.IsDenied(err))
	})

	t.Run("returns nothing for an empty query without asking Drive", func(t *testing.T) {
		d, f := unreachable(t)
		hits, err := d.SearchAsUser(ctx, user, f1, "  ", 10)
		require.NoError(t, err)
		assert.Empty(t, hits)
		assert.Empty(t, f.calls())
	})
}

var parentTerm = regexp.MustCompile(`'([^']+)' in parents`)

type treeFile struct {
	id, modified, mime string
	parents            []string
}

// wideTree: F1 holds 40 subfolders, so the tree is 41 folders and the file
// query must split into two batches. Each batch answers with the files whose
// parent it names, newest first, the way Drive's orderBy would.
func wideTree(t *testing.T, tf ...treeFile) *fakeDrive {
	subs := make([]obj, 40)
	for i := range subs {
		subs[i] = obj{"id": fmt.Sprint("S", i)}
	}
	return newFake(t, func(r request) reply {
		if r.isFolderWalk() {
			if m := parentTerm.FindStringSubmatch(r.q()); m != nil && m[1] == "F1" {
				return ok(obj{"files": subs})
			}
			return ok(files())
		}
		named := map[string]bool{}
		for _, m := range parentTerm.FindAllStringSubmatch(r.q(), -1) {
			named[m[1]] = true
		}
		var out []treeFile
		for _, f := range tf {
			for _, p := range f.parents {
				if named[p] {
					out = append(out, f)
					break
				}
			}
		}
		sort.SliceStable(out, func(a, b int) bool { return out[a].modified > out[b].modified })
		answer := []obj{}
		for _, f := range out {
			mime := f.mime
			if mime == "" {
				mime = "text/plain"
			}
			answer = append(answer, obj{"id": f.id, "name": f.id, "mimeType": mime, "parents": f.parents, "modifiedTime": f.modified})
		}
		return ok(obj{"files": answer})
	})
}

func TestQueryAsUser(t *testing.T) {
	f1 := driver.Scope{FolderID: "F1"}

	t.Run("with no filters, asks Drive for the folder tree's files, newest first, as the caller", func(t *testing.T) {
		f := wideTree(t)
		_, err := f.driver(Options{}).QueryAsUser(ctx, driver.Credentials{Delegated: "user-token"}, f1, driver.SourceQuery{})
		require.NoError(t, err)

		queries := f.fileQueries()
		require.NotEmpty(t, queries)
		var named []string
		for _, r := range queries {
			assert.Equal(t, "modifiedTime desc", r.query.Get("orderBy"))
			assert.Equal(t, "true", r.query.Get("includeItemsFromAllDrives"))
			assert.Regexp(t, `^\('[^']+' in parents( or '[^']+' in parents)*\) and .*trashed = false$`, r.q())
			for _, m := range parentTerm.FindAllStringSubmatch(r.q(), -1) {
				named = append(named, m[1])
			}
		}
		// Every folder in the tree is named exactly once across the batches.
		want := []string{"F1"}
		for i := range 40 {
			want = append(want, fmt.Sprint("S", i))
		}
		assert.ElementsMatch(t, want, named)

		// Run on the CALLER's token, folder walk included.
		for _, c := range f.calls() {
			assert.Equal(t, "Bearer user-token", c.auth)
		}
	})

	t.Run("batches a wide tree's parent clause rather than sending it in one query", func(t *testing.T) {
		f := wideTree(t)
		_, err := f.driver(Options{}).QueryAsUser(ctx, user, f1, driver.SourceQuery{})
		require.NoError(t, err)
		assert.Len(t, f.fileQueries(), 2)
	})

	t.Run("writes every filter as a Drive clause on every batch, still inside the tree", func(t *testing.T) {
		f := wideTree(t)
		_, err := f.driver(Options{}).QueryAsUser(ctx, user, f1, driver.SourceQuery{
			Text: "budget", Title: "Q3", Author: "ana@example.com", After: "2026-03-01", Before: "2026-04-01", Type: "spreadsheet", Sort: "oldest",
		})
		require.NoError(t, err)
		queries := f.fileQueries()
		require.Len(t, queries, 2)
		for _, r := range queries {
			q := r.q()
			assert.Regexp(t, `^\('[^']+' in parents( or '[^']+' in parents)*\) and `, q)
			assert.Equal(t,
				"mimeType != 'application/vnd.google-apps.folder' and trashed = false and "+
					"fullText contains 'budget' and name contains 'Q3' and "+
					"modifiedTime >= '2026-03-01T00:00:00' and modifiedTime < '2026-04-01T00:00:00' and "+
					"mimeType = 'application/vnd.google-apps.spreadsheet' and 'ana@example.com' in owners",
				regexp.MustCompile(`^\([^)]*\) and `).ReplaceAllString(q, ""))
			assert.Equal(t, "modifiedTime asc", r.query.Get("orderBy"))
		}
	})

	for typ, mime := range map[string]string{
		"document":     "application/vnd.google-apps.document",
		"presentation": "application/vnd.google-apps.presentation",
		"pdf":          "application/pdf",
	} {
		t.Run("maps type "+typ+" to its mimeType", func(t *testing.T) {
			f := wideTree(t)
			_, err := f.driver(Options{}).QueryAsUser(ctx, user, f1, driver.SourceQuery{Type: typ})
			require.NoError(t, err)
			assert.Contains(t, f.fileQueries()[0].q(), "and mimeType = '"+mime+"'")
		})
	}

	t.Run("escapes quotes and backslashes in every caller-supplied string", func(t *testing.T) {
		f := wideTree(t)
		_, err := f.driver(Options{}).QueryAsUser(ctx, user, f1, driver.SourceQuery{Text: "it's", Title: `a\b`, Author: "o'brien@example.com"})
		require.NoError(t, err)
		q := f.fileQueries()[0].q()
		assert.Contains(t, q, `fullText contains 'it\'s'`)
		assert.Contains(t, q, `name contains 'a\\b'`)
		assert.Contains(t, q, `'o\'brien@example.com' in owners`)
	})

	t.Run("keeps Drive's relevance order when there are words and no sort was asked for", func(t *testing.T) {
		// No orderBy (naming one would replace relevance), and no re-sort.
		tree := wideTree(t,
			treeFile{id: "older-but-better", parents: []string{"F1"}, modified: "2026-01-01T00:00:00Z"},
			treeFile{id: "newer", parents: []string{"F1"}, modified: "2026-09-01T00:00:00Z"})
		// wideTree answers newest first; reverse it to stand in for a rank.
		ranked := newFake(t, func(r request) reply {
			res, err := http.Get(tree.srv.URL + r.path + "?" + r.query.Encode())
			require.NoError(t, err)
			defer res.Body.Close()
			var body struct {
				Files []obj `json:"files"`
			}
			require.NoError(t, json.NewDecoder(res.Body).Decode(&body))
			for i, j := 0, len(body.Files)-1; i < j; i, j = i+1, j-1 {
				body.Files[i], body.Files[j] = body.Files[j], body.Files[i]
			}
			return ok(obj{"files": body.Files})
		})
		result, err := ranked.driver(Options{}).QueryAsUser(ctx, user, f1, driver.SourceQuery{Text: "budget"})
		require.NoError(t, err)
		for _, r := range ranked.fileQueries() {
			assert.False(t, r.query.Has("orderBy"))
		}
		assert.Equal(t, []string{"older-but-better", "newer"}, hitIDs(result.Hits))
	})

	t.Run("treats relevance without words as newest", func(t *testing.T) {
		f := wideTree(t)
		_, err := f.driver(Options{}).QueryAsUser(ctx, user, f1, driver.SourceQuery{Sort: "relevance"})
		require.NoError(t, err)
		assert.Equal(t, "modifiedTime desc", f.fileQueries()[0].query.Get("orderBy"))
	})

	for _, c := range []struct {
		query       driver.SourceQuery
		unsupported []string
	}{
		{driver.SourceQuery{Author: "Ana Lopez"}, []string{"author"}},
		{driver.SourceQuery{Type: "page"}, []string{"type"}},
		{driver.SourceQuery{Type: "blogpost"}, []string{"type"}},
		{driver.SourceQuery{Type: "message", Author: "ana"}, []string{"author", "type"}},
	} {
		t.Run(fmt.Sprintf("refuses %+v rather than ignoring it, without calling Drive", c.query), func(t *testing.T) {
			d, f := unreachable(t)
			result, err := d.QueryAsUser(ctx, user, f1, c.query)
			require.NoError(t, err)
			assert.Equal(t, driver.QueryResult{Hits: []driver.SearchHit{}, Unsupported: c.unsupported}, result)
			assert.Empty(t, f.calls())
		})
	}

	t.Run("rejects a malformed date rather than writing it into the query", func(t *testing.T) {
		d, f := unreachable(t)
		_, err := d.QueryAsUser(ctx, user, f1, driver.SourceQuery{After: "2026-1-1"})
		var invalid *driver.QueryValidationError
		require.ErrorAs(t, err, &invalid)
		assert.Contains(t, err.Error(), "YYYY-MM-DD")
		assert.Empty(t, f.calls())
	})

	t.Run("merges the batches oldest first when asked", func(t *testing.T) {
		f := wideTree(t,
			treeFile{id: "new-top", parents: []string{"F1"}, modified: "2026-09-01T00:00:00Z"},
			treeFile{id: "oldest-deep", parents: []string{"S39"}, modified: "2025-01-01T00:00:00Z"},
			treeFile{id: "mid", parents: []string{"S2"}, modified: "2026-02-01T00:00:00Z"},
			treeFile{id: "undated", parents: []string{"S3"}})
		// wideTree answers newest first regardless of orderBy; the merge must
		// still re-sort, with an undated file LAST.
		result, err := f.driver(Options{}).QueryAsUser(ctx, user, f1, driver.SourceQuery{Sort: "oldest"})
		require.NoError(t, err)
		assert.Equal(t, []string{"oldest-deep", "mid", "new-top", "undated"}, hitIDs(result.Hits))
	})

	t.Run("merges the batches newest first, capped at the limit, with updatedAt on every hit", func(t *testing.T) {
		// The newest file lives in the SECOND batch; a merge that concatenated
		// without re-sorting would put it last.
		f := wideTree(t,
			treeFile{id: "old-top", parents: []string{"F1"}, modified: "2026-01-01T00:00:00Z"},
			treeFile{id: "mid-sub", parents: []string{"S5"}, modified: "2026-05-01T00:00:00Z"},
			treeFile{id: "newest-deep", parents: []string{"S39"}, modified: "2026-09-30T00:00:00Z"},
			treeFile{id: "second-deep", parents: []string{"S35"}, modified: "2026-08-01T00:00:00Z"},
			treeFile{id: "photo", parents: []string{"S1"}, modified: "2026-10-01T00:00:00Z", mime: "image/png"})
		result, err := f.driver(Options{}).QueryAsUser(ctx, user, f1, driver.SourceQuery{Limit: 3})
		require.NoError(t, err)
		// The image is newest of all but not indexable, so it is not a hit.
		assert.Equal(t, []string{"newest-deep", "second-deep", "mid-sub"}, hitIDs(result.Hits))
		var times []string
		for _, h := range result.Hits {
			times = append(times, h.UpdatedAt)
		}
		assert.Equal(t, []string{"2026-09-30T00:00:00Z", "2026-08-01T00:00:00Z", "2026-05-01T00:00:00Z"}, times)
		for _, r := range f.fileQueries() {
			assert.Equal(t, "9", r.query.Get("pageSize"))
		}
	})

	t.Run("fails the query when any batch fails", func(t *testing.T) {
		f := newFake(t, func(r request) reply {
			if r.isFolderWalk() {
				return ok(files())
			}
			return status(503, "")
		})
		_, err := f.driver(Options{}).QueryAsUser(ctx, user, f1, driver.SourceQuery{})
		assert.True(t, driver.IsTransient(err))
	})

	t.Run("refuses the service credential", func(t *testing.T) {
		d, f := unreachable(t)
		_, err := d.QueryAsUser(ctx, service, f1, driver.SourceQuery{})
		assert.ErrorContains(t, err, "delegated token")
		assert.Empty(t, f.calls())
	})
}

// tree answers folder walks from children and the file query with fs.
func tree(t *testing.T, children map[string][]obj, fs ...obj) *fakeDrive {
	return newFake(t, func(r request) reply {
		if r.isFolderWalk() {
			parent := ""
			if m := parentTerm.FindStringSubmatch(r.q()); m != nil {
				parent = m[1]
			}
			kids := children[parent]
			if kids == nil {
				kids = []obj{}
			}
			return ok(obj{"files": kids})
		}
		if fs == nil {
			fs = []obj{}
		}
		return ok(obj{"files": fs})
	})
}

func TestRecursiveListing(t *testing.T) {
	f1 := driver.Scope{FolderID: "F1"}

	t.Run("lists files in SUBFOLDERS, not just direct children", func(t *testing.T) {
		// Found live: two of two nested documents were missing.
		f := tree(t, map[string][]obj{"F1": {{"id": "SUB"}}},
			obj{"id": "top", "name": "Top", "mimeType": "text/plain", "parents": []string{"F1"}},
			obj{"id": "nested", "name": "Nested", "mimeType": "text/plain", "parents": []string{"SUB"}})
		page, err := f.driver(Options{}).List(ctx, f1, service, "")
		require.NoError(t, err)
		assert.Equal(t, []string{"top", "nested"}, ids(page.Resources))
		fq := f.fileQueries()
		require.Len(t, fq, 1)
		assert.Equal(t, "('F1' in parents or 'SUB' in parents) and trashed = false", fq[0].q())
	})

	t.Run("enumerates the tree once per sync, not once per page", func(t *testing.T) {
		f := tree(t, map[string][]obj{"F1": {{"id": "SUB"}}})
		d := f.driver(Options{})
		_, err := d.List(ctx, f1, service, "")
		require.NoError(t, err)
		first := len(f.calls())
		_, err = d.List(ctx, f1, service, "page-2")
		require.NoError(t, err)
		// The second page costs exactly one call: the file query.
		assert.Equal(t, 1, len(f.calls())-first)
	})

	t.Run("does not loop on a cycle", func(t *testing.T) {
		f := tree(t, map[string][]obj{"F1": {{"id": "SUB"}}, "SUB": {{"id": "F1"}}})
		page, err := f.driver(Options{}).List(ctx, f1, service, "")
		require.NoError(t, err)
		assert.Empty(t, page.Resources)
	})

	t.Run("refuses a tree too wide to express, rather than truncating it", func(t *testing.T) {
		many := make([]obj, 250)
		for i := range many {
			many[i] = obj{"id": fmt.Sprint("f", i)}
		}
		f := tree(t, map[string][]obj{"F1": many})
		_, err := f.driver(Options{}).List(ctx, f1, service, "")
		assert.True(t, driver.IsPermanent(err))
		assert.ErrorContains(t, err, "narrower folder")
	})

	t.Run("stops walking rather than spinning when a page token never clears", func(t *testing.T) {
		f := newFake(t, func(r request) reply {
			if r.isFolderWalk() {
				return ok(obj{"files": []obj{}, "nextPageToken": "never-ends"})
			}
			return ok(files())
		})
		_, err := f.driver(Options{}).List(ctx, f1, service, "")
		require.NoError(t, err)
		assert.Len(t, f.calls(), maxTreePages+1)
	})

	t.Run("follows a folder page token", func(t *testing.T) {
		f := newFake(t, func(r request) reply {
			if r.isFolderWalk() {
				if strings.Contains(r.q(), "'F1' in parents") && r.query.Get("pageToken") == "" {
					return ok(obj{"files": []obj{{"id": "A"}}, "nextPageToken": "p2"})
				}
				if strings.Contains(r.q(), "'F1' in parents") {
					return ok(obj{"files": []obj{{"id": "B"}}})
				}
				return ok(files())
			}
			return ok(files())
		})
		_, err := f.driver(Options{}).List(ctx, f1, service, "")
		require.NoError(t, err)
		assert.Equal(t, "('F1' in parents or 'A' in parents or 'B' in parents) and trashed = false", f.fileQueries()[0].q())
	})

	t.Run("never quotes a folder id that could break out of the query", func(t *testing.T) {
		f := tree(t, map[string][]obj{"F1": {{"id": "x' or 'a"}, {"id": "OK"}}})
		_, err := f.driver(Options{}).List(ctx, f1, service, "")
		require.NoError(t, err)
		assert.Equal(t, "('F1' in parents or 'OK' in parents) and trashed = false", f.fileQueries()[0].q())
	})
}

// minimalPDF is a PDF to the fake extractor: the real pdftotext path is
// covered by the extract package's own tests and the e2e fidelity spec.
const minimalPDF = "%PDF-1.4\nTEXT:Statement of Work: GLOBEX delivery"

// pdfDrive serves meta for metadata and bytes for alt=media.
func pdfDrive(t *testing.T, meta obj, data string) *fakeDrive {
	return newFake(t, func(r request) reply {
		if r.query.Get("alt") == "media" {
			return reply{status: 200, raw: []byte(data)}
		}
		if r.path == "/files" {
			return ok(files(meta))
		}
		return ok(meta)
	})
}

var pdfMeta = obj{"id": "pdf1", "name": "SOW.pdf", "mimeType": "application/pdf", "parents": []string{"F1"}, "size": "12345"}

func TestPDFExtraction(t *testing.T) {
	f1 := driver.Scope{FolderID: "F1"}

	t.Run("indexes a PDF instead of dropping it, and says which extractor read it", func(t *testing.T) {
		f := pdfDrive(t, pdfMeta, minimalPDF)
		pdf := &fakePDF{}
		doc, err := f.driver(Options{PDF: pdf}).Fetch(ctx, f1, service, "pdf1")
		require.NoError(t, err)
		assert.Equal(t, "Statement of Work: GLOBEX delivery", doc.Markdown)
		assert.Equal(t, extract.PDFVersion, doc.Extraction)
		assert.Equal(t, int32(1), pdf.calls.Load())
	})

	t.Run("lists PDFs as indexable", func(t *testing.T) {
		f := pdfDrive(t, pdfMeta, minimalPDF)
		page, err := f.driver(Options{}).List(ctx, f1, service, "")
		require.NoError(t, err)
		assert.Equal(t, []string{"pdf1"}, ids(page.Resources))
	})

	t.Run("refuses an oversized PDF before downloading it", func(t *testing.T) {
		big := obj{}
		for k, v := range pdfMeta {
			big[k] = v
		}
		big["size"] = fmt.Sprint(64 * 1024 * 1024)
		f := pdfDrive(t, big, minimalPDF)
		pdf := &fakePDF{}
		_, err := f.driver(Options{PDF: pdf}).Fetch(ctx, f1, service, "pdf1")
		assert.True(t, driver.IsPermanent(err))
		assert.Regexp(t, `is 64MB, over the 25MB limit for PDF extraction`, err.Error())
		assert.False(t, f.downloaded())
		assert.Zero(t, pdf.calls.Load())
	})

	t.Run("refuses a PDF that is bigger than Drive reported, without buffering it all", func(t *testing.T) {
		f := pdfDrive(t, pdfMeta, "%PDF"+strings.Repeat("x", extract.DefaultMaxPDFBytes))
		pdf := &fakePDF{}
		_, err := f.driver(Options{PDF: pdf}).Fetch(ctx, f1, service, "pdf1")
		assert.True(t, driver.IsPermanent(err), "%v", err)
		assert.Zero(t, pdf.calls.Load())
	})

	t.Run("treats an unparseable PDF as permanent, not retryable", func(t *testing.T) {
		f := pdfDrive(t, pdfMeta, "not a pdf at all")
		_, err := f.driver(Options{PDF: &fakePDF{}}).Fetch(ctx, f1, service, "pdf1")
		assert.True(t, driver.IsPermanent(err))
		assert.ErrorContains(t, err, "could not be parsed as a PDF")
	})

	t.Run("does not blame the file when the caller gave up", func(t *testing.T) {
		f := pdfDrive(t, pdfMeta, minimalPDF)
		cctx, cancel := context.WithCancel(ctx)
		d := f.driver(Options{PDF: cancelling{cancel}})
		_, err := d.Fetch(cctx, f1, service, "pdf1")
		assert.False(t, driver.IsPermanent(err))
		assert.True(t, driver.IsTransient(err))
	})

	t.Run("names the types it skipped rather than dropping them silently", func(t *testing.T) {
		f := tree(t, nil,
			obj{"id": "a", "name": "clip.mp4", "mimeType": "video/mp4", "parents": []string{"F1"}},
			obj{"id": "b", "name": "art.psd", "mimeType": "image/vnd.adobe.photoshop", "parents": []string{"F1"}},
			obj{"id": "c", "name": "clip2.mp4", "mimeType": "video/mp4", "parents": []string{"F1"}},
			obj{"id": "d", "name": "mystery", "parents": []string{"F1"}})
		var logged []string
		d := f.driver(Options{Logf: func(format string, args ...any) { logged = append(logged, fmt.Sprintf(format, args...)) }})
		page, err := d.List(ctx, f1, service, "")
		require.NoError(t, err)
		assert.Empty(t, page.Resources)
		assert.Equal(t, []string{"gdrive: not indexed, unsupported type: 2x video/mp4, 1x image/vnd.adobe.photoshop, 1x unknown"}, logged)
	})

	t.Run("does not announce skipped FOLDERS, which are traversed rather than dropped", func(t *testing.T) {
		f := tree(t, nil, obj{"id": "sub", "mimeType": "application/vnd.google-apps.folder", "parents": []string{"F1"}})
		var logged []string
		d := f.driver(Options{Logf: func(format string, args ...any) { logged = append(logged, fmt.Sprintf(format, args...)) }})
		_, err := d.List(ctx, f1, service, "")
		require.NoError(t, err)
		assert.Empty(t, logged)
	})
}

type cancelling struct{ cancel context.CancelFunc }

func (c cancelling) ExtractPDF(ctx context.Context, _ []byte) (string, error) {
	c.cancel()
	return "", ctx.Err()
}

// zipOf builds a zip archive of name -> content.
func zipOf(t *testing.T, parts map[string]string) []byte {
	t.Helper()
	var buf bytes.Buffer
	zw := zip.NewWriter(&buf)
	for name, content := range parts {
		w, err := zw.Create(name)
		require.NoError(t, err)
		_, err = w.Write([]byte(content))
		require.NoError(t, err)
	}
	require.NoError(t, zw.Close())
	return buf.Bytes()
}

func TestOfficeExtraction(t *testing.T) {
	f1 := driver.Scope{FolderID: "F1"}
	docxMime := "application/vnd.openxmlformats-officedocument.wordprocessingml.document"
	xlsxMime := "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet"
	docx := zipOf(t, map[string]string{
		"word/document.xml": `<?xml version="1.0"?><w:document xmlns:w="http://schemas.openxmlformats.org/wordprocessingml/2006/main"><w:body><w:p><w:r><w:t>Scope of work</w:t></w:r></w:p></w:body></w:document>`,
	})
	xlsx := zipOf(t, map[string]string{
		"xl/sharedStrings.xml":     `<?xml version="1.0"?><sst xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main"><si><t>Rate</t></si></sst>`,
		"xl/worksheets/sheet1.xml": `<?xml version="1.0"?><worksheet xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main"><sheetData><row r="1"><c r="A1" t="s"><v>0</v></c><c r="B1"><v>150</v></c></row></sheetData></worksheet>`,
	})
	office := func(mime string, data []byte, size string) *fakeDrive {
		return newFake(t, func(r request) reply {
			if r.query.Get("alt") == "media" {
				return reply{status: 200, raw: data}
			}
			return ok(obj{"id": "o1", "name": "SOW", "mimeType": mime, "parents": []string{"F1"}, "size": size})
		})
	}

	t.Run("extracts a docx, and says which extractor read it", func(t *testing.T) {
		doc, err := office(docxMime, docx, "100").driver(Options{}).Fetch(ctx, f1, service, "o1")
		require.NoError(t, err)
		assert.Contains(t, doc.Markdown, "Scope of work")
		assert.Equal(t, extract.DOCXVersion, doc.Extraction)
	})

	t.Run("extracts an xlsx and an xlsm, and says which extractor read them", func(t *testing.T) {
		for _, mime := range []string{xlsxMime, "application/vnd.ms-excel.sheet.macroEnabled.12"} {
			doc, err := office(mime, xlsx, "100").driver(Options{}).Fetch(ctx, f1, service, "o1")
			require.NoError(t, err)
			assert.Contains(t, doc.Markdown, "Rate")
			assert.Contains(t, doc.Markdown, "150")
			assert.Equal(t, extract.XLSXVersion, doc.Extraction)
		}
	})

	t.Run("refuses an oversized Office file before downloading it", func(t *testing.T) {
		f := office(docxMime, docx, fmt.Sprint(30*1024*1024))
		_, err := f.driver(Options{}).Fetch(ctx, f1, service, "o1")
		assert.True(t, driver.IsPermanent(err))
		assert.ErrorContains(t, err, "over the 25MB limit for Office extraction")
		assert.False(t, f.downloaded())
	})

	t.Run("treats a file that is not a zip as permanent", func(t *testing.T) {
		_, err := office(docxMime, []byte("not a zip"), "9").driver(Options{}).Fetch(ctx, f1, service, "o1")
		assert.True(t, driver.IsPermanent(err))
		assert.ErrorContains(t, err, "not a readable docx (unzip failed)")
	})

	t.Run("treats a zip with broken XML as permanent", func(t *testing.T) {
		broken := zipOf(t, map[string]string{"word/document.xml": "<w:document><w:body><w:p"})
		_, err := office(docxMime, broken, "9").driver(Options{}).Fetch(ctx, f1, service, "o1")
		assert.True(t, driver.IsPermanent(err), "%v", err)
	})
}

func shortcut(over ...obj) obj {
	m := obj{
		"id":              "sc1",
		"name":            "Notes by Gemini",
		"mimeType":        "application/vnd.google-apps.shortcut",
		"parents":         []string{"F1"},
		"shortcutDetails": obj{"targetId": "doc1", "targetMimeType": "application/vnd.google-apps.document"},
	}
	for _, o := range over {
		for k, v := range o {
			m[k] = v
		}
	}
	return m
}

// shortcutDrive answers the folder walk, the file listing, then per-id
// metadata and content.
func shortcutDrive(t *testing.T, listed []obj, targets map[string]any) *fakeDrive {
	return newFake(t, func(r request) reply {
		if r.isFolderWalk() {
			return ok(files())
		}
		if r.q() != "" {
			return ok(obj{"files": listed})
		}
		for id, meta := range targets {
			if strings.HasPrefix(r.path, "/files/"+id) {
				if r.query.Get("alt") == "media" || strings.HasSuffix(r.path, "/export") {
					return text("target body")
				}
				if res, isReply := meta.(reply); isReply {
					return res
				}
				return ok(meta)
			}
		}
		return ok(obj{})
	})
}

func TestShortcuts(t *testing.T) {
	f1 := driver.Scope{FolderID: "F1"}

	t.Run("indexes a shortcut to a document, instead of skipping it", func(t *testing.T) {
		f := shortcutDrive(t, []obj{shortcut()}, map[string]any{"doc1": obj{"id": "doc1", "version": "9"}})
		page, err := f.driver(Options{}).List(ctx, f1, service, "")
		require.NoError(t, err)
		assert.Equal(t, []string{"sc1"}, ids(page.Resources))
	})

	t.Run("still skips a shortcut to something unindexable", func(t *testing.T) {
		f := shortcutDrive(t, []obj{shortcut(obj{"id": "sc2", "shortcutDetails": obj{"targetId": "vid1", "targetMimeType": "video/mp4"}})}, nil)
		page, err := f.driver(Options{}).List(ctx, f1, service, "")
		require.NoError(t, err)
		assert.Empty(t, page.Resources)
	})

	t.Run("skips a shortcut with no target type", func(t *testing.T) {
		f := shortcutDrive(t, []obj{shortcut(obj{"shortcutDetails": nil})}, nil)
		page, err := f.driver(Options{}).List(ctx, f1, service, "")
		require.NoError(t, err)
		assert.Empty(t, page.Resources)
	})

	t.Run("keeps the SHORTCUT's id, because that is what lives in the folder", func(t *testing.T) {
		f := shortcutDrive(t, []obj{shortcut()}, map[string]any{"doc1": obj{"id": "doc1", "version": "9"}})
		page, err := f.driver(Options{}).List(ctx, f1, service, "")
		require.NoError(t, err)
		assert.Equal(t, "sc1", page.Resources[0].ID)
	})

	t.Run("takes the TARGET's version, so an edit is noticed", func(t *testing.T) {
		f := shortcutDrive(t, []obj{shortcut(obj{"version": "1"})}, map[string]any{
			"doc1": obj{"id": "doc1", "version": "42", "modifiedTime": "2026-09-26T00:00:00Z"},
		})
		page, err := f.driver(Options{}).List(ctx, f1, service, "")
		require.NoError(t, err)
		assert.Equal(t, "42", page.Resources[0].Version)
		assert.Equal(t, "2026-09-26T00:00:00Z", page.Resources[0].UpdatedAt)
	})

	t.Run("reads the target's content, not the shortcut's", func(t *testing.T) {
		f := shortcutDrive(t, []obj{shortcut()}, map[string]any{
			"sc1":  shortcut(),
			"doc1": obj{"id": "doc1", "mimeType": "text/plain", "parents": []string{"ELSEWHERE"}},
		})
		doc, err := f.driver(Options{}).Fetch(ctx, f1, service, "sc1")
		require.NoError(t, err)
		assert.Equal(t, "target body", doc.Markdown)
		// Cited as the shortcut, which is what the corpus holds.
		assert.Equal(t, "sc1", doc.ID)
	})

	t.Run("reports the extractor of a shortcut's PDF target", func(t *testing.T) {
		f := newFake(t, func(r request) reply {
			switch {
			case strings.HasPrefix(r.path, "/files/sc1"):
				return ok(shortcut(obj{"shortcutDetails": obj{"targetId": "pdfT", "targetMimeType": "application/pdf"}}))
			case r.query.Get("alt") == "media":
				return text(minimalPDF)
			}
			return ok(obj{"id": "pdfT", "mimeType": "application/pdf", "size": "10"})
		})
		doc, err := f.driver(Options{PDF: &fakePDF{}}).Fetch(ctx, f1, service, "sc1")
		require.NoError(t, err)
		assert.Equal(t, extract.PDFVersion, doc.Extraction)
	})

	t.Run("follows a shortcut once, never a chain", func(t *testing.T) {
		// A target that claims to be a shortcut itself is read as what its
		// mime type says, not followed: a hostile chain could loop forever.
		f := newFake(t, func(r request) reply {
			switch {
			case strings.HasSuffix(r.path, "/export"):
				return text("loop body")
			case strings.HasPrefix(r.path, "/files/sc1"):
				return ok(shortcut(obj{"shortcutDetails": obj{"targetId": "sc1", "targetMimeType": "application/vnd.google-apps.document"}}))
			}
			return ok(obj{})
		})
		_, err := f.driver(Options{}).Fetch(ctx, f1, service, "sc1")
		require.NoError(t, err)
		assert.LessOrEqual(t, len(f.calls()), 3)
	})

	t.Run("keeps the resource when the target's metadata cannot be read", func(t *testing.T) {
		// Dropping it would make the shortcut silently never appear.
		f := shortcutDrive(t, []obj{shortcut(obj{"version": "1"})}, map[string]any{"doc1": status(404, "")})
		page, err := f.driver(Options{}).List(ctx, f1, service, "")
		require.NoError(t, err)
		assert.Equal(t, []string{"sc1"}, ids(page.Resources))
		assert.Equal(t, "1", page.Resources[0].Version)
	})
}

func TestWildcardScope(t *testing.T) {
	t.Run("refuses an uncapped wildcard — Drive has no cheap 'every folder' query", func(t *testing.T) {
		d, _ := unreachable(t)
		_, err := d.List(ctx, driver.Scope{All: true}, service, "")
		assert.True(t, driver.IsPermanent(err))
	})

	t.Run("lists each capped folder", func(t *testing.T) {
		f := newFake(t, func(r request) reply {
			if r.isFolderWalk() {
				return ok(files())
			}
			m := parentTerm.FindStringSubmatch(r.q())
			return ok(files(obj{"id": "in-" + m[1], "mimeType": "text/plain"}))
		})
		page, err := f.driver(Options{}).List(ctx, driver.Scope{All: true, AllowedUnits: []string{"FA", "FB"}}, service, "")
		require.NoError(t, err)
		assert.Equal(t, []string{"in-FA", "in-FB"}, ids(page.Resources))
	})

	t.Run("an empty cap is no folders, not every folder", func(t *testing.T) {
		d, f := unreachable(t)
		page, err := d.List(ctx, driver.Scope{All: true, AllowedUnits: []string{}}, service, "")
		require.NoError(t, err)
		assert.Empty(t, page.Resources)
		assert.Empty(t, f.calls())
	})
}

// The read bounded by WHO IS ASKING rather than by the corpus's scope
// (read-as-user.test.ts, gdrive half).
func TestReadAsUser(t *testing.T) {
	outside := obj{
		"id": "FILE1", "name": "Notes", "mimeType": "text/plain",
		// Outside any scoped folder — readable because the USER can read it.
		"parents":     []string{"SOMEONE_ELSES_FOLDER"},
		"webViewLink": "https://drive.test/FILE1",
	}

	t.Run("reads a file outside the scoped folder", func(t *testing.T) {
		f := newFake(t, func(r request) reply {
			if r.query.Get("alt") == "media" {
				return text("contents")
			}
			return ok(outside)
		})
		doc, err := f.driver(Options{}).ReadAsUser(ctx, user, "FILE1")
		require.NoError(t, err)
		assert.Equal(t, "contents", doc.Markdown)
		assert.Equal(t, "https://drive.test/FILE1", doc.URL)
		// No parent walk: just the metadata and the content.
		assert.Len(t, f.calls(), 2)
		for _, c := range f.calls() {
			assert.Equal(t, "Bearer u", c.auth)
		}
	})

	t.Run("refuses the service credential", func(t *testing.T) {
		d, _ := unreachable(t)
		_, err := d.ReadAsUser(ctx, service, "FILE1")
		assert.ErrorContains(t, err, "delegated token")
		assert.True(t, driver.IsDenied(err))
	})

	t.Run("lets the SOURCE refuse a file this user cannot read", func(t *testing.T) {
		f := always(t, status(404, ""))
		_, err := f.driver(Options{}).ReadAsUser(ctx, user, "FILE1")
		assert.True(t, driver.IsDenied(err))
	})

	t.Run("the ingestion read is still scope-bounded, even with a delegated token", func(t *testing.T) {
		// The two reads must not converge: a sync pass has no user and runs on
		// a shared credential, so its bound has to stay the scope.
		f := always(t, ok(outside))
		_, err := f.driver(Options{}).Fetch(ctx, scope, user, "FILE1")
		assert.True(t, driver.IsDenied(err))
	})
}
