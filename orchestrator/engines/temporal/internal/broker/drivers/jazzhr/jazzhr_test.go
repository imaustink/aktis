package jazzhr

import (
	"archive/zip"
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/aktisai/orchestrator/engines/temporal/internal/broker/driver"
	"github.com/aktisai/orchestrator/engines/temporal/internal/broker/extract"
)

// PARITY: orchestrator/apps/connection-broker/src/drivers/jazzhr.test.ts.

var (
	ctx   = context.Background()
	creds = driver.Credentials{Service: "key-abc"}
	job1  = driver.Scope{JobID: "J1"}
)

// route answers requests whose path (the API origin's /v1 stripped) matches.
type route struct {
	match func(path string) bool
	reply http.HandlerFunc
}

type fake struct {
	srv *httptest.Server

	mu     sync.Mutex
	reqs   []*http.Request
	routes []route
}

func newFake(t *testing.T, routes ...route) *fake {
	t.Helper()
	f := &fake{routes: routes}
	f.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		f.mu.Lock()
		f.reqs = append(f.reqs, r)
		routes := f.routes
		f.mu.Unlock()
		path := strings.TrimPrefix(r.URL.Path, "/v1")
		for _, rt := range routes {
			if rt.match(path) {
				rt.reply(w, r)
				return
			}
		}
		t.Errorf("no route for %s", r.URL.Path)
		http.Error(w, "no route", http.StatusTeapot)
	}))
	t.Cleanup(f.srv.Close)
	return f
}

func (f *fake) requests() []*http.Request {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]*http.Request(nil), f.reqs...)
}

type fakePDF struct {
	text string
	err  error
	got  []byte
}

func (p *fakePDF) ExtractPDF(_ context.Context, pdf []byte) (string, error) {
	p.got = pdf
	return p.text, p.err
}

func (f *fake) driver(opts ...func(*Options)) *Driver {
	o := Options{
		HTTPClient: f.srv.Client(),
		APIOrigin:  f.srv.URL + "/v1",
		Sleep:      func(context.Context, time.Duration) error { return nil },
		PDF:        &fakePDF{err: errors.New("no PDF expected")},
	}
	for _, opt := range opts {
		opt(&o)
	}
	return New(o)
}

func prefix(p string) func(string) bool {
	return func(path string) bool { return strings.HasPrefix(path, p) }
}
func exactly(p string) func(string) bool { return func(path string) bool { return path == p } }
func always(string) bool                 { return true }

func jsonReply(body any) http.HandlerFunc {
	return func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(body)
	}
}

func statusReply(status int, text string) http.HandlerFunc {
	return func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(status)
		_, _ = io.WriteString(w, text)
	}
}

func bytesReply(b []byte) http.HandlerFunc {
	return func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write(b) }
}

func refusing(t *testing.T, why string) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		t.Errorf("%s: %s", why, r.URL.Path)
		http.Error(w, why, http.StatusTeapot)
	}
}

func ids(page driver.ListPage) []string {
	out := []string{}
	for _, r := range page.Resources {
		out = append(out, r.ID)
	}
	return out
}

// --- scope validation ---

func TestValidateScope(t *testing.T) {
	d := New(Options{})

	t.Run("requires exactly one of jobID or all", func(t *testing.T) {
		assert.ErrorContains(t, d.ValidateScope(driver.Scope{}), "exactly one of scope.jobID or scope.all")
		assert.ErrorContains(t, d.ValidateScope(driver.Scope{JobID: "J1", All: true}), "exactly one")
	})
	t.Run("accepts a named job or the wildcard", func(t *testing.T) {
		assert.NoError(t, d.ValidateScope(driver.Scope{JobID: "J1"}))
		assert.NoError(t, d.ValidateScope(driver.Scope{All: true}))
	})
	t.Run("rejects another provider's unit", func(t *testing.T) {
		assert.ErrorContains(t, d.ValidateScope(driver.Scope{JobID: "J1", FolderID: "F1"}), "nothing else")
	})
	t.Run("rejects a job id that could smuggle path syntax", func(t *testing.T) {
		assert.ErrorContains(t, d.ValidateScope(driver.Scope{JobID: "../../jobs"}), "illegal")
		assert.ErrorContains(t, d.ValidateScope(driver.Scope{JobID: "J1/page/2"}), "illegal")
	})
}

func TestProbe(t *testing.T) {
	t.Run("is per connection — JazzHR has no per-candidate ACL", func(t *testing.T) {
		assert.Equal(t, driver.GranularityConnection, New(Options{}).ProbeGranularity())
	})

	t.Run("allows a connection-granularity probe without calling JazzHR", func(t *testing.T) {
		f := newFake(t, route{always, refusing(t, "must not call")})
		result, err := f.driver().Probe(ctx, job1, driver.Credentials{Delegated: "u"}, "")
		require.NoError(t, err)
		assert.Equal(t, driver.ProbeResult{Allowed: true}, result)
	})

	t.Run("reports live citation fields for a named applicant", func(t *testing.T) {
		f := newFake(t, route{exactly("/applicants/A1"), jsonReply(map[string]any{"first_name": "Ada", "last_name": "L", "prospect_int_id": "P9"})})
		result, err := f.driver().Probe(ctx, job1, creds, "A1")
		require.NoError(t, err)
		assert.Equal(t, driver.ProbeResult{Allowed: true, Title: "Ada L", URL: "https://app.jazz.co/app/v2/candidate/P9/profile"}, result)
	})
}

func TestFactory(t *testing.T) {
	f := newFake(t, route{always, jsonReply([]any{})})
	built, err := Factory(driver.ConnectionConfig{Getenv: func(k string) string {
		if k == "JAZZHR_API_ORIGIN" {
			return f.srv.URL + "/v1/"
		}
		return ""
	}})
	require.NoError(t, err)
	assert.Equal(t, "jazzhr", built.Provider())
	_, err = built.List(ctx, job1, creds, "")
	require.NoError(t, err)
	require.Len(t, f.requests(), 1)
	assert.Equal(t, "/v1/applicants2jobs/job_id/J1", f.requests()[0].URL.Path)
}

// --- auth and WAF ---

func TestAuthAndWAF(t *testing.T) {
	t.Run("sends the key in BOTH apikey and api_key, with an explicit User-Agent", func(t *testing.T) {
		f := newFake(t, route{always, jsonReply([]any{})})
		_, err := f.driver().List(ctx, job1, creds, "")
		require.NoError(t, err)
		req := f.requests()[0]
		assert.Equal(t, "key-abc", req.URL.Query().Get("apikey"))
		assert.Equal(t, "key-abc", req.URL.Query().Get("api_key"))
		assert.Equal(t, DefaultUserAgent, req.Header.Get("User-Agent"))
	})

	t.Run("escapes a key carrying query syntax", func(t *testing.T) {
		f := newFake(t, route{always, jsonReply([]any{})})
		_, err := f.driver().List(ctx, job1, driver.Credentials{Service: "a&b=c d"}, "")
		require.NoError(t, err)
		assert.Equal(t, "a&b=c d", f.requests()[0].URL.Query().Get("apikey"))
	})
}

// --- list ---

func TestListSingleJob(t *testing.T) {
	t.Run("paginates applicants2jobs by path segment and de-dupes applicants", func(t *testing.T) {
		page1 := make([]any, 100)
		for i := range page1 {
			page1[i] = map[string]any{"applicant_id": fmt.Sprintf("A%d", i), "first_name": "F", "last_name": strconv.Itoa(i)}
		}
		page1[99] = map[string]any{"applicant_id": "A0", "first_name": "F", "last_name": "dup"}
		f := newFake(t,
			route{exactly("/applicants2jobs/job_id/J1/page/2"), jsonReply([]any{map[string]any{"applicant_id": "A100"}})},
			route{exactly("/applicants2jobs/job_id/J1"), jsonReply(page1)},
		)
		page, err := f.driver().List(ctx, job1, creds, "")
		require.NoError(t, err)
		assert.Empty(t, page.Cursor) // JazzHR lists are non-incremental
		// 100 rows with one duplicate (A0 twice) + 1 on page 2 = 100 unique ids.
		assert.Len(t, page.Resources, 100)
		assert.Equal(t, "A0", page.Resources[0].ID)
		assert.Equal(t, "F 0", page.Resources[0].Title)
		assert.Equal(t, "https://app.jazz.co/app/v2/jobs/J1/candidate/A0", page.Resources[0].URL)
		assert.Equal(t, &driver.ACL{Principals: []string{}, Permissive: true}, page.Resources[0].ACL)
		assert.Equal(t, "Applicant A100", page.Resources[99].Title)
	})

	t.Run("normalizes a one-item listing returned as a bare object", func(t *testing.T) {
		f := newFake(t, route{prefix("/applicants2jobs/job_id/J1"), jsonReply(map[string]any{"applicant_id": "A7"})})
		page, err := f.driver().List(ctx, job1, creds, "")
		require.NoError(t, err)
		assert.Equal(t, []string{"A7"}, ids(page))
	})

	t.Run("reads a numeric applicant id as its digits", func(t *testing.T) {
		f := newFake(t, route{prefix("/applicants2jobs/job_id/J1"), jsonReply([]any{map[string]any{"applicantId": 12345678901234}})})
		page, err := f.driver().List(ctx, job1, creds, "")
		require.NoError(t, err)
		assert.Equal(t, []string{"12345678901234"}, ids(page))
	})

	t.Run("stops at the page ceiling rather than walking forever", func(t *testing.T) {
		full := make([]any, 2)
		calls := 0
		f := newFake(t, route{always, func(w http.ResponseWriter, r *http.Request) {
			calls++
			for i := range full {
				full[i] = map[string]any{"applicant_id": fmt.Sprintf("%s-%d", r.URL.Path, i)}
			}
			jsonReply(full)(w, r)
		}})
		page, err := f.driver(func(o *Options) { o.PageSize = 2 }).List(ctx, job1, creds, "")
		require.NoError(t, err)
		assert.Equal(t, maxPages, calls)
		assert.Len(t, page.Resources, 2*maxPages)
	})
}

func TestListWildcard(t *testing.T) {
	t.Run("capped: lists exactly the Connection's allowed jobs, never /jobs", func(t *testing.T) {
		f := newFake(t,
			route{prefix("/jobs"), refusing(t, "must not enumerate /jobs when capped")},
			route{prefix("/applicants2jobs/job_id/J1"), jsonReply([]any{map[string]any{"applicant_id": "A1"}})},
			route{prefix("/applicants2jobs/job_id/J2"), jsonReply([]any{map[string]any{"applicant_id": "A2"}})},
		)
		page, err := f.driver().List(ctx, driver.Scope{All: true, AllowedUnits: []string{"J1", "J2"}}, creds, "")
		require.NoError(t, err)
		assert.ElementsMatch(t, []string{"A1", "A2"}, ids(page))
	})

	t.Run("an explicitly EMPTY cap indexes nothing — never escalates to the whole account", func(t *testing.T) {
		f := newFake(t,
			route{prefix("/jobs"), refusing(t, "empty cap must not enumerate /jobs")},
			route{always, jsonReply([]any{})},
		)
		page, err := f.driver().List(ctx, driver.Scope{All: true, AllowedUnits: []string{}}, creds, "")
		require.NoError(t, err)
		assert.Empty(t, page.Resources)
	})

	t.Run("uncapped: enumerates /jobs then lists each", func(t *testing.T) {
		f := newFake(t,
			route{prefix("/jobs"), jsonReply([]any{map[string]any{"id": "J1"}, map[string]any{"job_id": "J2"}})},
			route{prefix("/applicants2jobs/job_id/J1"), jsonReply([]any{map[string]any{"applicant_id": "A1"}})},
			route{prefix("/applicants2jobs/job_id/J2"), jsonReply([]any{map[string]any{"applicant_id": "A1"}, map[string]any{"applicant_id": "A2"}})},
		)
		page, err := f.driver().List(ctx, driver.Scope{All: true}, creds, "")
		require.NoError(t, err)
		// A1 appears in both jobs → de-duped across the wildcard.
		assert.ElementsMatch(t, []string{"A1", "A2"}, ids(page))
	})

	t.Run("escapes an enumerated job id into one path segment", func(t *testing.T) {
		f := newFake(t,
			route{prefix("/jobs"), jsonReply([]any{map[string]any{"id": "J 1/x"}})},
			route{always, jsonReply([]any{})},
		)
		_, err := f.driver().List(ctx, driver.Scope{All: true}, creds, "")
		require.NoError(t, err)
		reqs := f.requests()
		require.Len(t, reqs, 2)
		assert.Equal(t, "/v1/applicants2jobs/job_id/J%201%2Fx", reqs[1].URL.EscapedPath())
	})
}

// --- fetch ---

func TestFetchRendering(t *testing.T) {
	t.Run("renders profile, questionnaire and inline resume to markdown", func(t *testing.T) {
		applicant := map[string]any{
			"first_name":      "Ada",
			"last_name":       "Lovelace",
			"email":           "ada@example.com",
			"apply_date":      "2026-01-02",
			"linkedin_url":    "https://linkedin.com/in/ada",
			"prospect_int_id": "P9",
			"resume_body":     "Experienced analytical engine programmer.",
			"questionnaire":   []any{map[string]any{"question": "Years of experience?", "answer": "10"}},
		}
		f := newFake(t, route{exactly("/applicants/A1"), jsonReply(applicant)})
		doc, err := f.driver().Fetch(ctx, job1, creds, "A1")
		require.NoError(t, err)
		assert.Equal(t, "Ada Lovelace", doc.Title)
		assert.Contains(t, doc.URL, "/candidate/P9/profile")
		assert.Equal(t, &driver.ACL{Principals: []string{}, Permissive: true}, doc.ACL)
		assert.Equal(t, "2026-01-02", doc.UpdatedAt)
		assert.Empty(t, doc.Version)
		// Inline resume text is the source's own, used verbatim.
		assert.Empty(t, doc.Extraction)
		assert.Equal(t, "# Ada Lovelace\n\n"+
			"- **Email:** ada@example.com\n"+
			"- **LinkedIn:** https://linkedin.com/in/ada\n"+
			"- **Applied:** 2026-01-02\n\n"+
			"## Questionnaire\n\n**Years of experience?**\n\n10\n\n"+
			"## Resume\n\nExperienced analytical engine programmer.\n", doc.Markdown)
	})

	t.Run("falls back to a resume FILE when the profile has no inline resume", func(t *testing.T) {
		resumeText := "Senior platform engineer, Kubernetes, Go."
		f := newFake(t,
			route{exactly("/applicants/A2"), jsonReply(map[string]any{"first_name": "Grace", "last_name": "H"})},
			route{prefix("/files/applicant_id/A2"), jsonReply(map[string]any{
				"id": "F1", "file_name": "grace-resume.txt", "content_type": "application/octet-stream",
				"file_data": base64.StdEncoding.EncodeToString([]byte(resumeText)),
			})},
		)
		doc, err := f.driver().Fetch(ctx, job1, creds, "A2")
		require.NoError(t, err)
		assert.Contains(t, doc.Markdown, "## Resume")
		assert.Contains(t, doc.Markdown, "Senior platform engineer")
		assert.Empty(t, doc.Extraction)
	})

	t.Run("downloads the raw file when the record carries only a url", func(t *testing.T) {
		var f *fake
		f = newFake(t,
			route{exactly("/applicants/A3"), jsonReply(map[string]any{"first_name": "Guido"})},
			route{prefix("/files/applicant_id/A3"), func(w http.ResponseWriter, r *http.Request) {
				jsonReply([]any{map[string]any{"id": "F1", "file_name": "cv.txt", "file_url": f.srv.URL + "/dl/cv?apikey=k"}})(w, r)
			}},
			route{exactly("/dl/cv"), bytesReply([]byte("Downloaded resume body."))},
		)
		doc, err := f.driver().Fetch(ctx, job1, creds, "A3")
		require.NoError(t, err)
		assert.Contains(t, doc.Markdown, "Downloaded resume body.")
		dl := f.requests()[2]
		assert.Equal(t, DefaultUserAgent, dl.Header.Get("User-Agent"))
		assert.Equal(t, "k", dl.URL.Query().Get("apikey"), "the download URL is fetched as-is")
	})

	t.Run("prefers a file named resume/cv over the first one", func(t *testing.T) {
		f := newFake(t,
			route{exactly("/applicants/A5"), jsonReply(map[string]any{"first_name": "Lin"})},
			route{prefix("/files/applicant_id/A5"), jsonReply([]any{
				map[string]any{"id": "F1", "file_name": "cover-letter.txt", "file_data": base64.StdEncoding.EncodeToString([]byte("cover letter"))},
				map[string]any{"id": "F2", "file_name": "Lin_CV.txt", "file_data": base64.StdEncoding.EncodeToString([]byte("the cv"))},
			})},
		)
		doc, err := f.driver().Fetch(ctx, job1, creds, "A5")
		require.NoError(t, err)
		assert.Contains(t, doc.Markdown, "the cv")
		assert.NotContains(t, doc.Markdown, "cover letter")
	})

	t.Run("extracts a PDF resume and marks the extraction", func(t *testing.T) {
		pdf := &fakePDF{text: "  PDF resume text \n"}
		f := newFake(t,
			route{exactly("/applicants/A6"), jsonReply(map[string]any{"first_name": "Pat"})},
			route{prefix("/files/applicant_id/A6"), jsonReply(map[string]any{
				"file_name": "cv.pdf", "file_data": base64.StdEncoding.EncodeToString([]byte("%PDF-1.7 fake")),
			})},
		)
		doc, err := f.driver(func(o *Options) { o.PDF = pdf }).Fetch(ctx, job1, creds, "A6")
		require.NoError(t, err)
		assert.Contains(t, doc.Markdown, "## Resume\n\nPDF resume text\n")
		assert.Equal(t, extract.PDFVersion, doc.Extraction)
		assert.Equal(t, []byte("%PDF-1.7 fake"), pdf.got)
	})

	t.Run("an unparseable PDF resume is PERMANENT", func(t *testing.T) {
		f := newFake(t,
			route{exactly("/applicants/A7"), jsonReply(map[string]any{"first_name": "Pat"})},
			route{prefix("/files/applicant_id/A7"), jsonReply(map[string]any{
				"file_name": "cv.pdf", "file_data": base64.StdEncoding.EncodeToString([]byte("%PDF-broken")),
			})},
		)
		_, err := f.driver(func(o *Options) { o.PDF = &fakePDF{err: errors.New("syntax error")} }).Fetch(ctx, job1, creds, "A7")
		assert.True(t, driver.IsPermanent(err), "%v", err)
		assert.ErrorContains(t, err, "could not be parsed as a PDF")
	})

	t.Run("omits the resume section when there is none", func(t *testing.T) {
		f := newFake(t,
			route{exactly("/applicants/A4"), jsonReply(map[string]any{"first_name": "Alan"})},
			route{prefix("/files/applicant_id/A4"), jsonReply([]any{})},
		)
		doc, err := f.driver().Fetch(ctx, job1, creds, "A4")
		require.NoError(t, err)
		assert.NotContains(t, doc.Markdown, "## Resume")
		assert.Empty(t, doc.Extraction)
	})

	t.Run("treats a missing download as no resume", func(t *testing.T) {
		var f *fake
		f = newFake(t,
			route{exactly("/applicants/A8"), jsonReply(map[string]any{"first_name": "Mo"})},
			route{prefix("/files/applicant_id/A8"), func(w http.ResponseWriter, r *http.Request) {
				jsonReply([]any{map[string]any{"file_name": "cv.txt", "file_url": f.srv.URL + "/dl/gone"}})(w, r)
			}},
			route{exactly("/dl/gone"), statusReply(404, "gone")},
		)
		doc, err := f.driver().Fetch(ctx, job1, creds, "A8")
		require.NoError(t, err)
		assert.NotContains(t, doc.Markdown, "## Resume")
	})

	t.Run("refuses a download URL that is not http(s)", func(t *testing.T) {
		f := newFake(t,
			route{exactly("/applicants/A11"), jsonReply(map[string]any{"first_name": "Mo"})},
			route{prefix("/files/applicant_id/A11"), jsonReply([]any{map[string]any{"file_name": "cv.txt", "file_url": "file:///etc/passwd"}})},
		)
		_, err := f.driver().Fetch(ctx, job1, creds, "A11")
		assert.True(t, driver.IsPermanent(err), "%v", err)
	})

	t.Run("keeps an object questionnaire's question order", func(t *testing.T) {
		f := newFake(t, route{exactly("/applicants/A12"), func(w http.ResponseWriter, _ *http.Request) {
			_, _ = io.WriteString(w, `{"first_name":"Q","resume_body":"r","questionnaire":{"Zeta?":"z","Alpha?":"a","2":"two","1":"one"}}`)
		}})
		doc, err := f.driver().Fetch(ctx, job1, creds, "A12")
		require.NoError(t, err)
		assert.Contains(t, doc.Markdown, "## Questionnaire\n\n**1**\n\none\n\n**2**\n\ntwo\n\n**Zeta?**\n\nz\n\n**Alpha?**\n\na\n\n")
	})
}

// --- resume size guard ---

func TestResumeSizeGuard(t *testing.T) {
	t.Run("rejects a declared-oversize download BEFORE reading the body", func(t *testing.T) {
		var f *fake
		f = newFake(t,
			route{exactly("/applicants/A9"), jsonReply(map[string]any{"first_name": "Big"})},
			route{prefix("/files/applicant_id/A9"), func(w http.ResponseWriter, r *http.Request) {
				jsonReply([]any{map[string]any{"id": "F1", "file_name": "cv.pdf", "file_url": f.srv.URL + "/dl/big"}})(w, r)
			}},
			route{exactly("/dl/big"), func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Length", strconv.Itoa(50<<20))
				w.WriteHeader(200)
				w.(http.Flusher).Flush()
				// No body is ever sent. A driver that read it would wait here
				// and then see a truncated body (a transient failure), not
				// the size refusal asserted below.
				select {
				case <-r.Context().Done():
				case <-time.After(5 * time.Second):
				}
			}},
		)
		start := time.Now()
		_, err := f.driver().Fetch(ctx, job1, creds, "A9")
		assert.True(t, driver.IsPermanent(err), "%v", err)
		assert.ErrorContains(t, err, "50MB, over the 25MB limit")
		assert.Less(t, time.Since(start), 4*time.Second)
	})

	t.Run("rejects an undeclared oversize download once it passes the limit", func(t *testing.T) {
		var f *fake
		f = newFake(t,
			route{exactly("/applicants/A13"), jsonReply(map[string]any{"first_name": "Big"})},
			route{prefix("/files/applicant_id/A13"), func(w http.ResponseWriter, r *http.Request) {
				jsonReply([]any{map[string]any{"file_name": "cv.txt", "file_url": f.srv.URL + "/dl/stream"}})(w, r)
			}},
			route{exactly("/dl/stream"), func(w http.ResponseWriter, _ *http.Request) {
				w.(http.Flusher).Flush() // chunked: no Content-Length
				chunk := bytes.Repeat([]byte("a"), 1<<20)
				for i := 0; i <= MaxResumeBytes>>20; i++ {
					if _, err := w.Write(chunk); err != nil {
						return
					}
				}
			}},
		)
		_, err := f.driver().Fetch(ctx, job1, creds, "A13")
		assert.True(t, driver.IsPermanent(err), "%v", err)
	})

	t.Run("rejects an oversize inline resume before decoding it", func(t *testing.T) {
		// ~26MB once decoded (len * 3/4), over the 25MB cap.
		huge := strings.Repeat("A", 35<<20)
		f := newFake(t,
			route{exactly("/applicants/A10"), jsonReply(map[string]any{"first_name": "Big"})},
			route{prefix("/files/applicant_id/A10"), jsonReply([]any{map[string]any{"id": "F1", "file_name": "cv.txt", "file_data": huge}})},
		)
		_, err := f.driver().Fetch(ctx, job1, creds, "A10")
		assert.True(t, driver.IsPermanent(err), "%v", err)
	})
}

// --- rate limiting and error classification ---

func TestRateLimitingAndErrors(t *testing.T) {
	t.Run("retries a 429 honouring Retry-After, then succeeds", func(t *testing.T) {
		calls := 0
		var waits []time.Duration
		f := newFake(t, route{always, func(w http.ResponseWriter, r *http.Request) {
			calls++
			if calls == 1 {
				w.Header().Set("Retry-After", "2")
				statusReply(429, "slow down")(w, r)
				return
			}
			jsonReply([]any{map[string]any{"applicant_id": "A1"}})(w, r)
		}})
		d := f.driver(func(o *Options) {
			o.Sleep = func(_ context.Context, d time.Duration) error { waits = append(waits, d); return nil }
		})
		page, err := d.List(ctx, job1, creds, "")
		require.NoError(t, err)
		assert.Equal(t, 2, calls)
		assert.Equal(t, []time.Duration{2 * time.Second}, waits)
		assert.Equal(t, []string{"A1"}, ids(page))
	})

	t.Run("backs off exponentially without Retry-After, and gives up after six attempts", func(t *testing.T) {
		calls := 0
		var waits []time.Duration
		f := newFake(t, route{always, func(w http.ResponseWriter, r *http.Request) {
			calls++
			statusReply(429, "slow down")(w, r)
		}})
		d := f.driver(func(o *Options) {
			o.Sleep = func(_ context.Context, d time.Duration) error { waits = append(waits, d); return nil }
		})
		_, err := d.List(ctx, job1, creds, "")
		assert.True(t, driver.IsTransient(err), "%v", err)
		assert.Equal(t, rateLimitMaxAttempts, calls)
		assert.Equal(t, []time.Duration{time.Second, 2 * time.Second, 4 * time.Second, 8 * time.Second, 16 * time.Second}, waits)
		assert.NotContains(t, err.Error(), "key-abc")
	})

	t.Run("caps a hostile Retry-After", func(t *testing.T) {
		assert.Equal(t, maxRetryAfter, retryAfter("999999", 0))
		assert.Equal(t, 1500*time.Millisecond, retryAfter("1.5", 0))
		assert.Equal(t, 4*time.Second, retryAfter("soon", 2))
	})

	t.Run("maps 401/403 to PermissionDenied, 404 to Permanent, 5xx to Transient", func(t *testing.T) {
		d401 := newFake(t, route{always, statusReply(401, "Invalid API Key")}).driver()
		_, err := d401.List(ctx, job1, creds, "")
		assert.True(t, driver.IsDenied(err), "%v", err)
		assert.EqualError(t, err, "jazzhr returned 401: Invalid API Key")

		d403 := newFake(t, route{always, statusReply(403, "")}).driver()
		_, err = d403.List(ctx, job1, creds, "")
		assert.True(t, driver.IsDenied(err), "%v", err)
		assert.EqualError(t, err, "jazzhr returned 403")

		d404 := newFake(t, route{exactly("/applicants/X"), statusReply(404, "gone")}).driver()
		_, err = d404.Fetch(ctx, job1, creds, "X")
		assert.True(t, driver.IsPermanent(err), "%v", err)

		d500 := newFake(t, route{always, statusReply(500, "boom")}).driver()
		_, err = d500.List(ctx, job1, creds, "")
		assert.True(t, driver.IsTransient(err), "%v", err)
	})

	t.Run("never puts the API key into an error", func(t *testing.T) {
		// An error body that echoes the request, and a network failure whose
		// Go error would otherwise carry the keyed URL.
		echo := newFake(t, route{always, func(w http.ResponseWriter, r *http.Request) {
			statusReply(500, "bad request "+r.URL.RawQuery)(w, r)
		}}).driver()
		_, err := echo.List(ctx, job1, creds, "")
		require.Error(t, err)
		assert.NotContains(t, err.Error(), "key-abc")

		f := newFake(t)
		down := f.driver()
		f.srv.Close()
		_, err = down.List(ctx, job1, creds, "")
		assert.True(t, driver.IsTransient(err), "%v", err)
		assert.NotContains(t, err.Error(), "key-abc")
	})

	t.Run("truncates a long error body", func(t *testing.T) {
		d := newFake(t, route{always, statusReply(502, strings.Repeat("x", 5000))}).driver()
		_, err := d.List(ctx, job1, creds, "")
		assert.EqualError(t, err, "jazzhr returned 502: "+strings.Repeat("x", 200))
	})

	t.Run("requires a service credential", func(t *testing.T) {
		_, err := New(Options{}).List(ctx, job1, driver.Credentials{}, "")
		assert.ErrorContains(t, err, "api key")
	})
}

// --- pure helpers ---

func TestAsArray(t *testing.T) {
	assert.Equal(t, []any{1.0, 2.0}, AsArray([]any{1.0, 2.0}))
	assert.Equal(t, []any{map[string]any{"id": "x"}}, AsArray(map[string]any{"id": "x"}))
	// A one-key wrapper is unwrapped...
	assert.Equal(t, []any{1.0, 2.0}, AsArray(map[string]any{"results": []any{1.0, 2.0}}))
	// ...but a genuine single record carrying an array-valued field is ONE
	// row, not its inner array.
	record := map[string]any{"applicant_id": "A1", "tags": []any{"x", "y"}}
	assert.Equal(t, []any{record}, AsArray(record))
	assert.Equal(t, []any{}, AsArray("nope"))
	assert.Equal(t, []any{}, AsArray(nil))
}

func TestDecodeResume(t *testing.T) {
	d := New(Options{PDF: &fakePDF{err: errors.New("no PDF expected")}})

	t.Run("reads plain text verbatim", func(t *testing.T) {
		text, extraction, err := d.DecodeResume(ctx, []byte("plain text cv"), "application/octet-stream")
		require.NoError(t, err)
		assert.Equal(t, "plain text cv", text)
		assert.Empty(t, extraction)
	})

	t.Run("reads a real DOCX zip", func(t *testing.T) {
		var buf bytes.Buffer
		zw := zip.NewWriter(&buf)
		w, err := zw.Create("word/document.xml")
		require.NoError(t, err)
		_, _ = io.WriteString(w, `<w:document xmlns:w="http://schemas.openxmlformats.org/wordprocessingml/2006/main"><w:body><w:p><w:r><w:t>Docx resume text</w:t></w:r></w:p></w:body></w:document>`)
		require.NoError(t, zw.Close())

		text, extraction, err := d.DecodeResume(ctx, buf.Bytes(), "")
		require.NoError(t, err)
		assert.Contains(t, text, "Docx resume text")
		assert.Equal(t, extract.DOCXVersion, extraction)
	})

	t.Run("a broken DOCX is permanent", func(t *testing.T) {
		_, _, err := d.DecodeResume(ctx, []byte("PK not really a zip"), "")
		assert.True(t, driver.IsPermanent(err), "%v", err)
	})

	t.Run("trusts a PDF MIME even without the magic", func(t *testing.T) {
		pdf := &fakePDF{text: "from pdf"}
		text, extraction, err := New(Options{PDF: pdf}).DecodeResume(ctx, []byte("no magic"), "application/x-pdf")
		require.NoError(t, err)
		assert.Equal(t, "from pdf", text)
		assert.Equal(t, extract.PDFVersion, extraction)
	})

	t.Run("keeps binary out of the index", func(t *testing.T) {
		text, extraction, err := d.DecodeResume(ctx, []byte{0x00, 0x01, 0x02}, "")
		require.NoError(t, err)
		assert.Empty(t, text)
		assert.Empty(t, extraction)
	})

	t.Run("looksLikeText accepts printable UTF-8 and rejects binary", func(t *testing.T) {
		assert.True(t, extract.LooksLikeText([]byte("hello resume")))
		assert.False(t, extract.LooksLikeText([]byte{0x00, 0x01, 0x02}))
	})
}

func TestDecodeBase64IsLenient(t *testing.T) {
	for _, in := range []string{"aGVsbG8=", "aGVsbG8", "aGVs\nbG8="} {
		out, err := decodeBase64(in)
		require.NoError(t, err, in)
		assert.Equal(t, "hello", string(out))
	}
	out, err := decodeBase64("-_8")
	require.NoError(t, err)
	assert.Equal(t, []byte{0xfb, 0xff}, out)
}

func TestRenderApplicant(t *testing.T) {
	t.Run("only emits sections that have content", func(t *testing.T) {
		md := RenderApplicant("A1", map[string]any{"first_name": "Jo"}, "")
		assert.Equal(t, "# Jo\n", md)
	})

	t.Run("falls back to the applicant id, and joins the location", func(t *testing.T) {
		md := RenderApplicant("A1", map[string]any{"city": "Austin", "state": "", "phone": json.Number("5551234")}, "")
		assert.Equal(t, "# Applicant A1\n\n- **Phone:** 5551234\n- **Location:** Austin\n", md)
	})

	t.Run("labels an answer with no question", func(t *testing.T) {
		md := RenderApplicant("A1", map[string]any{"questionnaire": []any{
			map[string]any{"response": "yes"},
			map[string]any{"text": "Remote?", "value": json.Number("1")},
			map[string]any{},
		}}, "")
		assert.Contains(t, md, "## Questionnaire\n\n**Question**\n\nyes\n\n**Remote?**\n\n1\n")
	})
}
