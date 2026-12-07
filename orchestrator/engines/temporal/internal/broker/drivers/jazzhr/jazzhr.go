// Package jazzhr is the JazzHR (Resumator) driver — candidates as a
// knowledge-base corpus (docs/adr/0038, docs/adr/0043).
//
// Ported from 9eebd6a3:orchestrator/apps/connection-broker/src/drivers/jazzhr.ts.
//
// A Corpus is scoped to ONE JazzHR job (Scope.JobID, the candidates attached
// to one opening) or to EVERY job the Connection permits (Scope.All, the
// wildcard). Fetch renders one applicant — profile, questionnaire, and the
// decoded resume — to Markdown for embedding.
//
// Every API detail here is taken from a working integration (bitovi's
// RatingCandidates), not from JazzHR's published docs, which are incomplete
// and in places wrong. The three that bite hardest, each learned live:
//
//  1. Auth is a query param, sent twice: `?apikey=<k>&api_key=<k>`. The API
//     accepts one spelling on some endpoints and the other elsewhere. There is
//     no header auth. A bad key answers 401 "Invalid API Key".
//  2. A WAF rejects a missing or library-default User-Agent with a 403 before
//     the request reaches the API. Every call sets an explicit one.
//  3. Pagination is a URL PATH SEGMENT: page 1 has no suffix, page N≥2 is
//     `<path>/page/N`. Page size is 100; a shorter (or empty) page is the
//     last. A listing that would hold exactly one item comes back as a BARE
//     OBJECT, not a one-element array.
//
// Service-credentialled throughout: JazzHR has no per-user authorization
// model over candidates — an API key reaches the account's applicants or it
// does not — so there is no delegated read, ProbeGranularity is
// "connection", and the driver implements none of the optional interfaces.
package jazzhr

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/url"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/aktisai/orchestrator/engines/temporal/internal/broker/driver"
	"github.com/aktisai/orchestrator/engines/temporal/internal/broker/extract"
)

const (
	// DefaultAPIOrigin is JazzHR's one API site.
	DefaultAPIOrigin = "https://api.resumatorapi.com/v1"
	// DefaultUserAgent satisfies JazzHR's WAF, which 403s a missing or
	// library-default User-Agent (confirmed live).
	DefaultUserAgent = "aktis-connection-broker/1.0"
	// DefaultPageSize is JazzHR's page size; a shorter page ends a listing.
	DefaultPageSize = 100

	// maxPages bounds a walk so a pathological listing cannot loop forever:
	// 200 pages × 100 = 20k rows per job, well past any real pipeline.
	maxPages = 200
	// JazzHR publishes 240 requests/minute and a tight loop trips it hard.
	// Retry ONLY a 429, honouring Retry-After; everything else surfaces.
	rateLimitMaxAttempts = 6
	rateLimitBaseDelay   = time.Second
	// maxRetryAfter caps a server-supplied Retry-After, so a hostile or
	// broken source cannot park a sync for hours on one header.
	maxRetryAfter = 60 * time.Second
	// MaxResumeBytes is the largest resume pulled into the container before
	// giving up on its text.
	MaxResumeBytes = 25 << 20
	// maxResponseBytes bounds one JSON response. An applicant record can
	// carry an inline base64 resume, so this sits above MaxResumeBytes'
	// encoded size (4/3 of it).
	maxResponseBytes  = 40 << 20
	maxErrorBodyBytes = 64 << 10
	errorDetailRunes  = 200
	defaultTimeout    = 60 * time.Second

	docxMIME = "application/vnd.openxmlformats-officedocument.wordprocessingml.document"
)

// Options configures a Driver.
type Options struct {
	// HTTPClient makes every request; nil means a client with a 60s timeout.
	HTTPClient *http.Client
	// APIOrigin is where the API lives; "" means DefaultAPIOrigin.
	// Overridden for the e2e fake (JAZZHR_API_ORIGIN).
	APIOrigin string
	// PageSize; zero means DefaultPageSize.
	PageSize int
	// UserAgent; "" means DefaultUserAgent.
	UserAgent string
	// Sleep waits out a 429 backoff; nil means a ctx-aware timer. Injectable
	// so the backoff is testable without real time.
	Sleep func(ctx context.Context, d time.Duration) error
	// PDF extracts PDF resumes; nil means &extract.Pdftotext{}.
	PDF extract.PDFExtractor
}

// Driver is the JazzHR driver. Safe for concurrent use.
type Driver struct {
	http      *http.Client
	apiOrigin string
	pageSize  int
	userAgent string
	sleep     func(ctx context.Context, d time.Duration) error
	pdf       extract.PDFExtractor
}

var _ driver.Driver = (*Driver)(nil)

// Factory builds the jazzhr driver for one Connection. JazzHR has one site
// and no per-tenant address, so no site coordinates; the service token (the
// API key) arrives per call as Credentials.Service.
func Factory(cfg driver.ConnectionConfig) (driver.Driver, error) {
	origin := ""
	if cfg.Getenv != nil {
		origin = cfg.Getenv("JAZZHR_API_ORIGIN")
	}
	return New(Options{APIOrigin: origin}), nil
}

// New builds a Driver.
func New(opts Options) *Driver {
	d := &Driver{
		http:      opts.HTTPClient,
		apiOrigin: opts.APIOrigin,
		pageSize:  opts.PageSize,
		userAgent: opts.UserAgent,
		sleep:     opts.Sleep,
		pdf:       opts.PDF,
	}
	if d.http == nil {
		d.http = &http.Client{Timeout: defaultTimeout}
	}
	if d.apiOrigin == "" {
		d.apiOrigin = DefaultAPIOrigin
	}
	d.apiOrigin = strings.TrimRight(d.apiOrigin, "/")
	if d.pageSize <= 0 {
		d.pageSize = DefaultPageSize
	}
	if d.userAgent == "" {
		d.userAgent = DefaultUserAgent
	}
	if d.sleep == nil {
		d.sleep = sleepCtx
	}
	if d.pdf == nil {
		d.pdf = &extract.Pdftotext{}
	}
	return d
}

func sleepCtx(ctx context.Context, d time.Duration) error {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

// Provider implements driver.Driver.
func (d *Driver) Provider() string { return "jazzhr" }

// ProbeGranularity implements driver.Driver: one answer settles every
// candidate from this Connection.
func (d *Driver) ProbeGranularity() driver.ProbeGranularity { return driver.GranularityConnection }

var jobIDPattern = regexp.MustCompile(`^[A-Za-z0-9._-]+$`)

// ValidateScope implements driver.Driver.
func (d *Driver) ValidateScope(scope driver.Scope) error {
	if scope.Space != "" || scope.Channel != "" || scope.FolderID != "" || scope.Mailbox != "" {
		return errors.New("a jazzhr corpus must be scoped to scope.jobID or scope.all, nothing else")
	}
	named := scope.JobID != ""
	if named == scope.All {
		return errors.New("a jazzhr corpus must set exactly one of scope.jobID or scope.all")
	}
	// The job id is interpolated into a URL path segment; constrained so it
	// cannot smuggle in path syntax (../, /page/, a query).
	if named && !jobIDPattern.MatchString(scope.JobID) {
		return fmt.Errorf("illegal jazzhr job id: %s", scope.JobID)
	}
	return nil
}

// List implements driver.Driver: the applicant ids in scope.
//
// A named-job corpus paginates `/applicants2jobs/job_id/{id}`. A wildcard
// enumerates its jobs — the Connection's AllowedUnits when they cap it,
// otherwise every job `/jobs` returns — and concatenates their applicants,
// de-duplicated (one person can sit in several pipelines).
//
// The whole listing comes back in one page with no cursor: JazzHR offers no
// "changed since", so each reconcile re-lists from scratch, which the
// content-hash dedupe makes cheap.
func (d *Driver) List(ctx context.Context, scope driver.Scope, creds driver.Credentials, _ string) (driver.ListPage, error) {
	if err := d.ValidateScope(scope); err != nil {
		return driver.ListPage{}, err
	}
	apiKey, err := requireService(creds)
	if err != nil {
		return driver.ListPage{}, err
	}
	if scope.All {
		return driver.ListWildcard(ctx, scope, creds,
			func(ctx context.Context, _ driver.Credentials) ([]string, error) { return d.enumerateJobs(ctx, apiKey) },
			func(job string) driver.Scope { return driver.Scope{JobID: job} },
			func(ctx context.Context, unit driver.Scope, _ driver.Credentials, _ string) (driver.ListPage, error) {
				return d.listJob(ctx, unit.JobID, apiKey)
			},
		)
	}
	return d.listJob(ctx, scope.JobID, apiKey)
}

// enumerateJobs is every job `/jobs` returns — the units an uncapped
// wildcard covers.
func (d *Driver) enumerateJobs(ctx context.Context, apiKey string) ([]string, error) {
	jobs, err := d.paginate(ctx, "/jobs", apiKey)
	if err != nil {
		return nil, err
	}
	ids := []string{}
	for _, job := range jobs {
		row, _ := job.(map[string]any)
		if id := strings.TrimSpace(jsString(firstPresent(row, "id", "job_id"))); id != "" {
			ids = append(ids, id)
		}
	}
	return ids, nil
}

func (d *Driver) listJob(ctx context.Context, jobID, apiKey string) (driver.ListPage, error) {
	rows, err := d.paginate(ctx, "/applicants2jobs/job_id/"+escape(jobID), apiKey)
	if err != nil {
		return driver.ListPage{}, err
	}
	seen := map[string]bool{}
	resources := []driver.ResourceRef{}
	for _, raw := range rows {
		row, _ := raw.(map[string]any)
		applicantID := strings.TrimSpace(jsString(firstPresent(row, "applicant_id", "applicantId")))
		if applicantID == "" || seen[applicantID] {
			continue
		}
		seen[applicantID] = true
		resources = append(resources, refFromMapping(applicantID, row, jobID))
	}
	return driver.ListPage{Resources: resources}, nil
}

func refFromMapping(applicantID string, row map[string]any, jobID string) driver.ResourceRef {
	first := strings.TrimSpace(jsString(firstPresent(row, "first_name", "firstName")))
	last := strings.TrimSpace(jsString(firstPresent(row, "last_name", "lastName")))
	title := joinNonEmpty(" ", first, last)
	if title == "" {
		title = "Applicant " + applicantID
	}
	return driver.ResourceRef{
		ID:    applicantID,
		Title: title,
		URL:   "https://app.jazz.co/app/v2/jobs/" + escape(jobID) + "/candidate/" + escape(applicantID),
		ACL:   permissive(),
	}
}

// permissive is JazzHR's only ACL: no per-candidate permission exists, so
// every applicant is readable by anyone the corpus's roles admit.
func permissive() *driver.ACL { return &driver.ACL{Principals: []string{}, Permissive: true} }

// Fetch implements driver.Driver: one applicant rendered to Markdown —
// profile, questionnaire and the resume (the inline resume text when the
// profile carries it, otherwise the best resume file decoded).
func (d *Driver) Fetch(ctx context.Context, scope driver.Scope, creds driver.Credentials, id string) (driver.Document, error) {
	if err := d.ValidateScope(scope); err != nil {
		return driver.Document{}, err
	}
	apiKey, err := requireService(creds)
	if err != nil {
		return driver.Document{}, err
	}
	raw, err := d.callRaw(ctx, "/applicants/"+escape(id), apiKey)
	if err != nil {
		return driver.Document{}, err
	}
	applicant, err := decodeApplicant(raw)
	if err != nil {
		return driver.Document{}, err
	}

	resume, extraction, err := d.resolveResume(ctx, id, applicant, apiKey)
	if err != nil {
		return driver.Document{}, err
	}
	title := fullName(applicant)
	if title == "" {
		title = id
	}
	return driver.Document{
		ResourceRef: driver.ResourceRef{
			ID:    id,
			Title: title,
			URL:   profileURL(applicant, id),
			// No Version: apply_date is when they applied, not when the record
			// last changed, and nothing else is monotonic. The reconcile pass
			// and content-hash dedupe handle staleness.
			UpdatedAt: truthyString(applicant, "apply_date"),
			ACL:       permissive(),
		},
		Markdown:   RenderApplicant(id, applicant, resume),
		Extraction: extraction,
	}, nil
}

// Probe implements driver.Driver. Candidates carry no per-user permission,
// so there is nothing to probe as the caller; with an id it reports the
// citation fields from the live record so a retrieval cites an up-to-date
// name and link.
func (d *Driver) Probe(ctx context.Context, scope driver.Scope, creds driver.Credentials, id string) (driver.ProbeResult, error) {
	if err := d.ValidateScope(scope); err != nil {
		return driver.ProbeResult{}, err
	}
	if id == "" {
		// Connection granularity: one allow settles the whole Connection.
		return driver.ProbeResult{Allowed: true}, nil
	}
	apiKey, err := requireService(creds)
	if err != nil {
		return driver.ProbeResult{}, err
	}
	data, err := d.call(ctx, "/applicants/"+escape(id), apiKey)
	if err != nil {
		return driver.ProbeResult{}, err
	}
	applicant, _ := data.(map[string]any)
	title := fullName(applicant)
	if title == "" {
		title = id
	}
	return driver.ProbeResult{Allowed: true, Title: title, URL: profileURL(applicant, id)}, nil
}

// resolveResume is an applicant's resume text and the extractor that produced
// it ("" when used verbatim): the inline profile field when present,
// otherwise the best resume FILE decoded. No resume is "" and no error — a
// candidate with only a questionnaire still belongs in the index.
func (d *Driver) resolveResume(ctx context.Context, applicantID string, applicant map[string]any, apiKey string) (string, string, error) {
	if inline := strings.TrimSpace(firstTruthyString(applicant, "resume_body", "resumetext", "resume_text")); inline != "" {
		return inline, "", nil
	}
	file, err := d.pickResumeFile(ctx, applicantID, apiKey)
	if err != nil || file == nil {
		return "", "", err
	}
	data, err := d.resumeBytes(ctx, file, applicantID)
	if err != nil || data == nil {
		return "", "", err
	}
	return d.DecodeResume(ctx, data, reportedMIME(file))
}

// pickResumeFile is the best resume file for an applicant, or nil: a file
// whose name says "resume"/"cv", else the first. The listing is normalized
// first (a single file arrives as a bare object).
func (d *Driver) pickResumeFile(ctx context.Context, applicantID, apiKey string) (map[string]any, error) {
	rows, err := d.paginate(ctx, "/files/applicant_id/"+escape(applicantID), apiKey)
	if err != nil {
		return nil, err
	}
	files := []map[string]any{}
	for _, row := range rows {
		if file, ok := row.(map[string]any); ok {
			files = append(files, file)
		}
	}
	if len(files) == 0 {
		return nil, nil
	}
	for _, file := range files {
		if resumeName.MatchString(fileName(file)) {
			return file, nil
		}
	}
	return files[0], nil
}

var resumeName = regexp.MustCompile(`(?i)resume|cv`)

// resumeBytes is a resume file's bytes: inline base64 when present, else a
// download. nil means there is nothing to read.
func (d *Driver) resumeBytes(ctx context.Context, file map[string]any, applicantID string) ([]byte, error) {
	if inline := firstTruthyString(file, "file_data", "content"); inline != "" {
		// Bounded by the ENCODED length first: base64 decodes to ~3/4 of it,
		// so an oversized inline resume is refused without being decoded.
		if err := assertResumeSize(applicantID, int64(len(inline))*3/4); err != nil {
			return nil, err
		}
		data, err := decodeBase64(inline)
		if err != nil {
			return nil, driver.Permanent("jazzhr applicant %s: resume is not valid base64", applicantID)
		}
		return data, nil
	}
	href := firstTruthyString(file, "file_url", "url")
	if href == "" {
		return nil, nil
	}
	// The authenticated download URL returns the RAW file, not a base64
	// envelope, and already carries the key, so it is fetched as-is.
	return d.fetchBytes(ctx, href, applicantID)
}

func assertResumeSize(applicantID string, n int64) error {
	if n > MaxResumeBytes {
		// A refusal rather than a silent skip: an operator should see it.
		return driver.Permanent("jazzhr applicant %s: resume is %dMB, over the %dMB limit",
			applicantID, int64(math.Round(float64(n)/(1<<20))), MaxResumeBytes>>20)
	}
	return nil
}

// fetchBytes downloads a file URL the API handed back.
//
// The URL comes from the source's response, so it is held to http(s) — a
// file:, gopher: or other scheme is not a download. (Go's client refuses
// those anyway; checked here so the refusal is explicit and classified.)
func (d *Driver) fetchBytes(ctx context.Context, href, applicantID string) ([]byte, error) {
	u, err := url.Parse(href)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
		return nil, driver.Permanent("jazzhr applicant %s: resume download URL is not an http(s) URL", applicantID)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u.String(), nil)
	if err != nil {
		return nil, driver.Permanent("jazzhr applicant %s: resume download URL is unusable", applicantID)
	}
	req.Header.Set("User-Agent", d.userAgent)
	res, err := d.http.Do(req)
	if err != nil {
		// netCause drops the URL, which carries the API key.
		return nil, driver.Transient("jazzhr file download failed: %v", netCause(err))
	}
	defer res.Body.Close()
	if res.StatusCode < 200 || res.StatusCode >= 300 {
		switch res.StatusCode {
		case http.StatusUnauthorized, http.StatusForbidden:
			return nil, driver.Denied("jazzhr file download returned %d", res.StatusCode)
		case http.StatusNotFound:
			return nil, nil // a missing file is not a resume
		}
		return nil, driver.Transient("jazzhr file download returned %d", res.StatusCode)
	}
	// Refused BEFORE reading when the server declares an oversized file.
	if res.ContentLength > 0 {
		if err := assertResumeSize(applicantID, res.ContentLength); err != nil {
			return nil, err
		}
	}
	data, err := io.ReadAll(io.LimitReader(res.Body, MaxResumeBytes+1))
	if err != nil {
		return nil, driver.Transient("jazzhr file download failed: %v", netCause(err))
	}
	// Backstop for a server that declared no length.
	if err := assertResumeSize(applicantID, int64(len(data))); err != nil {
		return nil, err
	}
	return data, nil
}

// DecodeResume decodes resume bytes to text, sniffing the real type because
// JazzHR's reported MIME is frequently wrong or empty (plain-text resumes
// arrive as application/octet-stream). It returns the text and the extract
// version that produced it ("" for plain text, used verbatim). A PDF or DOCX
// that will not parse is a *driver.PermanentError; anything that is neither
// and does not look like text yields "" rather than binary in the index.
func (d *Driver) DecodeResume(ctx context.Context, data []byte, mimeType string) (string, string, error) {
	if len(data) == 0 {
		return "", "", nil
	}
	mime := strings.ToLower(mimeType)

	if extract.IsPDF(data) || pdfMIME.MatchString(mime) {
		text, err := d.pdf.ExtractPDF(ctx, data)
		if err != nil {
			if ctx.Err() != nil {
				// The caller gave up; not the file's fault.
				return "", "", driver.Transient("jazzhr resume extraction cancelled: %v", ctx.Err())
			}
			return "", "", driver.Permanent("jazzhr resume could not be parsed as a PDF: %v", err)
		}
		return strings.TrimSpace(text), extract.PDFVersion, nil
	}
	if extract.IsZip(data) || mime == docxMIME {
		text, err := extract.DOCXText(data)
		if err != nil {
			return "", "", driver.Permanent("jazzhr resume could not be parsed as a DOCX: %v", err)
		}
		return strings.TrimSpace(text), extract.DOCXVersion, nil
	}
	if mime == "text/plain" || extract.LooksLikeText(data) {
		return strings.TrimSpace(strings.ToValidUTF8(string(data), "�")), "", nil
	}
	return "", "", nil
}

var pdfMIME = regexp.MustCompile(`^application/(x-)?pdf$`)

// decodeBase64 is as lenient as Node's Buffer.from(…, "base64"): whitespace
// and padding are optional, and the URL-safe alphabet is accepted.
func decodeBase64(s string) ([]byte, error) {
	s = strings.Map(func(r rune) rune {
		switch r {
		case ' ', '\n', '\r', '\t':
			return -1
		case '-':
			return '+'
		case '_':
			return '/'
		}
		return r
	}, s)
	return base64.RawStdEncoding.DecodeString(strings.TrimRight(s, "="))
}

func requireService(creds driver.Credentials) (string, error) {
	if creds.Service == "" {
		// A wiring bug, not a source answer: ingestion always runs with the key.
		return "", errors.New("no jazzhr api key supplied for a service-credentialled call")
	}
	return creds.Service, nil
}

// --- HTTP ---

// paginate walks JazzHR's path-segment pagination to the end of a listing,
// normalizing each page with AsArray.
func (d *Driver) paginate(ctx context.Context, path, apiKey string) ([]any, error) {
	records := []any{}
	for page := 1; page <= maxPages; page++ {
		suffix := ""
		if page > 1 {
			suffix = "/page/" + strconv.Itoa(page)
		}
		data, err := d.call(ctx, path+suffix, apiKey)
		if err != nil {
			return nil, err
		}
		batch := AsArray(data)
		if len(batch) == 0 {
			break
		}
		records = append(records, batch...)
		if len(batch) < d.pageSize {
			break
		}
	}
	return records, nil
}

// call is one GET against the API origin, decoded as JSON (numbers kept as
// json.Number). It appends the dual-spelling API key, sets the WAF-satisfying
// User-Agent, retries a 429 honouring Retry-After, and classifies every other
// failure: 401/403 → denied, 404 → permanent, anything else → transient.
//
// The API key rides in the URL, so no error built here carries the URL, and
// an error body that echoes the key has it redacted.
func (d *Driver) call(ctx context.Context, path, apiKey string) (any, error) {
	raw, err := d.callRaw(ctx, path, apiKey)
	if err != nil {
		return nil, err
	}
	return decodeJSON(raw)
}

// callRaw is call without the decode: the response body, bounded.
func (d *Driver) callRaw(ctx context.Context, path, apiKey string) ([]byte, error) {
	key := escape(apiKey)
	sep := "?"
	if strings.Contains(path, "?") {
		sep = "&"
	}
	target := d.apiOrigin + path + sep + "apikey=" + key + "&api_key=" + key

	for attempt := 0; attempt < rateLimitMaxAttempts; attempt++ {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, target, nil)
		if err != nil {
			return nil, fmt.Errorf("jazzhr request for %s could not be built", path)
		}
		req.Header.Set("User-Agent", d.userAgent)
		req.Header.Set("Accept", "application/json")

		res, err := d.http.Do(req)
		if err != nil {
			return nil, driver.Transient("jazzhr request failed: %v", netCause(err))
		}

		if res.StatusCode >= 200 && res.StatusCode < 300 {
			data, err := readBounded(res.Body)
			res.Body.Close()
			return data, err
		}

		if res.StatusCode == http.StatusTooManyRequests && attempt < rateLimitMaxAttempts-1 {
			wait := retryAfter(res.Header.Get("Retry-After"), attempt)
			_, _ = io.Copy(io.Discard, io.LimitReader(res.Body, maxErrorBodyBytes))
			res.Body.Close()
			if err := d.sleep(ctx, wait); err != nil {
				return nil, driver.Transient("jazzhr rate-limit backoff interrupted: %v", err)
			}
			continue
		}

		detail := failureDetail(res.Body, apiKey)
		res.Body.Close()
		switch res.StatusCode {
		case http.StatusUnauthorized, http.StatusForbidden:
			// A rejected KEY or the WAF / a disabled account: the whole
			// Connection failing, never a per-candidate drop.
			return nil, driver.Denied("jazzhr returned %d%s", res.StatusCode, detail)
		case http.StatusNotFound:
			// A gone applicant/job is permanent, but must not masquerade as
			// a credential denial.
			return nil, driver.Permanent("jazzhr returned 404%s", detail)
		}
		return nil, driver.Transient("jazzhr returned %d%s", res.StatusCode, detail)
	}
	return nil, driver.Transient("jazzhr still rate-limited after %d attempts: %s", rateLimitMaxAttempts, path)
}

func readBounded(body io.Reader) ([]byte, error) {
	raw, err := io.ReadAll(io.LimitReader(body, maxResponseBytes+1))
	if err != nil {
		return nil, driver.Transient("jazzhr response could not be read: %v", netCause(err))
	}
	if len(raw) > maxResponseBytes {
		return nil, driver.Permanent("jazzhr response exceeds %dMB", maxResponseBytes>>20)
	}
	return raw, nil
}

func decodeJSON(raw []byte) (any, error) {
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	var data any
	if err := dec.Decode(&data); err != nil {
		return nil, driver.Transient("jazzhr returned an unreadable response: %v", err)
	}
	return data, nil
}

// retryAfter is the wait before retrying a 429: Retry-After (seconds) when
// the server sent one, capped; otherwise exponential backoff.
func retryAfter(header string, attempt int) time.Duration {
	if header = strings.TrimSpace(header); header != "" {
		if seconds, err := strconv.ParseFloat(header, 64); err == nil && seconds >= 0 && !math.IsInf(seconds, 0) {
			return min(time.Duration(seconds*float64(time.Second)), maxRetryAfter)
		}
	}
	return rateLimitBaseDelay << attempt
}

func failureDetail(body io.Reader, apiKey string) string {
	raw, _ := io.ReadAll(io.LimitReader(body, maxErrorBodyBytes))
	text := strings.TrimSpace(strings.ToValidUTF8(string(raw), "�"))
	if apiKey != "" {
		text = strings.ReplaceAll(text, apiKey, "[redacted]")
	}
	if runes := []rune(text); len(runes) > errorDetailRunes {
		text = string(runes[:errorDetailRunes])
	}
	if text == "" {
		return ""
	}
	return ": " + text
}

// netCause drops the request URL a *url.Error carries — here it holds the
// API key — keeping the message about the failure itself.
func netCause(err error) error {
	var urlErr *url.Error
	if errors.As(err, &urlErr) {
		return urlErr.Err
	}
	return err
}

// --- shapes ---

// AsArray is a page payload as rows, tolerating a bare array, a bare object
// (a one-item listing comes back as the item itself), or an UNAMBIGUOUS page
// wrapper — exactly one key, holding the array. A genuine single record that
// carries an array-valued field among others is one row, not its inner
// array. Anything else is no rows.
func AsArray(data any) []any {
	switch v := data.(type) {
	case []any:
		return v
	case map[string]any:
		if len(v) == 1 {
			for _, only := range v {
				if inner, ok := only.([]any); ok {
					return inner
				}
			}
		}
		return []any{v}
	}
	return []any{}
}

func fullName(applicant map[string]any) string {
	first := strings.TrimSpace(firstTruthyString(applicant, "first_name", "firstName"))
	last := strings.TrimSpace(firstTruthyString(applicant, "last_name", "lastName"))
	return joinNonEmpty(" ", first, last)
}

func profileURL(applicant map[string]any, applicantID string) string {
	if prospect := strings.TrimSpace(truthyString(applicant, "prospect_int_id")); prospect != "" {
		return "https://app.jazz.co/app/v2/candidate/" + escape(prospect) + "/profile"
	}
	return "https://app.jazz.co/app/v2/candidate/" + escape(applicantID) + "/profile"
}

func fileName(file map[string]any) string {
	return strings.TrimSpace(firstTruthyString(file, "file_name", "filename", "name"))
}

func reportedMIME(file map[string]any) string {
	return strings.TrimSpace(firstTruthyString(file, "mimeType", "mime_type", "content_type"))
}

// RenderApplicant renders one applicant to Markdown. Only the sections that
// have content appear.
func RenderApplicant(applicantID string, applicant map[string]any, resume string) string {
	name := fullName(applicant)
	if name == "" {
		name = "Applicant " + applicantID
	}
	lines := []string{"# " + name, ""}

	facts := []string{}
	if v := truthyString(applicant, "email"); v != "" {
		facts = append(facts, "- **Email:** "+v)
	}
	if v := truthyString(applicant, "phone"); v != "" {
		facts = append(facts, "- **Phone:** "+v)
	}
	if location := joinNonEmpty(", ", truthyString(applicant, "city"), truthyString(applicant, "state")); location != "" {
		facts = append(facts, "- **Location:** "+location)
	}
	if v := strings.TrimSpace(firstTruthyString(applicant, "linkedin_url", "linkedin")); v != "" {
		facts = append(facts, "- **LinkedIn:** "+v)
	}
	if v := truthyString(applicant, "apply_date"); v != "" {
		facts = append(facts, "- **Applied:** "+v)
	}
	if len(facts) > 0 {
		lines = append(append(lines, facts...), "")
	}

	if questionnaire := renderQuestionnaire(applicant["questionnaire"]); questionnaire != "" {
		lines = append(lines, "## Questionnaire", "", questionnaire, "")
	}
	if resume != "" {
		lines = append(lines, "## Resume", "", strings.TrimSpace(resume), "")
	}
	return strings.TrimRight(strings.Join(lines, "\n"), " \t\n\r") + "\n"
}

// renderQuestionnaire renders the questionnaire, which JazzHR returns as an
// array of {question, answer} or an object of question→answer. Anything else
// renders nothing.
func renderQuestionnaire(questionnaire any) string {
	if !truthy(questionnaire) {
		return ""
	}
	type pair struct{ question, answer string }
	var pairs []pair
	switch v := questionnaire.(type) {
	case []any:
		for _, entry := range v {
			record, ok := entry.(map[string]any)
			if !ok {
				continue
			}
			question := strings.TrimSpace(jsString(firstPresent(record, "question", "text", "label")))
			answer := strings.TrimSpace(jsString(firstPresent(record, "answer", "response", "value")))
			if question != "" || answer != "" {
				if question == "" {
					question = "Question"
				}
				pairs = append(pairs, pair{question, answer})
			}
		}
	case orderedObject:
		for _, key := range v.keys {
			pairs = append(pairs, pair{key, strings.TrimSpace(jsString(v.values[key]))})
		}
	case map[string]any:
		// Only reached for a questionnaire not decoded through
		// orderedQuestionnaire; key order is then unspecified.
		for key, answer := range v {
			pairs = append(pairs, pair{key, strings.TrimSpace(jsString(answer))})
		}
	}
	parts := make([]string, len(pairs))
	for i, p := range pairs {
		parts[i] = "**" + p.question + "**\n\n" + p.answer
	}
	return strings.Join(parts, "\n\n")
}

// decodeApplicant decodes an applicant record, keeping an object-shaped
// questionnaire's question order (a Go map would lose it, and the order is
// the questionnaire's).
func decodeApplicant(raw []byte) (map[string]any, error) {
	data, err := decodeJSON(raw)
	if err != nil {
		return nil, err
	}
	applicant, _ := data.(map[string]any)
	if _, isObject := applicant["questionnaire"].(map[string]any); isObject {
		var fields map[string]json.RawMessage
		if json.Unmarshal(raw, &fields) == nil {
			if ordered, ok := orderedFromRaw(fields["questionnaire"]); ok {
				applicant["questionnaire"] = ordered
			}
		}
	}
	return applicant, nil
}

// orderedObject is a JSON object with its keys in JavaScript's
// Object.entries order: array-index keys ascending, then the rest in document
// order (a repeated key keeps its first position and its last value).
type orderedObject struct {
	keys   []string
	values map[string]any
}

func orderedFromRaw(raw json.RawMessage) (orderedObject, bool) {
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	if tok, err := dec.Token(); err != nil || tok != json.Delim('{') {
		return orderedObject{}, false
	}
	out := orderedObject{values: map[string]any{}}
	var indexKeys, otherKeys []string
	for dec.More() {
		tok, err := dec.Token()
		if err != nil {
			return orderedObject{}, false
		}
		key, _ := tok.(string)
		var value any
		if err := dec.Decode(&value); err != nil {
			return orderedObject{}, false
		}
		if _, seen := out.values[key]; !seen {
			if isArrayIndex(key) {
				indexKeys = append(indexKeys, key)
			} else {
				otherKeys = append(otherKeys, key)
			}
		}
		out.values[key] = value
	}
	sort.SliceStable(indexKeys, func(i, j int) bool {
		a, _ := strconv.ParseUint(indexKeys[i], 10, 32)
		b, _ := strconv.ParseUint(indexKeys[j], 10, 32)
		return a < b
	})
	out.keys = append(indexKeys, otherKeys...)
	return out, true
}

func isArrayIndex(key string) bool {
	n, err := strconv.ParseUint(key, 10, 32)
	return err == nil && n < math.MaxUint32 && strconv.FormatUint(n, 10) == key
}

// --- JavaScript-flavoured value helpers ---
//
// Records come back as loosely typed JSON whose field types vary by shape,
// and the TypeScript driver read them with `??`, `||` and String(). These
// reproduce exactly those semantics so the Markdown is the same.

// firstPresent is `a ?? b ?? …`: the first key present with a non-null value.
func firstPresent(m map[string]any, keys ...string) any {
	for _, k := range keys {
		if v, ok := m[k]; ok && v != nil {
			return v
		}
	}
	return nil
}

// firstTruthyString is `String(a || b || …)` over the keys, "" when none is
// truthy.
func firstTruthyString(m map[string]any, keys ...string) string {
	for _, k := range keys {
		if v := m[k]; truthy(v) {
			return jsString(v)
		}
	}
	return ""
}

func truthyString(m map[string]any, key string) string { return firstTruthyString(m, key) }

func truthy(v any) bool {
	switch x := v.(type) {
	case nil:
		return false
	case string:
		return x != ""
	case bool:
		return x
	case json.Number:
		f, err := x.Float64()
		return err != nil || (f != 0 && !math.IsNaN(f))
	case float64:
		return x != 0 && !math.IsNaN(x)
	}
	return true
}

// jsString is JavaScript's String(v) for decoded JSON (null/undefined → "").
func jsString(v any) string {
	switch x := v.(type) {
	case nil:
		return ""
	case string:
		return x
	case json.Number:
		return x.String()
	case bool:
		return strconv.FormatBool(x)
	case float64:
		return strconv.FormatFloat(x, 'f', -1, 64)
	case []any:
		parts := make([]string, len(x))
		for i, e := range x {
			parts[i] = jsString(e)
		}
		return strings.Join(parts, ",")
	}
	return "[object Object]"
}

func joinNonEmpty(sep string, values ...string) string {
	kept := values[:0:0]
	for _, v := range values {
		if v != "" {
			kept = append(kept, v)
		}
	}
	return strings.Join(kept, sep)
}

// escape is encodeURIComponent: a value safe as one path segment or query
// parameter.
func escape(value string) string {
	return strings.ReplaceAll(url.QueryEscape(value), "+", "%20")
}
