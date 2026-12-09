// Package gdrive is the Google Drive driver (docs/adr/0038).
//
// Scope is ONE folder, and the scope check is the reason this driver looks the
// way it does: Drive has no "is this file under that folder" query, only a
// file's immediate `parents`. So membership is asserted by walking parents
// upward, and the walk is bounded — an unbounded one is a denial of service
// against ourselves on a deep or cyclic hierarchy.
//
// Inputs from driver.ConnectionConfig: Getenv("GDRIVE_API_ORIGIN"). The
// ingestion credential arrives per call as Credentials.Service: an SA key JSON
// (minted and refreshed through googleauth) or a raw access token.
//
// Ported from 9eebd6a3:orchestrator/apps/connection-broker/src/drivers/gdrive.ts. The
// TypeScript driver had no webhook parser, and neither does this one.
package gdrive

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"math"
	"net/http"
	"net/url"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
	"unicode"

	"github.com/aktisai/orchestrator/engines/temporal/internal/broker/driver"
	"github.com/aktisai/orchestrator/engines/temporal/internal/broker/extract"
	"github.com/aktisai/orchestrator/engines/temporal/internal/broker/googleauth"
)

const (
	// DefaultAPIOrigin is the Drive v3 API.
	DefaultAPIOrigin = "https://www.googleapis.com/drive/v3"
	// DefaultPageSize is files per listing page.
	DefaultPageSize = 100
	// MaxJSONBytes bounds one metadata/listing response.
	MaxJSONBytes = 16 << 20
	// MaxTextBytes bounds an exported or plain-text download. More is refused
	// (permanently: the file will not shrink) rather than truncated silently.
	MaxTextBytes = 32 << 20

	// maxFolderDepth is how far up the parent chain the scope check walks —
	// generous for real hierarchies and finite for hostile ones.
	maxFolderDepth = 16
	// maxTreeFolders is how many folders one Corpus may span. Every folder
	// becomes an `'<id>' in parents` term in a single query, and Drive's query
	// strings are not unbounded.
	maxTreeFolders = 200
	// maxTreePages is pages of subfolders read per parent before giving up.
	maxTreePages = 50
	// queryParentsPerRequest is parent folders named per QueryAsUser request:
	// a long OR chain starts failing with an unhelpful 400 well before
	// maxTreeFolders; 30 stays comfortably inside.
	queryParentsPerRequest = 30

	folderMime   = "application/vnd.google-apps.folder"
	shortcutMime = "application/vnd.google-apps.shortcut"
	pdfMime      = "application/pdf"

	fileFields   = "id,name,mimeType,modifiedTime,version,webViewLink,trashed,parents,size,shortcutDetails"
	targetFields = "id,name,mimeType,modifiedTime,version,webViewLink,trashed,parents,size"
)

// exportable: Google Docs formats have no bytes to download; they export.
var exportable = map[string]string{
	"application/vnd.google-apps.document":     "text/plain",
	"application/vnd.google-apps.presentation": "text/plain",
	"application/vnd.google-apps.spreadsheet":  "text/csv",
}

// ooxml: Office Open XML formats and the extractor that reads them. `.xlsm`
// is structurally a `.xlsx`, so it uses the spreadsheet path.
var ooxml = map[string]string{
	"application/vnd.openxmlformats-officedocument.wordprocessingml.document": "docx",
	"application/vnd.openxmlformats-officedocument.spreadsheetml.sheet":       "xlsx",
	"application/vnd.ms-excel.sheet.macroEnabled.12":                          "xlsx",
}

// plainText: formats indexed verbatim. XML included: it is already text, so
// it needs no parser, and skipping it dropped real content.
var plainText = map[string]bool{
	"text/plain":       true,
	"text/markdown":    true,
	"text/csv":         true,
	"application/json": true,
	"text/xml":         true,
	"application/xml":  true,
}

// queryTypeMime: SourceQuery `type` values Drive can filter on.
var queryTypeMime = map[string]string{
	"document":     "application/vnd.google-apps.document",
	"spreadsheet":  "application/vnd.google-apps.spreadsheet",
	"presentation": "application/vnd.google-apps.presentation",
	"pdf":          pdfMime,
}

var rateLimited = regexp.MustCompile(`(?i)rateLimitExceeded|userRateLimitExceeded|quotaExceeded`)

// Options configures a Driver. The zero value talks to Drive itself.
type Options struct {
	// HTTP performs Drive requests; nil means a client with a five-minute
	// timeout (a 25MB download included).
	HTTP *http.Client
	// PageSize is files per listing page; zero means DefaultPageSize.
	PageSize int
	// APIOrigin overrides DefaultAPIOrigin (the e2e suite's fake).
	APIOrigin string
	// Credential mints and refreshes the ingestion token when the service
	// credential is an SA key; nil means one using HTTP.
	Credential *googleauth.ServiceCredential
	// PDF extracts PDF text; nil means &extract.Pdftotext{}.
	PDF extract.PDFExtractor
	// Logf logs; nil means log.Printf.
	Logf func(format string, args ...any)
}

// Driver is the Google Drive driver. Safe for concurrent use.
type Driver struct {
	http      *http.Client
	pageSize  int
	apiOrigin string
	creds     *googleauth.ServiceCredential
	pdf       extract.PDFExtractor
	logf      func(format string, args ...any)

	mu sync.Mutex
	// folderTrees is scoped folder id -> that folder and everything beneath
	// it. One driver per corpus binding, so the tree is enumerated once per
	// sync rather than once per page.
	folderTrees map[string][]string
}

var (
	_ driver.Driver       = (*Driver)(nil)
	_ driver.UserReader   = (*Driver)(nil)
	_ driver.UserSearcher = (*Driver)(nil)
	_ driver.UserQuerier  = (*Driver)(nil)
)

// Factory builds the gdrive driver for one Connection.
func Factory(cfg driver.ConnectionConfig) (driver.Driver, error) {
	origin := ""
	if cfg.Getenv != nil {
		origin = cfg.Getenv("GDRIVE_API_ORIGIN")
	}
	return New(Options{APIOrigin: origin}), nil
}

// New builds a Driver.
func New(o Options) *Driver {
	d := &Driver{
		http:        o.HTTP,
		pageSize:    o.PageSize,
		apiOrigin:   strings.TrimRight(o.APIOrigin, "/"),
		creds:       o.Credential,
		pdf:         o.PDF,
		logf:        o.Logf,
		folderTrees: map[string][]string{},
	}
	if d.http == nil {
		d.http = &http.Client{Timeout: 5 * time.Minute}
	}
	if d.pageSize <= 0 {
		d.pageSize = DefaultPageSize
	}
	if d.apiOrigin == "" {
		d.apiOrigin = DefaultAPIOrigin
	}
	if d.creds == nil {
		d.creds = &googleauth.ServiceCredential{HTTP: d.http}
	}
	if d.pdf == nil {
		d.pdf = &extract.Pdftotext{}
	}
	if d.logf == nil {
		d.logf = log.Printf
	}
	return d
}

// flexString decodes a JSON string or number as its text. Drive reports
// `version` and `size` as strings; a number is accepted rather than failing
// the whole listing.
type flexString string

func (f *flexString) UnmarshalJSON(b []byte) error {
	if string(b) == "null" {
		return nil
	}
	var s string
	if err := json.Unmarshal(b, &s); err == nil {
		*f = flexString(s)
		return nil
	}
	var n json.Number
	if err := json.Unmarshal(b, &n); err != nil {
		return err
	}
	*f = flexString(n.String())
	return nil
}

type driveFile struct {
	ID           string     `json:"id"`
	Name         string     `json:"name"`
	MimeType     string     `json:"mimeType"`
	ModifiedTime string     `json:"modifiedTime"`
	Version      flexString `json:"version"`
	WebViewLink  string     `json:"webViewLink"`
	Trashed      bool       `json:"trashed"`
	Parents      []string   `json:"parents"`
	// Size is bytes, as a STRING — Drive reports it that way.
	Size flexString `json:"size"`
	// ShortcutDetails is present only on shortcuts. targetMimeType is in the
	// LISTING, so indexability costs no extra call.
	ShortcutDetails *struct {
		TargetID       string `json:"targetId"`
		TargetMimeType string `json:"targetMimeType"`
	} `json:"shortcutDetails"`
}

type fileList struct {
	Files         []driveFile `json:"files"`
	NextPageToken string      `json:"nextPageToken"`
}

// effectiveMime is what a file effectively IS, following a shortcut.
//
// Drive folders are routinely organised with shortcuts — a live Drive had 54
// of them, pointing at meeting notes that are ordinary Google Docs. Judging
// them by their own mime type skipped every one.
func effectiveMime(f driveFile) string {
	if f.MimeType != shortcutMime {
		return f.MimeType
	}
	if f.ShortcutDetails == nil {
		return ""
	}
	return f.ShortcutDetails.TargetMimeType
}

// indexable reports whether a file's bytes are worth indexing as text.
// Folders are traversed, not indexed; anything binary would embed as noise.
func indexable(f driveFile) bool {
	mime := effectiveMime(f)
	if mime == folderMime {
		return false
	}
	_, export := exportable[mime]
	_, office := ooxml[mime]
	return export || plainText[mime] || mime == pdfMime || office
}

// Provider implements driver.Driver.
func (d *Driver) Provider() string { return "gdrive" }

// ValidateScope implements driver.Driver.
func (d *Driver) ValidateScope(scope driver.Scope) error {
	if scope.Space != "" || scope.Channel != "" || scope.JobID != "" || scope.Mailbox != "" {
		return errors.New("a gdrive connection must set scope.folderID (or scope.all) and nothing else")
	}
	if (scope.FolderID != "") == scope.All {
		return errors.New("a gdrive corpus must set exactly one of scope.folderID or scope.all")
	}
	// The folder id is interpolated into a query string, where an apostrophe
	// would terminate the quoted term and let the rest be read as query syntax.
	if scope.FolderID != "" && !isFolderID(scope.FolderID) {
		return fmt.Errorf("illegal gdrive folder id: %s", scope.FolderID)
	}
	return nil
}

func isFolderID(s string) bool {
	for _, r := range s {
		if !(r >= 'A' && r <= 'Z' || r >= 'a' && r <= 'z' || r >= '0' && r <= '9' || r == '_' || r == '-') {
			return false
		}
	}
	return s != ""
}

// ProbeGranularity implements driver.Driver: Drive authorizes a file.
func (d *Driver) ProbeGranularity() driver.ProbeGranularity { return driver.GranularityResource }

// List lists the folder's indexable files, RECURSIVELY.
//
// Drive has no "in parents, at any depth" operator, so the tree is enumerated
// first and every folder in it named as a parent in one query. That keeps the
// cursor a plain Drive pageToken. (Asking for `'<id>' in parents` alone is ONE
// level: a nested document was readable by Fetch and could never be indexed.)
func (d *Driver) List(ctx context.Context, scope driver.Scope, creds driver.Credentials, since string) (driver.ListPage, error) {
	if err := d.ValidateScope(scope); err != nil {
		return driver.ListPage{}, err
	}
	if scope.All {
		return driver.ListWildcard(ctx, scope, creds, enumerateFolders,
			func(folderID string) driver.Scope { return driver.Scope{FolderID: folderID} },
			d.listFolder)
	}
	return d.listFolder(ctx, scope, creds, since)
}

// enumerateFolders refuses: a wildcard gdrive corpus must name its folders.
// Drive has no cheap, complete "every folder this credential can reach"
// query, and "the whole Drive account" is both unbounded and rarely what an
// operator means — so wildcard is supported only when the Connection caps it
// with allowedScopes.folderIDs (Scope.AllowedUnits, which ListWildcard uses
// before it ever calls this).
func enumerateFolders(context.Context, driver.Credentials) ([]string, error) {
	return nil, driver.Permanent("a wildcard gdrive corpus requires the Connection to cap it with allowedScopes.folderIDs")
}

func (d *Driver) listFolder(ctx context.Context, scope driver.Scope, creds driver.Credentials, since string) (driver.ListPage, error) {
	if err := d.ValidateScope(scope); err != nil {
		return driver.ListPage{}, err
	}
	// Ingestion: an SA key is minted + refreshed here; a raw token is used as-is.
	token, err := d.creds.Bearer(ctx, creds.Service)
	if err != nil {
		return driver.ListPage{}, err
	}

	folders, err := d.descendantFolders(ctx, scope.FolderID, token)
	if err != nil {
		return driver.ListPage{}, err
	}

	params := url.Values{
		"q":      {"(" + parentsClause(folders) + ") and trashed = false"},
		"fields": {"nextPageToken,files(" + fileFields + ")"},
		// Shared Drive items too, not just My Drive (paired with
		// supportsAllDrives on every request). A folder in a Shared Drive
		// otherwise lists as empty however much the credential can see.
		"pageSize":                  {strconv.Itoa(d.pageSize)},
		"includeItemsFromAllDrives": {"true"},
	}
	if since != "" {
		params.Set("pageToken", since)
	}
	var body fileList
	if err := d.callJSON(ctx, "/files", token, params, &body); err != nil {
		return driver.ListPage{}, err
	}

	// Say what was left behind. Skipping unsupported types is right; doing it
	// SILENTLY is what let a folder of PDFs index as empty and look like it
	// had worked.
	var skippedOrder []string
	skipped := map[string]int{}
	page := driver.ListPage{Resources: []driver.ResourceRef{}}
	for _, f := range body.Files {
		if indexable(f) {
			page.Resources = append(page.Resources, d.refFor(ctx, f, token))
			continue
		}
		mime := f.MimeType
		if mime == "" {
			mime = "unknown"
		}
		if mime == folderMime {
			continue
		}
		if skipped[mime] == 0 {
			skippedOrder = append(skippedOrder, mime)
		}
		skipped[mime]++
	}
	if len(skippedOrder) > 0 {
		parts := make([]string, len(skippedOrder))
		for i, mime := range skippedOrder {
			parts[i] = fmt.Sprintf("%dx %s", skipped[mime], mime)
		}
		d.logf("gdrive: not indexed, unsupported type: %s", strings.Join(parts, ", "))
	}
	page.Cursor = body.NextPageToken
	return page, nil
}

// refFor is a resource ref, following a shortcut to whatever it points at.
//
// The ID stays the SHORTCUT's: the shortcut is what lives in the scoped
// folder, and its target usually does not. The VERSION, though, is the
// target's: a shortcut's own version never changes when the document it points
// at is edited, so a corpus keyed on it would go stale with nothing to notice.
func (d *Driver) refFor(ctx context.Context, f driveFile, token string) driver.ResourceRef {
	if f.ShortcutDetails == nil || f.ShortcutDetails.TargetID == "" {
		return toRef(f)
	}
	var target driveFile
	params := url.Values{"fields": {"id,version,modifiedTime,mimeType,size"}}
	if err := d.callJSON(ctx, "/files/"+url.PathEscape(f.ShortcutDetails.TargetID), token, params, &target); err != nil {
		// A target we cannot read is still a shortcut we listed. Fall back to
		// the shortcut's own metadata rather than dropping the resource: the
		// fetch will refuse it later, with a reason.
		return toRef(f)
	}
	ref := toRef(f)
	ref.Version = string(target.Version)
	ref.UpdatedAt = target.ModifiedTime
	return ref
}

// descendantFolders is the scoped folder and every folder beneath it.
//
// Breadth-first and depth-bounded by the same constant the scope walk uses,
// so the two agree about how deep a corpus reaches. Refuses rather than
// truncates past maxTreeFolders: quietly dropping folders would under-index a
// client's corpus and look like an empty subfolder.
func (d *Driver) descendantFolders(ctx context.Context, root, token string) ([]string, error) {
	d.mu.Lock()
	cached, ok := d.folderTrees[root]
	d.mu.Unlock()
	if ok {
		return cached, nil
	}

	all := []string{root}
	seen := map[string]bool{root: true}
	frontier := []string{root}
	for depth := 0; depth < maxFolderDepth && len(frontier) > 0; depth++ {
		var next []string
		for _, parent := range frontier {
			pageToken := ""
			// Bounded: a provider that always returns a nextPageToken would
			// otherwise spin here forever.
			for page := 0; page < maxTreePages; page++ {
				params := url.Values{
					"q":                         {"'" + parent + "' in parents and mimeType = '" + folderMime + "' and trashed = false"},
					"fields":                    {"nextPageToken,files(id)"},
					"pageSize":                  {strconv.Itoa(d.pageSize)},
					"includeItemsFromAllDrives": {"true"},
				}
				if pageToken != "" {
					params.Set("pageToken", pageToken)
				}
				var body fileList
				if err := d.callJSON(ctx, "/files", token, params, &body); err != nil {
					return nil, err
				}
				for _, folder := range body.Files {
					// A shortcut or a cycle would otherwise loop until the depth
					// bound. An id that could break out of the query term is not
					// a folder id Drive issues; it is skipped, not quoted.
					if seen[folder.ID] || !isFolderID(folder.ID) {
						continue
					}
					seen[folder.ID] = true
					all = append(all, folder.ID)
					next = append(next, folder.ID)
				}
				pageToken = body.NextPageToken
				if pageToken == "" {
					break
				}
			}
		}
		if len(all) > maxTreeFolders {
			return nil, driver.Permanent("gdrive folder %s contains more than %d folders; scope this Corpus to a narrower folder", root, maxTreeFolders)
		}
		frontier = next
	}

	d.mu.Lock()
	d.folderTrees[root] = all
	d.mu.Unlock()
	return all, nil
}

func parentsClause(folders []string) string {
	terms := make([]string, len(folders))
	for i, id := range folders {
		terms[i] = "'" + id + "' in parents"
	}
	return strings.Join(terms, " or ")
}

// Fetch implements driver.Driver. A user read runs on their delegated token;
// a sync read falls back to the service credential.
func (d *Driver) Fetch(ctx context.Context, scope driver.Scope, creds driver.Credentials, id string) (driver.Document, error) {
	if err := d.ValidateScope(scope); err != nil {
		return driver.Document{}, err
	}
	token := creds.Delegated
	if token == "" {
		var err error
		if token, err = d.creds.Bearer(ctx, creds.Service); err != nil {
			return driver.Document{}, err
		}
	}
	f, err := d.metadata(ctx, id, token)
	if err != nil {
		return driver.Document{}, err
	}
	if err := d.assertInScope(ctx, f, scope, token); err != nil {
		return driver.Document{}, err
	}
	return d.document(ctx, f, token)
}

// ReadAsUser reads any file the CALLER can see (see driver.UserReader).
//
// No parent walk: Drive applies this user's own permissions, so a file they
// cannot open comes back 404 wherever it lives.
func (d *Driver) ReadAsUser(ctx context.Context, creds driver.Credentials, id string) (driver.Document, error) {
	token, err := requireDelegated(creds, "a gdrive user read")
	if err != nil {
		return driver.Document{}, err
	}
	f, err := d.metadata(ctx, id, token)
	if err != nil {
		return driver.Document{}, err
	}
	return d.document(ctx, f, token)
}

func (d *Driver) metadata(ctx context.Context, id, token string) (driveFile, error) {
	var f driveFile
	err := d.callJSON(ctx, "/files/"+url.PathEscape(id), token, url.Values{"fields": {fileFields}}, &f)
	return f, err
}

func (d *Driver) document(ctx context.Context, f driveFile, token string) (driver.Document, error) {
	text, extraction, err := d.readContent(ctx, f, token, true)
	if err != nil {
		return driver.Document{}, err
	}
	return driver.Document{ResourceRef: toRef(f), Markdown: text, Extraction: extraction}, nil
}

// SearchAsUser is live full-text search, as the caller, inside the corpus's
// folder.
//
// `fullText contains '...'` is a single-quoted Drive literal, so the caller's
// words are escaped rather than stripped — the words are the question.
//
// `'<id>' in parents` is ONE level, and the corpus is recursive, so the query
// cannot express the bound on its own. This searches the user's whole Drive
// and keeps only what the parent-chain walk — the same code Fetch enforces
// scope with — says is inside.
func (d *Driver) SearchAsUser(ctx context.Context, creds driver.Credentials, scope driver.Scope, query string, limit int) ([]driver.SearchHit, error) {
	if err := d.ValidateScope(scope); err != nil {
		return nil, err
	}
	token, err := requireDelegated(creds, "a gdrive search")
	if err != nil {
		return nil, err
	}
	if limit <= 0 {
		limit = driver.QueryDefaultLimit
	}
	trimmed := jsTrim(query)
	if trimmed == "" {
		return []driver.SearchHit{}, nil
	}

	params := url.Values{
		"q":      {"fullText contains '" + driveString(trimmed) + "' and trashed = false"},
		"fields": {"files(" + fileFields + ")"},
		// Over-fetched on purpose: the scope filter below removes most of
		// these, and asking for exactly `limit` would return a short page of
		// hits that happen to be in the folder rather than the best ones.
		"pageSize":                  {strconv.Itoa(min(limit*10, 100))},
		"includeItemsFromAllDrives": {"true"},
	}
	var body fileList
	if err := d.callJSON(ctx, "/files", token, params, &body); err != nil {
		return nil, err
	}

	hits := []driver.SearchHit{}
	for _, f := range body.Files {
		if len(hits) >= limit {
			break
		}
		if !indexable(f) {
			continue
		}
		// Run as the CALLER, so a file whose parent chain they cannot see is
		// not in their corpus either. A walk that cannot complete is not
		// evidence the file is inside: dropping it is the safe direction.
		if err := d.assertInScope(ctx, f, scope, token); err != nil {
			continue
		}
		hits = append(hits, driver.SearchHit{ResourceRef: toRef(f)})
	}
	return hits, nil
}

// QueryAsUser is a structured query over the folder tree's files, as the
// caller (see driver.UserQuerier).
//
// Built the way List is rather than the way SearchAsUser is: a filter-only
// query has no words, so the user's whole Drive sorted by time would be mostly
// files from elsewhere. The bound goes INTO the query — every folder in the
// tree named as a parent. The tree may come from the cache a sync filled with
// the service credential, which is fine: it is a set of folder ids inside the
// scope, not a grant. What the caller may SEE is decided by the file query,
// which always runs as them.
//
//	text   → fullText contains '…'   title  → name contains '…'
//	after  → modifiedTime >= 'DT00:00:00'
//	before → modifiedTime < 'DT00:00:00'
//	type   → mimeType = '…' for document|spreadsheet|presentation|pdf
//	author → '<email>' in owners, ONLY for an email: Drive knows owners by
//	         address, not by name, so a name is refused rather than guessed.
//
// Batched, because a wide tree's parent clause outgrows what Drive accepts in
// one `q`. For newest/oldest the merge is exact; relevance cannot be merged
// (Drive's scores are not comparable across queries and are not returned), so
// batches are concatenated in order: exact within one, APPROXIMATE across.
func (d *Driver) QueryAsUser(ctx context.Context, creds driver.Credentials, scope driver.Scope, query driver.SourceQuery) (driver.QueryResult, error) {
	if err := d.ValidateScope(scope); err != nil {
		return driver.QueryResult{}, err
	}
	token, err := requireDelegated(creds, "a gdrive user read")
	if err != nil {
		return driver.QueryResult{}, err
	}
	q, err := driver.ResolveQuery(query)
	if err != nil {
		return driver.QueryResult{}, err
	}

	var unsupported []string
	if q.Author != "" && !strings.Contains(q.Author, "@") {
		unsupported = append(unsupported, "author")
	}
	typeMime := ""
	if q.Type != "" {
		if typeMime = queryTypeMime[q.Type]; typeMime == "" {
			unsupported = append(unsupported, "type")
		}
	}
	if len(unsupported) > 0 {
		return driver.QueryResult{Hits: []driver.SearchHit{}, Unsupported: unsupported}, nil
	}

	var filters []string
	if q.Text != "" {
		filters = append(filters, "fullText contains '"+driveString(q.Text)+"'")
	}
	if q.Title != "" {
		filters = append(filters, "name contains '"+driveString(q.Title)+"'")
	}
	if q.After != "" {
		filters = append(filters, "modifiedTime >= '"+q.After+"T00:00:00'")
	}
	if q.Before != "" {
		filters = append(filters, "modifiedTime < '"+q.Before+"T00:00:00'")
	}
	if typeMime != "" {
		filters = append(filters, "mimeType = '"+typeMime+"'")
	}
	if q.Author != "" {
		filters = append(filters, "'"+driveString(q.Author)+"' in owners")
	}

	folders, err := d.descendantFolders(ctx, scope.FolderID, token)
	if err != nil {
		return driver.QueryResult{}, err
	}
	var batches [][]string
	for i := 0; i < len(folders); i += queryParentsPerRequest {
		batches = append(batches, folders[i:min(i+queryParentsPerRequest, len(folders))])
	}

	pages := make([][]driveFile, len(batches))
	errs := make([]error, len(batches))
	var wg sync.WaitGroup
	for i, batch := range batches {
		wg.Add(1)
		go func() {
			defer wg.Done()
			params := url.Values{
				// Folders excluded in the query, not just by indexable(): a
				// folder's modifiedTime moves whenever a child changes, so they
				// would otherwise crowd the newest-first page.
				"q": {strings.Join(append([]string{
					"(" + parentsClause(batch) + ")",
					"mimeType != '" + folderMime + "'",
					"trashed = false",
				}, filters...), " and ")},
				"fields": {"files(" + fileFields + ")"},
				// Over-fetched: indexable() drops binaries after the fact.
				"pageSize":                  {strconv.Itoa(min(q.Limit*3, 100))},
				"includeItemsFromAllDrives": {"true"},
			}
			// Relevance is Drive's default order for a fullText query; naming
			// any orderBy would replace it.
			if q.Sort != driver.SortRelevance {
				dir := "desc"
				if q.Sort == driver.SortOldest {
					dir = "asc"
				}
				params.Set("orderBy", "modifiedTime "+dir)
			}
			var body fileList
			errs[i] = d.callJSON(ctx, "/files", token, params, &body)
			pages[i] = body.Files
		}()
	}
	wg.Wait()
	for _, err := range errs {
		if err != nil {
			return driver.QueryResult{}, err
		}
	}

	var files []driveFile
	for _, page := range pages {
		for _, f := range page {
			if indexable(f) {
				files = append(files, f)
			}
		}
	}
	switch q.Sort {
	case driver.SortNewest:
		sort.SliceStable(files, func(a, b int) bool { return modifiedMillis(files[a], 0) > modifiedMillis(files[b], 0) })
	case driver.SortOldest:
		sort.SliceStable(files, func(a, b int) bool {
			return modifiedMillis(files[a], math.MaxInt64) < modifiedMillis(files[b], math.MaxInt64)
		})
	}
	if len(files) > q.Limit {
		files = files[:q.Limit]
	}
	hits := make([]driver.SearchHit, len(files))
	for i, f := range files {
		hits[i] = driver.SearchHit{ResourceRef: toRef(f)}
	}
	return driver.QueryResult{Hits: hits}, nil
}

// Probe implements driver.Driver. Metadata only: reaching 200 under the
// USER's token is the authorization decision (ADR 0040).
func (d *Driver) Probe(ctx context.Context, scope driver.Scope, creds driver.Credentials, id string) (driver.ProbeResult, error) {
	if err := d.ValidateScope(scope); err != nil {
		return driver.ProbeResult{}, err
	}
	if id == "" {
		return driver.ProbeResult{}, errors.New("gdrive probes are per resource and need a file id")
	}
	token, err := requireDelegated(creds, "a gdrive probe")
	if err != nil {
		return driver.ProbeResult{}, err
	}
	f, err := d.metadata(ctx, id, token)
	if err != nil {
		return driver.ProbeResult{}, err
	}
	if err := d.assertInScope(ctx, f, scope, token); err != nil {
		return driver.ProbeResult{}, err
	}
	ref := toRef(f)
	return driver.ProbeResult{Allowed: true, Title: ref.Title, URL: ref.URL, Version: ref.Version}, nil
}

// readContent reads a file's text, and names the extractor that produced it
// ("" when the text is used verbatim).
//
// A shortcut has no content of its own; its target is read instead. Scope was
// already asserted against the SHORTCUT, which is the thing that lives in the
// folder (see refFor). Followed once: a target is never itself followed.
func (d *Driver) readContent(ctx context.Context, f driveFile, token string, followShortcut bool) (string, string, error) {
	if followShortcut && f.ShortcutDetails != nil && f.ShortcutDetails.TargetID != "" {
		var target driveFile
		params := url.Values{"fields": {targetFields}}
		if err := d.callJSON(ctx, "/files/"+url.PathEscape(f.ShortcutDetails.TargetID), token, params, &target); err != nil {
			return "", "", err
		}
		return d.readContent(ctx, target, token, false)
	}

	if f.MimeType == pdfMime {
		return d.readPDF(ctx, f, token)
	}
	if kind, ok := ooxml[f.MimeType]; ok {
		return d.readOffice(ctx, f, token, kind)
	}

	path := "/files/" + url.PathEscape(f.ID)
	params := url.Values{"alt": {"media"}}
	if exportAs, ok := exportable[f.MimeType]; ok {
		path += "/export"
		params = url.Values{"mimeType": {exportAs}}
	}
	body, err := d.callBytes(ctx, path, token, params, MaxTextBytes, f.ID)
	if err != nil {
		return "", "", err
	}
	return jsTrim(string(body)), "", nil
}

// readPDF extracts a PDF's text.
//
// PDFs were silently DROPPED once: a folder of them indexed as empty and
// looked like it had worked. Oversized files are refused before a byte is
// downloaded; an unparseable one is PERMANENT (encrypted, truncated or
// malformed does not improve on a second pass).
func (d *Driver) readPDF(ctx context.Context, f driveFile, token string) (string, string, error) {
	if err := checkSize(f, extract.DefaultMaxPDFBytes, "PDF"); err != nil {
		return "", "", err
	}
	data, err := d.callBytes(ctx, "/files/"+url.PathEscape(f.ID), token, url.Values{"alt": {"media"}}, extract.DefaultMaxPDFBytes, f.ID)
	if err != nil {
		return "", "", err
	}
	text, err := d.pdf.ExtractPDF(ctx, data)
	if err != nil {
		if ctx.Err() != nil {
			// The caller gave up; not the file's fault.
			return "", "", driver.Transient("gdrive file %s: PDF extraction interrupted: %w", f.ID, ctx.Err())
		}
		return "", "", driver.Permanent("gdrive file %s could not be parsed as a PDF: %v", f.ID, err)
	}
	return strings.TrimSpace(text), extract.PDFVersion, nil
}

// readOffice extracts text from an Office Open XML file (.docx / .xlsx /
// .xlsm): refused before download when oversized, PERMANENT when unparseable.
func (d *Driver) readOffice(ctx context.Context, f driveFile, token, kind string) (string, string, error) {
	if err := checkSize(f, extract.DefaultMaxOfficeBytes, "Office"); err != nil {
		return "", "", err
	}
	data, err := d.callBytes(ctx, "/files/"+url.PathEscape(f.ID), token, url.Values{"alt": {"media"}}, extract.DefaultMaxOfficeBytes, f.ID)
	if err != nil {
		return "", "", err
	}
	extractText, version := extract.DOCXText, extract.DOCXVersion
	if kind == "xlsx" {
		extractText, version = extract.XLSXText, extract.XLSXVersion
	}
	text, err := extractText(data)
	if err != nil {
		if errors.Is(err, extract.ErrNotOOXML) {
			return "", "", driver.Permanent("gdrive file %s is not a readable %s (unzip failed): %v", f.ID, kind, err)
		}
		return "", "", driver.Permanent("gdrive file %s could not be parsed as %s: %v", f.ID, kind, err)
	}
	return text, version, nil
}

// checkSize refuses a file whose REPORTED size is over limit, before any
// download. Permanent because retrying cannot make the file smaller.
func checkSize(f driveFile, limit int64, kind string) error {
	size, err := strconv.ParseFloat(strings.TrimSpace(string(f.Size)), 64)
	if err != nil || size <= float64(limit) {
		return nil
	}
	return driver.Permanent("gdrive file %s is %dMB, over the %dMB limit for %s extraction",
		f.ID, int64(math.Round(size/1024/1024)), int64(math.Round(float64(limit)/1024/1024)), kind)
}

// assertInScope asserts a file is inside this connection's folder.
//
// Drive offers no "descendant of" predicate, so this walks `parents` upward.
// It is the only thing stopping a file id from reaching another client's
// folder, so it fails CLOSED: absent parents, a broken chain, or a walk that
// runs past its budget are all refusals.
//
// A wildcard corpus is inside scope when the chain reaches ANY folder of the
// Connection's cap. Uncapped, it is refused, as enumerateFolders refuses to
// list it: Drive has no "every folder" to be inside of.
func (d *Driver) assertInScope(ctx context.Context, f driveFile, scope driver.Scope, token string) error {
	targets := map[string]bool{}
	target := scope.FolderID
	if scope.All {
		if scope.AllowedUnits == nil {
			return driver.Permanent("a wildcard gdrive corpus requires the Connection to cap it with allowedScopes.folderIDs")
		}
		for _, folder := range scope.AllowedUnits {
			targets[folder] = true
		}
		target = "any of " + strings.Join(scope.AllowedUnits, ", ")
	} else {
		targets[scope.FolderID] = true
	}
	seen := map[string]bool{}
	frontier := f.Parents
	for depth := 0; depth < maxFolderDepth && len(frontier) > 0; depth++ {
		for _, parent := range frontier {
			if parent != "" && targets[parent] {
				return nil
			}
		}
		var next []string
		for _, parent := range frontier {
			if seen[parent] {
				continue
			}
			seen[parent] = true
			var folder driveFile
			if err := d.callJSON(ctx, "/files/"+url.PathEscape(parent), token, url.Values{"fields": {"id,parents"}}, &folder); err != nil {
				continue
			}
			next = append(next, folder.Parents...)
		}
		frontier = next
	}
	return driver.Denied("file %s is not inside folder %s, or its parentage could not be confirmed", f.ID, target)
}

// request performs one Drive call and classifies a failure.
//
// supportsAllDrives on EVERY call (get/list/export/media): without it the
// Drive API refuses to act on Shared Drive items at all, even when the
// credential has access. Harmless on My-Drive-only content.
func (d *Driver) request(ctx context.Context, path, token string, params url.Values) (*http.Response, error) {
	query := url.Values{"supportsAllDrives": {"true"}}
	for k, v := range params {
		query[k] = v
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, d.apiOrigin+path+"?"+query.Encode(), nil)
	if err != nil {
		return nil, driver.Permanent("gdrive request could not be built: %v", err)
	}
	req.Header.Set("Authorization", "Bearer "+token)
	req.Header.Set("Accept", "application/json")

	res, err := d.http.Do(req)
	if err != nil {
		return nil, driver.Transient("gdrive request failed: %s", redact(err, token))
	}
	if res.StatusCode >= 200 && res.StatusCode <= 299 {
		return res, nil
	}
	defer res.Body.Close()

	switch res.StatusCode {
	case http.StatusForbidden:
		// 403 is overloaded in Drive: it covers both "you may not" and "you
		// have exhausted your quota", and the two must not be blurred.
		raw, _ := io.ReadAll(io.LimitReader(res.Body, 64<<10))
		detail := truncateRunes(string(raw), 200)
		if rateLimited.Match(raw) {
			return nil, driver.Transient("gdrive rate limited: %s", detail)
		}
		return nil, driver.Denied("gdrive returned 403: %s", detail)
	case http.StatusNotFound:
		return nil, driver.Denied("gdrive returned 404")
	case http.StatusUnauthorized:
		return nil, driver.Permanent("gdrive rejected the credential")
	}
	return nil, driver.Transient("gdrive returned %d", res.StatusCode)
}

func (d *Driver) callJSON(ctx context.Context, path, token string, params url.Values, out any) error {
	res, err := d.request(ctx, path, token, params)
	if err != nil {
		return err
	}
	defer res.Body.Close()
	raw, err := io.ReadAll(io.LimitReader(res.Body, MaxJSONBytes+1))
	if err != nil {
		return driver.Transient("gdrive response could not be read: %v", err)
	}
	if len(raw) > MaxJSONBytes {
		return driver.Permanent("gdrive response to %s exceeded %d bytes", path, MaxJSONBytes)
	}
	if err := json.Unmarshal(raw, out); err != nil {
		return driver.Transient("gdrive returned an unreadable body for %s", path)
	}
	return nil
}

// callBytes downloads a body (`alt=media` or `export`), refusing one past
// limit: a file Drive under-reported, or never reported, is bounded here.
func (d *Driver) callBytes(ctx context.Context, path, token string, params url.Values, limit int64, id string) ([]byte, error) {
	res, err := d.request(ctx, path, token, params)
	if err != nil {
		return nil, err
	}
	defer res.Body.Close()
	data, err := io.ReadAll(io.LimitReader(res.Body, limit+1))
	if err != nil {
		return nil, driver.Transient("gdrive download of %s failed: %v", id, err)
	}
	if int64(len(data)) > limit {
		return nil, driver.Permanent("gdrive file %s is over the %dMB download limit", id, limit>>20)
	}
	return data, nil
}

// driveString makes a caller-supplied string safe inside a single-quoted
// Drive literal. Escaped, not stripped.
func driveString(value string) string {
	return strings.NewReplacer(`\`, `\\`, `'`, `\'`).Replace(value)
}

// modifiedMillis is a file's modifiedTime as a sortable number. An absent or
// unparseable one takes missing, which the caller picks to sort LAST.
func modifiedMillis(f driveFile, missing int64) int64 {
	t, err := time.Parse(time.RFC3339Nano, f.ModifiedTime)
	if err != nil {
		return missing
	}
	return t.UnixMilli()
}

func toRef(f driveFile) driver.ResourceRef {
	title := f.Name
	if title == "" {
		title = f.ID
	}
	link := f.WebViewLink
	if link == "" {
		link = "https://drive.google.com/file/d/" + f.ID + "/view"
	}
	return driver.ResourceRef{
		ID:    f.ID,
		Title: title,
		URL:   link,
		// Drive's own monotonic revision counter.
		Version:   string(f.Version),
		UpdatedAt: f.ModifiedTime,
		// Drive permissions need a separate call per file and enumerate people
		// rather than groups. Permissive rather than guessed: the probe is the
		// authority, and under-inclusion is the only direction that hurts.
		ACL: &driver.ACL{Principals: []string{}, Permissive: true},
	}
}

func requireDelegated(creds driver.Credentials, what string) (string, error) {
	if creds.Delegated == "" {
		return "", driver.Denied("%s requires the calling user's delegated token", what)
	}
	return creds.Delegated, nil
}

// redact keeps a token out of a transport error's text.
func redact(err error, token string) string {
	msg := err.Error()
	if token != "" {
		msg = strings.ReplaceAll(msg, token, "[redacted]")
	}
	return msg
}

// jsTrim trims what JavaScript's String.prototype.trim trims.
func jsTrim(s string) string {
	return strings.TrimFunc(s, func(r rune) bool {
		return r == 0xFEFF || r == '\v' || (unicode.IsSpace(r) && r != 0x85)
	})
}

func truncateRunes(s string, n int) string {
	count := 0
	for i := range s {
		if count == n {
			return s[:i]
		}
		count++
	}
	return s
}
