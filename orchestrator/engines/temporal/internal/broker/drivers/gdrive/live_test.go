package gdrive_test

import (
	"context"
	"encoding/json"
	"fmt"
	"net/url"
	"regexp"
	"strings"
	"testing"

	"github.com/aktisai/orchestrator/engines/temporal/internal/broker/driver"
	"github.com/aktisai/orchestrator/engines/temporal/internal/broker/drivers/gdrive"
	"github.com/aktisai/orchestrator/engines/temporal/internal/broker/livetest"
)

const liveDriveAPI = "https://www.googleapis.com/drive/v3"

// liveListPages bounds how many listing pages the live test follows.
const liveListPages = 20

// TestLiveGDrive drives the REAL Google Drive driver against a real Drive
// (the port of the TypeScript broker's scripts/e2e-gdrive.mjs). This driver
// carries the least-exercised code in the set: the parent-chain walk that
// decides whether a file is inside the corpus at all.
//
// Runs an OAuth dance (cached after the first approval): Drive has no bot
// token to paste. Needs BROKER_LIVE=1 and GOOGLE_CLIENT_ID,
// GOOGLE_CLIENT_SECRET, GDRIVE_FOLDER_ID; GDRIVE_SEARCH_TERM (default "bio")
// picks the live search term. PDF extraction needs `pdftotext` on PATH, as the
// broker image has.
//
// ONE Google account plays both the service and delegated roles, so the deny
// path is only as tested as that identity: proving we withhold correctly needs
// a second account that cannot see the scoped folder.
func TestLiveGDrive(t *testing.T) {
	env := livetest.Load(t)
	env.Require(t, "GOOGLE_CLIENT_ID", "GOOGLE_CLIENT_SECRET", "GDRIVE_FOLDER_ID")
	ctx := context.Background()
	folder := env.Get("GDRIVE_FOLDER_ID")
	token := livetest.GoogleToken(t, env).AccessToken

	t.Log("0. bind the Corpus to its Connection")
	// A raw access token as the service credential: the driver accepts one
	// as well as an SA key.
	binding := livetest.Bind(t, "gdrive", gdrive.Factory,
		env.Sample(t, "core_v1alpha1_corpus_gdrive.yaml", map[string]any{"spec.scope.folderID": folder}),
		env.Sample(t, "core_v1alpha1_connection_gdrive.yaml", nil),
		token)
	d, scope := binding.Driver, binding.Scope
	service := driver.Credentials{Service: binding.ServiceToken}
	// The same human either way: this exercises the delegated CODE PATH, not
	// a genuine privilege difference.
	delegated := driver.Credentials{Delegated: token}

	t.Log("1. List — the folder's indexable files, every page")
	var resources []driver.ResourceRef
	listed := map[string]bool{}
	cursor, pages := "", 0
	for {
		page, err := d.List(ctx, scope, service, cursor)
		if err != nil {
			t.Fatalf("List (page %d): %v", pages+1, err)
		}
		pages++
		for _, r := range page.Resources {
			if listed[r.ID] {
				t.Fatalf("List: %s appeared twice across pages; the cursor does not advance cleanly", r.ID)
			}
			listed[r.ID] = true
			resources = append(resources, r)
		}
		if page.Cursor == "" || pages >= liveListPages {
			if page.Cursor != "" {
				t.Logf("  ! stopped after %d pages with a cursor still present", pages)
			}
			break
		}
		cursor = page.Cursor
	}
	if len(resources) == 0 {
		t.Fatalf("List: no indexable files in %s", folder)
	}
	t.Logf("  %d file(s) over %d page(s)", len(resources), pages)
	for _, r := range resources[:min(5, len(resources))] {
		t.Logf("    - %s  [%s]", r.Title, r.ID)
	}

	// Does the corpus reach a SUBFOLDER's files? List filters folders out, so
	// ask Drive directly (ground truth) and compare.
	subfolders := driveQuery(ctx, t, token, "'"+folder+"' in parents and mimeType = 'application/vnd.google-apps.folder' and trashed = false")
	if len(subfolders) == 0 {
		t.Log("  ! no subfolder in the scoped folder, so RECURSION went untested — put a file inside a subfolder and re-run")
	} else {
		var nested, missed []driveFile
		for _, sub := range subfolders {
			for _, f := range driveQuery(ctx, t, token, "'"+sub.ID+"' in parents and trashed = false") {
				if f.MimeType == "application/vnd.google-apps.folder" {
					continue // folders are never resources
				}
				nested = append(nested, f)
				if !listed[f.ID] {
					missed = append(missed, f)
				}
			}
		}
		switch {
		case len(nested) > 0 && len(missed) == 0:
			t.Logf("  ✓ recursion holds: %d file(s) in subfolders are all listed", len(nested))
		case len(missed) > 0:
			// Reported, not failed, as the harness did: a nested file may be
			// an unsupported type the driver rightly skips.
			t.Logf("  ! %d of %d file(s) in subfolders are NOT listed (unsupported types are skipped by design):", len(missed), len(nested))
			for _, f := range missed[:min(3, len(missed))] {
				t.Logf("      %s [%s] %s", f.Name, f.ID, f.MimeType)
			}
		}
	}

	t.Log("2. Fetch — export vs download")
	type fetchedDoc struct {
		ref driver.ResourceRef
		doc driver.Document
	}
	var fetched []fetchedDoc
	for _, r := range resources[:min(5, len(resources))] {
		doc, err := d.Fetch(ctx, scope, service, r.ID)
		if err != nil {
			t.Logf("  ! %s: %s", r.Title, errorClass(err))
			continue
		}
		fetched = append(fetched, fetchedDoc{r, doc})
		shape := "EMPTY"
		if strings.TrimSpace(doc.Markdown) != "" {
			shape = fmt.Sprintf("%d chars", len(doc.Markdown))
		}
		t.Logf("  ✓ %s: %s (extraction %q)", r.Title, shape, doc.Extraction)
	}
	if len(fetched) == 0 {
		t.Fatal("Fetch: nothing in the folder could be fetched")
	}
	for _, f := range fetched {
		if strings.TrimSpace(f.doc.Markdown) == "" {
			t.Logf("  ! %s fetched to EMPTY text — an empty chunk is worse than no chunk", f.ref.Title)
		}
	}

	// Which read path each file took. The citation URL is real evidence:
	// Drive gives native docs a docs.google.com/<kind>/ link and everything
	// else a drive.google.com/file/ one.
	nativeURL := regexp.MustCompile(`docs\.google\.com/(document|spreadsheets|presentation)/`)
	binaryURL := regexp.MustCompile(`drive\.google\.com/file/`)
	var native, binary, pdfs int
	for _, f := range fetched {
		switch {
		case nativeURL.MatchString(f.ref.URL):
			native++
		case binaryURL.MatchString(f.ref.URL):
			binary++
		}
		if strings.HasSuffix(strings.ToLower(f.ref.Title), ".pdf") {
			pdfs++
			// PDFs are downloaded and PARSED — the one path with a dependency
			// behind it — and were once silently dropped entirely.
			if strings.TrimSpace(f.doc.Markdown) == "" {
				t.Fatalf("pdf extraction: %s extracted to EMPTY text", f.ref.Title)
			}
		}
	}
	report := func(n int, ok, missing string) {
		if n > 0 {
			t.Logf("  ✓ %d %s", n, ok)
		} else {
			t.Logf("  ! %s", missing)
		}
	}
	report(native, "Google-native doc(s): the EXPORT path ran", "no Google-native doc among the fetched files: the EXPORT path was not exercised")
	report(binary, "plain/binary file(s): the DOWNLOAD path ran", "no plain/binary file among the fetched files: the DOWNLOAD path was not exercised")
	report(pdfs, "PDF(s) extracted to text", "no PDF among the fetched files: EXTRACTION was not exercised here (step 9 tries one elsewhere)")

	t.Log("3. scope enforcement — the parent-chain walk")
	// A file that is real but lives outside the corpus must be refused, and
	// the only way to be sure the walk runs is to hand it something real from
	// outside. Found by asking Drive for My Drive's top level (ground truth).
	var outsider *driveFile
	for _, f := range driveQuery(ctx, t, token, "'root' in parents and trashed = false and mimeType != 'application/vnd.google-apps.folder'") {
		if !listed[f.ID] {
			outsider = &f
			break
		}
	}
	if outsider == nil {
		t.Log("  ! no file outside the corpus was available, so scope enforcement went UNTESTED — put a file in My Drive root and re-run")
	} else {
		_, err := d.Fetch(ctx, scope, service, outsider.ID)
		switch {
		case err == nil:
			t.Fatalf("scope enforcement: fetched %s, which is OUTSIDE %s", outsider.ID, folder)
		case driver.IsDenied(err):
			t.Logf("  ✓ a file outside the folder is refused: %s", errorClass(err))
		default:
			t.Fatalf("scope enforcement: refused, but with the wrong error: %s", errorClass(err))
		}
	}

	t.Log("4. Probe — as the USER, per resource")
	t.Logf("  granularity is %q, so every candidate costs a probe", d.ProbeGranularity())
	probe, err := d.Probe(ctx, scope, delegated, fetched[0].ref.ID)
	if err != nil {
		t.Fatalf("Probe: %v", err)
	}
	t.Logf("  allowed=%v title=%q url=%s", probe.Allowed, probe.Title, probe.URL)
	if !probe.Allowed {
		t.Log("  ! the probing account cannot see a file it just fetched — check which account you linked")
	}

	t.Log("5. a file that does not exist")
	if result, err := d.Probe(ctx, scope, delegated, "thisFileIdDoesNotExist000000000"); err == nil {
		if result.Allowed {
			t.Fatal("probe: a nonexistent file probed as ALLOWED")
		}
		t.Log("  ✓ refused rather than granted")
	} else if driver.IsDenied(err) {
		t.Logf("  ✓ refused: %s", errorClass(err))
	} else {
		t.Fatalf("probe: wrong error for a missing file: %s", errorClass(err))
	}

	reader := d.(driver.UserReader)
	searcher := d.(driver.UserSearcher)

	t.Log("6. ReadAsUser — identity-bounded, no scope check")
	if doc, err := reader.ReadAsUser(ctx, delegated, fetched[0].ref.ID); err != nil {
		t.Fatalf("ReadAsUser: %v", err)
	} else {
		t.Logf("  ✓ read %q as the caller", doc.Title)
	}

	t.Log("7. SearchAsUser — live, scoped to the folder and to the caller")
	term := env.GetDefault("GDRIVE_SEARCH_TERM", "bio")
	hits, err := searcher.SearchAsUser(ctx, delegated, scope, term, driver.QueryDefaultLimit)
	if err != nil {
		t.Fatalf("SearchAsUser: %v", err)
	}
	t.Logf("  %d hit(s) for %q", len(hits), term)
	for _, hit := range hits[:min(3, len(hits))] {
		t.Logf("    - %s  [%s]", hit.Title, hit.ID)
	}
	if len(hits) > 0 {
		// `'<id>' in parents` is one level, so scope is enforced by the
		// parent walk afterwards: every hit must be something List returned.
		assertListed(t, "search scope", hits, listed)
		t.Log("  ✓ every hit is inside the scoped folder")
		doc, err := reader.ReadAsUser(ctx, delegated, hits[0].ID)
		if err != nil {
			t.Fatalf("ReadAsUser (first hit): %v", err)
		}
		t.Logf("  ✓ the first hit reads back: %q", doc.Title)
	} else {
		t.Logf("  ! no hit for %q — set GDRIVE_SEARCH_TERM to exercise this properly", term)
	}

	t.Log("8. a search that must NOT escape the folder")
	// A term chosen to match widely across the whole Drive: anything it
	// returns has to have survived the parent walk.
	wide, err := searcher.SearchAsUser(ctx, delegated, scope, "the", driver.QueryDefaultLimit)
	if err != nil {
		t.Fatalf("SearchAsUser (broad): %v", err)
	}
	assertListed(t, "search scope (broad term)", wide, listed)
	t.Logf("  ✓ a broad term returned %d hit(s), all inside the folder", len(wide))

	t.Log("9. PDF extraction, against a real PDF")
	// Looks across the Drive the caller can already see — clearly OUTSIDE the
	// corpus, and read through ReadAsUser, which is identity-bounded by
	// design: the same access the person has by opening it themselves.
	anyPDF := driveQuery(ctx, t, token, "mimeType = 'application/pdf' and trashed = false")
	if len(anyPDF) == 0 {
		t.Log("  ! no PDF anywhere in this Drive, so extraction remains unexercised")
		return
	}
	pdf := anyPDF[0]
	doc, err := reader.ReadAsUser(ctx, delegated, pdf.ID)
	if err != nil {
		t.Fatalf("pdf extraction: %s: %v", pdf.Name, err)
	}
	if text := strings.TrimSpace(doc.Markdown); text == "" {
		t.Logf("  ! %s: extracted to EMPTY text — a scanned PDF has no text layer; that is a real limit, not a bug", pdf.Name)
	} else {
		t.Logf("  ✓ %s: %d chars extracted (%s)\n      %q", pdf.Name, len(text), doc.Extraction,
			strings.Join(strings.Fields(truncateRunes(text, 120)), " "))
	}
}

// TestLiveGDriveShortcuts logs what a Drive shortcut actually carries and
// what it points at (the port of scripts/inspect-shortcuts.mjs). Inspection
// only: it asserts nothing about the driver.
func TestLiveGDriveShortcuts(t *testing.T) {
	env := livetest.Load(t)
	ctx := context.Background()
	token := livetest.GoogleToken(t, env).AccessToken

	var body struct {
		Files []struct {
			ID              string          `json:"id"`
			Name            string          `json:"name"`
			Parents         []string        `json:"parents"`
			ShortcutDetails json.RawMessage `json:"shortcutDetails"`
		} `json:"files"`
	}
	u := liveDriveAPI + "/files?" + url.Values{
		"q":        {"mimeType = 'application/vnd.google-apps.shortcut' and trashed = false"},
		"fields":   {"files(id,name,mimeType,shortcutDetails,parents)"},
		"pageSize": {"5"},
	}.Encode()
	if _, err := livetest.GetJSON(ctx, u, token, &body); err != nil {
		t.Fatalf("list shortcuts: %v", err)
	}
	if len(body.Files) == 0 {
		t.Log("no shortcuts visible to this account")
	}
	for _, f := range body.Files {
		t.Logf("%s\n  id:      %s\n  details: %s", f.Name, f.ID, string(f.ShortcutDetails))
		var details struct {
			TargetID string `json:"targetId"`
		}
		_ = json.Unmarshal(f.ShortcutDetails, &details)
		if details.TargetID == "" {
			continue
		}
		var target struct {
			Name     string   `json:"name"`
			MimeType string   `json:"mimeType"`
			Parents  []string `json:"parents"`
		}
		tu := liveDriveAPI + "/files/" + url.PathEscape(details.TargetID) + "?" + url.Values{"fields": {"id,name,mimeType,parents,size"}}.Encode()
		if _, err := livetest.GetJSON(ctx, tu, token, &target); err != nil {
			t.Logf("  target:  unreadable (%v)", err)
			continue
		}
		t.Logf("  target:  %s [%s] parents=%v", target.Name, target.MimeType, target.Parents)
	}
}

type driveFile struct {
	ID       string `json:"id"`
	Name     string `json:"name"`
	MimeType string `json:"mimeType"`
}

// driveQuery asks Drive directly, bypassing the driver. Used only for GROUND
// TRUTH about what exists; anything under test goes through the driver. A
// failure is reported and yields nothing, so dependent checks say they went
// untested rather than failing on scaffolding.
func driveQuery(ctx context.Context, t *testing.T, token, q string) []driveFile {
	t.Helper()
	var body struct {
		Files []driveFile `json:"files"`
	}
	u := liveDriveAPI + "/files?" + url.Values{
		"q":                         {q},
		"fields":                    {"files(id,name,mimeType)"},
		"pageSize":                  {"100"},
		"supportsAllDrives":         {"true"},
		"includeItemsFromAllDrives": {"true"},
	}.Encode()
	if _, err := livetest.GetJSON(ctx, u, token, &body); err != nil {
		t.Logf("  ! ground-truth query failed (%v); some checks will be skipped", err)
		return nil
	}
	return body.Files
}

func assertListed(t *testing.T, step string, hits []driver.SearchHit, listed map[string]bool) {
	t.Helper()
	var strays []string
	for _, hit := range hits {
		if !listed[hit.ID] {
			strays = append(strays, hit.Title+" ["+hit.ID+"]")
		}
	}
	if len(strays) > 0 {
		t.Fatalf("%s: %d hit(s) are outside the corpus, e.g. %v", step, len(strays), strays[:min(3, len(strays))])
	}
}

func errorClass(err error) string {
	switch {
	case driver.IsDenied(err):
		return "PermissionDeniedError: " + err.Error()
	case driver.IsTransient(err):
		return "TransientError: " + err.Error()
	case driver.IsPermanent(err):
		return "PermanentError: " + err.Error()
	default:
		return "error: " + err.Error()
	}
}

func truncateRunes(s string, n int) string {
	r := []rune(s)
	if len(r) <= n {
		return s
	}
	return string(r[:n])
}
