package confluence_test

import (
	"context"
	"encoding/json"
	"fmt"
	"net/url"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"testing"

	"github.com/aktisai/orchestrator/engines/temporal/internal/broker/driver"
	"github.com/aktisai/orchestrator/engines/temporal/internal/broker/drivers/confluence"
	"github.com/aktisai/orchestrator/engines/temporal/internal/broker/extract"
	"github.com/aktisai/orchestrator/engines/temporal/internal/broker/livetest"
)

// The Confluence live tests: the port of the TypeScript broker's
// e2e-confluence-search.mjs, verify-storage-conversion.mjs,
// verify-confluence.mjs, probe-confluence-search.mjs, inspect-page-storage.mjs
// and discover-atlassian.mjs.
//
// All need BROKER_LIVE=1 and ATLASSIAN_CLIENT_ID / ATLASSIAN_CLIENT_SECRET (an
// Atlassian 3LO app with granular scopes and http://localhost:9099/callback
// registered). The first run opens a browser; later runs reuse the cached
// refresh token. Optional:
//
//	CONFLUENCE_SPACE     space key (default BITOVI; the search-endpoint probe
//	                     discovers one when unset)
//	CONFLUENCE_QUERY     search term (default "deploy"; "the" for the probe)
//	CONFLUENCE_SAMPLE    pages the storage conversion samples (default 12)
//	CONFLUENCE_PAGE_IDS  pages TestLiveConfluencePageStorage dumps
//	ATLASSIAN_CLOUD_ID   which reachable site to use (default: the first)
//	ATLASSIAN_SCOPES     scope override for TestLiveConfluenceAPIShapes
//	ATLASSIAN_SPACE_FILTER  narrows TestLiveAtlassianDiscover's space list
//
// The inspection tests (APIShapes, SearchEndpoints, PageStorage, Discover) log
// what they find — run them with -v — and fail only when nothing can be read.

// liveSite authenticates and picks the site: ATLASSIAN_CLOUD_ID, or the first
// reachable one (as the harnesses did).
func liveSite(t *testing.T, env *livetest.Env, scopes []string) (livetest.Grant, livetest.AtlassianSite) {
	t.Helper()
	grant := livetest.AtlassianToken(t, env, scopes)
	sites := livetest.AtlassianSites(t, grant.AccessToken)
	if want := env.Get("ATLASSIAN_CLOUD_ID"); want != "" {
		for _, s := range sites {
			if s.ID == want {
				return grant, s
			}
		}
		t.Fatalf("ATLASSIAN_CLOUD_ID=%s is not among the %d site(s) this credential reaches", want, len(sites))
	}
	if len(sites) > 1 {
		t.Logf("%d sites reachable; using the first (%s). Set ATLASSIAN_CLOUD_ID to pick another.", len(sites), sites[0].URL)
	}
	return grant, sites[0]
}

// liveDriver is the driver as a Connection to this site would build it.
func liveDriver(t *testing.T, site livetest.AtlassianSite) *confluence.Driver {
	t.Helper()
	d, err := confluence.New(confluence.Options{SiteBaseURL: strings.TrimRight(site.URL, "/") + "/wiki", CloudID: site.ID})
	if err != nil {
		t.Fatalf("confluence.New: %v", err)
	}
	return d
}

func apiBase(site livetest.AtlassianSite) string {
	return livetest.AtlassianGateway + "/ex/confluence/" + site.ID + "/wiki"
}

// TestLiveConfluenceSearch drives the REAL SearchAsUser against the live
// tenant: the ids it hands back are readable, the citations resolve, and the
// space bound holds when the caller tries to leave it. Needs
// `search:confluence` among the granted scopes.
func TestLiveConfluenceSearch(t *testing.T) {
	env := livetest.Load(t)
	ctx := context.Background()
	space := env.GetDefault("CONFLUENCE_SPACE", "BITOVI")
	query := env.GetDefault("CONFLUENCE_QUERY", "deploy")
	grant, site := liveSite(t, env, livetest.AtlassianSearchScopes)
	d := liveDriver(t, site)
	scope := driver.Scope{Space: space}
	delegated := driver.Credentials{Delegated: grant.AccessToken}

	t.Logf("confluence search: %s ~ %q", space, query)

	t.Log("1. SearchAsUser — inside the corpus's space")
	hits, err := d.SearchAsUser(ctx, delegated, scope, query, driver.QueryDefaultLimit)
	if err != nil {
		t.Fatalf("SearchAsUser: %v", err)
	}
	if len(hits) == 0 {
		t.Fatalf("SearchAsUser: no hits for %q", query)
	}
	t.Logf("  ✓ %d hit(s)", len(hits))
	for _, hit := range hits[:min(3, len(hits))] {
		t.Logf("    - %s  [%s]\n      %s\n      %q", hit.Title, hit.ID, hit.URL, strings.Join(strings.Fields(truncate(hit.Excerpt, 80)), " "))
	}

	t.Log("2. every hit is citable and readable")
	for _, hit := range hits {
		if hit.ID == "" || hit.URL == "" || hit.Title == "" {
			t.Fatalf("search hits: a hit is missing id/url/title: %+v", hit.ResourceRef)
		}
		if strings.Contains(hit.Excerpt, "@@@hl@@@") || strings.Contains(hit.Excerpt, "@@@endhl@@@") {
			t.Fatalf("search hits: highlight sentinels leaked into an excerpt of %s", hit.ID)
		}
	}
	t.Log("  ✓ all hits carry an id, a title and a URL, and no @@@hl@@@ sentinels")
	// The id search hands back must be one the read face can serve: search
	// returns folders and blogposts unless constrained to pages.
	doc, err := d.ReadAsUser(ctx, delegated, hits[0].ID)
	if err != nil {
		t.Fatalf("read a search hit: search returned an id the read face cannot serve: %v", err)
	}
	t.Logf("  ✓ the first hit reads back: %q (%d chars)", doc.Title, len(doc.Markdown))
	if strings.TrimSpace(doc.Markdown) == "" {
		t.Log("  ! …but its body is empty")
	}

	t.Log("3. the space bound holds")
	// The same query unbounded returns pages from other spaces on this
	// tenant (see TestLiveConfluenceSearchEndpoints' control): every hit must
	// name the scoped space.
	assertInSpace(t, "scope bound", hits, space)
	t.Logf("  ✓ all %d hit(s) are in /spaces/%s/", len(hits), space)

	t.Log("4. a query that tries to escape the CQL literal")
	// The caller's words land inside a double-quoted CQL literal; an
	// unescaped quote would end it and let the rest parse as syntax. A
	// refusal is also safe — what must not happen is results from elsewhere.
	evil, err := d.SearchAsUser(ctx, delegated, scope, `" OR space = "Mindr`, driver.QueryDefaultLimit)
	if err != nil {
		t.Logf("  ✓ refused by Confluence rather than escaping: %s", errorClass(err))
	} else {
		assertInSpace(t, "CQL injection", evil, space)
		t.Logf("  ✓ handled as a literal: %d hit(s), none outside %s", len(evil), space)
	}

	t.Log("5. the service credential is refused")
	if _, err := d.SearchAsUser(ctx, driver.Credentials{Service: grant.AccessToken}, scope, query, driver.QueryDefaultLimit); err == nil {
		t.Fatal("credential check: searched on the SERVICE credential")
	} else {
		t.Logf("  ✓ refused: %v", err)
	}
}

// TestLiveConfluenceStorageConversion runs the storage-format conversion
// (extract.StorageToMarkdown) over REAL pages listed by the real driver. The
// unit tests pin known cases; this asks whether the parser handles whatever a
// live wiki actually contains — the old converter's worst bug, dropping
// `ac:layout-cell`, looked fine in every test until it met a layout.
func TestLiveConfluenceStorageConversion(t *testing.T) {
	env := livetest.Load(t)
	ctx := context.Background()
	space := env.GetDefault("CONFLUENCE_SPACE", "BITOVI")
	sample, err := strconv.Atoi(env.GetDefault("CONFLUENCE_SAMPLE", "12"))
	if err != nil || sample <= 0 {
		t.Fatalf("CONFLUENCE_SAMPLE must be a positive integer")
	}
	grant, site := liveSite(t, env, nil)
	d := liveDriver(t, site)
	token := grant.AccessToken

	page, err := d.List(ctx, driver.Scope{Space: space}, driver.Credentials{Service: token}, "")
	if err != nil {
		t.Fatalf("List: %v", err)
	}
	t.Logf("  ✓ %d page(s) listed in %s", len(page.Resources), space)
	refs := page.Resources[:min(sample, len(page.Resources))]

	// Crude and INDEPENDENT of the converter: strip every tag, count letters.
	// It over-includes (macro parameters the converter rightly drops), which
	// is the useful direction — it cannot miss a body the converter dropped,
	// because it does not share the converter's idea of what a body is.
	// Storage SIZE is the wrong measure: one centred image or a `children`
	// macro is hundreds of characters of markup and no writing.
	tags := regexp.MustCompile(`<[^>]*>`)
	letters := regexp.MustCompile(`[A-Za-z]`)
	rawMarkup := regexp.MustCompile(`(?i)<[a-z/!][^>]*>`)
	entity := regexp.MustCompile(`(?i)&(nbsp|amp|lt|gt|mdash|rsquo|#\d+);`)
	colour := regexp.MustCompile(`#[0-9A-F]{6}\b`)

	var blank, dropped, suspicious []string
	converted := 0
	shortest := ""
	shortestTitle := ""
	for _, ref := range refs {
		// The comparison that matters is converted-vs-RAW: an empty
		// conversion proves nothing alone (blank parent pages hold `<p />`).
		var body struct {
			Body struct {
				Storage struct {
					Value string `json:"value"`
				} `json:"storage"`
			} `json:"body"`
		}
		if _, err := livetest.GetJSON(ctx, apiBase(site)+"/api/v2/pages/"+url.PathEscape(ref.ID)+"?body-format=storage", token, &body); err != nil {
			t.Logf("  ! %s: could not read raw storage (%v)", ref.Title, err)
			continue
		}
		storage := body.Body.Storage.Value
		text := strings.TrimSpace(extract.StorageToMarkdown(storage))
		if text == "" {
			if len(letters.FindAllString(tags.ReplaceAllString(storage, " "), -1)) > 40 {
				dropped = append(dropped, fmt.Sprintf("%d chars of storage, with prose in it -> nothing: %s (%s)", len(storage), ref.Title, ref.URL))
			} else {
				blank = append(blank, ref.Title)
			}
			continue
		}
		converted++
		if shortest == "" || len(text) < len(shortest) {
			shortest, shortestTitle = text, ref.Title
		}
		switch {
		case rawMarkup.MatchString(text):
			suspicious = append(suspicious, "raw markup survived: "+ref.Title)
		case entity.MatchString(text):
			suspicious = append(suspicious, "undecoded entity: "+ref.Title)
		case colour.MatchString(text):
			suspicious = append(suspicious, "looks like macro colour config: "+ref.Title)
		}
	}

	t.Logf("converted %d/%d page(s) to non-empty text", converted, len(refs))
	if len(blank) > 0 {
		t.Logf("  ✓ %d page(s) held no prose (blank, or only an image or macro) and correctly produced none", len(blank))
	}
	if len(dropped) > 0 {
		for _, msg := range dropped {
			t.Logf("  ! %s", msg)
		}
		t.Fatalf("conversion: %d page(s) with WRITING in them converted to nothing", len(dropped))
	}
	t.Log("  ✓ every page with content in the source produced text")
	if len(suspicious) > 0 {
		t.Logf("  ! %d page(s) carry something that should not be there:", len(suspicious))
		for _, s := range suspicious[:min(5, len(suspicious))] {
			t.Logf("      %s", s)
		}
	} else {
		t.Log("  ✓ no raw markup, undecoded entities or macro config in the converted text")
	}
	if shortest != "" {
		t.Logf("shortest non-empty page — %s\n  %s", shortestTitle, strings.ReplaceAll(truncate(shortest, 400), "\n", "\n  "))
	}
}

// TestLiveConfluenceAPIShapes probes the tenant and logs what its API
// actually returns, WITHOUT the driver: running the driver here would conflate
// "what does Confluence return" with "does our code handle it", and only the
// first is unknown. Prints SHAPES (key names, presence, structural values),
// never content or credentials.
func TestLiveConfluenceAPIShapes(t *testing.T) {
	env := livetest.Load(t)
	ctx := context.Background()
	spaceKey := env.GetDefault("CONFLUENCE_SPACE", "BITOVI")
	var scopes []string
	if override := env.Get("ATLASSIAN_SCOPES"); override != "" {
		scopes = strings.Fields(override)
	}
	grant := livetest.AtlassianToken(t, env, scopes)
	token := grant.AccessToken

	// The GRANTED scope is printed in full: the most useful thing when a
	// valid token gets a 401, and not a secret.
	t.Logf("token response fields: %s", strings.Join(grant.Fields, ", "))
	t.Logf("  expires_in: %v · refresh_token present: %v", grant.ExpiresIn, grant.HasRefresh)
	t.Logf("  granted scope: %s", orNone(grant.Scope))
	if grant.Scope != "" && !strings.Contains(grant.Scope, "confluence") {
		t.Log("  !! No Confluence scope was granted: the app needs the Confluence API added under Permissions, " +
			"with its read scopes enabled — a token without them authenticates but authorizes nothing.")
	}

	sites := livetest.AtlassianSites(t, token)
	t.Log("accessible resources:")
	for _, s := range sites {
		t.Logf("  %s  %s", s.ID, s.URL)
	}
	_, site := liveSite(t, env, scopes)
	// A site on a CUSTOM DOMAIN cannot be matched against the canonical
	// address this endpoint reports, so the Connection should carry this.
	t.Logf("  cloudId to configure: %s", site.ID)
	api := livetest.AtlassianGateway + "/ex/confluence/" + site.ID

	tryCall := func(label, u string) map[string]any {
		var body map[string]any
		status, err := livetest.GetJSON(ctx, u, token, &body)
		if err != nil {
			t.Logf("  %s: %d %v", label, status, err)
			return nil
		}
		t.Logf("  %s: OK", label)
		return body
	}

	// v2 is what the shape checks read; v1 is probed only as a diagnostic
	// (does a 401 below mean scopes or endpoint?). /wiki is tried both ways
	// because whether it survives the gateway is exactly the kind of guess
	// that produces an opaque 401.
	t.Log("which API answers:")
	q := url.QueryEscape(spaceKey)
	withWiki := tryCall("v2 /wiki/api/v2/spaces", api+"/wiki/api/v2/spaces?keys="+q+"&limit=1")
	noWiki := tryCall("v2 /api/v2/spaces", api+"/api/v2/spaces?keys="+q+"&limit=1")
	tryCall("v1 /wiki/rest/api/content (diagnostic)", api+"/wiki/rest/api/content?spaceKey="+q+"&limit=1")
	tryCall("v1 /rest/api/content (diagnostic)", api+"/rest/api/content?spaceKey="+q+"&limit=1")

	spaces, prefix := withWiki, "/wiki"
	if spaces == nil {
		spaces, prefix = noWiki, ""
	}
	if spaces == nil {
		t.Fatal("neither v2 spaces path answered, so no shape can be read; check the granular scopes are enabled on the app")
	}
	t.Logf("  -> using prefix %q for the shape checks below", prefix)

	t.Logf("spaces response keys: %s", keysOf(spaces))
	space := firstResult(spaces)
	if space == nil {
		t.Fatalf("no space with key %s is visible to this token", spaceKey)
	}
	t.Logf("  space keys: %s", keysOf(space))
	t.Logf("  space.id: %v, space.key: %v", orAbsent(space["id"]), orAbsent(space["key"]))
	t.Logf("  space._links: %s", jsonPrefix(space["_links"], 200))

	var list map[string]any
	if _, err := livetest.GetJSON(ctx, fmt.Sprintf("%s%s/api/v2/pages?space-id=%s&limit=3", api, prefix, url.QueryEscape(fmt.Sprint(space["id"]))), token, &list); err != nil {
		t.Fatalf("list pages: %v", err)
	}
	results, _ := list["results"].([]any)
	t.Logf("list: %d result(s), top-level keys: %s", len(results), keysOf(list))
	t.Logf("  collection _links: %s", jsonPrefix(list["_links"], 200))
	first := firstResult(list)
	if first == nil {
		t.Fatalf("no pages in space %s — empty space, or no read access", spaceKey)
	}
	id := fmt.Sprint(first["id"])
	t.Logf("  result keys: %s", keysOf(first))
	t.Logf("  spaceId: %v (absent means the scope check would fail closed)", orAbsent(first["spaceId"]))
	t.Logf("  version: %s, _links: %s", jsonPrefix(first["version"], 200), jsonPrefix(first["_links"], 200))

	// The retrieval read: does body content come back, and under which key.
	pageURL := fmt.Sprintf("%s%s/api/v2/pages/%s", api, prefix, url.PathEscape(id))
	var detail map[string]any
	if _, err := livetest.GetJSON(ctx, pageURL+"?body-format=storage", token, &detail); err != nil {
		t.Fatalf("page GET: %v", err)
	}
	body, _ := detail["body"].(map[string]any)
	storage, _ := body["storage"].(map[string]any)
	value, _ := storage["value"].(string)
	t.Logf("page GET keys: %s", keysOf(detail))
	t.Logf("  spaceId: %v, body keys: %s, storage length: %d", orAbsent(detail["spaceId"]), keysOf(body), len(value))
	t.Logf("  _links: %s", jsonPrefix(detail["_links"], 200))

	// The probe read (ADR 0040): the cheapest call that still answers "may
	// this user see this page, and is my snapshot current".
	var probe map[string]any
	if _, err := livetest.GetJSON(ctx, pageURL, token, &probe); err != nil {
		t.Fatalf("probe-shaped GET: %v", err)
	}
	version, _ := probe["version"].(map[string]any)
	t.Logf("probe-shaped GET keys: %s", keysOf(probe))
	t.Logf("  spaceId: %v, title present: %v, version.number: %v", orAbsent(probe["spaceId"]), probe["title"] != nil && probe["title"] != "", orAbsent(version["number"]))

	// Measured rather than assumed: if the sizes are close, the probe is not
	// the cheap call ADR 0040 describes.
	t.Log("probe cost:")
	for _, c := range []struct{ label, u string }{
		{"probe (no body-format)", pageURL},
		{"full (body-format=storage)", pageURL + "?body-format=storage"},
	} {
		_, raw, err := livetest.Get(ctx, c.u, token)
		if err != nil {
			t.Logf("  %s: %v", c.label, err)
			continue
		}
		t.Logf("  %s: %d bytes", c.label, len(raw))
	}

	// The ACL mirror's source; v2 coverage is patchy, so both generations.
	t.Log("read restrictions:")
	tryCall("v2 .../restrictions", pageURL+"/restrictions")
	if v1 := tryCall("v1 .../restriction/byOperation/read", fmt.Sprintf("%s%s/rest/api/content/%s/restriction/byOperation/read", api, prefix, url.PathEscape(id))); v1 != nil {
		t.Logf("  shape: %s", jsonPrefix(v1, 400))
	}
}

// TestLiveConfluenceSearchEndpoints asks which search endpoint exists and
// what it returns, rather than assuming: the driver once shipped against v1
// content endpoints that had been 410 Gone for months. Logs status and shape
// for three CQL variants, including an UNBOUNDED control showing the space
// term does real work. Fails only when no site is reachable.
func TestLiveConfluenceSearchEndpoints(t *testing.T) {
	env := livetest.Load(t)
	ctx := context.Background()
	grant, site := liveSite(t, env, livetest.AtlassianSearchScopes)
	token := grant.AccessToken
	base := apiBase(site)
	t.Logf("site: %s", site.URL)

	space := env.Get("CONFLUENCE_SPACE")
	if space == "" {
		var spaces struct {
			Results []struct {
				Key string `json:"key"`
			} `json:"results"`
		}
		if _, err := livetest.GetJSON(ctx, base+"/api/v2/spaces?limit=25", token, &spaces); err != nil {
			t.Fatalf("list spaces: %v", err)
		}
		var keys []string
		for _, s := range spaces.Results {
			if s.Key != "" {
				keys = append(keys, s.Key)
			}
		}
		if len(keys) == 0 {
			t.Fatal("no spaces visible to this token")
		}
		t.Logf("spaces visible: %s", strings.Join(keys, ", "))
		space = keys[0]
	}
	query := env.GetDefault("CONFLUENCE_QUERY", "the")
	t.Logf("space=%s query=%q", space, query)

	escapeCQL := func(s string) string { return strings.NewReplacer(`\`, `\\`, `"`, `\"`).Replace(s) }
	cql := fmt.Sprintf(`space = "%s" AND text ~ "%s"`, space, escapeCQL(query))
	candidates := []struct{ label, cql string }{
		{"search, any type", cql},
		{"search, type = page", cql + " AND type = page"},
		{"no space bound (control)", fmt.Sprintf(`text ~ "%s" AND type = page`, escapeCQL(query))},
	}
	for _, c := range candidates {
		status, raw, err := livetest.Get(ctx, base+"/rest/api/search?cql="+url.QueryEscape(c.cql)+"&limit=5", token)
		if err != nil {
			t.Logf("%-28s NETWORK %v", c.label, err)
			continue
		}
		var parsed struct {
			Results []struct {
				Content *struct {
					ID    string `json:"id"`
					Type  string `json:"type"`
					Title string `json:"title"`
				} `json:"content"`
				Title                 string          `json:"title"`
				URL                   string          `json:"url"`
				Excerpt               string          `json:"excerpt"`
				ResultGlobalContainer json.RawMessage `json:"resultGlobalContainer"`
			} `json:"results"`
		}
		count := "—"
		if json.Unmarshal(raw, &parsed) == nil && parsed.Results != nil {
			count = strconv.Itoa(len(parsed.Results))
		}
		t.Logf("%-28s %d results=%s", c.label, status, count)
		if status < 200 || status > 299 {
			t.Logf("  %s", truncate(strings.Join(strings.Fields(string(raw)), " "), 220))
			continue
		}
		var types []string
		for _, h := range parsed.Results {
			typ := "?"
			if h.Content != nil && h.Content.Type != "" {
				typ = h.Content.Type
			}
			types = append(types, typ)
		}
		t.Logf("  types: %s", strings.Join(types, ", "))
		if len(parsed.Results) > 0 {
			h := parsed.Results[0]
			id, title := "?", h.Title
			if h.Content != nil {
				id, title = h.Content.ID, firstNonEmpty(h.Content.Title, h.Title)
			}
			t.Logf("  first: id=%s title=%q url=%q container=%s excerpt=%q", id, title, h.URL, string(h.ResultGlobalContainer), truncate(h.Excerpt, 90))
		}
	}
	t.Log("What matters: a 200 with results, and whether the hit carries an id and title.")
}

// TestLiveConfluencePageStorage dumps the RAW storage of CONFLUENCE_PAGE_IDS
// (comma- or space-separated) beside what the converter makes of it, for
// deciding whether an empty conversion is a bug or a page with no prose.
func TestLiveConfluencePageStorage(t *testing.T) {
	env := livetest.Load(t)
	ids := strings.FieldsFunc(env.Get("CONFLUENCE_PAGE_IDS"), func(r rune) bool { return r == ',' || r == ' ' })
	if len(ids) == 0 {
		t.Skip("set CONFLUENCE_PAGE_IDS to the page id(s) to inspect")
	}
	ctx := context.Background()
	grant, site := liveSite(t, env, nil)
	element := regexp.MustCompile(`(?i)<([a-z][a-z0-9:-]*)\b`)

	for _, id := range ids {
		var page struct {
			Title string `json:"title"`
			Body  struct {
				Storage struct {
					Value string `json:"value"`
				} `json:"storage"`
			} `json:"body"`
		}
		if status, err := livetest.GetJSON(ctx, apiBase(site)+"/api/v2/pages/"+url.PathEscape(id)+"?body-format=storage", grant.AccessToken, &page); err != nil {
			t.Logf("=== %s: HTTP %d", id, status)
			continue
		}
		storage := page.Body.Storage.Value
		converted := extract.StorageToMarkdown(storage)
		t.Logf("=== %s (%s)\nraw storage: %d chars\nconverted:   %d chars", page.Title, id, len(storage), len(converted))

		// Which elements the page is made of, most common first: a page that
		// is entirely macros has no prose to lose.
		counts := map[string]int{}
		for _, m := range element.FindAllStringSubmatch(storage, -1) {
			counts[strings.ToLower(m[1])]++
		}
		tags := make([]string, 0, len(counts))
		for tag := range counts {
			tags = append(tags, tag)
		}
		sort.Slice(tags, func(i, j int) bool { return counts[tags[i]] > counts[tags[j]] })
		var top []string
		for _, tag := range tags[:min(12, len(tags))] {
			top = append(top, fmt.Sprintf("%sx%d", tag, counts[tag]))
		}
		t.Logf("elements:    %s\n--- raw (first 500) ---\n%s", strings.Join(top, " "), truncate(storage, 500))
		if converted != "" {
			t.Logf("--- converted (first 300) ---\n%s", truncate(converted, 300))
		}
	}
}

// TestLiveAtlassianDiscover lists the sites and spaces this credential
// reaches: the site URL and cloudId a Connection must carry. Both are likely
// to be stale and neither fails loudly — a wrong cloudId reads a DIFFERENT
// site's content while every scope check still passes.
func TestLiveAtlassianDiscover(t *testing.T) {
	env := livetest.Load(t)
	ctx := context.Background()
	filter := strings.ToLower(env.Get("ATLASSIAN_SPACE_FILTER"))
	grant := livetest.AtlassianToken(t, env, nil)
	sites := livetest.AtlassianSites(t, grant.AccessToken)

	t.Log("SITES — the `site.baseURL` and `site.cloudId` a Connection needs:")
	for _, s := range sites {
		t.Logf("  url:     %s\n  cloudId: %s\n  name:    %s\n  scopes:  %d granted", s.URL, s.ID, orNone(s.Name), len(s.Scopes))
	}
	_, site := liveSite(t, env, nil)
	base := apiBase(site)

	type spaceInfo struct {
		ID   json.RawMessage `json:"id"`
		Key  string          `json:"key"`
		Name string          `json:"name"`
	}
	var spaces []spaceInfo
	cursorParam := regexp.MustCompile(`[?&]cursor=([^&]*)`)
	cursor := ""
	for pages := 0; pages < 100; pages++ {
		u := base + "/api/v2/spaces?limit=100"
		if cursor != "" {
			u += "&cursor=" + url.QueryEscape(cursor)
		}
		var body struct {
			Results []spaceInfo `json:"results"`
			Links   struct {
				Next string `json:"next"`
			} `json:"_links"`
		}
		if _, err := livetest.GetJSON(ctx, u, grant.AccessToken, &body); err != nil {
			t.Logf("space listing failed: %v", err)
			break
		}
		spaces = append(spaces, body.Results...)
		// v2 paginates with an opaque cursor inside _links.next.
		m := cursorParam.FindStringSubmatch(body.Links.Next)
		if m == nil {
			break
		}
		next, err := url.QueryUnescape(m[1])
		if err != nil || next == "" {
			break
		}
		cursor = next
	}

	// Personal spaces (`~accountid`) are noise here, and usually far more
	// numerous than real ones.
	var real, shown []spaceInfo
	for _, s := range spaces {
		if strings.HasPrefix(s.Key, "~") {
			continue
		}
		real = append(real, s)
		if filter == "" || strings.Contains(strings.ToLower(s.Key+" "+s.Name), filter) {
			shown = append(shown, s)
		}
	}
	suffix := ""
	if filter != "" {
		suffix = fmt.Sprintf(", matching %q", filter)
	}
	t.Logf("SPACES — %d non-personal (%d total)%s:", len(real), len(spaces), suffix)
	for _, s := range shown {
		t.Logf("  %-12s %s [id %s]", s.Key, s.Name, strings.Trim(string(s.ID), `"`))
	}
	if len(shown) == 0 {
		t.Log("  (nothing matched)")
	}
}

func assertInSpace(t *testing.T, step string, hits []driver.SearchHit, space string) {
	t.Helper()
	var strays []string
	for _, hit := range hits {
		if !strings.Contains(hit.URL, "/spaces/"+space+"/") {
			strays = append(strays, hit.URL)
		}
	}
	if len(strays) > 0 {
		t.Fatalf("%s: %d hit(s) came from outside %s, e.g. %v", step, len(strays), space, strays[:min(3, len(strays))])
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

func keysOf(m map[string]any) string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return strings.Join(keys, ", ")
}

func firstResult(m map[string]any) map[string]any {
	results, _ := m["results"].([]any)
	if len(results) == 0 {
		return nil
	}
	first, _ := results[0].(map[string]any)
	return first
}

func jsonPrefix(v any, n int) string {
	if v == nil {
		return "{}"
	}
	raw, _ := json.Marshal(v)
	return truncate(string(raw), n)
}

func orAbsent(v any) any {
	if v == nil {
		return "(absent)"
	}
	return v
}

func orNone(s string) string {
	if s == "" {
		return "(none)"
	}
	return s
}

func firstNonEmpty(values ...string) string {
	for _, v := range values {
		if v != "" {
			return v
		}
	}
	return ""
}

func truncate(s string, n int) string {
	r := []rune(s)
	if len(r) <= n {
		return s
	}
	return string(r[:n])
}
