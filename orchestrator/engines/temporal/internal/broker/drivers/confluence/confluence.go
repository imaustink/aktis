// Package confluence is the Confluence driver (docs/adr/0038).
//
// Ported from 9eebd6a3:orchestrator/apps/connection-broker/src/drivers/confluence.ts.
//
// It speaks the v2 REST API. Not a preference: the v1 content endpoints now
// return `410 Gone — This deprecated endpoint has been removed`, so the
// generation this driver was first written against no longer exists. v1
// survives for read restrictions (and CQL search) alone, which is why this
// file straddles both.
//
// Scope is a space key, and every request this driver builds is constrained
// to it — a page id is only ever dereferenced after the space has been
// asserted, so a planner cannot reach a page in another client's space by
// supplying its id.
package confluence

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"regexp"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/aktisai/orchestrator/engines/temporal/internal/broker/driver"
	"github.com/aktisai/orchestrator/engines/temporal/internal/broker/extract"
)

const (
	// DefaultGatewayOrigin is Atlassian Cloud's OAuth gateway.
	DefaultGatewayOrigin = "https://api.atlassian.com"
	// DefaultPageSize is the listing page size; Confluence caps this well
	// below most defaults.
	DefaultPageSize = 50
	// maxResponseBytes bounds one JSON response. A page body in storage format
	// is the largest thing this driver reads; anything bigger than this is
	// not a page a corpus should hold, and an unbounded read of an untrusted
	// response is a memory exhaustion waiting for a hostile proxy.
	maxResponseBytes = 32 << 20
	// maxErrorBodyBytes bounds what is read of a FAILED response for its
	// explanation, before it is truncated to errorDetailRunes.
	maxErrorBodyBytes = 64 << 10
	errorDetailRunes  = 300
	// maxEnumeratePages bounds the wildcard's space enumeration, so a source
	// that keeps handing back a next link cannot loop it forever.
	maxEnumeratePages = 1000
	// restrictionConcurrency bounds the per-page restriction reads one list
	// page fans out to.
	restrictionConcurrency = 8
	defaultTimeout         = 60 * time.Second
)

// Options configures a Driver.
type Options struct {
	// SiteBaseURL is the human site URL, e.g. `https://wiki.example.com/wiki`.
	// Fixed and trusted; never derived from input.
	//
	// Used for CITATION urls (and as the API base for an API-token
	// credential), not for OAuth API calls. The two are genuinely different
	// hosts under OAuth (see apiBaseFor), and conflating them would produce
	// citations pointing at `api.atlassian.com` that nobody can open.
	SiteBaseURL string
	// HTTPClient makes every request; nil means a client with a 60s timeout.
	HTTPClient *http.Client
	// PageSize for listing; zero means DefaultPageSize.
	PageSize int
	// GatewayOrigin overrides the OAuth gateway origin (Data Center/Server
	// installs, tests, the e2e fake); "" means DefaultGatewayOrigin.
	GatewayOrigin string
	// CloudID is the site's cloudId, when known.
	//
	// Worth setting for a site on a CUSTOM DOMAIN. Discovery matches the site
	// URL reported by `/oauth/token/accessible-resources`, which is the
	// canonical `*.atlassian.net` address — so a connection configured with
	// `https://wiki.example.com` never matches, and must name its cloudId.
	CloudID string
}

// Driver is the Confluence driver. Safe for concurrent use.
type Driver struct {
	siteBaseURL   string
	siteOrigin    string
	http          *http.Client
	pageSize      int
	gatewayOrigin string

	mu sync.Mutex
	// cloudID is a property of the SITE, identical for every caller, so it is
	// resolved once and reused rather than re-fetched per request.
	cloudID string
	// spaceIDs maps space KEY to space ID, cached for the same reason.
	spaceIDs map[string]string
}

var (
	_ driver.Driver        = (*Driver)(nil)
	_ driver.WebhookParser = (*Driver)(nil)
	_ driver.UserReader    = (*Driver)(nil)
	_ driver.UserSearcher  = (*Driver)(nil)
	_ driver.UserQuerier   = (*Driver)(nil)
)

// Factory builds the confluence driver for one Connection.
func Factory(cfg driver.ConnectionConfig) (driver.Driver, error) {
	getenv := cfg.Getenv
	if getenv == nil {
		getenv = func(string) string { return "" }
	}
	d, err := New(Options{
		SiteBaseURL: cfg.SiteBaseURL,
		CloudID:     cfg.CloudID,
		// Where the API lives, when it is not Atlassian Cloud's gateway: a
		// Data Center or Server install, or the e2e suite's in-cluster fake.
		// Process-wide because it is a property of the DEPLOYMENT.
		GatewayOrigin: getenv("ATLASSIAN_API_ORIGIN"),
	})
	if err != nil {
		return nil, err
	}
	return d, nil
}

// New builds a Driver. The site URL must be an absolute http(s) URL: every
// citation is built from it, and the cross-tenant check compares against its
// origin.
func New(opts Options) (*Driver, error) {
	site := strings.TrimRight(opts.SiteBaseURL, "/")
	origin, err := originOf(site)
	if err != nil {
		return nil, fmt.Errorf("confluence site base URL %q: %w", opts.SiteBaseURL, err)
	}
	client := opts.HTTPClient
	if client == nil {
		client = &http.Client{Timeout: defaultTimeout}
	}
	pageSize := opts.PageSize
	if pageSize <= 0 {
		pageSize = DefaultPageSize
	}
	gateway := opts.GatewayOrigin
	if gateway == "" {
		gateway = DefaultGatewayOrigin
	}
	return &Driver{
		siteBaseURL:   site,
		siteOrigin:    origin,
		http:          client,
		pageSize:      pageSize,
		gatewayOrigin: strings.TrimRight(gateway, "/"),
		cloudID:       opts.CloudID,
		spaceIDs:      map[string]string{},
	}, nil
}

// originOf is the WHATWG URL origin: scheme://host[:port], lower-cased, with
// the scheme's default port dropped.
func originOf(raw string) (string, error) {
	u, err := url.Parse(raw)
	if err != nil {
		return "", err
	}
	scheme := strings.ToLower(u.Scheme)
	if (scheme != "http" && scheme != "https") || u.Host == "" {
		return "", errors.New("not an absolute http(s) URL")
	}
	host := strings.ToLower(u.Hostname())
	port := u.Port()
	if (scheme == "https" && port == "443") || (scheme == "http" && port == "80") {
		port = ""
	}
	if strings.Contains(host, ":") {
		host = "[" + host + "]"
	}
	if port != "" {
		host += ":" + port
	}
	return scheme + "://" + host, nil
}

// Provider implements driver.Driver.
func (d *Driver) Provider() string { return "confluence" }

// ProbeGranularity implements driver.Driver: Confluence authorizes a page.
func (d *Driver) ProbeGranularity() driver.ProbeGranularity { return driver.GranularityResource }

var spaceKeyPattern = regexp.MustCompile(`^[A-Za-z0-9._~-]+$`)

// ValidateScope implements driver.Driver.
func (d *Driver) ValidateScope(scope driver.Scope) error {
	if scope.Channel != "" || scope.FolderID != "" || scope.JobID != "" || scope.Mailbox != "" {
		return errors.New("a confluence connection must set scope.space (or scope.all) and nothing else")
	}
	named := scope.Space != ""
	// Exactly one of a named space or the wildcard.
	if named == scope.All {
		return errors.New("a confluence corpus must set exactly one of scope.space or scope.all")
	}
	// A space key reaches a URL path (and a CQL literal), so it is
	// constrained rather than trusted.
	if named && !spaceKeyPattern.MatchString(scope.Space) {
		return fmt.Errorf("illegal confluence space key: %s", scope.Space)
	}
	return nil
}

// --- wire shapes ---

// flexString is an id that v2 sends as a string on one endpoint and a number
// on another. It records presence, because an ABSENT space id must fail
// closed rather than compare equal to "".
type flexString struct {
	value   string
	present bool
}

func (f *flexString) UnmarshalJSON(b []byte) error {
	b = bytes.TrimSpace(b)
	if string(b) == "null" {
		*f = flexString{}
		return nil
	}
	if len(b) > 0 && b[0] == '"' {
		var s string
		if err := json.Unmarshal(b, &s); err != nil {
			return err
		}
		*f = flexString{value: s, present: true}
		return nil
	}
	var n json.Number
	if err := json.Unmarshal(b, &n); err != nil {
		return err
	}
	*f = flexString{value: n.String(), present: true}
	return nil
}

// page is a page as the v2 API returns it. Note what is NOT here: read
// restrictions. They come from a separate v1 call (readRestrictions).
type page struct {
	ID      flexString `json:"id"`
	Title   string     `json:"title"`
	SpaceID flexString `json:"spaceId"`
	Version *struct {
		Number    *json.Number `json:"number"`
		CreatedAt string       `json:"createdAt"`
	} `json:"version"`
	Links *struct {
		WebUI string `json:"webui"`
	} `json:"_links"`
	Body *struct {
		Storage *struct {
			Value string `json:"value"`
		} `json:"storage"`
	} `json:"body"`
}

func (p *page) storage() string {
	if p.Body == nil || p.Body.Storage == nil {
		return ""
	}
	return p.Body.Storage.Value
}

type pageList struct {
	Results []page `json:"results"`
	Links   *struct {
		Next string `json:"next"`
	} `json:"_links"`
}

type spaceList struct {
	Results []struct {
		ID  flexString `json:"id"`
		Key string     `json:"key"`
	} `json:"results"`
	Links *struct {
		Next string `json:"next"`
	} `json:"_links"`
}

type accessibleResource struct {
	ID  flexString `json:"id"`
	URL string     `json:"url"`
}

type readRestrictions struct {
	Restrictions *struct {
		User *struct {
			Results []struct {
				AccountID string `json:"accountId"`
			} `json:"results"`
		} `json:"user"`
		Group *struct {
			Results []struct {
				ID   string `json:"id"`
				Name string `json:"name"`
			} `json:"results"`
		} `json:"group"`
	} `json:"restrictions"`
}

// searchResult is a `/rest/api/search` hit. The page lives under content.
type searchResult struct {
	Content *struct {
		ID    flexString `json:"id"`
		Type  string     `json:"type"`
		Title string     `json:"title"`
	} `json:"content"`
	Title   string `json:"title"`
	Excerpt string `json:"excerpt"`
	// URL is site-relative, like _links.webui.
	URL          string `json:"url"`
	LastModified string `json:"lastModified"`
}

type searchResponse struct {
	Results []searchResult `json:"results"`
}

// --- the API base ---

// apiBaseFor is where API requests actually go.
//
// An Atlassian 3LO token does NOT authenticate against the site host: it is
// accepted only at the `api.atlassian.com` gateway, addressed by the site's
// cloudId. An API token (`email:token`) addresses the site directly — there
// is no gateway in front of it and no cloudId to resolve, and the
// cross-tenant check is moot because the token is issued against exactly the
// configured site.
func (d *Driver) apiBaseFor(ctx context.Context, token string) (string, error) {
	if IsAPIToken(token) {
		return d.siteBaseURL, nil
	}
	d.mu.Lock()
	cloudID := d.cloudID
	d.mu.Unlock()
	if cloudID == "" {
		resolved, err := d.resolveCloudID(ctx, token)
		if err != nil {
			return "", err
		}
		d.mu.Lock()
		if d.cloudID == "" {
			d.cloudID = resolved
		}
		cloudID = d.cloudID
		d.mu.Unlock()
	}
	return d.gatewayOrigin + "/ex/confluence/" + cloudID + "/wiki", nil
}

// resolveCloudID resolves this site's cloudId from the resources the token
// can reach, matched against the configured site's origin rather than taking
// the first entry: a token may reach several sites, and silently picking one
// would read another site's content while every scope check still passed.
//
// No origin match is a refusal, however few sites are reachable. A custom
// domain never matches (accessible-resources reports the canonical address),
// and "exactly one reachable site" confirms nothing: a credential for a
// DIFFERENT single-tenant org satisfies it, and since the cloudId is cached
// for every later caller, trusting it would point the whole connection at
// another org. A custom domain must name its cloudId.
func (d *Driver) resolveCloudID(ctx context.Context, token string) (string, error) {
	var available []accessibleResource
	if err := d.request(ctx, d.gatewayOrigin+"/oauth/token/accessible-resources", token, &available); err != nil {
		return "", err
	}
	for _, resource := range available {
		origin, err := originOf(resource.URL)
		if err == nil && origin == d.siteOrigin && resource.ID.value != "" {
			return resource.ID.value, nil
		}
	}
	wanted := d.siteOrigin
	if len(available) == 0 {
		return "", driver.Denied("this credential reaches no Atlassian site; the app may not be installed on %s", wanted)
	}
	return "", driver.Denied(
		"this credential does not reach %s (%d site(s) available); "+
			"if %s is a custom domain, set the connection's cloudId explicitly — "+
			"it cannot be inferred, because a custom domain never matches the canonical "+
			"address this endpoint reports",
		wanted, len(available), wanted)
}

// spaceIDFor resolves a space KEY to the space ID that v2 addresses pages
// by. The Connection is written in terms of the key, which is what a human
// knows the space by; exactly one translation happens here.
func (d *Driver) spaceIDFor(ctx context.Context, spaceKey, token string) (string, error) {
	d.mu.Lock()
	cached, ok := d.spaceIDs[spaceKey]
	d.mu.Unlock()
	if ok {
		return cached, nil
	}

	apiBase, err := d.apiBaseFor(ctx, token)
	if err != nil {
		return "", err
	}
	var body spaceList
	if err := d.request(ctx, apiBase+"/api/v2/spaces?keys="+escape(spaceKey)+"&limit=1", token, &body); err != nil {
		return "", err
	}
	// Matched on the key rather than trusting position: a filter that
	// silently returned something else would scope every later check to the
	// wrong space.
	for _, space := range body.Results {
		if space.Key == spaceKey && space.ID.present {
			d.mu.Lock()
			d.spaceIDs[spaceKey] = space.ID.value
			d.mu.Unlock()
			return space.ID.value, nil
		}
	}
	return "", driver.Denied("space %s is not visible to this credential, so its pages cannot be scoped", spaceKey)
}

// --- the Driver interface ---

// List implements driver.Driver: the incremental listing, on the service
// credential.
func (d *Driver) List(ctx context.Context, scope driver.Scope, creds driver.Credentials, since string) (driver.ListPage, error) {
	if err := d.ValidateScope(scope); err != nil {
		return driver.ListPage{}, err
	}
	if scope.All {
		return driver.ListWildcard(ctx, scope, creds,
			d.enumerateSpaces,
			func(space string) driver.Scope { return driver.Scope{Space: space} },
			d.listSpace,
		)
	}
	return d.listSpace(ctx, scope, creds, since)
}

// enumerateSpaces is every space the ingestion credential can see — the
// units a wildcard corpus covers when the Connection sets no cap.
func (d *Driver) enumerateSpaces(ctx context.Context, creds driver.Credentials) ([]string, error) {
	token, err := requireToken(creds.Service)
	if err != nil {
		return nil, err
	}
	apiBase, err := d.apiBaseFor(ctx, token)
	if err != nil {
		return nil, err
	}
	keys := []string{}
	next := fmt.Sprintf("%s/api/v2/spaces?limit=%d", apiBase, d.pageSize)
	for pages := 0; ; pages++ {
		if pages >= maxEnumeratePages {
			// Ending silently would hand reconcile a truncated unit list, and
			// a full pass deletes what it does not see.
			return nil, driver.Permanent("confluence space enumeration exceeded %d pages", maxEnumeratePages)
		}
		var body spaceList
		if err := d.request(ctx, next, token, &body); err != nil {
			return nil, err
		}
		for _, space := range body.Results {
			if space.Key != "" {
				keys = append(keys, space.Key)
			}
		}
		cursor := ""
		if body.Links != nil {
			cursor = nextCursor(body.Links.Next)
		}
		if cursor == "" {
			return keys, nil
		}
		next = fmt.Sprintf("%s/api/v2/spaces?limit=%d&cursor=%s", apiBase, d.pageSize, escape(cursor))
	}
}

func (d *Driver) listSpace(ctx context.Context, scope driver.Scope, creds driver.Credentials, since string) (driver.ListPage, error) {
	if err := d.ValidateScope(scope); err != nil {
		return driver.ListPage{}, err
	}
	token, err := requireToken(creds.Service)
	if err != nil {
		return driver.ListPage{}, err
	}
	apiBase, err := d.apiBaseFor(ctx, token)
	if err != nil {
		return driver.ListPage{}, err
	}
	spaceID, err := d.spaceIDFor(ctx, scope.Space, token)
	if err != nil {
		return driver.ListPage{}, err
	}

	// v2 paginates by opaque cursor, not offset. The cursor is carried
	// through untouched — reconstructing one would couple us to its encoding.
	u := fmt.Sprintf("%s/api/v2/pages?space-id=%s&limit=%d", apiBase, escape(spaceID), d.pageSize)
	if since != "" {
		u += "&cursor=" + escape(since)
	}
	var body pageList
	if err := d.request(ctx, u, token, &body); err != nil {
		return driver.ListPage{}, err
	}

	// One extra request per page, because v2 dropped inline restriction
	// expansion and its replacement refuses this driver's scopes. Paid here,
	// during sync, and never on the retrieval path.
	resources := make([]driver.ResourceRef, len(body.Results))
	var wg sync.WaitGroup
	slots := make(chan struct{}, restrictionConcurrency)
	for i := range body.Results {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			slots <- struct{}{}
			defer func() { <-slots }()
			p := &body.Results[i]
			resources[i] = d.toRef(p, d.readRestrictions(ctx, apiBase, token, p.ID.value))
		}(i)
	}
	wg.Wait()

	cursor := ""
	if body.Links != nil {
		cursor = nextCursor(body.Links.Next)
	}
	return driver.ListPage{Resources: resources, Cursor: cursor}, nil
}

// Fetch implements driver.Driver: one page, scope-bounded. Delegated when a
// user is reading; the service credential only during sync.
func (d *Driver) Fetch(ctx context.Context, scope driver.Scope, creds driver.Credentials, id string) (driver.Document, error) {
	if err := d.ValidateScope(scope); err != nil {
		return driver.Document{}, err
	}
	token := creds.Delegated
	if token == "" {
		token = creds.Service
	}
	token, err := requireToken(token)
	if err != nil {
		return driver.Document{}, err
	}
	apiBase, err := d.apiBaseFor(ctx, token)
	if err != nil {
		return driver.Document{}, err
	}
	var p page
	if err := d.request(ctx, apiBase+"/api/v2/pages/"+escape(id)+"?body-format=storage", token, &p); err != nil {
		return driver.Document{}, err
	}
	if err := d.assertInScope(ctx, &p, scope, id, token); err != nil {
		return driver.Document{}, err
	}
	return driver.Document{
		ResourceRef: d.toRef(&p, d.readRestrictions(ctx, apiBase, token, id)),
		Markdown:    extract.StorageToMarkdown(p.storage()),
		Extraction:  extract.StorageVersion,
	}, nil
}

// ReadAsUser implements driver.UserReader: any page the CALLER can see.
//
// No space assertion: Confluence applies this user's own permissions, and a
// page they cannot read comes back 404 whichever space it is in.
func (d *Driver) ReadAsUser(ctx context.Context, creds driver.Credentials, id string) (driver.Document, error) {
	if creds.Delegated == "" {
		// Falling back to the service credential would turn "what may this
		// person see" into "what may the ingestion account see".
		return driver.Document{}, driver.Denied("a confluence user read requires the calling user's delegated token")
	}
	token := creds.Delegated
	apiBase, err := d.apiBaseFor(ctx, token)
	if err != nil {
		return driver.Document{}, err
	}
	var p page
	if err := d.request(ctx, apiBase+"/api/v2/pages/"+escape(id)+"?body-format=storage", token, &p); err != nil {
		return driver.Document{}, err
	}
	return driver.Document{
		ResourceRef: d.toRef(&p, nil),
		Markdown:    extract.StorageToMarkdown(p.storage()),
		Extraction:  extract.StorageVersion,
	}, nil
}

// Probe implements driver.Driver.
//
// Deliberately minimal: it establishes readability and returns the fields a
// citation needs. No body-format is asked for and no restrictions are read —
// this call reaching 200 under the USER's token is the authorization
// decision, which is a stronger statement than any mirrored ACL.
func (d *Driver) Probe(ctx context.Context, scope driver.Scope, creds driver.Credentials, id string) (driver.ProbeResult, error) {
	if err := d.ValidateScope(scope); err != nil {
		return driver.ProbeResult{}, err
	}
	if id == "" {
		return driver.ProbeResult{}, errors.New("confluence probes are per resource and need a page id")
	}
	if creds.Delegated == "" {
		// Probing with the service credential would answer a different
		// question than the one being asked, and answer it permissively.
		return driver.ProbeResult{}, errors.New("a confluence probe requires the calling user's delegated token")
	}
	token := creds.Delegated
	apiBase, err := d.apiBaseFor(ctx, token)
	if err != nil {
		return driver.ProbeResult{}, err
	}
	var p page
	if err := d.request(ctx, apiBase+"/api/v2/pages/"+escape(id), token, &p); err != nil {
		return driver.ProbeResult{}, err
	}
	if err := d.assertInScope(ctx, &p, scope, id, token); err != nil {
		return driver.ProbeResult{}, err
	}
	ref := d.toRef(&p, nil)
	return driver.ProbeResult{Allowed: true, Title: ref.Title, URL: ref.URL, Version: ref.Version}, nil
}

// ParseWebhook implements driver.WebhookParser.
//
// Atlassian signs the raw body with the webhook's secret and sends
// `X-Hub-Signature: sha256=<hex>`. There is no timestamp to bind, so unlike
// Slack this cannot rule out replay — survivable because a webhook only
// triggers a PARTIAL pass over pages that are then re-read from the source.
//
// It reports which SPACE changed rather than filtering to one: a Connection
// serves many Corpora and this driver does not know which are indexed (ADR
// 0043 §4).
func (d *Driver) ParseWebhook(req driver.WebhookRequest, secret string) (*driver.WebhookEvent, error) {
	provided := req.Headers.Get("X-Hub-Signature")
	if provided == "" {
		return nil, driver.Denied("confluence webhook carried no signature")
	}
	expected := "sha256=" + driver.HMACHex(secret, string(req.RawBody))
	if !driver.SignaturesMatch(provided, expected) {
		return nil, driver.Denied("confluence webhook signature did not verify")
	}

	var body struct {
		Page *struct {
			ID       flexString `json:"id"`
			SpaceKey string     `json:"spaceKey"`
		} `json:"page"`
		Space *struct {
			SpaceKey string `json:"spaceKey"`
		} `json:"space"`
	}
	if err := json.Unmarshal(req.RawBody, &body); err != nil {
		return nil, driver.Denied("confluence webhook body was not JSON")
	}

	event := &driver.WebhookEvent{SourceIDs: []string{}}
	if body.Page != nil {
		event.ScopeKey = body.Page.SpaceKey
		// No page id means "something in this space changed, we do not know
		// what". An empty list says so; the caller escalates to a full pass.
		if body.Page.ID.present {
			event.SourceIDs = []string{body.Page.ID.value}
		}
	}
	if event.ScopeKey == "" && body.Space != nil {
		event.ScopeKey = body.Space.SpaceKey
	}
	return event, nil
}

// readRestrictions reads a page's read restrictions for the ACL mirror.
//
// Uses the v1 endpoint deliberately: v2's `/pages/{id}/restrictions` returns
// `401 scope does not match` under the granular read scopes this driver
// holds, while the v1 path answers.
//
// A failure degrades to permissive (nil) rather than propagating: the mirror
// is a pre-filter, never the authorization decision.
func (d *Driver) readRestrictions(ctx context.Context, apiBase, token, id string) []string {
	var body readRestrictions
	if err := d.request(ctx, apiBase+"/rest/api/content/"+escape(id)+"/restriction/byOperation/read", token, &body); err != nil {
		return nil
	}
	if body.Restrictions == nil {
		return nil
	}
	var principals []string
	if body.Restrictions.User != nil {
		for _, user := range body.Restrictions.User.Results {
			if user.AccountID != "" {
				principals = append(principals, "user:"+user.AccountID)
			}
		}
	}
	if body.Restrictions.Group != nil {
		for _, group := range body.Restrictions.Group.Results {
			if gid := firstNonEmpty(group.ID, group.Name); gid != "" {
				principals = append(principals, "group:"+gid)
			}
		}
	}
	return principals
}

func (d *Driver) toRef(p *page, principals []string) driver.ResourceRef {
	ref := driver.ResourceRef{
		ID:    p.ID.value,
		Title: p.Title,
		// Built from the configured SITE rather than `_links.base`, which on a
		// custom domain reports the canonical *.atlassian.net address.
		URL: d.citationURL(p),
	}
	if p.Version != nil {
		if p.Version.Number != nil {
			ref.Version = p.Version.Number.String()
		}
		ref.UpdatedAt = p.Version.CreatedAt
	}
	// No explicit read restrictions means space-level permissions govern,
	// which this driver does not resolve. Marked permissive rather than
	// guessed (docs/adr/0040).
	if len(principals) > 0 {
		ref.ACL = &driver.ACL{Principals: principals}
	} else {
		ref.ACL = &driver.ACL{Principals: []string{}, Permissive: true}
	}
	return ref
}

// citationURL is the human URL for a page. `_links.webui` is site-relative,
// so it is appended to the configured site base, which already carries
// `/wiki`.
func (d *Driver) citationURL(p *page) string {
	if p.Links != nil && p.Links.WebUI != "" {
		return d.siteBaseURL + p.Links.WebUI
	}
	return d.siteBaseURL + "/pages/" + p.ID.value
}

// assertInScope asserts a page belongs to this connection's space. It is the
// only thing stopping a guessed or leaked page id from reaching another
// client's space, so it fails CLOSED: spaceId must be present AND equal to
// the configured space's id (compared as strings, since v2 is not consistent
// about quoting ids).
//
// A wildcard corpus is held to the Connection's cap: the page's space must be
// one of the allowed space keys (an empty cap allows none). Uncapped, it
// covers every space on the Connection, as enumerateSpaces lists them, so any
// page with a space id is inside.
func (d *Driver) assertInScope(ctx context.Context, p *page, scope driver.Scope, id, token string) error {
	if !p.SpaceID.present {
		return driver.Denied("page %s came back without a space id; cannot confirm it is inside this connection's scope", id)
	}
	if scope.All && scope.AllowedUnits == nil {
		return nil
	}
	spaces := []string{scope.Space}
	if scope.All {
		spaces = scope.AllowedUnits
	}
	for _, key := range spaces {
		expected, err := d.spaceIDFor(ctx, key, token)
		if err != nil {
			// A capped space the credential can't see holds none of the
			// pages it can, so it is skipped rather than failing the rest.
			if scope.All && driver.IsDenied(err) {
				continue
			}
			return err
		}
		if p.SpaceID.value == expected {
			return nil
		}
	}
	return driver.Denied("page %s is in space %s, outside this connection's scope", id, p.SpaceID.value)
}

// SearchAsUser implements driver.UserSearcher: live CQL search, as the
// caller, inside the corpus's space.
//
// `/rest/api/search` is alive (v2 has no text search), needs the
// `search:confluence` scope, and `type = page` is load-bearing: unconstrained,
// folders and attachments come back with ids the read tool cannot serve. The
// space term does real work — dropping it returned pages from another
// client's space on the same tenant.
func (d *Driver) SearchAsUser(ctx context.Context, creds driver.Credentials, scope driver.Scope, query string, limit int) ([]driver.SearchHit, error) {
	if err := d.ValidateScope(scope); err != nil {
		return nil, err
	}
	if creds.Delegated == "" {
		return nil, errors.New("a confluence search requires the calling user's delegated token")
	}
	trimmed := strings.TrimSpace(query)
	if trimmed == "" {
		return []driver.SearchHit{}, nil
	}
	if limit <= 0 {
		limit = driver.QueryDefaultLimit
	}
	cql := fmt.Sprintf(`space = "%s" AND type = page AND text ~ "%s"`, scope.Space, cqlString(trimmed))

	apiBase, err := d.apiBaseFor(ctx, creds.Delegated)
	if err != nil {
		return nil, err
	}
	var body searchResponse
	u := fmt.Sprintf("%s/rest/api/search?cql=%s&limit=%d", apiBase, escape(cql), min(limit, driver.QueryMaxLimit))
	if err := d.request(ctx, u, creds.Delegated, &body); err != nil {
		return nil, err
	}
	return d.toSearchHits(body.Results, 0), nil
}

// QueryAsUser implements driver.UserQuerier: a structured CQL query over the
// space, as the caller. Same endpoint, space bound and hit mapping as
// SearchAsUser, with each filter as one more CQL clause:
//
//	text   → `text ~ "…"`              title  → `title ~ "…"`
//	author → `creator.fullname ~ "…"`  after  → `lastmodified >= "D"`
//	before → `lastmodified < "D"`      type   → `type = page|blogpost`
//
// type defaults to page; any other than page or blogpost is refused. Every
// caller string is escaped; the space key needs none (ValidateScope restricts
// it) and dates are validated YYYY-MM-DD by ResolveQuery.
func (d *Driver) QueryAsUser(ctx context.Context, creds driver.Credentials, scope driver.Scope, query driver.SourceQuery) (driver.QueryResult, error) {
	if err := d.ValidateScope(scope); err != nil {
		return driver.QueryResult{}, err
	}
	if creds.Delegated == "" {
		return driver.QueryResult{}, errors.New("a confluence query requires the calling user's delegated token")
	}
	q, err := driver.ResolveQuery(query)
	if err != nil {
		return driver.QueryResult{}, err
	}

	kind := q.Type
	if kind == "" {
		kind = "page"
	}
	if kind != "page" && kind != "blogpost" {
		return driver.QueryResult{Hits: []driver.SearchHit{}, Unsupported: []string{"type"}}, nil
	}

	clauses := []string{fmt.Sprintf(`space = "%s"`, scope.Space), "type = " + kind}
	if q.Text != "" {
		clauses = append(clauses, fmt.Sprintf(`text ~ "%s"`, cqlString(q.Text)))
	}
	if q.Title != "" {
		clauses = append(clauses, fmt.Sprintf(`title ~ "%s"`, cqlString(q.Title)))
	}
	if q.Author != "" {
		clauses = append(clauses, fmt.Sprintf(`creator.fullname ~ "%s"`, cqlString(q.Author)))
	}
	if q.After != "" {
		clauses = append(clauses, fmt.Sprintf(`lastmodified >= "%s"`, q.After))
	}
	if q.Before != "" {
		clauses = append(clauses, fmt.Sprintf(`lastmodified < "%s"`, q.Before))
	}
	cql := strings.Join(clauses, " AND ")
	if q.Sort != driver.SortRelevance {
		order := "desc"
		if q.Sort == driver.SortOldest {
			order = "asc"
		}
		cql += " order by lastmodified " + order
	}

	apiBase, err := d.apiBaseFor(ctx, creds.Delegated)
	if err != nil {
		return driver.QueryResult{}, err
	}
	var body searchResponse
	u := fmt.Sprintf("%s/rest/api/search?cql=%s&limit=%d", apiBase, escape(cql), q.Limit)
	if err := d.request(ctx, u, creds.Delegated, &body); err != nil {
		return driver.QueryResult{}, err
	}
	return driver.QueryResult{Hits: d.toSearchHits(body.Results, q.Limit)}, nil
}

var highlight = regexp.MustCompile(`@@@(end)?hl@@@`)

// toSearchHits maps search results to hits, dropping any with no content id
// (the id is what the read tool is handed, so a blank one always fails). No
// ACL is set: these come from a search run as the USER. limit > 0 truncates.
func (d *Driver) toSearchHits(results []searchResult, limit int) []driver.SearchHit {
	hits := []driver.SearchHit{}
	for _, result := range results {
		if result.Content == nil || result.Content.ID.value == "" {
			continue
		}
		id := result.Content.ID.value
		hit := driver.SearchHit{ResourceRef: driver.ResourceRef{
			ID:        id,
			Title:     firstNonEmpty(result.Content.Title, result.Title, id),
			UpdatedAt: result.LastModified,
		}}
		if result.URL != "" {
			hit.URL = d.siteBaseURL + result.URL
		} else {
			hit.URL = d.siteBaseURL + "/pages/" + id
		}
		// Confluence marks matched terms with @@@hl@@@ sentinels; they are
		// noise to a model.
		hit.Excerpt = strings.TrimSpace(highlight.ReplaceAllString(result.Excerpt, ""))
		hits = append(hits, hit)
		if limit > 0 && len(hits) >= limit {
			break
		}
	}
	return hits
}

// --- HTTP ---

// request GETs url with the token and decodes the JSON answer into out,
// classifying every failure.
func (d *Driver) request(ctx context.Context, rawURL, token string, out any) error {
	if token == "" {
		return errors.New("no credential supplied for a confluence request")
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, rawURL, nil)
	if err != nil {
		return fmt.Errorf("confluence request: %w", err)
	}
	req.Header.Set("Authorization", authorization(token))
	req.Header.Set("Accept", "application/json")

	res, err := d.http.Do(req)
	if err != nil {
		// A network failure is not an answer about permissions.
		return driver.Transient("confluence request failed: %v", netCause(err))
	}
	defer res.Body.Close()

	if res.StatusCode >= 200 && res.StatusCode < 300 {
		body, err := io.ReadAll(io.LimitReader(res.Body, maxResponseBytes+1))
		if err != nil {
			return driver.Transient("confluence response could not be read: %v", netCause(err))
		}
		if len(body) > maxResponseBytes {
			return driver.Permanent("confluence response exceeds %dMB", maxResponseBytes>>20)
		}
		if err := json.Unmarshal(body, out); err != nil {
			return driver.Transient("confluence returned an unreadable response: %v", err)
		}
		return nil
	}

	// Atlassian explains itself in the error body, and that explanation is
	// worth more than it looks: `scope does not match` and `This deprecated
	// endpoint has been removed` are the same 4xx-shaped failure from the
	// outside and have completely different fixes.
	detail := describeFailure(res.Body)
	switch {
	case res.StatusCode == http.StatusGone:
		// Permanent: retrying a withdrawn endpoint reports "temporarily
		// unavailable" forever.
		return driver.Permanent("confluence returned 410 Gone%s", detail)
	case res.StatusCode == http.StatusForbidden || res.StatusCode == http.StatusNotFound:
		// 403/404 is "this user may not read this page" — a drop. 401 is
		// deliberately NOT: it means the CREDENTIAL was rejected (expired,
		// wrong audience, wrong scope), which says nothing about what the
		// user may see.
		return driver.Denied("confluence returned %d%s", res.StatusCode, detail)
	default:
		return driver.Transient("confluence returned %d%s", res.StatusCode, detail)
	}
}

// describeFailure is the provider's own explanation of a failure, bounded
// and safe to log. Never fails: failing to read why something failed must not
// replace the failure with a different one.
func describeFailure(body io.Reader) string {
	raw, _ := io.ReadAll(io.LimitReader(body, maxErrorBodyBytes))
	text := strings.TrimSpace(strings.ToValidUTF8(string(raw), "�"))
	if text == "" {
		return ""
	}
	if utf8.RuneCountInString(text) > errorDetailRunes {
		text = string([]rune(text)[:errorDetailRunes])
	}
	return ": " + text
}

// netCause drops the request URL a *url.Error carries, keeping the message
// about the failure itself.
func netCause(err error) error {
	var urlErr *url.Error
	if errors.As(err, &urlErr) {
		return urlErr.Err
	}
	return err
}

// IsAPIToken reports whether a credential is an Atlassian API token
// (`email:token`, exactly what Atlassian's docs say to base64 for Basic auth)
// rather than an OAuth access token. Detected on the separator plus an `@` in
// the first half; an OAuth token is a JWT or an opaque string and contains
// neither in that arrangement.
func IsAPIToken(token string) bool {
	separator := strings.Index(token, ":")
	return separator > 0 && strings.Contains(token[:separator], "@")
}

// authorization is the Authorization header for whichever credential shape
// this is.
func authorization(token string) string {
	if !IsAPIToken(token) {
		return "Bearer " + token
	}
	return "Basic " + base64.StdEncoding.EncodeToString([]byte(token))
}

func requireToken(token string) (string, error) {
	if token == "" {
		return "", errors.New("no credential supplied for a confluence request")
	}
	return token, nil
}

var cursorParam = regexp.MustCompile(`[?&]cursor=([^&]*)`)

// nextCursor pulls the opaque cursor out of the `next` link v2 returns. Empty
// means the walk is finished — the only reliable end signal, since a short
// page is not one.
//
// Read out of the RAW query string rather than through url.ParseQuery, which
// form-decodes `+` into a space — and these cursors are base64. Percent
// escapes still come off (PathUnescape leaves `+` alone). A malformed escape
// ends the walk, the conservative read since reconcile only deletes on a FULL
// pass.
func nextCursor(next string) string {
	if next == "" {
		return ""
	}
	m := cursorParam.FindStringSubmatch(next)
	if m == nil || m[1] == "" {
		return ""
	}
	decoded, err := url.PathUnescape(m[1])
	if err != nil {
		return ""
	}
	return decoded
}

// cqlString makes a caller-supplied string safe inside a double-quoted CQL
// literal. Escaped, not stripped: the words are the user's question.
func cqlString(value string) string {
	return strings.NewReplacer(`\`, `\\`, `"`, `\"`).Replace(value)
}

// escape is encodeURIComponent: a value safe as one query parameter or path
// segment.
func escape(value string) string {
	return strings.ReplaceAll(url.QueryEscape(value), "+", "%20")
}

func firstNonEmpty(values ...string) string {
	for _, v := range values {
		if v != "" {
			return v
		}
	}
	return ""
}
