// Package fastmail is the Fastmail driver: a mailbox as a knowledge-base
// corpus, over JMAP (RFC 8620 core, RFC 8621 mail; https://www.fastmail.com/dev/).
//
// A Corpus is scoped to ONE mailbox (Scope.Mailbox: a role such as "inbox",
// a JMAP mailbox id, or a full name path such as "Clients/Globex") or to
// every mailbox the Connection permits (Scope.All). Junk and Trash are never
// part of a wildcard: spam is the cheapest way for a stranger to write text
// into a corpus that reaches an LLM prompt, and deleted mail is not knowledge.
//
// Credentials:
//
//   - Ingestion (List, Fetch) runs on the Connection's SERVICE token, a
//     Fastmail API token for the mailbox being indexed. A mailbox belongs to a
//     person, so a Corpus over one should be private to its owner
//     (allowedPrincipals, docs/adr/0060).
//   - Everything a user sees (Probe, ReadAsUser, SearchAsUser, QueryAsUser)
//     runs on the caller's DELEGATED token, their Fastmail OAuth link. JMAP has
//     no per-message permission: a token reaches an ACCOUNT (its own, or one
//     shared with it) or it does not. So the probe asks exactly that, "does
//     this caller's session reach the account this email lives in, and does the
//     email still exist there", and is per resource so a moved or deleted email
//     stops being cited.
//
// Resource ids are "<accountId>/<emailId>". JMAP ids are only meaningful
// inside one account, so the account travels with the id, and a delegated
// read is refused unless the caller's own session lists that account.
//
// Email content is immutable in JMAP (only keywords and mailbox membership
// change), so a resource's Version is its blobId, and listing never needs a
// "changed since" cursor: the List cursor only pages through one full listing,
// which is what the reconcile pass wants anyway (ADR 0038 §4). Each mailbox
// listing is bounded to its MaxEmails most recent messages, so a corpus over a
// decade-old inbox indexes a rolling window rather than the whole history.
//
// No webhooks: JMAP push is an EventSource stream or a PushSubscription that
// must be verified and renewed, which this driver does not do. A fastmail
// Corpus syncs on its poll interval.
package fastmail

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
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
)

const (
	// DefaultAPIOrigin is where Fastmail's JMAP session and API live.
	DefaultAPIOrigin = "https://api.fastmail.com"
	// DefaultWebOrigin is Fastmail's web app, which citations link into.
	DefaultWebOrigin = "https://app.fastmail.com"
	// DefaultPageSize is how many emails one List page asks for.
	DefaultPageSize = 100
	// DefaultMaxEmails bounds one mailbox's listing to its most recent N
	// messages.
	DefaultMaxEmails = 2000

	capCore        = "urn:ietf:params:jmap:core"
	capMail        = "urn:ietf:params:jmap:mail"
	sessionPath    = "/jmap/session"
	sessionTTL     = 5 * time.Minute
	maxSessions    = 256
	defaultTimeout = 60 * time.Second
	// maxResponseBytes bounds one JMAP response; an email body is capped
	// separately by maxBodyValueBytes.
	maxResponseBytes  = 16 << 20
	maxBodyValueBytes = 512 << 10
	maxErrorBodyBytes = 64 << 10
	errorDetailRunes  = 200
	// maxMarkdownRunes bounds what one email contributes to the index. A
	// newsletter or a forwarded thread can be enormous, and the tail of a
	// long quoted chain is the least useful part of it.
	maxMarkdownRunes = 100_000
	maxMailboxSpec   = 512
)

// Options configures a Driver.
type Options struct {
	// HTTPClient makes every request; nil means a client with a 60s timeout.
	HTTPClient *http.Client
	// APIOrigin is where the JMAP session lives; "" means DefaultAPIOrigin.
	// Overridden for an e2e fake (FASTMAIL_API_ORIGIN).
	APIOrigin string
	// WebOrigin is the web app citations link into; "" means
	// DefaultWebOrigin. Set from the Connection's site.baseURL.
	WebOrigin string
	// PageSize; zero means DefaultPageSize.
	PageSize int
	// MaxEmails; zero means DefaultMaxEmails.
	MaxEmails int
	// ServiceToken is the Connection's ingestion credential, used by a
	// delegated search ONLY to learn which account the corpus covers (see
	// corpusAccount). Never used to read content on a user's behalf.
	ServiceToken string
	// Now is the clock for the session cache; nil means time.Now.
	Now func() time.Time
}

// Driver is the Fastmail driver. Safe for concurrent use.
type Driver struct {
	http         *http.Client
	apiOrigin    *url.URL
	webOrigin    string
	pageSize     int
	maxEmails    int
	serviceToken string
	now          func() time.Time

	mu       sync.Mutex
	sessions map[string]cachedSession
}

type cachedSession struct {
	s       *session
	expires time.Time
}

var (
	_ driver.Driver       = (*Driver)(nil)
	_ driver.UserReader   = (*Driver)(nil)
	_ driver.UserSearcher = (*Driver)(nil)
	_ driver.UserQuerier  = (*Driver)(nil)
)

// Factory builds the fastmail driver for one Connection. The Connection's
// optional site.baseURL is the web app citations link into.
func Factory(cfg driver.ConnectionConfig) (driver.Driver, error) {
	opts := Options{WebOrigin: cfg.SiteBaseURL, ServiceToken: cfg.ServiceToken}
	if cfg.Getenv != nil {
		opts.APIOrigin = cfg.Getenv("FASTMAIL_API_ORIGIN")
		if raw := strings.TrimSpace(cfg.Getenv("FASTMAIL_MAX_EMAILS")); raw != "" {
			n, err := strconv.Atoi(raw)
			if err != nil || n <= 0 {
				return nil, fmt.Errorf("FASTMAIL_MAX_EMAILS must be a positive integer, got %q", raw)
			}
			opts.MaxEmails = n
		}
	}
	return New(opts)
}

// New builds a Driver.
func New(opts Options) (*Driver, error) {
	origin := opts.APIOrigin
	if origin == "" {
		origin = DefaultAPIOrigin
	}
	u, err := url.Parse(strings.TrimRight(origin, "/"))
	if err != nil || (u.Scheme != "https" && u.Scheme != "http") || u.Host == "" {
		return nil, fmt.Errorf("fastmail API origin %q is not an http(s) origin", origin)
	}
	web := strings.TrimRight(opts.WebOrigin, "/")
	if web == "" {
		web = DefaultWebOrigin
	}
	d := &Driver{
		http:         opts.HTTPClient,
		apiOrigin:    u,
		webOrigin:    web,
		pageSize:     opts.PageSize,
		maxEmails:    opts.MaxEmails,
		serviceToken: opts.ServiceToken,
		now:          opts.Now,
		sessions:     map[string]cachedSession{},
	}
	if d.http == nil {
		d.http = &http.Client{Timeout: defaultTimeout}
	}
	if d.pageSize <= 0 {
		d.pageSize = DefaultPageSize
	}
	if d.maxEmails <= 0 {
		d.maxEmails = DefaultMaxEmails
	}
	if d.now == nil {
		d.now = time.Now
	}
	return d, nil
}

// Provider implements driver.Driver.
func (d *Driver) Provider() string { return "fastmail" }

// ProbeGranularity implements driver.Driver: per email, so a deleted or moved
// message stops being cited, and one reachable email never vouches for
// another.
func (d *Driver) ProbeGranularity() driver.ProbeGranularity { return driver.GranularityResource }

// ValidateScope implements driver.Driver.
func (d *Driver) ValidateScope(scope driver.Scope) error {
	if scope.Space != "" || scope.Channel != "" || scope.FolderID != "" || scope.JobID != "" {
		return errors.New("a fastmail corpus must be scoped to scope.mailbox or scope.all, nothing else")
	}
	named := scope.Mailbox != ""
	if named == scope.All {
		return errors.New("a fastmail corpus must set exactly one of scope.mailbox or scope.all")
	}
	if named {
		return validateMailboxSpec(scope.Mailbox)
	}
	for _, unit := range scope.AllowedUnits {
		if err := validateMailboxSpec(unit); err != nil {
			return err
		}
	}
	return nil
}

// validateMailboxSpec bounds a mailbox reference. It only ever reaches a JMAP
// JSON body (never a URL or a query language), so the check is about sanity
// rather than escaping: bounded, and free of control characters.
func validateMailboxSpec(spec string) error {
	if strings.TrimSpace(spec) == "" || len(spec) > maxMailboxSpec {
		return fmt.Errorf("illegal fastmail mailbox: %q", spec)
	}
	for _, r := range spec {
		if unicode.IsControl(r) {
			return fmt.Errorf("illegal fastmail mailbox: %q", spec)
		}
	}
	return nil
}

// --- ids ---

var jmapID = regexp.MustCompile(`^[A-Za-z0-9_-]{1,255}$`)

// ResourceID is the resource id for one email in one account.
func ResourceID(accountID, emailID string) string { return accountID + "/" + emailID }

// splitID parses "<accountId>/<emailId>". Both halves are JMAP ids
// (RFC 8620 §1.2: URL-safe base64 characters), checked because they come
// back from a caller.
func splitID(id string) (accountID, emailID string, err error) {
	accountID, emailID, ok := strings.Cut(id, "/")
	if !ok || !jmapID.MatchString(accountID) || !jmapID.MatchString(emailID) {
		return "", "", driver.Denied("illegal fastmail resource id: %q", id)
	}
	return accountID, emailID, nil
}

// --- driver.Driver ---

// List implements driver.Driver: the most recent emails in the scoped
// mailbox, one page per call; a wildcard lists every permitted mailbox.
func (d *Driver) List(ctx context.Context, scope driver.Scope, creds driver.Credentials, since string) (driver.ListPage, error) {
	if err := d.ValidateScope(scope); err != nil {
		return driver.ListPage{}, err
	}
	token, err := requireService(creds)
	if err != nil {
		return driver.ListPage{}, err
	}
	acct, err := d.mailAccount(ctx, token)
	if err != nil {
		return driver.ListPage{}, err
	}
	boxes, err := d.mailboxes(ctx, acct, token)
	if err != nil {
		return driver.ListPage{}, err
	}
	if scope.All {
		return driver.ListWildcard(ctx, scope, creds,
			func(context.Context, driver.Credentials) ([]string, error) { return boxes.wildcardIDs(), nil },
			func(unit string) driver.Scope { return driver.Scope{Mailbox: unit} },
			func(ctx context.Context, unit driver.Scope, _ driver.Credentials, cursor string) (driver.ListPage, error) {
				return d.listMailbox(ctx, acct, boxes, unit.Mailbox, token, cursor)
			},
		)
	}
	return d.listMailbox(ctx, acct, boxes, scope.Mailbox, token, since)
}

func (d *Driver) listMailbox(ctx context.Context, acct account, boxes mailboxSet, spec, token, cursor string) (driver.ListPage, error) {
	box, err := boxes.resolve(spec)
	if err != nil {
		return driver.ListPage{}, err
	}
	position := 0
	if cursor != "" {
		n, err := strconv.Atoi(cursor)
		if err != nil || n < 0 {
			return driver.ListPage{}, driver.Permanent("fastmail list cursor %q is not a position", cursor)
		}
		position = n
	}
	if position >= d.maxEmails {
		return driver.ListPage{Resources: []driver.ResourceRef{}}, nil
	}
	limit := min(d.pageSize, d.maxEmails-position)

	responses, err := d.call(ctx, acct.session, token, []any{
		[]any{"Email/query", map[string]any{
			"accountId":      acct.id,
			"filter":         map[string]any{"inMailbox": box.ID},
			"sort":           []any{map[string]any{"property": "receivedAt", "isAscending": false}},
			"position":       position,
			"limit":          limit,
			"calculateTotal": false,
		}, "q"},
		[]any{"Email/get", map[string]any{
			"accountId":  acct.id,
			"#ids":       map[string]any{"resultOf": "q", "name": "Email/query", "path": "/ids"},
			"properties": []string{"id", "blobId", "threadId", "subject", "receivedAt", "mailboxIds"},
		}, "g"},
	})
	if err != nil {
		return driver.ListPage{}, err
	}
	var query struct {
		IDs []string `json:"ids"`
	}
	if err := responses.decode("q", "Email/query", &query); err != nil {
		return driver.ListPage{}, err
	}
	var got emailGetResponse
	if err := responses.decode("g", "Email/get", &got); err != nil {
		return driver.ListPage{}, err
	}
	byID := make(map[string]email, len(got.List))
	for _, e := range got.List {
		byID[e.ID] = e
	}
	resources := make([]driver.ResourceRef, 0, len(query.IDs))
	for _, id := range query.IDs {
		e, ok := byID[id]
		if !ok {
			// Destroyed between the query and the get: not a resource.
			continue
		}
		resources = append(resources, d.ref(acct.id, e, boxes, box))
	}
	page := driver.ListPage{Resources: resources}
	// A short page is the end of the mailbox; a full one may not be.
	if next := position + len(query.IDs); len(query.IDs) == limit && next < d.maxEmails {
		page.Cursor = strconv.Itoa(next)
	}
	return page, nil
}

// Fetch implements driver.Driver: one email rendered to Markdown, read with
// the service credential and refused if it is outside the corpus's scope.
func (d *Driver) Fetch(ctx context.Context, scope driver.Scope, creds driver.Credentials, id string) (driver.Document, error) {
	if err := d.ValidateScope(scope); err != nil {
		return driver.Document{}, err
	}
	token, err := requireService(creds)
	if err != nil {
		return driver.Document{}, err
	}
	accountID, emailID, err := splitID(id)
	if err != nil {
		return driver.Document{}, err
	}
	acct, err := d.mailAccount(ctx, token)
	if err != nil {
		return driver.Document{}, err
	}
	if acct.id != accountID {
		return driver.Document{}, driver.Denied("fastmail email %s is not in this connection's account", id)
	}
	boxes, err := d.mailboxes(ctx, acct, token)
	if err != nil {
		return driver.Document{}, err
	}
	e, err := d.getEmail(ctx, acct, token, emailID, true)
	if err != nil {
		return driver.Document{}, err
	}
	if err := d.assertInScope(e, scope, boxes, id); err != nil {
		return driver.Document{}, err
	}
	return d.document(acct.id, e, boxes), nil
}

// Probe implements driver.Driver: as the calling user, does their session
// reach this email's account, does the email exist there, and is it still in
// the corpus's scope.
func (d *Driver) Probe(ctx context.Context, scope driver.Scope, creds driver.Credentials, id string) (driver.ProbeResult, error) {
	if err := d.ValidateScope(scope); err != nil {
		return driver.ProbeResult{}, err
	}
	if id == "" {
		return driver.ProbeResult{}, errors.New("fastmail probes are per email and need a resource id")
	}
	token, err := requireDelegated(creds)
	if err != nil {
		return driver.ProbeResult{}, err
	}
	acct, emailID, err := d.delegatedAccount(ctx, token, id)
	if err != nil {
		return driver.ProbeResult{}, err
	}
	boxes, err := d.mailboxes(ctx, acct, token)
	if err != nil {
		return driver.ProbeResult{}, err
	}
	e, err := d.getEmail(ctx, acct, token, emailID, false)
	if err != nil {
		return driver.ProbeResult{}, err
	}
	if err := d.assertInScope(e, scope, boxes, id); err != nil {
		return driver.ProbeResult{}, err
	}
	ref := d.ref(acct.id, e, boxes, mailbox{})
	return driver.ProbeResult{Allowed: true, Title: ref.Title, URL: ref.URL, Version: ref.Version}, nil
}

// ReadAsUser implements driver.UserReader: one email as the calling user,
// bounded by THEIR access (an account their session lists) rather than by the
// corpus's mailbox, so a cited email can be read after it was filed elsewhere.
func (d *Driver) ReadAsUser(ctx context.Context, creds driver.Credentials, id string) (driver.Document, error) {
	token, err := requireDelegated(creds)
	if err != nil {
		return driver.Document{}, err
	}
	acct, emailID, err := d.delegatedAccount(ctx, token, id)
	if err != nil {
		return driver.Document{}, err
	}
	boxes, err := d.mailboxes(ctx, acct, token)
	if err != nil {
		return driver.Document{}, err
	}
	e, err := d.getEmail(ctx, acct, token, emailID, true)
	if err != nil {
		return driver.Document{}, err
	}
	return d.document(acct.id, e, boxes), nil
}

// SearchAsUser implements driver.UserSearcher: Fastmail's own full-text
// search, as the caller, bounded to the corpus's account and mailbox scope.
func (d *Driver) SearchAsUser(ctx context.Context, creds driver.Credentials, scope driver.Scope, query string, limit int) ([]driver.SearchHit, error) {
	text := strings.TrimSpace(query)
	if text == "" {
		return []driver.SearchHit{}, nil
	}
	return d.search(ctx, creds, scope, map[string]any{"text": text}, false, limit)
}

// QueryAsUser implements driver.UserQuerier. Every SourceQuery filter maps to
// a JMAP Email/query condition (text, subject, from, after, before), so the
// only one ever refused is a type other than "message".
//
// JMAP has no relevance ordering, so "relevance" is answered newest first:
// the matches are the same, only their order differs, which is not the
// "silently ignored a filter" failure UserQuerier forbids.
func (d *Driver) QueryAsUser(ctx context.Context, creds driver.Credentials, scope driver.Scope, query driver.SourceQuery) (driver.QueryResult, error) {
	q, err := driver.ResolveQuery(query)
	if err != nil {
		return driver.QueryResult{}, err
	}
	if q.Type != "" && q.Type != "message" && q.Type != "email" {
		return driver.QueryResult{Hits: []driver.SearchHit{}, Unsupported: []string{"type"}}, nil
	}
	filter := map[string]any{}
	if q.Text != "" {
		filter["text"] = q.Text
	}
	if q.Title != "" {
		filter["subject"] = q.Title
	}
	if q.Author != "" {
		filter["from"] = q.Author
	}
	// Dates were checked by ResolveQuery; JMAP wants UTCDate.
	if q.After != "" {
		filter["after"] = q.After + "T00:00:00Z"
	}
	if q.Before != "" {
		filter["before"] = q.Before + "T00:00:00Z"
	}
	hits, err := d.search(ctx, creds, scope, filter, q.Sort == driver.SortOldest, q.Limit)
	if err != nil {
		return driver.QueryResult{}, err
	}
	return driver.QueryResult{Hits: hits}, nil
}

func (d *Driver) search(ctx context.Context, creds driver.Credentials, scope driver.Scope, condition map[string]any, ascending bool, limit int) ([]driver.SearchHit, error) {
	if err := d.ValidateScope(scope); err != nil {
		return nil, err
	}
	token, err := requireDelegated(creds)
	if err != nil {
		return nil, err
	}
	accountID, err := d.corpusAccount(ctx)
	if err != nil {
		return nil, err
	}
	sess, err := d.session(ctx, token)
	if err != nil {
		return nil, err
	}
	acct, ok := sess.reach(accountID)
	if !ok {
		return nil, driver.Denied("this fastmail link does not reach the mailbox this knowledge base indexes")
	}
	boxes, err := d.mailboxes(ctx, acct, token)
	if err != nil {
		return nil, err
	}
	filter, err := scopeFilter(scope, boxes, condition)
	if err != nil {
		return nil, err
	}
	limit = max(1, min(limit, driver.QueryMaxLimit))

	responses, err := d.call(ctx, acct.session, token, []any{
		[]any{"Email/query", map[string]any{
			"accountId":      acct.id,
			"filter":         filter,
			"sort":           []any{map[string]any{"property": "receivedAt", "isAscending": ascending}},
			"limit":          limit,
			"calculateTotal": false,
		}, "q"},
		[]any{"Email/get", map[string]any{
			"accountId":  acct.id,
			"#ids":       map[string]any{"resultOf": "q", "name": "Email/query", "path": "/ids"},
			"properties": []string{"id", "blobId", "threadId", "subject", "receivedAt", "mailboxIds", "from", "preview"},
		}, "g"},
	})
	if err != nil {
		return nil, err
	}
	var query struct {
		IDs []string `json:"ids"`
	}
	if err := responses.decode("q", "Email/query", &query); err != nil {
		return nil, err
	}
	var got emailGetResponse
	if err := responses.decode("g", "Email/get", &got); err != nil {
		return nil, err
	}
	byID := make(map[string]email, len(got.List))
	for _, e := range got.List {
		byID[e.ID] = e
	}
	hits := make([]driver.SearchHit, 0, len(query.IDs))
	for _, id := range query.IDs {
		e, ok := byID[id]
		if !ok {
			continue
		}
		excerpt := strings.TrimSpace(e.Preview)
		if from := formatAddresses(e.From); from != "" {
			excerpt = strings.TrimSpace("From " + from + ": " + excerpt)
		}
		hits = append(hits, driver.SearchHit{ResourceRef: d.ref(acct.id, e, boxes, mailbox{}), Excerpt: excerpt})
	}
	return hits, nil
}

// scopeFilter ANDs the caller's condition with the corpus's mailbox bound.
func scopeFilter(scope driver.Scope, boxes mailboxSet, condition map[string]any) (map[string]any, error) {
	if scope.Mailbox != "" {
		box, err := boxes.resolve(scope.Mailbox)
		if err != nil {
			return nil, err
		}
		out := map[string]any{"inMailbox": box.ID}
		for k, v := range condition {
			out[k] = v
		}
		return out, nil
	}
	// A wildcard: the capped mailboxes when the Connection caps it, otherwise
	// everything but Junk and Trash.
	if scope.AllowedUnits != nil {
		ors := []any{}
		for _, unit := range scope.AllowedUnits {
			if box, err := boxes.resolve(unit); err == nil {
				ors = append(ors, map[string]any{"inMailbox": box.ID})
			}
		}
		if len(ors) == 0 {
			return nil, driver.Denied("none of this connection's allowed mailboxes exist in the linked account")
		}
		return map[string]any{"operator": "AND", "conditions": []any{
			map[string]any{"operator": "OR", "conditions": ors},
			condition,
		}}, nil
	}
	out := map[string]any{}
	for k, v := range condition {
		out[k] = v
	}
	if excluded := boxes.excludedIDs(); len(excluded) > 0 {
		out["inMailboxOtherThan"] = excluded
	}
	return out, nil
}

// assertInScope refuses an email outside the corpus's mailbox scope.
func (d *Driver) assertInScope(e email, scope driver.Scope, boxes mailboxSet, id string) error {
	if scope.Mailbox != "" {
		box, err := boxes.resolve(scope.Mailbox)
		if err != nil {
			return err
		}
		if e.MailboxIDs[box.ID] {
			return nil
		}
		return driver.Denied("fastmail email %s is outside this corpus's mailbox", id)
	}
	if scope.AllowedUnits != nil {
		for _, unit := range scope.AllowedUnits {
			if box, err := boxes.resolve(unit); err == nil && e.MailboxIDs[box.ID] {
				return nil
			}
		}
		return driver.Denied("fastmail email %s is outside this connection's allowed mailboxes", id)
	}
	for boxID := range e.MailboxIDs {
		if !boxes.excluded(boxID) {
			return nil
		}
	}
	return driver.Denied("fastmail email %s is only in junk or trash", id)
}

// --- accounts and sessions ---

// session is the JMAP session object (RFC 8620 §2), as much as is used.
type session struct {
	APIURL          string             `json:"apiUrl"`
	Username        string             `json:"username"`
	Accounts        map[string]acctRaw `json:"accounts"`
	PrimaryAccounts map[string]string  `json:"primaryAccounts"`
}

type acctRaw struct {
	Name                string                     `json:"name"`
	AccountCapabilities map[string]json.RawMessage `json:"accountCapabilities"`
}

type account struct {
	id      string
	session *session
}

// reach returns the account if this session lists it with mail capability.
func (s *session) reach(accountID string) (account, bool) {
	a, ok := s.Accounts[accountID]
	if !ok {
		return account{}, false
	}
	if _, mail := a.AccountCapabilities[capMail]; !mail {
		return account{}, false
	}
	return account{id: accountID, session: s}, true
}

// mailAccount is the token's primary mail account.
func (d *Driver) mailAccount(ctx context.Context, token string) (account, error) {
	sess, err := d.session(ctx, token)
	if err != nil {
		return account{}, err
	}
	id := sess.PrimaryAccounts[capMail]
	if id == "" {
		return account{}, driver.Denied("this fastmail token has no mail account (is the jmap:mail scope missing?)")
	}
	acct, ok := sess.reach(id)
	if !ok {
		return account{}, driver.Denied("this fastmail token's primary account has no mail capability")
	}
	return acct, nil
}

// delegatedAccount resolves a resource id to an account the CALLER's session
// reaches. An account they cannot reach is a denial, never a fallback.
func (d *Driver) delegatedAccount(ctx context.Context, token, id string) (account, string, error) {
	accountID, emailID, err := splitID(id)
	if err != nil {
		return account{}, "", err
	}
	sess, err := d.session(ctx, token)
	if err != nil {
		return account{}, "", err
	}
	acct, ok := sess.reach(accountID)
	if !ok {
		return account{}, "", driver.Denied("this fastmail link does not reach the account email %s is in", id)
	}
	return acct, emailID, nil
}

// corpusAccount is the account the corpus indexes: the service token's
// primary mail account. A delegated search is pinned to it so that "search
// this knowledge base" cannot become "search whatever mailbox the caller
// has", the same scope bound every UserSearcher keeps. Only the session
// object is read with the service token, never content.
func (d *Driver) corpusAccount(ctx context.Context) (string, error) {
	if d.serviceToken == "" {
		return "", errors.New("the fastmail connection has no service token, so its account is unknown")
	}
	acct, err := d.mailAccount(ctx, d.serviceToken)
	if err != nil {
		return "", err
	}
	return acct.id, nil
}

// session fetches (or reuses) the JMAP session for a token. Cached briefly,
// keyed by a hash of the token, because a retrieval probes many resources
// with one caller's token and each would otherwise cost a session round trip.
func (d *Driver) session(ctx context.Context, token string) (*session, error) {
	sum := sha256.Sum256([]byte(token))
	key := hex.EncodeToString(sum[:])
	now := d.now()
	d.mu.Lock()
	if c, ok := d.sessions[key]; ok && now.Before(c.expires) {
		d.mu.Unlock()
		return c.s, nil
	}
	d.mu.Unlock()

	sessionURL := d.apiOrigin.String() + sessionPath
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, sessionURL, nil)
	if err != nil {
		return nil, fmt.Errorf("fastmail session request could not be built: %w", err)
	}
	req.Header.Set("Authorization", "Bearer "+token)
	req.Header.Set("Accept", "application/json")
	raw, err := d.do(req, token)
	if err != nil {
		return nil, err
	}
	var s session
	if err := json.Unmarshal(raw, &s); err != nil {
		return nil, driver.Transient("fastmail returned an unreadable session: %v", err)
	}
	if err := d.checkAPIURL(s.APIURL); err != nil {
		return nil, err
	}

	d.mu.Lock()
	defer d.mu.Unlock()
	if len(d.sessions) >= maxSessions {
		for k, c := range d.sessions {
			if !now.Before(c.expires) {
				delete(d.sessions, k)
			}
		}
		if len(d.sessions) >= maxSessions {
			d.sessions = map[string]cachedSession{}
		}
	}
	d.sessions[key] = cachedSession{s: &s, expires: now.Add(sessionTTL)}
	return &s, nil
}

// checkAPIURL holds the session's apiUrl to the API origin. The session
// response chooses where every later request (bearing the caller's token)
// goes, so a response that pointed elsewhere would be a token leak.
func (d *Driver) checkAPIURL(raw string) error {
	u, err := url.Parse(raw)
	if err != nil || u.Scheme != d.apiOrigin.Scheme || u.Host != d.apiOrigin.Host {
		return driver.Permanent("fastmail session named an apiUrl outside %s", d.apiOrigin.Host)
	}
	return nil
}

// --- mailboxes ---

type mailbox struct {
	ID       string `json:"id"`
	Name     string `json:"name"`
	ParentID string `json:"parentId"`
	Role     string `json:"role"`
	path     string
}

type mailboxSet struct {
	list []mailbox
}

func (d *Driver) mailboxes(ctx context.Context, acct account, token string) (mailboxSet, error) {
	responses, err := d.call(ctx, acct.session, token, []any{
		[]any{"Mailbox/get", map[string]any{
			"accountId":  acct.id,
			"ids":        nil,
			"properties": []string{"id", "name", "parentId", "role"},
		}, "m"},
	})
	if err != nil {
		return mailboxSet{}, err
	}
	var got struct {
		List []mailbox `json:"list"`
	}
	if err := responses.decode("m", "Mailbox/get", &got); err != nil {
		return mailboxSet{}, err
	}
	byID := make(map[string]*mailbox, len(got.List))
	for i := range got.List {
		byID[got.List[i].ID] = &got.List[i]
	}
	for i := range got.List {
		got.List[i].path = mailboxPath(&got.List[i], byID)
	}
	sort.SliceStable(got.List, func(i, j int) bool { return got.List[i].path < got.List[j].path })
	return mailboxSet{list: got.List}, nil
}

// mailboxPath is "Parent/Child", bounded so a parent cycle cannot loop.
func mailboxPath(m *mailbox, byID map[string]*mailbox) string {
	parts := []string{m.Name}
	cur := m
	for depth := 0; cur.ParentID != "" && depth < 32; depth++ {
		parent, ok := byID[cur.ParentID]
		if !ok {
			break
		}
		parts = append([]string{parent.Name}, parts...)
		cur = parent
	}
	return strings.Join(parts, "/")
}

// resolve finds a mailbox by role (case-insensitive), then by JMAP id, then
// by exact name path. Role first because it is stable across renames and
// across accounts: "inbox" means the same thing in every one.
func (s mailboxSet) resolve(spec string) (mailbox, error) {
	for _, m := range s.list {
		if m.Role != "" && strings.EqualFold(m.Role, spec) {
			return m, nil
		}
	}
	for _, m := range s.list {
		if m.ID == spec {
			return m, nil
		}
	}
	for _, m := range s.list {
		if m.path == spec {
			return m, nil
		}
	}
	return mailbox{}, driver.Permanent("no fastmail mailbox matches %q (by role, id or name path)", spec)
}

func (s mailboxSet) byID(id string) (mailbox, bool) {
	for _, m := range s.list {
		if m.ID == id {
			return m, true
		}
	}
	return mailbox{}, false
}

// excludedRoles are never part of a wildcard.
var excludedRoles = map[string]bool{"junk": true, "trash": true}

func (s mailboxSet) excluded(id string) bool {
	m, ok := s.byID(id)
	return ok && excludedRoles[strings.ToLower(m.Role)]
}

func (s mailboxSet) excludedIDs() []string {
	out := []string{}
	for _, m := range s.list {
		if excludedRoles[strings.ToLower(m.Role)] {
			out = append(out, m.ID)
		}
	}
	return out
}

// wildcardIDs is every mailbox an uncapped wildcard covers.
func (s mailboxSet) wildcardIDs() []string {
	out := []string{}
	for _, m := range s.list {
		if !excludedRoles[strings.ToLower(m.Role)] {
			out = append(out, m.ID)
		}
	}
	return out
}

// --- emails ---

type address struct {
	Name  string `json:"name"`
	Email string `json:"email"`
}

type bodyPart struct {
	PartID string `json:"partId"`
	Type   string `json:"type"`
	Name   string `json:"name"`
	Size   int64  `json:"size"`
}

type bodyValue struct {
	Value       string `json:"value"`
	IsTruncated bool   `json:"isTruncated"`
}

type email struct {
	ID          string               `json:"id"`
	BlobID      string               `json:"blobId"`
	ThreadID    string               `json:"threadId"`
	MailboxIDs  map[string]bool      `json:"mailboxIds"`
	Subject     string               `json:"subject"`
	ReceivedAt  string               `json:"receivedAt"`
	SentAt      string               `json:"sentAt"`
	From        []address            `json:"from"`
	To          []address            `json:"to"`
	Cc          []address            `json:"cc"`
	Preview     string               `json:"preview"`
	TextBody    []bodyPart           `json:"textBody"`
	HTMLBody    []bodyPart           `json:"htmlBody"`
	Attachments []bodyPart           `json:"attachments"`
	BodyValues  map[string]bodyValue `json:"bodyValues"`
}

type emailGetResponse struct {
	List     []email  `json:"list"`
	NotFound []string `json:"notFound"`
}

func (d *Driver) getEmail(ctx context.Context, acct account, token, emailID string, withBody bool) (email, error) {
	props := []string{"id", "blobId", "threadId", "mailboxIds", "subject", "receivedAt"}
	args := map[string]any{"accountId": acct.id, "ids": []string{emailID}}
	if withBody {
		props = append(props, "sentAt", "from", "to", "cc", "preview", "textBody", "htmlBody", "attachments", "bodyValues")
		args["fetchTextBodyValues"] = true
		args["fetchHTMLBodyValues"] = true
		args["maxBodyValueBytes"] = maxBodyValueBytes
	}
	args["properties"] = props
	responses, err := d.call(ctx, acct.session, token, []any{[]any{"Email/get", args, "e"}})
	if err != nil {
		return email{}, err
	}
	var got emailGetResponse
	if err := responses.decode("e", "Email/get", &got); err != nil {
		return email{}, err
	}
	for _, e := range got.List {
		if e.ID == emailID {
			return e, nil
		}
	}
	// Destroyed, or never in this account. Either way it must not be cited.
	return email{}, driver.Denied("fastmail email %s/%s does not exist or is not readable", acct.id, emailID)
}

func (d *Driver) ref(accountID string, e email, boxes mailboxSet, preferred mailbox) driver.ResourceRef {
	title := strings.TrimSpace(e.Subject)
	if title == "" {
		title = "(no subject)"
	}
	return driver.ResourceRef{
		ID:        ResourceID(accountID, e.ID),
		Title:     title,
		URL:       d.webURL(e, boxes, preferred),
		Version:   e.BlobID,
		UpdatedAt: e.ReceivedAt,
		// JMAP has no per-message permission to mirror: who may read an email
		// is who may read its account, which the per-resource probe asks the
		// source directly. Permissive says the mirror has nothing to exclude
		// on, rather than claiming an empty grant list.
		ACL: &driver.ACL{Principals: []string{}, Permissive: true},
	}
}

// webURL links to the message in Fastmail's web app:
// <web>/mail/<mailbox>/<threadId>.<emailId>. Fastmail does not document its
// web URLs; this is the shape its app uses for an open message, and the
// mailbox segment is the corpus's mailbox when known, else the first
// non-excluded mailbox the email is in.
func (d *Driver) webURL(e email, boxes mailboxSet, preferred mailbox) string {
	name := preferred.path
	if name == "" || !e.MailboxIDs[preferred.ID] {
		name = ""
		ids := make([]string, 0, len(e.MailboxIDs))
		for id := range e.MailboxIDs {
			ids = append(ids, id)
		}
		sort.Strings(ids)
		for _, id := range ids {
			if m, ok := boxes.byID(id); ok && !excludedRoles[strings.ToLower(m.Role)] {
				name = m.path
				break
			}
		}
		if name == "" {
			name = "Inbox"
		}
	}
	segments := strings.Split(name, "/")
	for i, s := range segments {
		segments[i] = url.PathEscape(s)
	}
	target := d.webOrigin + "/mail/" + strings.Join(segments, "/") + "/"
	if e.ThreadID != "" {
		return target + url.PathEscape(e.ThreadID) + "." + url.PathEscape(e.ID)
	}
	return target + url.PathEscape(e.ID)
}

func (d *Driver) document(accountID string, e email, boxes mailboxSet) driver.Document {
	body, extraction := renderBody(e)
	return driver.Document{
		ResourceRef: d.ref(accountID, e, boxes, mailbox{}),
		Markdown:    RenderEmail(e, body),
		Extraction:  extraction,
	}
}

// renderBody is the email's readable text: its text/plain parts verbatim,
// with any HTML-only part converted. JMAP's textBody already prefers the
// plain alternative and falls back to HTML where there is none.
func renderBody(e email) (string, string) {
	parts := e.TextBody
	if len(parts) == 0 {
		parts = e.HTMLBody
	}
	var out []string
	extraction := ""
	for _, p := range parts {
		v, ok := e.BodyValues[p.PartID]
		if !ok {
			continue
		}
		text := v.Value
		if strings.EqualFold(p.Type, "text/html") {
			text = extract.StorageToMarkdown(text)
			extraction = extract.HTMLVersion
		}
		text = strings.TrimSpace(strings.ToValidUTF8(text, "�"))
		if v.IsTruncated {
			text += "\n\n[…truncated]"
		}
		if text != "" {
			out = append(out, text)
		}
	}
	return strings.Join(out, "\n\n"), extraction
}

// RenderEmail renders one email to Markdown: subject as the heading, the
// envelope as facts, then the body and the attachment names.
func RenderEmail(e email, body string) string {
	subject := strings.TrimSpace(e.Subject)
	if subject == "" {
		subject = "(no subject)"
	}
	lines := []string{"# " + subject, ""}
	facts := []string{}
	if v := formatAddresses(e.From); v != "" {
		facts = append(facts, "- **From:** "+v)
	}
	if v := formatAddresses(e.To); v != "" {
		facts = append(facts, "- **To:** "+v)
	}
	if v := formatAddresses(e.Cc); v != "" {
		facts = append(facts, "- **Cc:** "+v)
	}
	date := e.SentAt
	if date == "" {
		date = e.ReceivedAt
	}
	if date != "" {
		facts = append(facts, "- **Date:** "+date)
	}
	if len(facts) > 0 {
		lines = append(append(lines, facts...), "")
	}
	if body = strings.TrimSpace(body); body != "" {
		lines = append(lines, body, "")
	}
	var names []string
	for _, a := range e.Attachments {
		if n := strings.TrimSpace(a.Name); n != "" {
			names = append(names, n)
		}
	}
	if len(names) > 0 {
		lines = append(lines, "**Attachments:** "+strings.Join(names, ", "), "")
	}
	text := strings.TrimRight(strings.Join(lines, "\n"), " \t\n\r")
	if runes := []rune(text); len(runes) > maxMarkdownRunes {
		text = string(runes[:maxMarkdownRunes]) + "\n\n[…truncated]"
	}
	return text + "\n"
}

func formatAddresses(list []address) string {
	parts := make([]string, 0, len(list))
	for _, a := range list {
		name, addr := strings.TrimSpace(a.Name), strings.TrimSpace(a.Email)
		switch {
		case name != "" && addr != "":
			parts = append(parts, name+" <"+addr+">")
		case addr != "":
			parts = append(parts, addr)
		case name != "":
			parts = append(parts, name)
		}
	}
	return strings.Join(parts, ", ")
}

// --- JMAP transport ---

// methodResponses is a JMAP response's methodResponses, indexed by call id.
type methodResponses map[string]struct {
	name string
	args json.RawMessage
}

// decode reads one call's arguments, classifying a JMAP method error.
func (r methodResponses) decode(callID, method string, into any) error {
	resp, ok := r[callID]
	if !ok {
		return driver.Transient("fastmail response is missing %s", method)
	}
	if resp.name == "error" {
		var e struct {
			Type        string `json:"type"`
			Description string `json:"description"`
		}
		_ = json.Unmarshal(resp.args, &e)
		return classifyMethodError(method, e.Type, e.Description)
	}
	if resp.name != method {
		return driver.Transient("fastmail answered %s with %s", method, resp.name)
	}
	if err := json.Unmarshal(resp.args, into); err != nil {
		return driver.Transient("fastmail returned an unreadable %s: %v", method, err)
	}
	return nil
}

// classifyMethodError maps a JMAP method-level error (RFC 8620 §3.6.2).
func classifyMethodError(method, typ, description string) error {
	detail := typ
	if description != "" {
		detail += ": " + clip(description)
	}
	switch typ {
	case "accountNotFound", "accountNotSupportedByMethod", "accountReadOnly", "forbidden":
		return driver.Denied("fastmail refused %s (%s)", method, detail)
	case "serverUnavailable", "serverFail", "requestTooLarge", "tooManyChanges":
		return driver.Transient("fastmail could not answer %s (%s)", method, detail)
	}
	return driver.Permanent("fastmail rejected %s (%s)", method, detail)
}

// call POSTs one JMAP request to the session's apiUrl.
func (d *Driver) call(ctx context.Context, sess *session, token string, methodCalls []any) (methodResponses, error) {
	if err := d.checkAPIURL(sess.APIURL); err != nil {
		return nil, err
	}
	body, err := json.Marshal(map[string]any{
		"using":       []string{capCore, capMail},
		"methodCalls": methodCalls,
	})
	if err != nil {
		return nil, fmt.Errorf("fastmail request could not be encoded: %w", err)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, sess.APIURL, bytes.NewReader(body))
	if err != nil {
		return nil, fmt.Errorf("fastmail request could not be built: %w", err)
	}
	req.Header.Set("Authorization", "Bearer "+token)
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json")
	raw, err := d.do(req, token)
	if err != nil {
		return nil, err
	}
	var envelope struct {
		MethodResponses []json.RawMessage `json:"methodResponses"`
	}
	if err := json.Unmarshal(raw, &envelope); err != nil {
		return nil, driver.Transient("fastmail returned an unreadable response: %v", err)
	}
	out := methodResponses{}
	for _, entry := range envelope.MethodResponses {
		var triple []json.RawMessage
		if err := json.Unmarshal(entry, &triple); err != nil || len(triple) != 3 {
			return nil, driver.Transient("fastmail returned a malformed method response")
		}
		var name, callID string
		if json.Unmarshal(triple[0], &name) != nil || json.Unmarshal(triple[2], &callID) != nil {
			return nil, driver.Transient("fastmail returned a malformed method response")
		}
		out[callID] = struct {
			name string
			args json.RawMessage
		}{name, triple[1]}
	}
	return out, nil
}

// do sends a request and classifies its HTTP outcome: 401/403 denied, 429
// and 5xx transient, any other non-2xx permanent.
func (d *Driver) do(req *http.Request, token string) ([]byte, error) {
	res, err := d.http.Do(req)
	if err != nil {
		return nil, driver.Transient("fastmail request failed: %v", netCause(err))
	}
	defer res.Body.Close()
	if res.StatusCode >= 200 && res.StatusCode < 300 {
		raw, err := io.ReadAll(io.LimitReader(res.Body, maxResponseBytes+1))
		if err != nil {
			return nil, driver.Transient("fastmail response could not be read: %v", netCause(err))
		}
		if len(raw) > maxResponseBytes {
			return nil, driver.Permanent("fastmail response exceeds %dMB", maxResponseBytes>>20)
		}
		return raw, nil
	}
	detail := failureDetail(res.Body, token)
	switch {
	case res.StatusCode == http.StatusUnauthorized || res.StatusCode == http.StatusForbidden:
		return nil, driver.Denied("fastmail returned %d%s", res.StatusCode, detail)
	case res.StatusCode == http.StatusTooManyRequests || res.StatusCode >= 500:
		return nil, driver.Transient("fastmail returned %d%s", res.StatusCode, detail)
	}
	return nil, driver.Permanent("fastmail returned %d%s", res.StatusCode, detail)
}

func failureDetail(body io.Reader, token string) string {
	raw, _ := io.ReadAll(io.LimitReader(body, maxErrorBodyBytes))
	text := strings.TrimSpace(strings.ToValidUTF8(string(raw), "�"))
	if token != "" {
		text = strings.ReplaceAll(text, token, "[redacted]")
	}
	if text = clip(text); text == "" {
		return ""
	}
	return ": " + text
}

func clip(s string) string {
	if runes := []rune(s); len(runes) > errorDetailRunes {
		return string(runes[:errorDetailRunes])
	}
	return s
}

// netCause drops the request URL a *url.Error carries, keeping the failure.
func netCause(err error) error {
	var urlErr *url.Error
	if errors.As(err, &urlErr) {
		return urlErr.Err
	}
	return err
}

func requireService(creds driver.Credentials) (string, error) {
	if creds.Service == "" {
		// A wiring bug, not a source answer: ingestion always runs with it.
		return "", errors.New("no fastmail service token supplied for a service-credentialled call")
	}
	return creds.Service, nil
}

func requireDelegated(creds driver.Credentials) (string, error) {
	if creds.Delegated == "" {
		// Never fall back to the service token: it would answer "can the
		// mailbox owner read this", not "can the caller".
		return "", driver.Denied("a fastmail read as the user requires their delegated token")
	}
	return creds.Delegated, nil
}
