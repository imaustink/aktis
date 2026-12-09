// Package slack is the Slack driver (docs/adr/0038).
//
// Scope is ONE channel. The difference from Confluence that shapes this whole
// package: Slack authorizes at the CHANNEL, not the message. Membership is the
// access unit and there is no per-message permission to check, so one probe
// settles every candidate from this connection — cheaper than the per-resource
// case rather than harder (ADR 0040).
//
// A "resource" here is a THREAD, not a message. A single message is rarely a
// useful retrieval unit — the answer to a question usually lives in the replies
// — and indexing per message would also multiply the corpus by the chattiness
// of the channel.
//
// Inputs from driver.ConnectionConfig: SiteBaseURL (the workspace URL
// citations are built from; optional), AutoJoin, ServiceToken (also the
// directory token for user-name lookups), and Getenv("SLACK_API_ORIGIN").
//
// Ported from 9eebd6a3:orchestrator/apps/connection-broker/src/drivers/slack.ts.
package slack

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/aktisai/orchestrator/engines/temporal/internal/broker/driver"
)

const (
	// DefaultAPIOrigin is Slack's Web API.
	DefaultAPIOrigin = "https://slack.com/api"
	// DefaultPageSize is messages per page; Slack caps this around 200 and
	// recommends far less.
	DefaultPageSize = 100
	// MaxResponseBytes bounds one Web API response. Slack's answers are small
	// JSON documents; anything past this is refused rather than buffered.
	MaxResponseBytes = 8 << 20
	// maxEnumeratePages bounds the users.conversations walk, so a provider that
	// always returns a next_cursor cannot spin a wildcard listing forever.
	maxEnumeratePages = 1000
)

// Options configures a Driver. The zero value talks to Slack itself.
type Options struct {
	// HTTP performs requests; nil means a client with a two-minute timeout.
	HTTP *http.Client
	// PageSize is messages per page; zero means DefaultPageSize.
	PageSize int
	// APIOrigin overrides DefaultAPIOrigin (the e2e suite's fake).
	APIOrigin string
	// WorkspaceURL is the workspace domain, for citation permalinks when Slack
	// does not supply one.
	WorkspaceURL string
	// AutoJoin joins the scoped channel when a read is refused for want of
	// membership.
	//
	// Off unless a Connection asks for it. Joining is a WRITE — it changes
	// workspace state and posts a visible "joined the channel" event — so it is
	// an operator's decision rather than a default, and it needs the extra
	// `channels:join` scope on the bot token.
	AutoJoin bool
	// DirectoryToken resolves user ids to names, and NOTHING else.
	//
	// The connection's bot token. A live read runs as the caller, but a
	// caller's Slack link carries only a search scope, so `users.info` refuses
	// it and every hit came back as `@U4YSZEZFG`. Names are workspace
	// directory data — every member can see them — and only ids that appear in
	// content the caller is already reading are ever looked up, so this
	// reveals nothing the message did not. It is never used to read a
	// channel, a message or a search.
	DirectoryToken string
	// Now is the clock for the webhook replay window; nil means time.Now.
	Now func() time.Time
}

// Driver is the Slack driver. Safe for concurrent use.
type Driver struct {
	http           *http.Client
	pageSize       int
	apiOrigin      string
	workspaceURL   string
	autoJoin       bool
	directoryToken string
	now            func() time.Time

	mu sync.Mutex
	// userNames is Slack user id -> display name, "" for "asked, and Slack
	// would not say".
	//
	// A driver instance is built per corpus binding and lives for the sync, so
	// a channel's authors are resolved once rather than once per thread.
	// Caching the FAILURE matters as much as caching the hit: without it a
	// workspace whose token lacks `users:read` would issue a doomed lookup for
	// every message in the corpus.
	userNames map[string]string
	// channelNames is channel id -> name, for search's `in:` term; "" means
	// "asked, no answer".
	channelNames map[string]string
}

var (
	_ driver.Driver        = (*Driver)(nil)
	_ driver.WebhookParser = (*Driver)(nil)
	_ driver.UserReader    = (*Driver)(nil)
	_ driver.UserSearcher  = (*Driver)(nil)
	_ driver.UserQuerier   = (*Driver)(nil)
)

// Factory builds the slack driver for one Connection.
func Factory(cfg driver.ConnectionConfig) (driver.Driver, error) {
	getenv := cfg.Getenv
	if getenv == nil {
		getenv = func(string) string { return "" }
	}
	return New(Options{
		APIOrigin:      getenv("SLACK_API_ORIGIN"),
		WorkspaceURL:   cfg.SiteBaseURL,
		AutoJoin:       cfg.AutoJoin,
		DirectoryToken: cfg.ServiceToken,
	}), nil
}

// New builds a Driver.
func New(o Options) *Driver {
	d := &Driver{
		http:           o.HTTP,
		pageSize:       o.PageSize,
		apiOrigin:      strings.TrimRight(o.APIOrigin, "/"),
		workspaceURL:   strings.TrimRight(o.WorkspaceURL, "/"),
		autoJoin:       o.AutoJoin,
		directoryToken: o.DirectoryToken,
		now:            o.Now,
		userNames:      map[string]string{},
		channelNames:   map[string]string{},
	}
	if d.http == nil {
		d.http = &http.Client{Timeout: 2 * time.Minute}
	}
	if d.pageSize <= 0 {
		d.pageSize = DefaultPageSize
	}
	if d.apiOrigin == "" {
		d.apiOrigin = DefaultAPIOrigin
	}
	if d.now == nil {
		d.now = time.Now
	}
	return d
}

// Provider implements driver.Driver.
func (d *Driver) Provider() string { return "slack" }

// ValidateScope implements driver.Driver.
func (d *Driver) ValidateScope(scope driver.Scope) error {
	if scope.Space != "" || scope.FolderID != "" || scope.JobID != "" || scope.Mailbox != "" {
		return errors.New("a slack connection must set scope.channel (or scope.all) and nothing else")
	}
	// Exactly one of a named channel or the wildcard.
	if (scope.Channel != "") == scope.All {
		return errors.New("a slack corpus must set exactly one of scope.channel or scope.all")
	}
	// A channel id reaches a query parameter, so it is constrained rather than
	// trusted. Slack ids are uppercase alphanumerics.
	if scope.Channel != "" && !isChannelID(scope.Channel) {
		return fmt.Errorf("illegal slack channel id: %s", scope.Channel)
	}
	return nil
}

func isChannelID(s string) bool {
	for _, r := range s {
		if (r < 'A' || r > 'Z') && (r < '0' || r > '9') {
			return false
		}
	}
	return s != ""
}

// ProbeGranularity is per CONNECTION, not per message.
//
// Answering "resource" here would issue a probe per thread to ask a question
// Slack answers once per channel, turning a cheap authorization model into the
// most expensive one in the system.
func (d *Driver) ProbeGranularity() driver.ProbeGranularity { return driver.GranularityConnection }

// List implements driver.Driver.
func (d *Driver) List(ctx context.Context, scope driver.Scope, creds driver.Credentials, since string) (driver.ListPage, error) {
	if err := d.ValidateScope(scope); err != nil {
		return driver.ListPage{}, err
	}
	if scope.All {
		// A wildcard's ids carry their channel (`<channel>/<ts>`): a ts means
		// nothing on its own, and a wildcard corpus has no one channel to
		// read it against. Fetch, Probe and webhook routing all rely on it.
		return driver.ListWildcard(ctx, scope, creds, d.enumerateChannels,
			func(channel string) driver.Scope { return driver.Scope{Channel: channel} },
			func(ctx context.Context, unit driver.Scope, creds driver.Credentials, since string) (driver.ListPage, error) {
				page, err := d.listChannel(ctx, unit, creds, since)
				for i := range page.Resources {
					page.Resources[i].ID = unit.Channel + "/" + page.Resources[i].ID
				}
				return page, err
			})
	}
	return d.listChannel(ctx, scope, creds, since)
}

// enumerateChannels is every channel the ingestion credential is a MEMBER of
// — the units a wildcard corpus covers when the Connection sets no cap.
// `users.conversations` lists exactly the channels this token can read history
// from, so a wildcard never tries to list a channel the bot was never in.
func (d *Driver) enumerateChannels(ctx context.Context, creds driver.Credentials) ([]string, error) {
	token, err := requireToken(creds.Service)
	if err != nil {
		return nil, err
	}
	var ids []string
	cursor := ""
	for page := 0; ; page++ {
		if page >= maxEnumeratePages {
			return nil, driver.Permanent("slack users.conversations did not stop paging after %d pages", maxEnumeratePages)
		}
		params := url.Values{
			"types":            {"public_channel,private_channel"},
			"exclude_archived": {"true"},
			"limit":            {fmt.Sprint(d.pageSize)},
		}
		if cursor != "" {
			params.Set("cursor", cursor)
		}
		var body struct {
			Channels []struct {
				ID string `json:"id"`
			} `json:"channels"`
			ResponseMetadata struct {
				NextCursor string `json:"next_cursor"`
			} `json:"response_metadata"`
		}
		if err := d.call(ctx, "users.conversations", token, params, &body); err != nil {
			return nil, err
		}
		for _, channel := range body.Channels {
			if channel.ID != "" {
				ids = append(ids, channel.ID)
			}
		}
		cursor = body.ResponseMetadata.NextCursor
		if cursor == "" {
			return ids, nil
		}
	}
}

type message struct {
	TS       string  `json:"ts"`
	Text     string  `json:"text"`
	User     string  `json:"user"`
	ThreadTS *string `json:"thread_ts"`
	Subtype  *string `json:"subtype"`
	// Permalink is set by Slack on some answers; preferred over a built one.
	Permalink *string `json:"permalink"`
}

// searchMatch is a `search.messages` match. It carries its own channel, which
// is what bounds a hit.
type searchMatch struct {
	TS        string  `json:"ts"`
	Text      string  `json:"text"`
	ThreadTS  *string `json:"thread_ts"`
	Permalink *string `json:"permalink"`
	Channel   *struct {
		ID   string `json:"id"`
		Name string `json:"name"`
	} `json:"channel"`
}

func (d *Driver) listChannel(ctx context.Context, scope driver.Scope, creds driver.Credentials, since string) (driver.ListPage, error) {
	if err := d.ValidateScope(scope); err != nil {
		return driver.ListPage{}, err
	}
	token, err := requireToken(creds.Service)
	if err != nil {
		return driver.ListPage{}, err
	}

	params := url.Values{"channel": {scope.Channel}, "limit": {fmt.Sprint(d.pageSize)}}
	// The cursor is the oldest ts on the previous page (below), and
	// conversations.history pages newest first, so the next page is the
	// messages OLDER than it: `latest`, exclusive. Sending it as `oldest`
	// ("newer than") returned the same newest page forever, so a channel with
	// more than one page never finished listing (the TypeScript driver had
	// this bug).
	if since != "" {
		params.Set("latest", since)
		params.Set("inclusive", "false")
	}
	var body struct {
		Messages []message `json:"messages"`
		HasMore  bool      `json:"has_more"`
	}
	if err := d.callJoining(ctx, "conversations.history", token, scope, params, &body); err != nil {
		return driver.ListPage{}, err
	}

	// Thread parents only: a reply is fetched as part of its thread, and
	// indexing it separately would both duplicate it and strand it from the
	// context that makes it meaningful.
	//
	// System messages are dropped here too. Found by running this against a
	// real channel: "<@U0C35PG2PK5> has joined the channel" was the first
	// indexed document, because a join event is a message like any other as
	// far as conversations.history is concerned.
	var parents []message
	for _, m := range body.Messages {
		if isProse(m) && (m.ThreadTS == nil || *m.ThreadTS == "" || *m.ThreadTS == m.TS) {
			parents = append(parents, m)
		}
	}

	names := d.resolveNames(ctx, token, mentionedUserIDs(texts(parents)))
	page := driver.ListPage{Resources: make([]driver.ResourceRef, 0, len(parents))}
	for _, m := range parents {
		page.Resources = append(page.Resources, d.toRef(scope.Channel, m, names))
	}
	// Slack pages backwards through time; the oldest ts on this page is where
	// the next page resumes. An empty page ends the walk.
	if body.HasMore && len(body.Messages) > 0 {
		page.Cursor = body.Messages[len(body.Messages)-1].TS
	}
	return page, nil
}

// Fetch implements driver.Driver: the whole thread as one document.
func (d *Driver) Fetch(ctx context.Context, scope driver.Scope, creds driver.Credentials, id string) (driver.Document, error) {
	if err := d.ValidateScope(scope); err != nil {
		return driver.Document{}, err
	}
	credential := creds.Delegated
	if credential == "" {
		credential = creds.Service
	}
	token, err := requireToken(credential)
	if err != nil {
		return driver.Document{}, err
	}
	unit, ts, joinable, err := resolveUnit(scope, id)
	if err != nil {
		return driver.Document{}, err
	}
	call := d.call
	if joinable {
		call = func(ctx context.Context, method, token string, params url.Values, out any) error {
			return d.callJoining(ctx, method, token, unit, params, out)
		}
	}
	messages, err := d.replies(ctx, call, token, unit.Channel, ts)
	if err != nil {
		return driver.Document{}, err
	}
	doc, err := d.threadDocument(ctx, token, unit.Channel, id, messages)
	if err == nil && scope.All {
		doc.ID = unit.Channel + "/" + doc.ID
	}
	return doc, err
}

// resolveUnit is the single channel a read on scope is about, and the ts
// within it.
//
// A named-channel corpus reads its own channel and takes a bare ts. A
// wildcard reads the channel its `<channel>/<ts>` id names, held to the
// Connection's cap when it sets one: the cap is the security boundary, and an
// id is not trusted to step outside it. joinable says whether the read may
// join the channel first: only a channel an operator named (the corpus's own,
// or one in the cap), never one that came from an id alone.
func resolveUnit(scope driver.Scope, id string) (unit driver.Scope, ts string, joinable bool, err error) {
	if !scope.All {
		return scope, id, true, nil
	}
	channel, ts, err := splitThreadID(id)
	if err != nil {
		return driver.Scope{}, "", false, err
	}
	if !isChannelID(channel) {
		return driver.Scope{}, "", false, driver.Denied("illegal slack channel id: %s", channel)
	}
	if scope.AllowedUnits != nil {
		if !slices.Contains(scope.AllowedUnits, channel) {
			return driver.Scope{}, "", false, driver.Denied("slack channel %s is outside this connection's allowed scopes", channel)
		}
		return driver.Scope{Channel: channel}, ts, true, nil
	}
	return driver.Scope{Channel: channel}, ts, false, nil
}

// maxReplyPages bounds a thread's paging, as maxEnumeratePages bounds
// enumeration: a provider that never stops paging is refused, not followed.
const maxReplyPages = 100

// replies is a whole thread from `conversations.replies`, following its
// cursor. One page (pageSize messages) would cut a long thread short, and
// the answer is usually near its end.
func (d *Driver) replies(ctx context.Context, call func(context.Context, string, string, url.Values, any) error, token, channel, ts string) ([]message, error) {
	var all []message
	cursor := ""
	for page := 0; ; page++ {
		if page >= maxReplyPages {
			return nil, driver.Permanent("slack conversations.replies did not stop paging after %d pages", maxReplyPages)
		}
		params := url.Values{"channel": {channel}, "ts": {ts}, "limit": {fmt.Sprint(d.pageSize)}}
		if cursor != "" {
			params.Set("cursor", cursor)
		}
		var body struct {
			Messages         []message `json:"messages"`
			HasMore          bool      `json:"has_more"`
			ResponseMetadata struct {
				NextCursor string `json:"next_cursor"`
			} `json:"response_metadata"`
		}
		if err := call(ctx, "conversations.replies", token, params, &body); err != nil {
			return nil, err
		}
		all = append(all, body.Messages...)
		cursor = body.ResponseMetadata.NextCursor
		if !body.HasMore || cursor == "" {
			return all, nil
		}
	}
}

// threadDocument renders a conversations.replies answer as one document.
//
// A question and its answer belong together; splitting them is what makes
// chat corpora useless. System messages are filtered out of the BODY as well
// as out of listing, but the parent survives regardless — it is what this
// document is, and dropping it would leave a thread with no opening.
func (d *Driver) threadDocument(ctx context.Context, token, channel, id string, messages []message) (driver.Document, error) {
	if len(messages) == 0 {
		return driver.Document{}, driver.Denied("slack thread %s returned no messages", id)
	}
	parent := messages[0]
	thread := []message{parent}
	for _, m := range messages[1:] {
		if isProse(m) {
			thread = append(thread, m)
		}
	}
	names := d.resolveNames(ctx, token, referencedUserIDs(thread))
	return driver.Document{
		ResourceRef: d.toRef(channel, parent, names),
		Markdown:    renderThread(thread, names),
	}, nil
}

// SearchAsUser is live message search, as the caller, inside the corpus's
// channel.
//
// Three things were established against the live workspace rather than
// assumed (a bot token cannot do this at all):
//
//   - `search.messages` refuses a BOT token outright with
//     `not_allowed_token_type`. This is user-token-only by Slack's design,
//     which suits us: search must run as the caller anyway (ADR 0040).
//   - It needs a search scope on the USER token (`search:read`, or the
//     granular `search:read.public` / `.private`). Without one every variant
//     returns `missing_scope`, and that corpus simply has no live search.
//   - `in:` matches a channel NAME, not an id.
//
// That last one is why the results are filtered again below. Our scope stores
// the channel ID, because names are mutable and a rename must not silently
// re-point a corpus. The `in:` term is an OPTIMIZATION that keeps the result
// set small, and the id comparison afterwards is the actual security boundary.
func (d *Driver) SearchAsUser(ctx context.Context, creds driver.Credentials, scope driver.Scope, query string, limit int) ([]driver.SearchHit, error) {
	if err := d.ValidateScope(scope); err != nil {
		return nil, err
	}
	token, err := requireDelegated(creds)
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

	channel := scope.Channel
	name := d.channelName(ctx, token, channel)

	// A caller's own `in:` would widen the search past this channel, so
	// operators are stripped from the user's words (see stripOperators).
	terms := stripOperators(trimmed)
	if terms == "" {
		return []driver.SearchHit{}, nil
	}

	q := terms
	if name != "" {
		q = "in:#" + name + " " + terms
	}
	matches, err := d.search(ctx, token, url.Values{"query": {q}, "count": {fmt.Sprint(min(limit, 20))}})
	if err != nil {
		return nil, err
	}
	return d.toSearchHits(ctx, token, channel, boundToChannel(matches, channel, limit)), nil
}

// QueryAsUser is a structured query over the channel's messages, as the caller
// (see driver.UserQuerier).
//
// The same call and the same bound as SearchAsUser, with the filters written
// as Slack's own search modifiers and the order as `sort`/`sort_dir`. Replies
// are included on purpose — "what was said last" is usually a reply — and each
// hit still cites its thread parent.
//
//   - text — the caller's words, operators stripped exactly as search does.
//   - author — `from:@<handle>`. BEST EFFORT: Slack matches a username or
//     display name, and we are handed a person's name, so it is trimmed,
//     de-`@`ed and de-spaced ("Ana Lopez" → `from:@AnaLopez`).
//   - after/before — Slack's `after:` is EXCLUSIVE of its day, so an
//     inclusive after=D is sent as the day before D; `before:` goes as-is.
//   - type — only "message"; a message has no title either. Anything else is
//     refused rather than ignored.
//
// An unresolvable channel name returns NOTHING rather than a wider query: a
// filter-only query has no words to narrow by, so it would be "the newest
// messages anywhere this person can see", filtered down to whatever happened
// to be in our channel — a short, wrong answer to "what is the latest here".
func (d *Driver) QueryAsUser(ctx context.Context, creds driver.Credentials, scope driver.Scope, query driver.SourceQuery) (driver.QueryResult, error) {
	if err := d.ValidateScope(scope); err != nil {
		return driver.QueryResult{}, err
	}
	token, err := requireDelegated(creds)
	if err != nil {
		return driver.QueryResult{}, err
	}
	q, err := driver.ResolveQuery(query)
	if err != nil {
		return driver.QueryResult{}, err
	}

	var unsupported []string
	if q.Title != "" {
		unsupported = append(unsupported, "title")
	}
	if q.Type != "" && q.Type != "message" {
		unsupported = append(unsupported, "type")
	}
	if len(unsupported) > 0 {
		return driver.QueryResult{Hits: []driver.SearchHit{}, Unsupported: unsupported}, nil
	}

	var terms []string
	if q.Text != "" {
		// Words that were ALL operators leave nothing to match on. Dropping
		// the filter would answer a different question, so this answers none.
		words := stripOperators(q.Text)
		if words == "" {
			return driver.QueryResult{Hits: []driver.SearchHit{}}, nil
		}
		terms = append(terms, words)
	}
	if q.Author != "" {
		handle := jsSpaces.ReplaceAllString(strings.TrimLeft(q.Author, "@"), "")
		if handle == "" {
			return driver.QueryResult{Hits: []driver.SearchHit{}}, nil
		}
		terms = append(terms, "from:@"+handle)
	}
	if q.After != "" {
		terms = append(terms, "after:"+previousDay(q.After))
	}
	if q.Before != "" {
		terms = append(terms, "before:"+q.Before)
	}

	channel := scope.Channel
	name := d.channelName(ctx, token, channel)
	if name == "" {
		return driver.QueryResult{Hits: []driver.SearchHit{}}, nil
	}

	params := url.Values{
		"query": {strings.Join(append([]string{"in:#" + name}, terms...), " ")},
		"count": {fmt.Sprint(q.Limit)},
	}
	if q.Sort == driver.SortRelevance {
		params.Set("sort", "score")
	} else {
		params.Set("sort", "timestamp")
		params.Set("sort_dir", map[bool]string{true: "asc", false: "desc"}[q.Sort == driver.SortOldest])
	}
	matches, err := d.search(ctx, token, params)
	if err != nil {
		return driver.QueryResult{}, err
	}
	return driver.QueryResult{Hits: d.toSearchHits(ctx, token, channel, boundToChannel(matches, channel, q.Limit))}, nil
}

func (d *Driver) search(ctx context.Context, token string, params url.Values) ([]searchMatch, error) {
	var body struct {
		Messages struct {
			Matches []searchMatch `json:"matches"`
		} `json:"messages"`
	}
	if err := d.call(ctx, "search.messages", token, params, &body); err != nil {
		return nil, err
	}
	return body.Messages.Matches, nil
}

// boundToChannel is THE bound on a search: `in:` is by name and names move,
// so only matches whose channel ID is the scope's survive.
func boundToChannel(matches []searchMatch, channel string, limit int) []searchMatch {
	var kept []searchMatch
	for _, m := range matches {
		if m.Channel != nil && m.Channel.ID == channel {
			kept = append(kept, m)
		}
	}
	if len(kept) > limit {
		kept = kept[:limit]
	}
	return kept
}

// channelName is the channel's name, for the `in:` term. Cached, and never
// fatal: a failure here costs a wider search that the id filter still narrows.
func (d *Driver) channelName(ctx context.Context, token, channel string) string {
	d.mu.Lock()
	name, known := d.channelNames[channel]
	d.mu.Unlock()
	if known {
		return name
	}
	var body struct {
		Channel struct {
			Name string `json:"name"`
		} `json:"channel"`
	}
	if err := d.call(ctx, "conversations.info", token, url.Values{"channel": {channel}}, &body); err == nil {
		name = body.Channel.Name
	}
	d.mu.Lock()
	d.channelNames[channel] = name
	d.mu.Unlock()
	return name
}

// toSearchHits turns matches into citable hits. Mentions are resolved as a
// thread read resolves them: a hit's title and excerpt are what the agent
// reads back, so an id there is an id in the answer.
func (d *Driver) toSearchHits(ctx context.Context, token, channel string, matches []searchMatch) []driver.SearchHit {
	textsOf := make([]string, len(matches))
	for i, m := range matches {
		textsOf[i] = m.Text
	}
	names := d.resolveNames(ctx, token, mentionedUserIDs(textsOf))
	hits := make([]driver.SearchHit, 0, len(matches))
	for _, m := range matches {
		hits = append(hits, d.toSearchHit(channel, m, names))
	}
	return hits
}

// toSearchHit cites `<channel>/<ts>` — what the read face takes — preferring
// the thread parent over the matched message, since the read face indexes
// threads and a reply's own ts would fetch a one-message thread.
func (d *Driver) toSearchHit(channel string, m searchMatch, names map[string]string) driver.SearchHit {
	ts := m.TS
	if m.ThreadTS != nil {
		ts = *m.ThreadTS
	}
	title := titleOf(m.Text, names)
	if title == "" {
		title = "message " + ts
	}
	link := d.messageURL(channel, ts)
	if m.Permalink != nil {
		link = *m.Permalink
	}
	return driver.SearchHit{
		ResourceRef: driver.ResourceRef{
			ID:      channel + "/" + ts,
			Title:   title,
			URL:     link,
			Version: ts,
			// The MATCHED message's own time, not its thread's: a recent reply
			// in an old thread is recent, and that is what a recency answer
			// reports.
			UpdatedAt: tsToISO(m.TS),
		},
		Excerpt: truncateRunes(renderText(m.Text, names), 300),
	}
}

// ReadAsUser reads any thread the CALLER can see (see driver.UserReader).
//
// The channel comes from the id rather than the scope: a Slack thread ts is
// only meaningful with its channel, so this takes `<channel>/<ts>` — which is
// what retrieval cites for a Slack passage.
func (d *Driver) ReadAsUser(ctx context.Context, creds driver.Credentials, id string) (driver.Document, error) {
	token, err := requireDelegated(creds)
	if err != nil {
		return driver.Document{}, err
	}
	channel, ts, err := splitThreadID(id)
	if err != nil {
		return driver.Document{}, err
	}
	messages, err := d.replies(ctx, d.call, token, channel, ts)
	if err != nil {
		return driver.Document{}, err
	}
	return d.threadDocument(ctx, token, channel, id, messages)
}

// Probe implements driver.Driver. The channel IS the access unit: if this
// user can see the channel, they can see every message in it, so no message
// id is needed or used.
//
// Deliberately NOT the joining path. A probe asks whether this USER may read
// something; joining on their behalf would change the answer instead of
// reporting it, add them to a channel they never asked to join, and announce
// it to everyone in that channel.
//
// A wildcard corpus has no one channel, so its probe takes the channel from
// the `<channel>/<ts>` id it is asked about (and refuses without one).
func (d *Driver) Probe(ctx context.Context, scope driver.Scope, creds driver.Credentials, id string) (driver.ProbeResult, error) {
	if err := d.ValidateScope(scope); err != nil {
		return driver.ProbeResult{}, err
	}
	if scope.All {
		unit, _, _, err := resolveUnit(scope, id)
		if err != nil {
			return driver.ProbeResult{}, err
		}
		scope = unit
	}
	if creds.Delegated == "" {
		return driver.ProbeResult{}, driver.Denied("a slack probe requires the calling user's delegated token")
	}
	var body struct {
		Channel struct {
			Name *string `json:"name"`
		} `json:"channel"`
	}
	if err := d.call(ctx, "conversations.info", creds.Delegated, url.Values{"channel": {scope.Channel}}, &body); err != nil {
		return driver.ProbeResult{}, err
	}
	name := scope.Channel
	if body.Channel.Name != nil {
		name = *body.Channel.Name
	}
	// A channel has no version. Slack edits are rare and carry no monotonic
	// marker, so claiming one would be inventing a guarantee.
	return driver.ProbeResult{Allowed: true, Title: "#" + name, URL: d.channelURL(scope.Channel)}, nil
}

// callJoining is a read that may first have to join the channel.
//
// LAZY on purpose: the join is attempted only after Slack has actually refused
// for want of membership, so the ordinary path stays read-only. Retried
// exactly ONCE: if the read still fails after a successful join, the refusal
// is about something else.
func (d *Driver) callJoining(ctx context.Context, method, token string, scope driver.Scope, params url.Values, out any) error {
	err := d.call(ctx, method, token, params, out)
	if err == nil || !d.autoJoin || !isNotInChannel(err) {
		return err
	}
	// Only ever the channel this connection is SCOPED to. The id comes from
	// the Connection CR, never from a caller, so this cannot be steered into
	// joining anything else.
	if err := d.call(ctx, "conversations.join", token, url.Values{"channel": {scope.Channel}}, nil); err != nil {
		return err
	}
	return d.call(ctx, method, token, params, out)
}

// isNotInChannel reports whether Slack refused because we are not in the
// channel. `channel_not_found` is deliberately NOT joinable: Slack returns it
// both for a channel that does not exist and for a private one we cannot see.
func isNotInChannel(err error) bool {
	var denied *driver.PermissionDeniedError
	return errors.As(err, &denied) && strings.Contains(denied.Message, "not_in_channel")
}

// ParseWebhook verifies a Slack Events API delivery.
//
// Slack signs `v0:<timestamp>:<body>` with the app's signing secret. Both
// halves matter: the signature proves Slack sent it, the timestamp stops a
// captured delivery being replayed forever to make this broker spend a
// client's credential on demand.
//
// It reports which CHANNEL changed rather than filtering to one: a Slack app
// is one Connection serving many Corpora (ADR 0043 §4).
func (d *Driver) ParseWebhook(req driver.WebhookRequest, secret string) (*driver.WebhookEvent, error) {
	timestamp := req.Headers.Get("X-Slack-Request-Timestamp")
	provided := req.Headers.Get("X-Slack-Signature")
	if provided == "" {
		return nil, driver.Denied("slack webhook carried no signature")
	}
	if !driver.WithinReplayWindow(timestamp, d.now()) {
		return nil, driver.Denied("slack webhook timestamp is outside the replay window")
	}
	expected := "v0=" + driver.HMACHex(secret, "v0:"+timestamp+":"+string(req.RawBody))
	if !driver.SignaturesMatch(provided, expected) {
		return nil, driver.Denied("slack webhook signature did not verify")
	}

	var parsed any
	if err := json.Unmarshal(req.RawBody, &parsed); err != nil {
		return nil, driver.Denied("slack webhook body was not JSON")
	}
	body, _ := parsed.(map[string]any)

	// The one-time URL verification handshake. Verified, but about nothing.
	if body["type"] == "url_verification" {
		return nil, nil
	}
	event, _ := body["event"].(map[string]any)
	channel, _ := event["channel"].(string)
	// No channel means nothing routable. Verified, but not something to act on.
	if channel == "" {
		return nil, nil
	}
	// The THREAD is the indexed unit, so a reply names its parent. Which
	// Corpora cover this channel is the broker's to decide (ADR 0043 §4).
	sourceID, hasThread := event["thread_ts"].(string)
	if !hasThread {
		sourceID, _ = event["ts"].(string)
	}
	ids, wildcardIDs := []string{}, []string{}
	if sourceID != "" {
		ids = append(ids, sourceID)
		wildcardIDs = append(wildcardIDs, channel+"/"+sourceID)
	}
	return &driver.WebhookEvent{ScopeKey: channel, SourceIDs: ids, WildcardSourceIDs: wildcardIDs}, nil
}

func (d *Driver) toRef(channel string, m message, names map[string]string) driver.ResourceRef {
	title := titleOf(m.Text, names)
	if title == "" {
		title = "Thread " + m.TS
	}
	link := d.messageURL(channel, m.TS)
	if m.Permalink != nil {
		link = *m.Permalink
	}
	return driver.ResourceRef{
		ID:    m.TS,
		Title: title,
		URL:   link,
		// Slack's ts IS the version: any edit produces a new one on the
		// message that changed.
		Version:   m.TS,
		UpdatedAt: tsToISO(m.TS),
		// Channel membership governs, and this driver does not enumerate
		// members. Permissive rather than guessed: the probe is the authority,
		// and under-inclusion is the only direction that hurts (ADR 0040).
		ACL: &driver.ACL{Principals: []string{}, Permissive: true},
	}
}

func (d *Driver) channelURL(channel string) string {
	if d.workspaceURL != "" {
		return d.workspaceURL + "/archives/" + channel
	}
	return "slack://channel/" + channel
}

func (d *Driver) messageURL(channel, ts string) string {
	// Slack permalinks strip the dot from the timestamp.
	return d.channelURL(channel) + "/p" + strings.Replace(ts, ".", "", 1)
}

// resolveNames resolves author and mention ids to display names, BEST EFFORT.
//
// An opaque `@U0C14S3U61W` is noise in an embedding and worse in a citation.
// But a name is a nicety and the message is the point, so every failure here
// degrades to the raw id rather than propagating: `users.info` needs the
// `users:read` scope, and `missing_scope` is PERMANENT, so a workspace that
// never granted it would otherwise see every fetch fail over decoration.
//
// The caller's token is asked first, then the directory token: a caller's link
// is usually scoped for search alone. Sequential on purpose: this is a
// per-author cost paid once, and Slack rate-limits users.info per workspace.
func (d *Driver) resolveNames(ctx context.Context, token string, ids []string) map[string]string {
	tokens := []string{token}
	if d.directoryToken != "" && d.directoryToken != token {
		tokens = append(tokens, d.directoryToken)
	}

	seen := map[string]bool{}
	for _, id := range ids {
		if seen[id] {
			continue
		}
		seen[id] = true
		d.mu.Lock()
		_, known := d.userNames[id]
		d.mu.Unlock()
		if known {
			continue
		}
		name := ""
		for _, candidate := range tokens {
			if name = d.lookupName(ctx, candidate, id); name != "" {
				break
			}
		}
		d.mu.Lock()
		d.userNames[id] = name
		d.mu.Unlock()
	}

	resolved := map[string]string{}
	d.mu.Lock()
	defer d.mu.Unlock()
	for _, id := range ids {
		if name := d.userNames[id]; name != "" {
			resolved[id] = name
		}
	}
	return resolved
}

// lookupName is one `users.info` lookup; "" for any failure (see resolveNames).
func (d *Driver) lookupName(ctx context.Context, token, id string) string {
	var body struct {
		User struct {
			Name    string `json:"name"`
			Profile struct {
				DisplayName string `json:"display_name"`
				RealName    string `json:"real_name"`
			} `json:"profile"`
		} `json:"user"`
	}
	if err := d.call(ctx, "users.info", token, url.Values{"user": {id}}, &body); err != nil {
		return ""
	}
	for _, name := range []string{body.User.Profile.DisplayName, body.User.Profile.RealName, body.User.Name} {
		if name != "" {
			return name
		}
	}
	return ""
}

// DENIALS: this caller may not read it. Drop the candidate.
var denials = map[string]bool{
	"channel_not_found": true, // Slack's answer for "not a member", indistinguishable by design.
	"not_in_channel":    true,
	"is_archived":       true,
	"thread_not_found":  true,
	"message_not_found": true,
}

// permanent: retrying cannot help — the app or token is wrong, not busy.
var permanent = map[string]bool{
	"invalid_auth":           true,
	"account_inactive":       true,
	"token_revoked":          true,
	"missing_scope":          true,
	"not_allowed_token_type": true,
}

// call is one Web API request. Slack answers 200 with `ok: false` for most
// failures, so the HTTP status is not the answer: the error STRING is, and it
// distinguishes the cases that must not be blurred (ADR 0040). out may be nil.
func (d *Driver) call(ctx context.Context, method, token string, params url.Values, out any) error {
	target := d.apiOrigin + "/" + method + "?" + params.Encode()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, target, nil)
	if err != nil {
		return driver.Permanent("slack request could not be built: %v", err)
	}
	req.Header.Set("Authorization", "Bearer "+token)
	req.Header.Set("Accept", "application/json")

	res, err := d.http.Do(req)
	if err != nil {
		return driver.Transient("slack request failed: %v", redact(err, token))
	}
	defer res.Body.Close()

	if res.StatusCode == http.StatusTooManyRequests {
		return driver.Transient("slack rate limited this request")
	}
	if res.StatusCode < 200 || res.StatusCode > 299 {
		return driver.Transient("slack returned %d", res.StatusCode)
	}

	raw, err := io.ReadAll(io.LimitReader(res.Body, MaxResponseBytes+1))
	if err != nil {
		return driver.Transient("slack response could not be read: %v", err)
	}
	if len(raw) > MaxResponseBytes {
		return driver.Permanent("slack %s response exceeded %d bytes", method, MaxResponseBytes)
	}

	var envelope struct {
		OK    bool   `json:"ok"`
		Error string `json:"error"`
	}
	if err := json.Unmarshal(raw, &envelope); err != nil {
		return driver.Transient("slack %s returned an unreadable body", method)
	}
	if !envelope.OK {
		code := envelope.Error
		if code == "" {
			code = "unknown_error"
		}
		switch {
		case denials[code]:
			return driver.Denied("slack: %s", code)
		case permanent[code]:
			return driver.Permanent("slack: %s", code)
		default:
			return driver.Transient("slack: %s", code)
		}
	}
	if out == nil {
		return nil
	}
	if err := json.Unmarshal(raw, out); err != nil {
		return driver.Transient("slack %s returned an unreadable body", method)
	}
	return nil
}

// redact keeps a token out of a transport error's text (a *url.Error quotes
// the URL, and some proxies echo headers).
func redact(err error, token string) string {
	msg := err.Error()
	if token != "" {
		msg = strings.ReplaceAll(msg, token, "[redacted]")
	}
	return msg
}

func requireDelegated(creds driver.Credentials) (string, error) {
	if creds.Delegated == "" {
		return "", driver.Denied("a slack user read requires the calling user's delegated token")
	}
	return creds.Delegated, nil
}

func requireToken(token string) (string, error) {
	if token == "" {
		return "", errors.New("no credential supplied for a slack request")
	}
	return token, nil
}

// splitThreadID splits `<channel>/<ts>`.
//
// A thread ts means nothing without its channel. An id with no channel cannot
// be resolved and is refused rather than guessed at against the corpus's own
// channel — guessing would read a DIFFERENT thread that shares a timestamp.
func splitThreadID(id string) (string, string, error) {
	slash := strings.Index(id, "/")
	if slash <= 0 {
		return "", "", driver.Denied("slack read needs <channel>/<ts>, got %s", id)
	}
	return id[:slash], id[slash+1:], nil
}
