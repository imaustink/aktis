// Package driver is the provider driver contract (docs/adr/0038 §1, extended
// by 0040), and the provider-neutral helpers every driver shares: structured
// query validation (query.go), wildcard listing (wildcard.go) and webhook
// signature checks (signature.go).
//
// This is the generalization the whole design rests on. Confluence, Slack and
// Drive differ in perhaps 150 lines each; pagination, incremental diffing,
// chunking, embedding, RBAC, webhook plumbing, retries and status reporting are
// written once around this interface. Adding Jira or Notion later is an
// implementation of it, not a new service.
//
// Ported from 9eebd6a3:orchestrator/apps/connection-broker/src/drivers/types.ts (the
// TypeScript broker this package replaces). JSON field names are the wire
// contract with corpus-sync and agent-orchestrator; keep them.
package driver

import (
	"context"
	"encoding/json"
	"net/http"
)

// Scope is the bounded set of resources a Connection reaches. Exactly one of
// Space/Channel/FolderID/JobID/All is set; an empty string means unset.
//
// All is the wildcard: "every unit this Connection permits" rather than one
// named space/channel/folder/job. It exists because a connection commonly
// wants ONE corpus covering its whole account — every JazzHR job, every Drive
// folder the credential sees — without an operator enumerating and maintaining
// a corpus per unit by hand. It is bounded by the Connection's allowedScopes:
// when that cap is set, a wildcard reaches exactly the capped units (passed to
// the driver as AllowedUnits); when it is absent, the driver enumerates
// everything the service credential can reach.
type Scope struct {
	Space    string
	Channel  string
	FolderID string
	// JobID is a JazzHR job id — the candidates attached to one opening.
	JobID string
	// Mailbox is a Fastmail (JMAP) mailbox: its role ("inbox", "sent",
	// "archive"), its JMAP id, or its full name path ("Clients/Globex").
	Mailbox string
	// All is the wildcard (see the type doc). A driver MUST implement it by
	// enumerating units and listing each (ListWildcard), and such a corpus
	// reconciles in full each pass — the per-unit cursors do not compose into
	// one opaque incremental cursor, and the reconcile pass is the source of
	// truth (ADR 0038 §4) regardless.
	All bool
	// AllowedUnits is the cap a wildcard is bounded to: the Connection's
	// allowedScopes for this provider. nil means the Connection set none
	// (enumerate everything); a non-nil EMPTY slice means "no units" — never
	// "every unit". Only meaningful with All. Carried on the scope so the
	// enumeration bound reaches the driver, which is the security boundary (the
	// same reason ValidateScope is re-checked there).
	AllowedUnits []string
}

// ACL is the principals the mirror should pre-filter on — group ids, account
// ids, whatever the provider uses (docs/adr/0040).
//
// Tuned to over-include. Where effective permissions cannot be confidently
// resolved, a driver returns Permissive rather than guessing a restrictive
// set. Over-inclusion costs one wasted probe; under-inclusion silently
// suppresses results the user was entitled to see, and is the only direction
// that causes user-visible harm.
type ACL struct {
	Principals []string `json:"principals"`
	Permissive bool     `json:"permissive,omitempty"`
}

// MarshalJSON always emits principals as an array, never null.
func (a ACL) MarshalJSON() ([]byte, error) {
	type plain ACL
	if a.Principals == nil {
		a.Principals = []string{}
	}
	return json.Marshal(plain(a))
}

// ResourceRef is one resource the driver knows about, before its body is fetched.
type ResourceRef struct {
	ID    string `json:"id"`
	Title string `json:"title"`
	URL   string `json:"url"`
	// Version is provider-defined; compared against an indexed chunk's to
	// detect staleness.
	Version   string `json:"version,omitempty"`
	UpdatedAt string `json:"updatedAt,omitempty"`
	ACL       *ACL   `json:"acl,omitempty"`
}

// Document is a resource with its body, normalized to Markdown.
type Document struct {
	ResourceRef
	Markdown string `json:"markdown"`
	// Extraction names the broker-side transform (and its revision) that
	// produced Markdown from the source's bytes — one of the extract package's
	// *Version constants, e.g. extract.PDFVersion ("pdftotext/1"). Empty when
	// the source's text was used verbatim.
	//
	// New with the Go broker and optional on the wire: a consumer that sees it
	// change for a resource whose Version did not can re-index that resource,
	// because the same source bytes now extract to different text.
	Extraction string `json:"extraction,omitempty"`
}

// ListPage is one page of an incremental listing.
type ListPage struct {
	Resources []ResourceRef `json:"resources"`
	// Cursor is an opaque per-driver cursor: a Slack ts, a Confluence version
	// marker, a Drive changes token — nothing above the driver interprets it,
	// which is what lets each provider express "changed since" in its own
	// terms. Empty means no further page.
	Cursor string `json:"cursor,omitempty"`
}

// MarshalJSON always emits resources as an array, never null.
func (p ListPage) MarshalJSON() ([]byte, error) {
	type plain ListPage
	if p.Resources == nil {
		p.Resources = []ResourceRef{}
	}
	return json.Marshal(plain(p))
}

// ProbeGranularity is the unit a provider authorizes at (docs/adr/0040).
//
// Confluence and Drive authorize a page or a file. Slack authorizes a CHANNEL —
// membership is the access unit, and there is no per-message permission to
// check — so one probe settles every candidate from that connection, which is
// cheaper than the per-resource case rather than harder.
type ProbeGranularity string

const (
	GranularityResource   ProbeGranularity = "resource"
	GranularityConnection ProbeGranularity = "connection"
)

// ProbeResult is a probe's answer: the citation must be built from it.
type ProbeResult struct {
	Allowed bool   `json:"allowed"`
	Title   string `json:"title"`
	URL     string `json:"url"`
	Version string `json:"version,omitempty"`
}

// Credentials says which credential a driver acts with. The broker sets
// exactly one of them (see the server's authorization).
type Credentials struct {
	// Service is the connection's shared service credential — ingestion only.
	Service string
	// Delegated is the calling user's token. Required for anything a user will
	// see: probes, the GET face, and live fetches (docs/adr/0040).
	Delegated string
}

// WebhookEvent is a provider's change notification, once verified and understood.
type WebhookEvent struct {
	// ScopeKey says WHICH subset this delivery is about — a channel id, a
	// space key, a folder id — so the broker can route it to the Corpora that
	// cover it (ADR 0043 §4).
	//
	// Reported rather than filtered against, because one Connection serves
	// many Corpora and a driver no longer knows which subsets exist. Empty
	// means the provider said something changed without saying where, which
	// escalates to a full pass rather than to nothing.
	ScopeKey string
	// SourceIDs are the resources this notification says changed.
	//
	// EMPTY is meaningful and common: Drive's push notifications name a
	// channel rather than a file, and Slack's events can arrive for things
	// this connection does not index. An empty list means "something changed,
	// we do not know what", which callers turn into a full pass rather than
	// into nothing.
	SourceIDs []string
	// WildcardSourceIDs are the same resources as a WILDCARD Corpus (Scope.All)
	// over this Connection names them, for a provider whose wildcard ids are
	// qualified by their unit (Slack: `<channel>/<ts>`, where a named-channel
	// Corpus uses the bare ts). nil means a wildcard uses SourceIDs as they are.
	WildcardSourceIDs []string
}

// WebhookRequest is the raw request a provider delivered, before any interpretation.
type WebhookRequest struct {
	// Headers as received; read them with Headers.Get (case-insensitive).
	Headers http.Header
	// RawBody is the body EXACTLY as received. Signatures are computed over
	// the bytes, so a parsed-and-re-marshalled body verifies against nothing.
	RawBody []byte
}

// Driver is what every provider implements. The optional capabilities are
// separate interfaces (WebhookParser, UserReader, UserSearcher, UserQuerier),
// detected by type assertion: a provider that lacks one simply does not
// implement it.
//
// Every method that talks to the source MUST fail with a classified error —
// *PermissionDeniedError, *TransientError or *PermanentError (see errors.go)
// — rather than a bare one: the caller cannot tell which an unclassified
// failure meant, and guessing is how a leak gets introduced. An unclassified
// error answers 500.
type Driver interface {
	// Provider is the Connection's spec.provider value ("confluence", ...).
	Provider() string

	// ValidateScope rejects a scope this driver cannot honour. Called at
	// admission-time on the CRD too, but re-checked here: scope is the
	// security boundary, and a driver that accepts an unvalidated one silently
	// widens a client boundary.
	ValidateScope(scope Scope) error

	// List is the incremental listing, service-credentialled. Ingestion
	// deliberately ignores permissions. since is "" for a first page.
	List(ctx context.Context, scope Scope, creds Credentials, since string) (ListPage, error)

	// Fetch reads one resource, normalized. Service-credentialled during
	// sync; delegated when a user reads it. Scope-bounded: a resource outside
	// the scope is a *PermissionDeniedError.
	Fetch(ctx context.Context, scope Scope, creds Credentials, id string) (Document, error)

	// ProbeGranularity says which unit Probe applies to.
	ProbeGranularity() ProbeGranularity

	// Probe asks the source, as the calling user, whether a resource is
	// readable — returning the title, URL and version a citation must be built
	// from. id is "" for a connection-granularity probe.
	Probe(ctx context.Context, scope Scope, creds Credentials, id string) (ProbeResult, error)
}

// WebhookParser verifies a provider's change notification and says what it
// refers to.
//
// Optional: a provider without push notifications simply does not implement
// it, and that connection stays on its reconcile interval — which is the
// source of truth regardless (ADR 0038 §4). Webhooks only make it faster.
//
// This runs on an endpoint reachable WITHOUT a bearer token, because the
// provider is the caller. The signature is therefore the only thing standing
// between a stranger and the ability to make this broker spend a client's
// credential on demand, so an implementation MUST return a
// *PermissionDeniedError for anything it cannot verify.
//
// Returning (nil, nil) means "verified, but not something to act on" — a Slack
// URL-verification handshake, a Drive sync ping. Distinct from an error, which
// means the request was not trustworthy, and from reporting a ScopeKey nothing
// covers, which is the ordinary case and is the broker's to decide.
type WebhookParser interface {
	ParseWebhook(req WebhookRequest, secret string) (*WebhookEvent, error)
}

// UserReader reads one resource as the calling user, bounded by THEIR access
// rather than by the corpus's scope.
//
// This is the one read that deliberately leaves the scope behind, so it is
// worth saying why rather than letting it look like an oversight.
//
// A knowledge base's material cites other pages, and those citations lead out
// of whatever space was indexed. An agent that can read a page but not the
// page it references is not much use, and the alternative — indexing every
// space so the links resolve — is both enormous and wrong.
//
// What bounds it instead is identity. The read runs on the caller's own
// delegated token, so the source returns exactly what that person would see by
// opening it themselves: it grants no access they lack, it only lets the agent
// act with the access they already have. An implementation MUST refuse a
// Credentials with no Delegated token (a *PermissionDeniedError naming the
// missing "delegated token") rather than fall back to the service one.
//
// The scope check stays on Fetch, which is the INGESTION path — a sync pass
// has no user, runs on a shared credential, and must never wander outside the
// subset its Corpus declares.
//
// A separate method rather than a flag on Fetch, because "passing a delegated
// token silently disables the scope check" is exactly the kind of implicit
// behaviour nobody notices until it is wrong.
type UserReader interface {
	ReadAsUser(ctx context.Context, creds Credentials, id string) (Document, error)
}

// UserSearcher searches the SOURCE as the calling user, bounded by the
// corpus's scope.
//
// The deliberate asymmetry with UserReader is the whole design: search is
// bounded by scope AND identity, a read is bounded by identity alone.
//
// They differ because discovery and retrieval are different acts. A read
// follows a citation the user is already looking at, so leaving the scope
// behind lets an agent follow a link out of the indexed space — useful, and
// safe, because the caller's own token decides what comes back. Search has no
// such anchor: an unbounded one turns "what does this knowledge base know"
// into "everything this person can see anywhere", which is a different
// question and not the one a knowledge base was asked. Verified against the
// live tenant: dropping the space term returns pages from ANOTHER client's
// space, so the bound is doing real work rather than decoration.
//
// This complements vector search rather than replacing it. The index answers
// "what do we know about X" over a snapshot; this answers "what is there NOW".
//
// limit is already clamped to 1..25 by the broker.
type UserSearcher interface {
	SearchAsUser(ctx context.Context, creds Credentials, scope Scope, query string, limit int) ([]SearchHit, error)
}

// UserQuerier runs a structured query over the scope's items, as the calling
// user: filter by words, title, author, time window and type, and order by
// relevance or time.
//
// Bounded exactly as UserSearcher is — by the corpus's scope AND the caller's
// identity. It answers what neither the index (a snapshot, ranked by
// similarity, holding no metadata it can filter or sort on) nor a keyword
// search (ranked by relevance, and needing words) can: "the latest in
// #channel", "what did Ana write last month", "the oldest runbook here".
//
// Every hit carries UpdatedAt (ISO 8601) wherever the provider has one: a
// time-ordered answer is only as good as the times it can show.
//
// Refuse, don't fake. A filter this provider cannot apply is reported in
// QueryResult.Unsupported with EMPTY Hits, and the provider is NOT called.
// Results that silently ignored a filter would be confidently wrong — "Ana's
// pages" answered with everyone's — which is worse than no answer.
//
// Implementations call ResolveQuery rather than trusting the route to have
// validated; an invalid query is a *QueryValidationError (a 400).
type UserQuerier interface {
	QueryAsUser(ctx context.Context, creds Credentials, scope Scope, query SourceQuery) (QueryResult, error)
}

// SourceQuery is a provider-neutral structured query over a corpus's items.
// Every field is optional; the zero value means unset.
type SourceQuery struct {
	// Text is keywords matched against content.
	Text string `json:"text,omitempty"`
	// Title is a substring of the item's title/name.
	Title string `json:"title,omitempty"`
	// Author is who wrote/owns the item — a person's name (Slack handle-ish,
	// Confluence full name) or, for Drive, an email.
	Author string `json:"author,omitempty"`
	// After is the inclusive lower bound on when the item last changed (or
	// was posted), YYYY-MM-DD.
	After string `json:"after,omitempty"`
	// Before is the exclusive upper bound, YYYY-MM-DD.
	Before string `json:"before,omitempty"`
	// Type is "page" | "blogpost" | "message" | "document" | "spreadsheet" |
	// "presentation" | "pdf".
	Type string `json:"type,omitempty"`
	// Sort defaults to "relevance" when Text is set, otherwise "newest".
	// "relevance" without text behaves as "newest".
	Sort string `json:"sort,omitempty"`
	// Limit defaults to 10, max 25. Zero means unset.
	Limit int `json:"limit,omitempty"`
}

// QueryResult is a structured query's answer.
type QueryResult struct {
	Hits []SearchHit `json:"hits"`
	// Unsupported names filters this provider cannot apply. When non-empty,
	// Hits is EMPTY: a provider must refuse rather than return results that
	// silently ignore a filter.
	Unsupported []string `json:"unsupported,omitempty"`
}

// MarshalJSON always emits hits as an array, never null.
func (q QueryResult) MarshalJSON() ([]byte, error) {
	type plain QueryResult
	if q.Hits == nil {
		q.Hits = []SearchHit{}
	}
	return json.Marshal(plain(q))
}

// SearchHit is one live search result: a ResourceRef plus the provider's own
// Excerpt, which is worth carrying — it is the source's answer to "why did
// this match", and it lets an agent decide whether a hit is worth a read
// rather than reading all of them.
type SearchHit struct {
	ResourceRef
	Excerpt string `json:"excerpt,omitempty"`
}
