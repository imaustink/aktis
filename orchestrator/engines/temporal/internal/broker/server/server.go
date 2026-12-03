// Package server is connection-broker's HTTP surface (docs/adr/0038 §3).
//
// Which credential each operation may spend is decided by auth.go rather than
// by the route — so a new route cannot accidentally hand a request-path caller
// the ingestion credential.
//
//	GET  /corpora/:name/resources       — incremental listing (sync only)
//	GET  /corpora/:name/resources/:id   — one document, SCOPE-bounded (sync)
//	GET  /corpora/:name/documents/:id   — one document, IDENTITY-bounded (read)
//	GET  /corpora/:name/search?q=       — live search, SCOPE- and identity-bounded
//	POST /corpora/:name/query           — structured query (SourceQuery body), SCOPE- and identity-bounded
//	POST /corpora/:name/probe           — per-user authorization (ADR 0040)
//	POST /corpora/:name/sync            — run a full reconcile now and answer with it (sync only)
//	POST /connections/:name/webhook     — provider change notification
//
// Data is addressed by CORPUS and webhooks by CONNECTION, which is not an
// inconsistency: a provider signs and delivers per integration, so one
// delivery fans out to every Corpus over that Connection (ADR 0043 §4).
//
// Only the query route checks its method; the others answer any method, as
// the TypeScript broker did.
//
// Ported from 9eebd6a3:orchestrator/apps/connection-broker/src/{server,auth}.ts.
package server

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"math"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"

	"github.com/aktisai/orchestrator/engines/temporal/internal/broker/corpus"
	"github.com/aktisai/orchestrator/engines/temporal/internal/broker/driver"
)

// DelegatedTokenHeader carries the calling user's delegated token, per request.
const DelegatedTokenHeader = "X-Delegated-Token"

const (
	// maxJSONBody bounds a probe or query body: a few fields; anything larger
	// is not one.
	maxJSONBody = 64 << 10
	// maxWebhookBody bounds a webhook body. This endpoint is unauthenticated
	// until the signature has been checked, and the signature cannot be
	// checked until the body is read, so the limit is the only thing bounding
	// an anonymous request.
	maxWebhookBody = 256 << 10
	searchDefault  = 10
)

// SyncReport is a run-now's answer.
type SyncReport struct {
	Indexed int  `json:"indexed"`
	Removed int  `json:"removed"`
	Full    bool `json:"full"`
}

// SyncFailedError is a requested sync pass that ran and failed (a 502).
type SyncFailedError struct{ Message string }

func (e *SyncFailedError) Error() string { return e.Message }

// acted answers a webhook delivery that was handed to corpora.
type acted struct {
	OK        bool `json:"ok"`
	Acted     bool `json:"acted"`
	Corpora   int  `json:"corpora"`
	Resources int  `json:"resources"`
}

// notActed answers a verified delivery nothing acts on.
var notActed = struct {
	OK    bool `json:"ok"`
	Acted bool `json:"acted"`
}{OK: true}

// Webhooks is webhook support, absent when this broker does not index.
type Webhooks struct {
	// SecretFor returns the shared secret the provider signs with ("" for
	// none). A connection without one cannot receive webhooks, which is a
	// configuration state rather than an error — it simply stays on its
	// reconcile interval.
	SecretFor func(connection string) string
	// OnChange schedules a pass for the named resources on one CORPUS. An
	// EMPTY list means "something changed, we do not know what", which must
	// escalate to a full pass rather than be dropped. It must return
	// promptly: a provider's delivery is answered only after it returns.
	OnChange func(corpus string, sourceIDs []string)
}

// Options configures the server.
type Options struct {
	Auth     AuthConfig
	Registry corpus.Registry
	// RunSync runs a full reconcile for one corpus now and returns its result.
	// The pass is the corpus's own sync workflow's (docs/adr/0058), so it
	// never overlaps another pass over the same corpus: one already running is
	// not joined but followed, since it may have listed the source before
	// whatever prompted the request. Returns (nil, nil) for a corpus this
	// broker does not sync, and a *SyncFailedError when the pass failed.
	//
	// nil when this deployment does not index, in which case the route
	// reports not-found rather than accepting a request it cannot act on.
	RunSync  func(ctx context.Context, corpus string) (*SyncReport, error)
	Webhooks *Webhooks
	// Logf logs; nil means log.Printf.
	Logf func(format string, args ...any)
}

type server struct{ o Options }

// New returns the broker's http.Handler.
func New(o Options) http.Handler {
	if o.Logf == nil {
		o.Logf = log.Printf
	}
	return &server{o: o}
}

type routeKind string

const (
	kindResources routeKind = "resources"
	kindDocuments routeKind = "documents"
	kindSearch    routeKind = "search"
	kindQuery     routeKind = "query"
	kindProbe     routeKind = "probe"
	kindSync      routeKind = "sync"
	kindWebhook   routeKind = "webhook"
)

type route struct {
	// name is a corpus name for data routes; a CONNECTION name for a webhook.
	name string
	kind routeKind
	id   string
}

// errBadPath is a path segment that does not percent-decode.
var errBadPath = errors.New("malformed path")

func (s *server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	defer func() {
		// Nothing below should panic; if it does, do not leak internals.
		if v := recover(); v != nil {
			if v == http.ErrAbortHandler {
				panic(v)
			}
			s.o.Logf("broker request failed: %v", v)
			send(w, http.StatusInternalServerError, map[string]string{"error": "internal error"})
		}
	}()
	if err := s.handle(w, r); err != nil {
		s.o.Logf("broker request failed: %v", err)
		send(w, http.StatusInternalServerError, map[string]string{"error": "internal error"})
	}
}

func errorBody(msg string) map[string]string { return map[string]string{"error": msg} }

// handle answers the request, or returns an error for a 500.
func (s *server) handle(w http.ResponseWriter, r *http.Request) error {
	if r.URL.Path == "/healthz" {
		send(w, http.StatusOK, map[string]bool{"ok": true})
		return nil
	}

	rt, err := parseRoute(r.URL.EscapedPath())
	if errors.Is(err, errBadPath) {
		// The caller's mistake, not ours: no 500 and no error log line.
		send(w, http.StatusBadRequest, errorBody("malformed path"))
		return nil
	}
	if err != nil {
		return err
	}
	if rt == nil {
		send(w, http.StatusNotFound, errorBody("not found"))
		return nil
	}
	// The query is a body, so it is a POST; a GET would arrive with no
	// filters and be answered as "newest ten", which is not what was asked.
	if rt.kind == kindQuery && r.Method != http.MethodPost {
		send(w, http.StatusMethodNotAllowed, errorBody("query is POST only"))
		return nil
	}

	// Webhooks are authenticated by the PROVIDER's signature, not by a bearer
	// token: the caller is Confluence or Slack, which hold no credential of
	// ours. Handled before the bearer path so an unsigned request cannot fall
	// through into it.
	if rt.kind == kindWebhook {
		return s.handleWebhook(w, r, rt.name)
	}

	delegated := r.Header.Get(DelegatedTokenHeader)
	caller, err := Authenticate(s.o.Auth, r.Header.Get("Authorization"))
	if err != nil {
		send(w, http.StatusUnauthorized, errorBody(err.Error()))
		return nil
	}
	// A sync kick spends the SERVICE credential, exactly as listing does, so
	// it authorizes as a list: only this corpus's sync worker may ask for one.
	// A user read authorizes exactly as a fetch does: the orchestrator may,
	// with a delegated token, and a sync worker may not — it has no user to
	// read as, and this read is nothing but the user's access.
	op := OpList
	switch {
	case rt.kind == kindProbe:
		op = OpProbe
	case rt.kind == kindDocuments || rt.kind == kindSearch || rt.kind == kindQuery || rt.id != "":
		// A search reads on the caller's behalf and must never reach the
		// ingestion credential, which is exactly what fetch already encodes —
		// so it authorizes as one rather than growing a fourth operation that
		// would have to be kept in step with it.
		op = OpFetch
	}
	credential, err := Authorize(caller, op, rt.name, delegated)
	if err != nil {
		send(w, http.StatusForbidden, errorBody(err.Error()))
		return nil
	}

	binding := s.o.Registry.Get(rt.name)
	if binding == nil {
		send(w, http.StatusNotFound, errorBody("no such corpus: "+rt.name))
		return nil
	}

	// Only ever hand the driver the credential authorization actually granted.
	creds := driver.Credentials{Delegated: delegated}
	if credential == CredentialService {
		creds = driver.Credentials{Service: binding.ServiceToken}
	}

	// documents, search and query are user reads BY DEFINITION: each answers
	// "what can this person see", and each is meaningless without a person.
	//
	// Authorize treats them as a fetch, which is right about the danger — they
	// must never spend the ingestion credential — but a fetch is also a
	// legitimate SYNC operation, so a sync worker passes that check and
	// arrives here holding the service credential. Refusing here makes the
	// boundary a property of the route rather than a thing each driver has to
	// remember (the user-read interfaces are optional, so the next driver can
	// forget).
	if (rt.kind == kindDocuments || rt.kind == kindSearch || rt.kind == kindQuery) && credential != CredentialDelegated {
		send(w, http.StatusForbidden, errorBody(fmt.Sprintf("%s is a read on a user's behalf and requires a delegated token", rt.kind)))
		return nil
	}

	result, status, err := s.dispatch(r, rt, binding, creds)
	if err != nil {
		// The distinction the caller must be able to act on (ADR 0040): 403
		// is a drop, 503 is "we could not find out" and must never become a
		// silent omission.
		var denied *driver.PermissionDeniedError
		var transient *driver.TransientError
		var permanent *driver.PermanentError
		var invalid *driver.QueryValidationError
		switch {
		case errors.As(err, &denied):
			send(w, http.StatusForbidden, errorBody(err.Error()))
		case errors.As(err, &transient):
			send(w, http.StatusServiceUnavailable, errorBody(err.Error()))
		case errors.As(err, &permanent):
			// Deliberately NOT 503: the caller retries those, and this is the
			// one failure retrying can never fix. 500 stops the loop and puts
			// the provider's own explanation where an operator will read it.
			send(w, http.StatusInternalServerError, errorBody(err.Error()))
		case errors.As(err, &invalid):
			// A driver re-validating a query it was handed directly.
			send(w, http.StatusBadRequest, errorBody(err.Error()))
		default:
			return err
		}
		return nil
	}
	send(w, status, result)
	return nil
}

// dispatch runs the route's driver call and returns the body and status to
// send, or a driver error to classify.
func (s *server) dispatch(r *http.Request, rt *route, binding *corpus.Binding, creds driver.Credentials) (any, int, error) {
	ctx := r.Context()
	d := binding.Driver
	switch rt.kind {
	case kindDocuments:
		reader, ok := d.(driver.UserReader)
		if !ok {
			return errorBody(d.Provider() + " has no user read"), http.StatusNotFound, nil
		}
		// Note what is NOT passed: the scope. This read is bounded by who is
		// asking, not by what the corpus covers, so handing the driver a
		// scope would only invite it to enforce one.
		doc, err := reader.ReadAsUser(ctx, creds, rt.id)
		return doc, http.StatusOK, err

	case kindSearch:
		searcher, ok := d.(driver.UserSearcher)
		if !ok {
			return errorBody(d.Provider() + " has no live search"), http.StatusNotFound, nil
		}
		q := r.URL.Query()
		// The scope IS passed here, unlike the document read directly above.
		// That asymmetry is the design (see driver.UserSearcher), not an
		// inconsistency between two neighbouring calls.
		hits, err := searcher.SearchAsUser(ctx, creds, binding.Scope, q.Get("q"), searchLimit(q))
		if err != nil {
			return nil, 0, err
		}
		if hits == nil {
			hits = []driver.SearchHit{}
		}
		return map[string]any{"hits": hits}, http.StatusOK, nil

	case kindQuery:
		querier, ok := d.(driver.UserQuerier)
		if !ok {
			return errorBody(d.Provider() + " has no structured query"), http.StatusNotFound, nil
		}
		// Validated HERE, before any driver sees it: a malformed date or an
		// unknown field is the caller's mistake, and answering it with a 400
		// is better than letting each driver discover it in its own query
		// language.
		body, err := readBody(r, maxJSONBody)
		if err != nil {
			return nil, 0, err
		}
		query, err := driver.ParseSourceQuery(body)
		if err != nil {
			var invalid *driver.QueryValidationError
			if errors.As(err, &invalid) {
				return errorBody(invalid.Message), http.StatusBadRequest, nil
			}
			return nil, 0, err
		}
		if query.Limit == 0 {
			query.Limit = driver.QueryDefaultLimit
		}
		query.Limit = min(query.Limit, driver.QueryMaxLimit)
		// Scope-bounded, like search and for the same reason: "newest" with no
		// anchor would be the newest thing this person can see anywhere.
		result, err := querier.QueryAsUser(ctx, creds, binding.Scope, query)
		return result, http.StatusOK, err

	case kindSync:
		if s.o.RunSync == nil {
			return errorBody("this broker does not index"), http.StatusNotFound, nil
		}
		report, err := s.o.RunSync(ctx, rt.name)
		if err != nil {
			// The pass ran and failed (after its retries): the source or the
			// store is unreachable. Not 500 -- nothing here is broken -- and
			// not 503, which a caller would retry straight into the same
			// outage.
			var failed *SyncFailedError
			if errors.As(err, &failed) {
				return errorBody(failed.Message), http.StatusBadGateway, nil
			}
			return nil, 0, err
		}
		// Bound, but with no reconcileInterval, no collection yet, or no sync
		// token: nothing syncs it, so there is no pass to run.
		if report == nil {
			return errorBody(fmt.Sprintf("corpus %s is not synced by this broker", rt.name)), http.StatusNotFound, nil
		}
		return report, http.StatusOK, nil

	case kindProbe:
		body, err := readBody(r, maxJSONBody)
		if err != nil {
			return nil, 0, err
		}
		// Lenient, as the TypeScript broker was: an unreadable body is a
		// probe with no sourceId (a connection-granularity probe).
		var fields map[string]any
		_ = json.Unmarshal(body, &fields)
		sourceID, _ := fields["sourceId"].(string)
		result, err := d.Probe(ctx, binding.Scope, creds, sourceID)
		return result, http.StatusOK, err
	}

	if rt.id != "" {
		doc, err := d.Fetch(ctx, binding.Scope, creds, rt.id)
		return doc, http.StatusOK, err
	}
	page, err := d.List(ctx, binding.Scope, creds, r.URL.Query().Get("cursor"))
	return page, http.StatusOK, err
}

// searchLimit reads ?limit= the way the TypeScript broker did: a positive
// number, capped at 25; anything else is the default.
func searchLimit(q url.Values) int {
	raw := q.Get("limit")
	if raw == "" {
		return searchDefault
	}
	n, err := strconv.ParseFloat(strings.TrimSpace(raw), 64)
	if err != nil || math.IsNaN(n) || math.IsInf(n, 0) || n <= 0 {
		return searchDefault
	}
	return max(1, int(math.Min(n, driver.QueryMaxLimit)))
}

// handleWebhook handles a provider change notification.
//
// This endpoint is reachable by anyone who can route to the pod, so the
// driver's signature check is the entire boundary. Everything here fails
// closed: no webhook support, no secret, no driver support, or a signature
// that does not verify all end the request without touching a credential.
//
// It deliberately answers 200 to a VERIFIED notification it does not act on.
// Providers disable endpoints that keep returning errors, and "this event was
// not about anything we index" is a normal outcome, not a failure.
func (s *server) handleWebhook(w http.ResponseWriter, r *http.Request, connection string) error {
	webhooks := s.o.Webhooks

	// Every Corpus drawing from this Connection is a candidate; which of them
	// the delivery is actually about is decided below, from the scope key the
	// driver reports.
	var candidates []*corpus.Binding
	for _, b := range s.o.Registry.List() {
		if b.Connection == connection {
			candidates = append(candidates, b)
		}
	}

	// Deliberately the same answer for "unknown connection", "webhooks off",
	// "nothing indexed from it", "no secret configured" and "no driver
	// support": a distinguishable response here would let an unauthenticated
	// caller enumerate what exists.
	notFound := func() error {
		send(w, http.StatusNotFound, errorBody("not found"))
		return nil
	}
	if webhooks == nil || len(candidates) == 0 {
		return notFound()
	}
	secret := ""
	if webhooks.SecretFor != nil {
		secret = webhooks.SecretFor(connection)
	}
	if secret == "" {
		return notFound()
	}
	// Any Corpus over this Connection can verify the signature — they all
	// share one driver type and one secret — so the first is enough to decide
	// whether the request is trustworthy at all.
	verifier, ok := candidates[0].Driver.(driver.WebhookParser)
	if !ok {
		return notFound()
	}

	// The bytes as received: a signature is computed over them, so a parsed
	// and re-marshalled body verifies against nothing.
	raw, err := readBody(r, maxWebhookBody)
	if err != nil {
		return err
	}

	event, err := verifier.ParseWebhook(driver.WebhookRequest{Headers: r.Header.Clone(), RawBody: raw}, secret)
	if err != nil {
		if driver.IsDenied(err) {
			send(w, http.StatusUnauthorized, errorBody("signature verification failed"))
			return nil
		}
		return err
	}

	// Verified, but not something this provider wants us to act on — a Slack
	// URL handshake, a retry of an event type we ignore.
	if event == nil {
		send(w, http.StatusOK, notActed)
		return nil
	}

	var targets []*corpus.Binding
	for _, b := range candidates {
		if coversScope(b.Scope, event.ScopeKey) {
			targets = append(targets, b)
		}
	}
	// Verified, and about a subset nobody indexed. The ORDINARY case: most
	// events in a workspace concern channels no Corpus covers. Answered 200
	// because providers disable endpoints that keep returning errors.
	if len(targets) == 0 {
		send(w, http.StatusOK, notActed)
		return nil
	}

	ids := event.SourceIDs
	if ids == nil {
		ids = []string{}
	}
	for _, t := range targets {
		if webhooks.OnChange != nil {
			webhooks.OnChange(t.Name, idsFor(t.Scope, event, ids))
		}
	}
	send(w, http.StatusAccepted, acted{OK: true, Acted: true, Corpora: len(targets), Resources: len(ids)})
	return nil
}

// idsFor is the delivery's resource ids as a Corpus with this scope names
// them: a wildcard's own form when the driver gives one (Slack qualifies a
// wildcard's ids with their channel), the plain ids otherwise.
func idsFor(scope driver.Scope, event *driver.WebhookEvent, ids []string) []string {
	if scope.All && event.WildcardSourceIDs != nil {
		return event.WildcardSourceIDs
	}
	return ids
}

// coversScope reports whether a Corpus's scope is the subset a delivery named.
//
// An empty scope key means the provider told us something changed without
// saying where — every Corpus over the Connection is a candidate, and each
// escalates to a full pass rather than nothing, because a deletion whose event
// never arrived would otherwise never be noticed.
//
// A wildcard covers every unit of its Connection, held to the Connection's
// cap when it sets one (a non-nil empty cap covers nothing, as in
// driver.ListWildcard).
func coversScope(scope driver.Scope, scopeKey string) bool {
	if scopeKey == "" {
		return true
	}
	if scope.All {
		return scope.AllowedUnits == nil || slices.Contains(scope.AllowedUnits, scopeKey)
	}
	return scope.Space == scopeKey || scope.Channel == scopeKey || scope.FolderID == scopeKey
}

// parseRoute maps an escaped path to a route; nil for none. Empty segments
// are ignored and each segment is percent-decoded on its own, so an id may
// carry an encoded "/" (a Slack thread is "<channel>/<ts>").
func parseRoute(escapedPath string) (*route, error) {
	var parts []string
	for _, p := range strings.Split(escapedPath, "/") {
		if p != "" {
			parts = append(parts, p)
		}
	}
	if len(parts) < 2 {
		return nil, nil
	}
	decode := func(p string) (string, error) {
		v, err := url.PathUnescape(p)
		if err != nil {
			return "", fmt.Errorf("%w: %v", errBadPath, err)
		}
		return v, nil
	}
	name, err := decode(parts[1])
	if err != nil {
		return nil, err
	}

	switch parts[0] {
	// Data is addressed by CORPUS: a scope, a role list, a collection.
	case "corpora":
		if len(parts) == 2 {
			return nil, nil
		}
		switch {
		case parts[2] == "probe" && len(parts) == 3:
			return &route{name: name, kind: kindProbe}, nil
		case parts[2] == "sync" && len(parts) == 3:
			return &route{name: name, kind: kindSync}, nil
		// Two reads, deliberately on different paths. resources is the
		// ingestion read and stays inside the Corpus's scope; documents is
		// the user read and is bounded by the caller's own access instead.
		// Same driver, different question — and a URL that says which one
		// was asked.
		case parts[2] == "documents" && len(parts) == 4:
			id, err := decode(parts[3])
			if err != nil {
				return nil, err
			}
			return &route{name: name, kind: kindDocuments, id: id}, nil
		// The third read, and the one bounded BOTH ways: by the corpus's
		// scope and by the caller. documents may leave the scope because a
		// citation anchors it; a search has no anchor, so it may not.
		case parts[2] == "search" && len(parts) == 3:
			return &route{name: name, kind: kindSearch}, nil
		// Search's structured twin: the same two bounds, filtered and ordered
		// by metadata (author, time, type) rather than ranked by words alone.
		case parts[2] == "query" && len(parts) == 3:
			return &route{name: name, kind: kindQuery}, nil
		case parts[2] == "resources" && len(parts) == 3:
			return &route{name: name, kind: kindResources}, nil
		case parts[2] == "resources" && len(parts) == 4:
			// Reading ONE resource by the id the index gave out: no provider
			// path, no pattern matching — an id, checked against the corpus's
			// scope by the driver.
			id, err := decode(parts[3])
			if err != nil {
				return nil, err
			}
			return &route{name: name, kind: kindResources, id: id}, nil
		}
		return nil, nil

	// Webhooks are addressed by CONNECTION, because that is what a provider
	// signs and delivers per — one Slack app, one Confluence site (ADR 0043 §4).
	case "connections":
		if len(parts) == 3 && parts[2] == "webhook" {
			return &route{name: name, kind: kindWebhook}, nil
		}
	}
	return nil, nil
}

// readBody reads a request body, refusing one past limit (a 500, as the
// TypeScript broker answered).
func readBody(r *http.Request, limit int64) ([]byte, error) {
	if r.Body == nil {
		return nil, nil
	}
	body, err := io.ReadAll(io.LimitReader(r.Body, limit+1))
	if err != nil {
		return nil, fmt.Errorf("read request body: %w", err)
	}
	if int64(len(body)) > limit {
		return nil, errors.New("request body too large")
	}
	return body, nil
}

func send(w http.ResponseWriter, status int, body any) {
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(body); err != nil {
		status = http.StatusInternalServerError
		buf.Reset()
		buf.WriteString(`{"error":"internal error"}`)
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_, _ = w.Write(bytes.TrimRight(buf.Bytes(), "\n"))
}
