// Package orchestrator is integration-gateway's client for agent-orchestrator
// (ADR 0006): `POST /invoke` -> `202 {id}`, `GET /invoke/:id` ->
// `{status, result?, error?}`, plus the side-effect-free CEL reads
// (/events/prefilter, /events/compile) and the live-session tunnel (ADR 0026).
//
// Events (ADR 0048, docs/event-triggers.md §5) ride /invoke with an `event`
// envelope instead of a `request` string; matching and dispatch are entirely
// the orchestrator's -- the gateway never launches a run itself.
//
// Polling is a deliberate stand-in for the gateway registering its own
// callback URL with the orchestrator (docs/integrations-gateway.md).
package orchestrator

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	"github.com/aktisai/orchestrator/engines/temporal/internal/catalog"
)

const (
	// Bounds retrying the initial POST past a transient connection failure
	// (a rolling orchestrator restart) -- a few seconds in all, not a
	// general-purpose backoff policy.
	acceptRetryAttempts = 3
	acceptRetryDelay    = time.Second
	// DefaultReadTimeout bounds one attempt at a side-effect-free read,
	// response body included. /events/compile runs inside a webhook request,
	// before the 202, and providers give up on a delivery after ~10s
	// (GitHub); unbounded, an orchestrator that accepts the connection but
	// never answers would hold that request open indefinitely.
	DefaultReadTimeout = 3 * time.Second
	// PollNetworkRetryLimit is how many consecutive poll failures are
	// tolerated before a turn is reported unreachable. Small on purpose: the
	// gateway holds a relay for as long as a poll runs, so waiting out the
	// whole poll budget on a dead orchestrator starves the next turn. A
	// rollout gap is one kube-proxy sync (~1-2s).
	PollNetworkRetryLimit = 3
)

// Options configures a Client.
type Options struct {
	BaseURL string
	// SenderAssertionSecret signs the sender assertion accompanying an
	// /invoke that carries a verified sender (docs/adr/0030 §6). Empty: no
	// assertion header is ever sent.
	SenderAssertionSecret string
	// Token is resolved fresh before every HTTP call (the accept and each
	// poll), so a caching provider like OIDCTokenProvider.Token governs
	// whether that is a cache hit or a refresh -- a turn can poll for longer
	// than a token lives.
	Token        TokenSource
	PollInterval time.Duration
	PollTimeout  time.Duration
	// ReadTimeout bounds each /events/compile and /events/prefilter attempt;
	// DefaultReadTimeout when zero.
	ReadTimeout time.Duration
	HTTPClient  *http.Client
	// Sleep and Now are injectable for tests.
	Sleep func(ctx context.Context, d time.Duration) error
	Now   func() time.Time
}

// Client talks to agent-orchestrator. Safe for concurrent use.
type Client struct {
	o Options
}

// New builds a Client.
func New(o Options) *Client {
	o.BaseURL = strings.TrimSuffix(o.BaseURL, "/")
	if o.Token == nil {
		o.Token = StaticToken("")
	}
	if o.ReadTimeout <= 0 {
		o.ReadTimeout = DefaultReadTimeout
	}
	if o.HTTPClient == nil {
		o.HTTPClient = http.DefaultClient
	}
	if o.Sleep == nil {
		o.Sleep = sleepCtx
	}
	if o.Now == nil {
		o.Now = time.Now
	}
	return &Client{o: o}
}

func sleepCtx(ctx context.Context, d time.Duration) error {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-t.C:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// Invoke-result statuses.
const (
	StatusSucceeded = "succeeded"
	StatusFailed    = "failed"
	StatusTimedOut  = "timed_out"
)

// IdentityLink is the provider + subject a pending link is keyed on.
type IdentityLink struct {
	Provider string `json:"provider"`
	Subject  string `json:"subject"`
}

// InvokeResult is a turn's terminal result.
type InvokeResult struct {
	Status string // StatusSucceeded | StatusFailed | StatusTimedOut
	Result string
	Error  string
	// IdentityLinkPending: Result is a "link your account" prompt rather than
	// finished work. IdentityLink, when set, is what the link is keyed on, so
	// a caller can wait on its own token store and resume once linked.
	IdentityLinkPending bool
	IdentityLink        *IdentityLink
	// Outcome is the run's structured outcome (docs/adr/0052 §2), only ever a
	// JSON object; it becomes a run event's body.outcome. Separate from
	// Result, which stays the continuation token.
	Outcome map[string]any
}

// PollHooks are optional callbacks fired while polling a turn.
type PollHooks struct {
	// OnRunning fires at most once, on the first poll showing the turn
	// genuinely running (pending and NOT identity-link-pending). Never fired
	// for a turn that ends up identity-link-pending.
	OnRunning func(ctx context.Context)
	// OnRemoteControlURL fires at most once, on the first poll surfacing a
	// Remote Control session URL. May fire before, after, or never.
	OnRemoteControlURL func(ctx context.Context, url string)
}

// AcceptedTrigger is the matched trigger an accepted event carries
// (docs/event-triggers.md §5).
type AcceptedTrigger struct {
	Name      string `json:"name"`
	SessionID string `json:"sessionId"`
	// Reply is the trigger's reply with every template rendered, or nil.
	Reply *catalog.RenderedReply `json:"reply"`
	// Params are the string forms of every rendered param (docs/adr/0052 §1),
	// carried into the run's completion event as body.params. Nil when the
	// engine sent none; non-string values are dropped.
	Params map[string]string `json:"params,omitempty"`
	// OnComplete is spec.onComplete (docs/adr/0052 §1, 0055 §2).
	OnComplete *catalog.EventTriggerOnComplete `json:"onComplete,omitempty"`
}

// Event-submit outcomes.
const (
	// SubmitIgnored: 200 {"status":"ignored"} -- no trigger matched.
	SubmitIgnored = "ignored"
	// SubmitRejected: 422 -- a trigger matched but its params/templates
	// failed for this event.
	SubmitRejected = "rejected"
	// SubmitAccepted: 202 -- a turn is running; Poll ID.
	SubmitAccepted = "accepted"
	// SubmitIdentityRequired: 403 identity error (docs/adr/0049 §6) -- the
	// trigger's agent acts as the sender, who has no usable linked account.
	SubmitIdentityRequired = "identity-required"
)

// EventSubmitResult is the outcome of SubmitEvent other than a failure.
type EventSubmitResult struct {
	Kind    string
	Error   string           // SubmitRejected
	ID      string           // SubmitAccepted
	Trigger *AcceptedTrigger // SubmitAccepted
	// Identity is the 403 body, passed back to the webhook caller verbatim
	// (SubmitIdentityRequired): it is what lets them resolve it.
	Identity *IdentityErrorBody
}

// Identity error codes (docs/adr/0049 §6).
const (
	IdentityLinkRequired = "identity_link_required"
	IdentityAmbiguous    = "identity_ambiguous"
	IdentityUnavailable  = "identity_unavailable"
)

// IdentityErrorBody is the /invoke 403 body for a sender who must link first.
// It marshals back to exactly the bytes received.
type IdentityErrorBody struct {
	Code    string
	Message string
	Raw     json.RawMessage
}

// MarshalJSON returns the body verbatim.
func (b IdentityErrorBody) MarshalJSON() ([]byte, error) { return b.Raw, nil }

// CelResult is one CEL evaluation from the orchestrator. Type is the CEL type
// name (string, bool, int, ...); an int arrives as its decimal string so an
// account id never meets a JSON number's 2^53 limit.
type CelResult struct {
	OK    bool
	Type  string
	Value any
	Error string
}

// PrefilterResult is /events/prefilter's answer.
type PrefilterResult struct {
	CouldMatch bool
	Sender     map[string]CelResult
}

// LiveProbe statuses (ADR 0026).
const (
	// LiveYes: a real 200 saying the run is resident/tunnelable.
	LiveYes = "live"
	// LiveNo: a real 200 saying it is NOT -- a positive terminal signal.
	LiveNo = "not-live"
	// LiveUnknown: unreachable or not ok (network error, 5xx, any non-ok,
	// unparseable body). "Couldn't determine", NOT "confirmed terminal".
	LiveUnknown = "unknown"
)

// LiveProbe is ProbeLive's answer.
type LiveProbe struct {
	Status     string
	AgentRunID string
}

// LiveStatus is CheckLive's answer.
type LiveStatus struct {
	Live       bool
	AgentRunID string
}

// OpencodeRequest is one call proxied into a run's opencode server.
type OpencodeRequest struct {
	Method string `json:"method"`
	Path   string `json:"path"`
	Body   any    `json:"body,omitempty"`
}

// OpencodeForwardResult is a forwarded opencode call's result.
type OpencodeForwardResult struct {
	Status int             `json:"status"`
	Body   json.RawMessage `json:"body,omitempty"`
}

func (c *Client) do(ctx context.Context, method, path string, body any, headers map[string]string) (*http.Response, error) {
	var reader io.Reader
	if body != nil {
		raw, err := json.Marshal(body)
		if err != nil {
			return nil, err
		}
		reader = bytes.NewReader(raw)
	}
	req, err := http.NewRequestWithContext(ctx, method, c.o.BaseURL+path, reader)
	if err != nil {
		return nil, err
	}
	token, err := c.o.Token(ctx)
	if err != nil {
		return nil, err
	}
	if body != nil {
		req.Header.Set("content-type", "application/json")
	}
	req.Header.Set("authorization", "Bearer "+token)
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	return c.o.HTTPClient.Do(req)
}

func readBody(res *http.Response) string {
	defer res.Body.Close()
	b, _ := io.ReadAll(res.Body)
	return string(b)
}

func ok(res *http.Response) bool { return res.StatusCode >= 200 && res.StatusCode <= 299 }

// CheckLive reports whether sessionID's most recent agent run is resident and
// tunnelable right now (GET /sessions/live, a real-time probe on the
// orchestrator's end). It collapses "confirmed not-live" and "couldn't
// determine" into Live=false -- right for the live-session tunnel, which only
// decides whether to render a live badge. A caller that must not mistake a
// blip for a terminal run uses ProbeLive.
func (c *Client) CheckLive(ctx context.Context, sessionID string) LiveStatus {
	p := c.ProbeLive(ctx, sessionID)
	if p.Status == LiveYes {
		return LiveStatus{Live: true, AgentRunID: p.AgentRunID}
	}
	return LiveStatus{}
}

// ProbeLive is CheckLive, distinguishing a confirmed not-live 200 from an
// indeterminate answer. Only LiveNo is a terminal signal.
func (c *Client) ProbeLive(ctx context.Context, sessionID string) LiveProbe {
	res, err := c.do(ctx, http.MethodGet, "/sessions/live?sessionId="+EncodeURIComponent(sessionID), nil, nil)
	if err != nil {
		return LiveProbe{Status: LiveUnknown}
	}
	text := readBody(res)
	if !ok(res) {
		return LiveProbe{Status: LiveUnknown}
	}
	var body struct {
		Live       bool   `json:"live"`
		AgentRunID string `json:"agentRunId"`
	}
	if json.Unmarshal([]byte(text), &body) != nil {
		return LiveProbe{Status: LiveUnknown}
	}
	if body.Live {
		return LiveProbe{Status: LiveYes, AgentRunID: body.AgentRunID}
	}
	return LiveProbe{Status: LiveNo}
}

// OpenEventStream opens GET /agent-runs/:runId/events (SSE, ADR 0026) and
// returns the raw response so the caller can pipe it straight through --
// proxying, not buffering. The caller closes the body.
func (c *Client) OpenEventStream(ctx context.Context, runID, sessionID string) (*http.Response, error) {
	return c.do(ctx, http.MethodGet,
		"/agent-runs/"+EncodeURIComponent(runID)+"/events?sessionId="+EncodeURIComponent(sessionID),
		nil, map[string]string{"accept": "text/event-stream"})
}

// ForwardOpencode forwards an HTTP call into runID's local opencode server via
// POST /agent-runs/:runId/opencode (ADR 0026).
func (c *Client) ForwardOpencode(ctx context.Context, runID, sessionID string, r OpencodeRequest) (OpencodeForwardResult, error) {
	res, err := c.do(ctx, http.MethodPost,
		"/agent-runs/"+EncodeURIComponent(runID)+"/opencode?sessionId="+EncodeURIComponent(sessionID), r, nil)
	if err != nil {
		return OpencodeForwardResult{}, err
	}
	text := readBody(res)
	if !ok(res) {
		return OpencodeForwardResult{}, fmt.Errorf("forwardOpencode failed: %d %s", res.StatusCode, text)
	}
	var out OpencodeForwardResult
	if err := json.Unmarshal([]byte(text), &out); err != nil {
		return OpencodeForwardResult{}, fmt.Errorf("forwardOpencode returned non-JSON: %s", text)
	}
	return out, nil
}

// postInvoke is the one place POST /invoke is sent.
//
// A transport error (connection refused/reset) is a different failure than a
// non-ok response: the request never reached the orchestrator, which is
// exactly what a rolling restart produces for the seconds between the old pod
// terminating and the new one becoming Ready. Unretried, a turn landing in
// that window was silently dropped. A non-ok response is never retried: a
// retried 5xx could start a turn twice.
func (c *Client) postInvoke(ctx context.Context, body map[string]any, sender *SenderClaims, traceparent string) (*http.Response, error) {
	headers := map[string]string{}
	// docs/adr/0050 §4: the delivery's trace, so the turn joins it.
	if traceparent != "" {
		headers[TraceparentHeader] = traceparent
	}
	// Signed separately from the bearer token on purpose: the token
	// authenticates THIS GATEWAY, not which human triggered the event. Only
	// ever minted for a login the source's sender provider VERIFIED -- never
	// for one merely read out of an event body.
	if c.o.SenderAssertionSecret != "" && sender != nil && sender.Login != "" {
		headers[SenderAssertionHeader] = MintSenderAssertion(c.o.SenderAssertionSecret, *sender, 0, c.o.Now())
	}
	var lastErr error
	for attempt := 1; attempt <= acceptRetryAttempts; attempt++ {
		res, err := c.do(ctx, http.MethodPost, "/invoke", body, headers)
		if err == nil {
			return res, nil
		}
		lastErr = err
		if ctx.Err() != nil {
			break
		}
		if attempt < acceptRetryAttempts {
			if err := c.o.Sleep(ctx, acceptRetryDelay); err != nil {
				break
			}
		}
	}
	return nil, lastErr
}

// Prefilter asks the orchestrator, before any sender lookup, whether a
// webhook delivery could fire a trigger at all and what the source's sender
// expressions evaluate to over the preliminary envelope (POST
// /events/prefilter, docs/event-triggers.md §8). CEL is evaluated there, by
// the same evaluator that matches triggers -- the gateway has none of its own.
//
// Retried past a connection failure or a 5xx; any other failure is an error,
// which the caller must treat as a drop: what comes out of here decides whose
// credentials a run gets, so "couldn't tell" never means "let it through".
func (c *Client) Prefilter(ctx context.Context, envelope catalog.Envelope, sender *SenderExpressions) (PrefilterResult, error) {
	payload := map[string]any{"envelope": envelope}
	if sender != nil {
		payload["sender"] = sender
	}
	raw, err := c.postRead(ctx, "/events/prefilter", payload, acceptRetryAttempts)
	if err != nil {
		return PrefilterResult{}, err
	}
	var body map[string]any
	if json.Unmarshal(raw, &body) != nil {
		return PrefilterResult{}, errors.New("/events/prefilter returned an unexpected body")
	}
	couldMatch, isBool := body["couldMatch"].(bool)
	if !isBool {
		return PrefilterResult{}, errors.New("/events/prefilter returned an unexpected body")
	}
	results := map[string]CelResult{}
	if senders, isObj := body["sender"].(map[string]any); isObj {
		for field, v := range senders {
			r, isObj := v.(map[string]any)
			if !isObj {
				continue
			}
			if r["ok"] == true {
				typ, _ := r["type"].(string)
				results[field] = CelResult{OK: true, Type: typ, Value: r["value"]}
			} else {
				msg, isStr := r["error"].(string)
				if !isStr {
					msg = "evaluation failed"
				}
				results[field] = CelResult{Error: msg}
			}
		}
	}
	return PrefilterResult{CouldMatch: couldMatch, Sender: results}, nil
}

// Compile reports which expressions do not compile (POST /events/compile),
// each mapped to the compiler's message; an expression absent from the map
// compiled. Same compiler Prefilter evaluates with.
func (c *Client) Compile(ctx context.Context, expressions []string) (map[string]string, error) {
	if expressions == nil {
		expressions = []string{}
	}
	// One attempt, no retry: the gateway awaits this before a webhook's 202,
	// and a failed compile already means "serve the source", so a retry would
	// only push the worst case past the provider's ~10s delivery timeout.
	raw, err := c.postRead(ctx, "/events/compile", map[string]any{"expressions": expressions}, 1)
	if err != nil {
		return nil, err
	}
	var body struct {
		Errors map[string]any `json:"errors"`
	}
	if json.Unmarshal(raw, &body) != nil || body.Errors == nil {
		return nil, errors.New("/events/compile returned an unexpected body")
	}
	out := make(map[string]string, len(body.Errors))
	for expr, msg := range body.Errors {
		s, isStr := msg.(string)
		if !isStr {
			s = "does not compile"
		}
		out[expr] = s
	}
	return out, nil
}

// postRead POSTs to a side-effect-free endpoint and returns its JSON body.
// Because nothing is written, a 5xx is retried as well as a connection
// failure -- unlike /invoke -- covering a draining pod that still receives
// traffic during a rollout. Each attempt is bounded by ReadTimeout; a
// timed-out attempt counts as a connection failure.
func (c *Client) postRead(ctx context.Context, path string, payload any, attempts int) (json.RawMessage, error) {
	var lastErr error
	for attempt := 1; attempt <= attempts; attempt++ {
		if attempt > 1 {
			if err := c.o.Sleep(ctx, acceptRetryDelay); err != nil {
				return nil, lastErr
			}
		}
		status, text, err := c.readAttempt(ctx, path, payload)
		if err != nil {
			lastErr = fmt.Errorf("%s unreachable: %v", path, err)
			continue
		}
		if status >= 500 {
			lastErr = fmt.Errorf("%s failed: %d %s", path, status, text)
			continue
		}
		if status < 200 || status > 299 {
			return nil, fmt.Errorf("%s failed: %d %s", path, status, text)
		}
		if !json.Valid([]byte(text)) {
			return nil, fmt.Errorf("%s returned non-JSON: %s", path, text)
		}
		return json.RawMessage(text), nil
	}
	return nil, lastErr
}

func (c *Client) readAttempt(ctx context.Context, path string, payload any) (int, string, error) {
	ctx, cancel := context.WithTimeout(ctx, c.o.ReadTimeout)
	defer cancel()
	res, err := c.do(ctx, http.MethodPost, path, payload, nil)
	if err != nil {
		return 0, "", err
	}
	defer res.Body.Close()
	b, err := io.ReadAll(res.Body)
	if err != nil {
		return 0, "", err
	}
	return res.StatusCode, string(b), nil
}

// SubmitEvent relays one normalized event (docs/event-triggers.md §5):
// POST /invoke with {event, identity_link_flow: "device"}, returned WITHOUT
// polling -- the caller runs the trigger's ack and records its owed label
// removal between the accept and Poll.
//
// identity_link_flow is always "device": an event has no browser to redirect,
// so an authcode link could never complete.
//
// sender must be a VERIFIED sender (the source's sender provider resolved it)
// or nil; it is what the signed sender assertion carries. Unreachable, or any
// other answer (401, 5xx, a malformed 202...), is an error.
func (c *Client) SubmitEvent(ctx context.Context, event catalog.Envelope, sender *SenderClaims, traceparent string) (EventSubmitResult, error) {
	res, err := c.postInvoke(ctx, map[string]any{"event": event, "identity_link_flow": "device"}, sender, traceparent)
	if err != nil {
		return EventSubmitResult{}, fmt.Errorf("/invoke unreachable: %v", err)
	}
	text := readBody(res)
	var body map[string]any
	_ = json.Unmarshal([]byte(text), &body) // a non-object body reads as {}
	switch {
	case res.StatusCode == http.StatusOK && body["status"] == "ignored":
		return EventSubmitResult{Kind: SubmitIgnored}, nil
	case res.StatusCode == http.StatusUnprocessableEntity:
		msg, isStr := body["error"].(string)
		if !isStr {
			msg = text
			if msg == "" {
				msg = "unprocessable event"
			}
		}
		return EventSubmitResult{Kind: SubmitRejected, Error: msg}, nil
	case res.StatusCode == http.StatusAccepted:
		if id, _ := body["id"].(string); id != "" {
			return EventSubmitResult{Kind: SubmitAccepted, ID: id, Trigger: ParseAcceptedTrigger(body["trigger"])}, nil
		}
	case res.StatusCode == http.StatusForbidden:
		if identity := asIdentityError(body, text); identity != nil {
			return EventSubmitResult{Kind: SubmitIdentityRequired, Identity: identity}, nil
		}
	}
	return EventSubmitResult{}, fmt.Errorf("/invoke answered %d: %s", res.StatusCode, text)
}

func asIdentityError(body map[string]any, raw string) *IdentityErrorBody {
	e, isObj := body["error"].(map[string]any)
	if !isObj {
		return nil
	}
	code, _ := e["code"].(string)
	msg, isStr := e["message"].(string)
	if !isStr || (code != IdentityLinkRequired && code != IdentityAmbiguous && code != IdentityUnavailable) {
		return nil
	}
	return &IdentityErrorBody{Code: code, Message: msg, Raw: json.RawMessage(raw)}
}

// Invoke starts an ordinary conversational turn on an existing session (or
// resumes that session's active agent run) and awaits its terminal result --
// the session page's follow-up prompts. identityLinkFlow ("device" or
// "authcode") is sent as identity_link_flow only when non-empty, so the
// orchestrator's own default applies otherwise. Never returns an error: every
// failure is a StatusFailed result.
func (c *Client) Invoke(ctx context.Context, request, sessionID, identityLinkFlow string, hooks PollHooks) InvokeResult {
	body := map[string]any{"request": request, "session_id": sessionID}
	if identityLinkFlow != "" {
		body["identity_link_flow"] = identityLinkFlow
	}
	res, err := c.postInvoke(ctx, body, nil, "")
	if err != nil {
		return InvokeResult{Status: StatusFailed, Error: fmt.Sprintf("/invoke unreachable: %v", err)}
	}
	text := readBody(res)
	if !ok(res) {
		return InvokeResult{Status: StatusFailed, Error: fmt.Sprintf("/invoke rejected the request: %d %s", res.StatusCode, text)}
	}
	var accepted struct {
		ID string `json:"id"`
	}
	if err := json.Unmarshal([]byte(text), &accepted); err != nil {
		return InvokeResult{Status: StatusFailed, Error: fmt.Sprintf("/invoke returned an unexpected body: %s", text)}
	}
	return c.Poll(ctx, accepted.ID, hooks)
}

type invokePollBody struct {
	Status              string          `json:"status"`
	Result              json.RawMessage `json:"result"`
	Error               *string         `json:"error"`
	IdentityLinkPending bool            `json:"identityLinkPending"`
	IdentityLink        *IdentityLink   `json:"identityLink"`
	RemoteControlURL    string          `json:"remoteControlUrl"`
	Outcome             json.RawMessage `json:"outcome"`
}

// Poll polls GET /invoke/:id until the turn is terminal, the budget runs out,
// or the orchestrator stays unreachable. Never returns an error for a
// transport failure.
func (c *Client) Poll(ctx context.Context, id string, hooks PollHooks) InvokeResult {
	deadline := c.o.Now().Add(c.o.PollTimeout)
	announcedRunning, announcedRC := false, false
	var pollErr error
	consecutive := 0
	for c.o.Now().Before(deadline) {
		if err := c.o.Sleep(ctx, c.o.PollInterval); err != nil {
			return InvokeResult{Status: StatusFailed, Error: fmt.Sprintf("/invoke/%s poll abandoned: %v", id, err)}
		}
		// The SAME failure postInvoke retries, on the other half of the
		// conversation. The pod exits ~1s after SIGTERM while kube-proxy
		// applies endpoint changes at most once a second, so a poll sent into
		// that gap reaches an address with nothing behind it. Retried, the
		// next poll lands on the new pod, which does not know this id and
		// answers 404: a reported failure rather than silence.
		res, err := c.do(ctx, http.MethodGet, "/invoke/"+EncodeURIComponent(id), nil, nil)
		if err != nil {
			// Bounded to a few CONSECUTIVE failures, deliberately not to the
			// deadline: the gateway holds a relay the whole time, and
			// retrying to the deadline on a dead orchestrator starves the
			// NEXT trigger.
			pollErr = err
			consecutive++
			if consecutive > PollNetworkRetryLimit || ctx.Err() != nil {
				break
			}
			continue
		}
		pollErr, consecutive = nil, 0
		text := readBody(res)
		if !ok(res) {
			return InvokeResult{Status: StatusFailed, Error: fmt.Sprintf("/invoke/%s poll failed: %d", id, res.StatusCode)}
		}
		var polled invokePollBody
		if err := json.Unmarshal([]byte(text), &polled); err != nil {
			return InvokeResult{Status: StatusFailed, Error: fmt.Sprintf("/invoke/%s poll returned non-JSON: %s", id, text)}
		}
		// Independent of status: the agent can surface this mid-run, on the
		// same poll that turns out to be terminal.
		if !announcedRC && polled.RemoteControlURL != "" {
			announcedRC = true
			if hooks.OnRemoteControlURL != nil {
				hooks.OnRemoteControlURL(ctx, polled.RemoteControlURL)
			}
		}
		switch polled.Status {
		case StatusSucceeded:
			r := InvokeResult{
				Status:              StatusSucceeded,
				Result:              resultString(polled.Result),
				IdentityLinkPending: polled.IdentityLinkPending,
				IdentityLink:        polled.IdentityLink,
			}
			// Object only: an array or scalar can't be a run event's
			// body.outcome (triggers read it as a map in CEL).
			var outcome map[string]any
			if len(polled.Outcome) > 0 && json.Unmarshal(polled.Outcome, &outcome) == nil && outcome != nil {
				r.Outcome = outcome
			}
			return r
		case StatusFailed:
			msg := "orchestrator turn failed"
			if polled.Error != nil {
				msg = *polled.Error
			}
			return InvokeResult{Status: StatusFailed, Error: msg}
		}
		// Pending: announce "running" once the turn is past its auth pre-flight.
		if !announcedRunning && !polled.IdentityLinkPending {
			announcedRunning = true
			if hooks.OnRunning != nil {
				hooks.OnRunning(ctx)
			}
		}
	}
	// Distinguished from a budget expiry: "we never reached it" and "it never
	// finished" have different fixes, and the comment the caller posts is the
	// only place anyone sees either.
	if pollErr != nil {
		return InvokeResult{Status: StatusFailed, Error: fmt.Sprintf(
			"/invoke/%s unreachable after %d consecutive poll failures: %v", id, PollNetworkRetryLimit, pollErr)}
	}
	return InvokeResult{Status: StatusTimedOut, Error: fmt.Sprintf("no terminal result within %dms", c.o.PollTimeout.Milliseconds())}
}

// resultString is the TS `typeof result === "string" ? result :
// JSON.stringify(result)`: a string as itself, anything else as compact JSON,
// absent as "".
func resultString(raw json.RawMessage) string {
	if len(raw) == 0 {
		return ""
	}
	var s string
	if json.Unmarshal(raw, &s) == nil {
		return s
	}
	var buf bytes.Buffer
	if json.Compact(&buf, raw) == nil {
		return buf.String()
	}
	return string(raw)
}

// ParseAcceptedTrigger reads the accepted response's `trigger` (already
// decoded from JSON). Missing or wrongly-typed fields read as empty; params
// keep string values only and are nil when absent (an engine predating
// docs/adr/0052).
func ParseAcceptedTrigger(raw any) *AcceptedTrigger {
	t, _ := raw.(map[string]any)
	out := &AcceptedTrigger{}
	out.Name, _ = t["name"].(string)
	out.SessionID, _ = t["sessionId"].(string)
	if reply, isObj := t["reply"].(map[string]any); isObj {
		if b, err := json.Marshal(reply); err == nil {
			var r catalog.RenderedReply
			if json.Unmarshal(b, &r) == nil {
				out.Reply = &r
			}
		}
	}
	if params, isObj := t["params"].(map[string]any); isObj {
		out.Params = map[string]string{}
		for k, v := range params {
			if s, isStr := v.(string); isStr {
				out.Params[k] = s
			}
		}
	}
	if oc, isObj := t["onComplete"].(map[string]any); isObj {
		out.OnComplete = parseOnComplete(oc)
	}
	return out
}

// parseOnComplete reads onComplete as the engine echoed it. A malformed
// waitUntilClosed / waitForChecks / serialize / inFlight is dropped rather
// than half-parsed -- the gateway then emits straight away, the behaviour
// without the hold (docs/adr/0055 §2). A waitForChecks.timeoutMinutes that is
// not an integer 1-360 is dropped on its own (the hold keeps its 60-minute
// default): the engine rejects one, so it should never arrive.
func parseOnComplete(oc map[string]any) *catalog.EventTriggerOnComplete {
	emitTo, _ := oc["emitTo"].(string)
	if emitTo == "" {
		return nil
	}
	str := func(m map[string]any, k string) string { s, _ := m[k].(string); return s }
	out := &catalog.EventTriggerOnComplete{EmitTo: emitTo}
	if w, isObj := oc["waitUntilClosed"].(map[string]any); isObj {
		if r, n := str(w, "repositoryParam"), str(w, "numberParam"); r != "" && n != "" {
			out.WaitUntilClosed = &catalog.OnCompleteWaitUntilClosed{RepositoryParam: r, NumberParam: n}
		}
	}
	if c, isObj := oc["waitForChecks"].(map[string]any); isObj {
		if r, n := str(c, "repositoryParam"), str(c, "numberParam"); r != "" && n != "" {
			wfc := &catalog.OnCompleteWaitForChecks{RepositoryParam: r, NumberParam: n}
			if f, isNum := c["timeoutMinutes"].(float64); isNum && f == float64(int(f)) &&
				f >= catalog.WaitForChecksMinMinutes && f <= catalog.WaitForChecksMaxMinutes {
				m := int(f)
				wfc.TimeoutMinutes = &m
			}
			out.WaitForChecks = wfc
		}
	}
	if s, isObj := oc["serialize"].(map[string]any); isObj {
		if g, k := str(s, "group"), str(s, "keyParam"); g != "" && k != "" {
			out.Serialize = &catalog.OnCompleteSerialize{Group: g, KeyParam: k}
		}
	}
	// Malformed, it is dropped: the event then carries no inFlight, which
	// routes like an unknown board -- to the coordinator.
	if f, isObj := oc["inFlight"].(map[string]any); isObj {
		if r, n := str(f, "repositoryParam"), str(f, "numberParam"); r != "" && n != "" {
			inflight := &catalog.OnCompleteInFlight{RepositoryParam: r, NumberParam: n}
			if labels, isArr := f["issueLabels"].([]any); isArr {
				for _, l := range labels {
					if s, isStr := l.(string); isStr && s != "" {
						inflight.IssueLabels = append(inflight.IssueLabels, s)
					}
				}
			}
			out.InFlight = inflight
		}
	}
	// Only a real true starts a new segment.
	out.NewSegment = oc["newSegment"] == true
	return out
}

// EncodeURIComponent is JavaScript's encodeURIComponent: everything but
// A-Z a-z 0-9 - _ . ! ~ * ' ( ) is percent-encoded as UTF-8.
func EncodeURIComponent(s string) string {
	const hexDigits = "0123456789ABCDEF"
	var b strings.Builder
	for i := 0; i < len(s); i++ {
		c := s[i]
		if c >= 'A' && c <= 'Z' || c >= 'a' && c <= 'z' || c >= '0' && c <= '9' || strings.IndexByte("-_.!~*'()", c) >= 0 {
			b.WriteByte(c)
			continue
		}
		b.WriteByte('%')
		b.WriteByte(hexDigits[c>>4])
		b.WriteByte(hexDigits[c&15])
	}
	return b.String()
}
