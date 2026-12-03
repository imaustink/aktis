package server

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/codes"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"

	"github.com/aktisai/orchestrator/engines/temporal/internal/catalog"
	"github.com/aktisai/orchestrator/engines/temporal/internal/integrationgw/claudeauth"
	"github.com/aktisai/orchestrator/engines/temporal/internal/integrationgw/connections"
	"github.com/aktisai/orchestrator/engines/temporal/internal/integrationgw/idlink"
	"github.com/aktisai/orchestrator/engines/temporal/internal/integrationgw/orchestrator"
	"github.com/aktisai/orchestrator/engines/temporal/internal/integrationgw/sessionpage"
	"github.com/aktisai/orchestrator/engines/temporal/internal/rbac"
)

// --- POST /webhooks/:source routing ----------------------------------------

func TestHealthz(t *testing.T) {
	h := start(t)
	res := h.do(http.MethodGet, "/healthz", nil, "")
	require.Equal(t, http.StatusOK, res.StatusCode)
	require.Equal(t, "ok", readAll(t, res))
}

func TestWebhook404sAnUnknownOrCronSourceWithoutReadingASecret(t *testing.T) {
	h := start(t)
	for _, name := range []string{"nope", "nightly", "NOT_A_K8S_NAME", "pr-conflicts", "%E2%9C"} {
		res := h.do(http.MethodPost, "/webhooks/"+name, nil, "{}")
		require.Equal(t, http.StatusNotFound, res.StatusCode, name)
	}
	require.Zero(t, h.secrets.readCount())
	require.Empty(t, h.orch.submitted())
}

func TestWebhook404sEverythingWhenNoEventSourcesAreConfigured(t *testing.T) {
	h := start(t, func(o *Options) { o.EventSources = nil })
	require.Equal(t, http.StatusNotFound, h.postGithub(githubPayload(), postOpts{}).StatusCode)
}

func TestUnknownRoutesAndMethods404(t *testing.T) {
	h := start(t)
	require.Equal(t, http.StatusNotFound, h.do(http.MethodGet, "/nope", nil, "").StatusCode)
	require.Equal(t, http.StatusNotFound, h.do(http.MethodGet, "/webhooks/github", nil, "").StatusCode)
	require.Equal(t, http.StatusNotFound, h.do(http.MethodPost, "/healthz", nil, "").StatusCode)
	// The optional APIs are not wired up in the default harness.
	require.Equal(t, http.StatusNotFound, h.do(http.MethodPost, "/identity-link/github/start", nil, "").StatusCode)
	require.Equal(t, http.StatusNotFound, h.do(http.MethodGet, "/claude-auth/api/token", nil, "").StatusCode)
	require.Equal(t, http.StatusNotFound, h.do(http.MethodGet, "/connections", nil, "").StatusCode)
}

func TestRunSourceIsNotReachableOverHTTP(t *testing.T) {
	h := start(t)
	require.Equal(t, http.StatusNotFound, h.do(http.MethodPost, "/webhooks/runs", nil, "{}").StatusCode)
	require.Equal(t, http.StatusNotFound, h.do(http.MethodPost, "/events/runs/tick", map[string]string{"authorization": "Bearer aaa.runs.sig"}, "").StatusCode)
	require.Empty(t, h.orch.submitted())
}

// --- webhook verification (hmacSha256) -------------------------------------

func TestHMAC401sAMissingSignatureBeforeAnythingElse(t *testing.T) {
	h := start(t)
	require.Equal(t, http.StatusUnauthorized, h.postGithub(githubPayload(), postOpts{signature: noSignature}).StatusCode)
	h.settle()
	require.Empty(t, h.orch.prefilters)
	require.Empty(t, h.resolver.resolved())
	require.Empty(t, h.orch.submitted())
	require.Contains(t, h.log(), "webhook github: rejected, verification failed (missing x-hub-signature-256)")
}

func TestHMAC401sABadSignature(t *testing.T) {
	h := start(t)
	res := h.postGithub(githubPayload(), postOpts{signature: ptr("sha256=" + hmacHex("gh-secret", "tampered"))})
	require.Equal(t, http.StatusUnauthorized, res.StatusCode)
	h.settle()
	require.Empty(t, h.orch.submitted())
	// Re-read once, forced, before rejecting.
	require.Equal(t, []secretRead{{"gh", "secret", false}, {"gh", "secret", true}}, h.secrets.reads)
}

func TestHMAC401sWhenTheSecretIsMissing(t *testing.T) {
	h := start(t)
	res := h.do(http.MethodPost, "/webhooks/nokey", map[string]string{"x-sig": hmacHex("", "{}")}, "{}")
	require.Equal(t, http.StatusUnauthorized, res.StatusCode)
	h.settle()
	require.Empty(t, h.orch.submitted())
}

func TestHMACAcceptsAJustRotatedSecret(t *testing.T) {
	h := start(t)
	h.secrets.get = func(name, key string, refresh bool) (string, bool) {
		if name == "gh" && key == "secret" {
			if refresh {
				return "rotated", true
			}
			return "gh-secret", true
		}
		return "", false
	}
	body := mustJSON(githubPayload())
	res := h.postGithub(githubPayload(), postOpts{signature: ptr("sha256=" + hmacHex("rotated", body))})
	require.Equal(t, http.StatusAccepted, res.StatusCode)
}

func TestHMACValidSignature202sAndBuildsTheEnvelope(t *testing.T) {
	h := start(t)
	res := h.postGithub(githubPayload(), postOpts{headers: map[string]string{
		"authorization": "Bearer leak", "cookie": "session=leak", "X-Custom": "kept",
	}})
	require.Equal(t, http.StatusAccepted, res.StatusCode)
	require.Empty(t, readAll(t, res))
	submits := h.orch.submitted()
	require.Len(t, submits, 1)
	e := submits[0].envelope
	require.Equal(t, "github", e.Source)
	require.Equal(t, "webhook", e.Kind)
	require.Equal(t, "delivery-123", e.ID)
	require.Equal(t, githubPayload(), e.Body)
	require.Regexp(t, `^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}Z$`, e.Time)
	require.Equal(t, "pull_request", e.Headers["x-github-event"])
	require.Equal(t, "kept", e.Headers["x-custom"])
	require.NotEmpty(t, e.Headers["host"])
	for _, dropped := range []string{"x-hub-signature-256", "authorization", "cookie"} {
		require.NotContains(t, e.Headers, dropped)
	}

	// The accepted event's run starts after the answer, as its workflow.
	h.settle()
	started := h.runs.all()
	require.Len(t, started, 1)
	require.Equal(t, "inv-1", started[0].InvocationID)
	require.Equal(t, "github-review", started[0].Trigger.Name)
	require.Equal(t, e, started[0].Envelope)
	require.Equal(t, submits[0].traceparent, started[0].Traceparent)
	require.Equal(t, &orchestrator.SenderClaims{Login: "alice"}, started[0].Sender)
}

func TestWebhookDeliveryIDFallsBackToAUUID(t *testing.T) {
	h := start(t)
	h.postGithub(githubPayload(), postOpts{headers: map[string]string{"x-github-delivery": ""}})
	require.Regexp(t, `^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$`, h.orch.submitted()[0].envelope.ID)
}

func TestWebhookBodyOverTheLimitIs413(t *testing.T) {
	h := start(t)
	body := strings.Repeat("a", MaxWebhookBodyBytes+1)
	res := h.do(http.MethodPost, "/webhooks/plain", map[string]string{"x-sig": hmacHex("gh-secret", body)}, body)
	require.Equal(t, http.StatusRequestEntityTooLarge, res.StatusCode)
	require.True(t, res.Close || strings.EqualFold(res.Header.Get("Connection"), "close"))
	require.Empty(t, h.orch.submitted())
	require.Zero(t, h.secrets.readCount(), "nothing is verified past the limit")
}

func TestWebhookBodyAtTheLimitIsRead(t *testing.T) {
	h := start(t)
	body := strings.Repeat("a", MaxWebhookBodyBytes)
	res := h.do(http.MethodPost, "/webhooks/plain", map[string]string{"x-sig": hmacHex("gh-secret", body)}, body)
	require.Equal(t, http.StatusAccepted, res.StatusCode)
}

// --- webhook verification (slackV0) ----------------------------------------

func (h *harness) slackPost(payload any, tsOffset int64, secret string) *http.Response {
	body := mustJSON(payload)
	ts := strconv.FormatInt(time.Now().Unix()+tsOffset, 10)
	return h.do(http.MethodPost, "/webhooks/slack", map[string]string{
		"content-type":              "application/json",
		"x-slack-request-timestamp": ts,
		"x-slack-signature":         "v0=" + hmacHex(secret, "v0:"+ts+":"+body),
	}, body)
}

func TestSlackAnswersURLVerificationSynchronously(t *testing.T) {
	h := start(t)
	res := h.slackPost(map[string]any{"type": "url_verification", "challenge": "chal-42"}, 0, "slack-secret")
	require.Equal(t, http.StatusOK, res.StatusCode)
	require.Equal(t, "application/json", res.Header.Get("Content-Type"))
	require.JSONEq(t, `{"challenge":"chal-42"}`, readAll(t, res))
	h.settle()
	require.Empty(t, h.orch.submitted())
}

func TestSlackDoesNotAnswerAURLVerificationItCannotVerify(t *testing.T) {
	h := start(t)
	res := h.slackPost(map[string]any{"type": "url_verification", "challenge": "chal-42"}, 0, "wrong")
	require.Equal(t, http.StatusUnauthorized, res.StatusCode)
}

func TestSlack401sAStaleTimestamp(t *testing.T) {
	h := start(t)
	require.Equal(t, http.StatusUnauthorized, h.slackPost(map[string]any{"type": "event_callback"}, -301, "slack-secret").StatusCode)
	h.settle()
	require.Empty(t, h.orch.submitted())
}

func TestSlackRelaysAVerifiedEventWithoutTheSignatureHeader(t *testing.T) {
	h := start(t)
	require.Equal(t, http.StatusAccepted, h.slackPost(map[string]any{"type": "event_callback", "event": map[string]any{"text": "hi"}}, 0, "slack-secret").StatusCode)
	s := h.orch.submitted()
	require.Len(t, s, 1)
	require.Equal(t, map[string]any{"type": "event_callback", "event": map[string]any{"text": "hi"}}, s[0].envelope.Body)
	require.NotContains(t, s[0].envelope.Headers, "x-slack-signature")
	require.Contains(t, s[0].envelope.Headers, "x-slack-request-timestamp")
	// A source without `sender` forwards no login.
	require.Nil(t, s[0].sender)
}

// --- webhook verification (bearer) -----------------------------------------

func TestBearerDefaultAuthorizationHeader(t *testing.T) {
	h := start(t)
	post := func(auth string) int {
		return h.do(http.MethodPost, "/webhooks/ci", map[string]string{"authorization": auth, "content-type": "text/plain"}, "build ok").StatusCode
	}
	require.Equal(t, http.StatusUnauthorized, post("Bearer wrong"))
	require.Equal(t, http.StatusUnauthorized, post("ci-token"))
	require.Equal(t, http.StatusAccepted, post("Bearer ci-token"))
	s := h.orch.submitted()
	require.Len(t, s, 1)
	require.Equal(t, map[string]any{"text": "build ok"}, s[0].envelope.Body)
	require.NotContains(t, s[0].envelope.Headers, "authorization")
}

func TestBearerCustomHeaderIsDroppedFromTheEnvelope(t *testing.T) {
	h := start(t)
	res := h.do(http.MethodPost, "/webhooks/ci-custom", map[string]string{
		"x-ci-token": "ci-token", "content-type": "application/x-www-form-urlencoded",
	}, "status=green")
	require.Equal(t, http.StatusAccepted, res.StatusCode)
	s := h.orch.submitted()
	require.Equal(t, map[string]any{"status": "green"}, s[0].envelope.Body)
	require.NotContains(t, s[0].envelope.Headers, "x-ci-token")
}

// --- sender verification ---------------------------------------------------

func TestSenderForwardsAVerifiedLoginWithRepoContext(t *testing.T) {
	h := start(t)
	h.postGithub(githubPayload(), postOpts{})
	calls := h.resolver.resolved()
	require.Len(t, calls, 1)
	require.Equal(t, "alice", calls[0].login)
	require.False(t, calls[0].isBot)
	require.Equal(t, "acme", calls[0].repo.Owner)
	require.Equal(t, "widgets", calls[0].repo.Repo)
	s := h.orch.submitted()
	require.Equal(t, &orchestrator.SenderClaims{Login: "alice"}, s[0].sender)
	require.Equal(t, map[string]any{"login": "alice", "isBot": false}, s[0].envelope.Sender)
	require.Equal(t, "acme/widgets", s[0].envelope.Repository)
}

func TestSenderDropsABotAuthoredEvent(t *testing.T) {
	h := start(t)
	p := githubPayload()
	p["sender"] = map[string]any{"login": "agent-controller[bot]", "type": "Bot"}
	require.Equal(t, http.StatusAccepted, h.postGithub(p, postOpts{}).StatusCode)
	require.Empty(t, h.resolver.resolved())
	require.Empty(t, h.orch.submitted())
	require.Contains(t, h.log(), "webhook github event delivery-123: dropped (sender agent-controller[bot] is a bot)")
}

func TestSenderDropsAnUnresolvedSender(t *testing.T) {
	h := start(t)
	p := githubPayload()
	p["sender"] = map[string]any{"login": "mallory", "type": "User"}
	require.Equal(t, http.StatusAccepted, h.postGithub(p, postOpts{}).StatusCode)
	require.Len(t, h.resolver.resolved(), 1)
	require.Empty(t, h.orch.submitted())
	require.Contains(t, h.log(), "dropped (sender mallory not verified by provider github)")
}

func TestSenderDropsAnEventWhoseLoginCannotBeEvaluated(t *testing.T) {
	h := start(t)
	require.Equal(t, http.StatusAccepted, h.postGithub(map[string]any{"action": "ping"}, postOpts{}).StatusCode)
	require.Empty(t, h.orch.submitted())
	require.Contains(t, h.log(), "dropped (sender.loginFrom failed")
}

func TestSourceWithoutSenderForwardsNoLogin(t *testing.T) {
	h := start(t)
	body := mustJSON(githubPayload())
	h.do(http.MethodPost, "/webhooks/plain", map[string]string{"content-type": "application/json", "x-sig": hmacHex("gh-secret", body)}, body)
	require.Empty(t, h.resolver.resolved())
	s := h.orch.submitted()
	require.Len(t, s, 1)
	require.Nil(t, s[0].sender)
	require.Equal(t, map[string]any{}, s[0].envelope.Sender)
	require.Equal(t, "", s[0].envelope.Repository)
	// Never prefiltered, never compiled: every delivery goes to the orchestrator.
	require.Empty(t, h.orch.prefilters)
	require.Empty(t, h.orch.compileCalls())
}

// --- sender lookups are skipped for deliveries no trigger could match ------

func TestPrefilterGetsThePreliminaryEnvelopeAndTheSendersExpressions(t *testing.T) {
	h := start(t)
	h.postGithub(githubPayload(), postOpts{})
	require.Len(t, h.orch.prefilters, 1)
	call := h.orch.prefilters[0]
	require.Equal(t, map[string]any{}, call.envelope.Sender)
	require.Equal(t, "", call.envelope.Repository)
	require.Equal(t, "github", call.envelope.Source)
	require.Equal(t, orchestrator.SenderExpressions{
		LoginFrom:      "body.sender.login",
		IsBotFrom:      `body.sender.type == "Bot"`,
		RepositoryFrom: "body.repository.full_name",
	}, call.sender)
}

func TestPrefilterCouldMatchFalseSkipsTheResolverAndTheRelay(t *testing.T) {
	h := start(t)
	h.orch.prefilter = func(catalog.Envelope, *orchestrator.SenderExpressions) (orchestrator.PrefilterResult, error) {
		return orchestrator.PrefilterResult{CouldMatch: false}, nil
	}
	res := h.postGithub(map[string]any{"ref": "refs/heads/main", "repository": map[string]any{"full_name": "acme/widgets"}, "sender": map[string]any{"login": "alice", "type": "User"}},
		postOpts{headers: map[string]string{"x-github-event": "push"}})
	require.Equal(t, http.StatusAccepted, res.StatusCode)
	require.Empty(t, h.resolver.resolved())
	require.Empty(t, h.orch.submitted())
	require.Contains(t, h.log(), "webhook github event delivery-123: no trigger could match (ignored before sender lookup)")
}

func TestPrefilterFailureDropsTheDelivery(t *testing.T) {
	h := start(t)
	h.orch.prefilter = func(catalog.Envelope, *orchestrator.SenderExpressions) (orchestrator.PrefilterResult, error) {
		return orchestrator.PrefilterResult{}, errors.New("/events/prefilter unreachable: ECONNREFUSED")
	}
	require.Equal(t, http.StatusAccepted, h.postGithub(githubPayload(), postOpts{}).StatusCode)
	require.Empty(t, h.resolver.resolved())
	require.Empty(t, h.orch.submitted())
	require.Contains(t, h.log(), "dropped (/events/prefilter unreachable: ECONNREFUSED)")
}

func TestPrefilterWrongCELTypeDropsTheDelivery(t *testing.T) {
	h := start(t)
	h.orch.prefilter = func(catalog.Envelope, *orchestrator.SenderExpressions) (orchestrator.PrefilterResult, error) {
		return orchestrator.PrefilterResult{CouldMatch: true, Sender: map[string]orchestrator.CelResult{
			"loginFrom": {OK: true, Type: "int", Value: "42"},
			"isBotFrom": {OK: true, Type: "bool", Value: false},
		}}, nil
	}
	h.postGithub(githubPayload(), postOpts{})
	require.Empty(t, h.resolver.resolved())
	require.Contains(t, h.log(), "dropped (sender.loginFrom is not a non-empty string)")
}

func TestSenderTypeChecks(t *testing.T) {
	for _, tc := range []struct {
		name    string
		results map[string]orchestrator.CelResult
		reason  string
	}{
		{"isBot not a bool", map[string]orchestrator.CelResult{
			"loginFrom": {OK: true, Type: "string", Value: "alice"}, "isBotFrom": {OK: true, Type: "string", Value: "no"},
		}, "sender.isBotFrom is not a bool"},
		{"isBot failed", map[string]orchestrator.CelResult{
			"loginFrom": {OK: true, Type: "string", Value: "alice"}, "isBotFrom": {Error: "boom"},
		}, "sender.isBotFrom failed: boom"},
		{"repository not a string", map[string]orchestrator.CelResult{
			"loginFrom": {OK: true, Type: "string", Value: "alice"}, "isBotFrom": {OK: true, Type: "bool", Value: false},
			"repositoryFrom": {OK: true, Type: "int", Value: "4"},
		}, "sender.repositoryFrom is not a string"},
		{"repository not evaluated", map[string]orchestrator.CelResult{
			"loginFrom": {OK: true, Type: "string", Value: "alice"}, "isBotFrom": {OK: true, Type: "bool", Value: false},
		}, "sender.repositoryFrom failed: not evaluated"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := start(t)
			h.orch.prefilter = func(catalog.Envelope, *orchestrator.SenderExpressions) (orchestrator.PrefilterResult, error) {
				return orchestrator.PrefilterResult{CouldMatch: true, Sender: tc.results}, nil
			}
			require.Equal(t, http.StatusAccepted, h.postGithub(githubPayload(), postOpts{}).StatusCode)
			require.Empty(t, h.orch.submitted())
			require.Contains(t, h.log(), "dropped ("+tc.reason+")")
		})
	}
}

func TestAccountIDMustBeANonEmptyStringOrInt(t *testing.T) {
	h := start(t)
	h.orch.prefilter = func(catalog.Envelope, *orchestrator.SenderExpressions) (orchestrator.PrefilterResult, error) {
		return orchestrator.PrefilterResult{CouldMatch: true, Sender: map[string]orchestrator.CelResult{
			"loginFrom": {OK: true, Type: "string", Value: "alice"}, "isBotFrom": {OK: true, Type: "bool", Value: false},
			"repositoryFrom": {OK: true, Type: "string", Value: "acme/widgets"}, "accountIdFrom": {OK: true, Type: "double", Value: 1.5},
		}}, nil
	}
	require.Equal(t, http.StatusAccepted, h.postIDs().StatusCode)
	require.Empty(t, h.orch.submitted())
	require.Contains(t, h.log(), "dropped (sender.accountIdFrom is not a non-empty string or integer)")
}

// --- a source whose sender CEL does not compile is served as unknown (404) --

func TestCompileErrors404BeforeReadingTheBody(t *testing.T) {
	h := start(t)
	h.orch.compile = func([]string) (map[string]string, error) {
		return map[string]string{"body.sender.login": "Syntax error"}, nil
	}
	require.Equal(t, http.StatusNotFound, h.postGithub(githubPayload(), postOpts{}).StatusCode)
	require.Empty(t, h.orch.prefilters)
	require.Empty(t, h.orch.submitted())
	require.Zero(t, h.secrets.readCount())
	require.Contains(t, h.log(), "webhook github: sender expression does not compile, routes 404 (Syntax error)")
}

func TestCompileAsksOncePerDistinctExpression(t *testing.T) {
	h := start(t)
	h.postGithub(githubPayload(), postOpts{})
	h.postGithub(githubPayload(), postOpts{})
	require.Len(t, h.orch.submitted(), 2)
	calls := h.orch.compileCalls()
	require.Len(t, calls, 1)
	require.Equal(t, []string{"body.sender.login", `body.sender.type == "Bot"`, "body.repository.full_name"}, calls[0])
}

type fakeClock struct {
	mu  sync.Mutex
	now time.Time
}

func (c *fakeClock) Now() time.Time { c.mu.Lock(); defer c.mu.Unlock(); return c.now }
func (c *fakeClock) Advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = c.now.Add(d)
}

func TestCompileFailureServesTheSourceAndAsksAgainAfterTheBackoff(t *testing.T) {
	clock := &fakeClock{now: time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)}
	h := start(t, func(o *Options) { o.Now = clock.Now })
	first := true
	h.orch.compile = func([]string) (map[string]string, error) {
		if first {
			first = false
			return nil, errors.New("/events/compile unreachable: ECONNREFUSED")
		}
		return map[string]string{}, nil
	}
	require.Equal(t, http.StatusAccepted, h.postGithub(githubPayload(), postOpts{}).StatusCode)
	require.Len(t, h.orch.submitted(), 1)
	require.NotEmpty(t, h.orch.prefilters)
	require.Contains(t, h.log(), "webhook github: could not check its sender CEL (/events/compile unreachable: ECONNREFUSED); serving it, each delivery is still evaluated")
	clock.Advance(10 * time.Second)
	h.postGithub(githubPayload(), postOpts{})
	require.Len(t, h.orch.compileCalls(), 2)
}

func TestCompileOutageMakesAtMostOneCallPerBackoffWindow(t *testing.T) {
	clock := &fakeClock{now: time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)}
	h := start(t, func(o *Options) { o.Now = clock.Now })
	h.orch.compile = func([]string) (map[string]string, error) {
		return nil, errors.New("/events/compile unreachable: ECONNREFUSED")
	}
	for range 5 {
		require.Equal(t, http.StatusAccepted, h.postGithub(githubPayload(), postOpts{}).StatusCode)
		clock.Advance(time.Second)
	}
	require.Len(t, h.orch.compileCalls(), 1)
	clock.Advance(5 * time.Second)
	require.Equal(t, http.StatusAccepted, h.postGithub(githubPayload(), postOpts{}).StatusCode)
	require.Len(t, h.orch.compileCalls(), 2)
}

func TestCompileOutageStill404sAKnownBrokenExpression(t *testing.T) {
	// github-ids shares github's (broken) login expression and adds one of
	// its own. With the orchestrator then unreachable, the new expression
	// can't be checked, but the known-broken one still decides: 404, during
	// the backoff as well, with no further calls.
	clock := &fakeClock{now: time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)}
	h := start(t, func(o *Options) { o.Now = clock.Now })
	first := true
	h.orch.compile = func([]string) (map[string]string, error) {
		if first {
			first = false
			return map[string]string{"body.sender.login": "Syntax error"}, nil
		}
		return nil, errors.New("/events/compile unreachable: ECONNREFUSED")
	}
	require.Equal(t, http.StatusNotFound, h.postGithub(githubPayload(), postOpts{}).StatusCode)
	require.Equal(t, http.StatusNotFound, h.postGithub(githubPayload(), postOpts{source: "github-ids"}).StatusCode)
	require.Len(t, h.orch.compileCalls(), 2)
	clock.Advance(time.Second)
	require.Equal(t, http.StatusNotFound, h.postGithub(githubPayload(), postOpts{source: "github-ids"}).StatusCode)
	require.Len(t, h.orch.compileCalls(), 2, "no call during the backoff")
	require.Empty(t, h.orch.submitted())
}

func TestCompileNegativeVerdictIsRecheckedAfterItsTTL(t *testing.T) {
	clock := &fakeClock{now: time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)}
	h := start(t, func(o *Options) { o.Now = clock.Now })
	first := true
	h.orch.compile = func([]string) (map[string]string, error) {
		if first {
			first = false
			return map[string]string{"body.sender.login": "undeclared reference to 'body'"}, nil
		}
		return map[string]string{}, nil
	}
	require.Equal(t, http.StatusNotFound, h.postGithub(githubPayload(), postOpts{}).StatusCode)
	clock.Advance(59 * time.Second)
	require.Equal(t, http.StatusNotFound, h.postGithub(githubPayload(), postOpts{}).StatusCode)
	require.Len(t, h.orch.compileCalls(), 1)
	clock.Advance(time.Second)
	require.Equal(t, http.StatusAccepted, h.postGithub(githubPayload(), postOpts{}).StatusCode)
	calls := h.orch.compileCalls()
	require.Len(t, calls, 2)
	// Only the expression with the expired negative verdict is asked again.
	require.Equal(t, []string{"body.sender.login"}, calls[1])
	require.Len(t, h.orch.submitted(), 1)
}

// --- /invoke outcomes (the answer; the run itself is its workflow's) -------

func TestRelayIgnoredStartsNoRun(t *testing.T) {
	h := start(t)
	h.orch.submit = func(catalog.Envelope) (orchestrator.EventSubmitResult, error) {
		return orchestrator.EventSubmitResult{Kind: orchestrator.SubmitIgnored}, nil
	}
	require.Equal(t, http.StatusAccepted, h.postGithub(githubPayload(), postOpts{}).StatusCode)
	h.settle()
	require.Contains(t, h.log(), "no trigger matched (ignored)")
	require.Empty(t, h.runs.all())
	require.Empty(t, h.gh.posted())
}

func TestRelayRejectedStartsNoRun(t *testing.T) {
	h := start(t)
	h.orch.submit = func(catalog.Envelope) (orchestrator.EventSubmitResult, error) {
		return orchestrator.EventSubmitResult{Kind: orchestrator.SubmitRejected, Error: "issueNumber did not render to a positive integer"}, nil
	}
	require.Equal(t, http.StatusAccepted, h.postGithub(githubPayload(), postOpts{}).StatusCode)
	h.settle()
	require.Contains(t, h.log(), "(422): issueNumber did not render")
	require.Empty(t, h.runs.all())
}

func TestRelayFailureIsStill202(t *testing.T) {
	h := start(t)
	h.orch.submit = func(catalog.Envelope) (orchestrator.EventSubmitResult, error) {
		return orchestrator.EventSubmitResult{}, errors.New("/invoke unreachable")
	}
	require.Equal(t, http.StatusAccepted, h.postGithub(githubPayload(), postOpts{}).StatusCode)
	h.settle()
	require.Contains(t, h.log(), "relay failed: /invoke unreachable")
	require.Empty(t, h.runs.all())
}

func TestRelayUnexpectedOutcomeIsReportedAndAnswered202(t *testing.T) {
	h := start(t)
	h.orch.submit = func(catalog.Envelope) (orchestrator.EventSubmitResult, error) {
		return orchestrator.EventSubmitResult{Kind: "weird"}, nil
	}
	require.Equal(t, http.StatusAccepted, h.postGithub(githubPayload(), postOpts{}).StatusCode)
	require.Contains(t, h.log(), "background error: event github/delivery-123: unexpected relay outcome")
}

// --- webhook sender -> delegated subject (docs/adr/0049 §5-§6) --------------

func idsPayload() map[string]any {
	p := githubPayload()
	p["sender"] = map[string]any{"login": "alice", "type": "User", "id": float64(583231)}
	return p
}

func (h *harness) postIDs() *http.Response {
	return h.postGithub(idsPayload(), postOpts{source: "github-ids", headers: map[string]string{"x-github-delivery": "delivery-ids"}})
}

func TestSenderSubjectClaims(t *testing.T) {
	for _, tc := range []struct {
		name     string
		find     func() ([]string, error)
		expected orchestrator.SenderClaims
	}{
		{"one linked subject", func() ([]string, error) { return []string{"openwebui:alice"}, nil },
			orchestrator.SenderClaims{Subject: "openwebui:alice", SubjectStatus: rbac.SenderSubjectLinked}},
		{"no linked subject", func() ([]string, error) { return nil, nil },
			orchestrator.SenderClaims{SubjectStatus: rbac.SenderSubjectUnlinked}},
		{"several linked subjects", func() ([]string, error) { return []string{"openwebui:a", "openwebui:b"}, nil },
			orchestrator.SenderClaims{SubjectStatus: rbac.SenderSubjectAmbiguous}},
		{"a failed lookup", func() ([]string, error) { return nil, errors.New("apiserver down") },
			orchestrator.SenderClaims{SubjectStatus: rbac.SenderSubjectUnavailable}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var asked [][2]string
			h := start(t, func(o *Options) {
				o.SenderSubjects = subjectsFunc(func(provider, accountID string) ([]string, error) {
					asked = append(asked, [2]string{provider, accountID})
					return tc.find()
				})
			})
			require.Equal(t, http.StatusAccepted, h.postIDs().StatusCode)
			require.Equal(t, [][2]string{{"github", "583231"}}, asked)
			want := tc.expected
			want.Login, want.AccountID = "alice", "583231"
			require.Equal(t, &want, h.orch.submitted()[0].sender)
		})
	}
}

func TestSenderSubjectIsUnavailableWithoutAStore(t *testing.T) {
	h := start(t)
	h.postIDs()
	require.Equal(t, &orchestrator.SenderClaims{Login: "alice", AccountID: "583231", SubjectStatus: rbac.SenderSubjectUnavailable}, h.orch.submitted()[0].sender)
}

func identityError(onIdentityError bool) orchestrator.EventSubmitResult {
	github := map[string]any{"repository": "acme/widgets", "issueNumber": 7}
	if onIdentityError {
		github["onIdentityError"] = true
	}
	raw, _ := json.Marshal(map[string]any{
		"status": "failed",
		"error": map[string]any{
			"code":    "identity_link_required",
			"message": "alice: link your GitHub account so swe can act as you: https://gw/connections",
			"trigger": map[string]any{"name": "review", "sessionId": "s", "reply": map[string]any{"github": github}},
		},
	})
	return orchestrator.EventSubmitResult{Kind: orchestrator.SubmitIdentityRequired, Identity: &orchestrator.IdentityErrorBody{
		Code: "identity_link_required", Message: "alice: link your GitHub account so swe can act as you: https://gw/connections", Raw: raw,
	}}
}

func TestIdentityErrorIs403WithTheEnginesBodyVerbatim(t *testing.T) {
	h := start(t, func(o *Options) {
		o.SenderSubjects = subjectsFunc(func(string, string) ([]string, error) { return nil, nil })
	})
	refusal := identityError(false)
	h.orch.submit = func(catalog.Envelope) (orchestrator.EventSubmitResult, error) { return refusal, nil }
	res := h.postIDs()
	require.Equal(t, http.StatusForbidden, res.StatusCode)
	require.Equal(t, "application/json", res.Header.Get("Content-Type"))
	require.JSONEq(t, string(refusal.Identity.Raw), readAll(t, res))
	h.settle()
	require.Empty(t, h.runs.all())
	require.Empty(t, h.gh.posted())
}

func TestIdentityErrorIsPostedOnTheIssueOnlyWhenTheTriggerOptsIn(t *testing.T) {
	h := start(t, func(o *Options) {
		o.SenderSubjects = subjectsFunc(func(string, string) ([]string, error) { return nil, nil })
	})
	h.orch.submit = func(catalog.Envelope) (orchestrator.EventSubmitResult, error) { return identityError(true), nil }
	require.Equal(t, http.StatusForbidden, h.postIDs().StatusCode)
	h.settle()
	require.Equal(t, []comment{{"acme", "widgets", 7, "alice: link your GitHub account so swe can act as you: https://gw/connections"}}, h.gh.posted())
}

// --- webhook trace context (docs/adr/0050 §4) ------------------------------

func TestWebhookContinuesTheSendersTraceElseANewOne(t *testing.T) {
	h := start(t)
	h.postGithub(githubPayload(), postOpts{headers: map[string]string{
		"x-github-delivery": "d-trace", "traceparent": "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01",
	}})
	h.postGithub(githubPayload(), postOpts{})
	s := h.orch.submitted()
	require.Regexp(t, `^00-4bf92f3577b34da6a3ce929d0e0e4736-[0-9a-f]{16}-01$`, s[0].traceparent)
	require.Regexp(t, `^00-[0-9a-f]{32}-[0-9a-f]{16}-01$`, s[1].traceparent)
	require.NotEqual(t, "4bf92f3577b34da6a3ce929d0e0e4736", s[1].traceparent[3:35])
}

// withExport turns span export on for one test, into an in-memory exporter.
func withExport(t *testing.T) *tracetest.InMemoryExporter {
	t.Setenv("OTEL_EXPORTER_OTLP_ENDPOINT", "http://127.0.0.1:1")
	exporter := tracetest.NewInMemoryExporter()
	tp := sdktrace.NewTracerProvider(sdktrace.WithSyncer(exporter))
	prev := otel.GetTracerProvider()
	otel.SetTracerProvider(tp)
	t.Cleanup(func() {
		otel.SetTracerProvider(prev)
		_ = tp.Shutdown(context.Background())
	})
	return exporter
}

func TestWebhookExportsOneServerSpanPerDelivery(t *testing.T) {
	exporter := withExport(t)
	h := start(t)
	h.postGithub(githubPayload(), postOpts{headers: map[string]string{"traceparent": "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"}})
	spans := exporter.GetSpans()
	require.Len(t, spans, 1)
	span := spans[0]
	require.Equal(t, "webhook delivery", span.Name)
	require.Equal(t, "4bf92f3577b34da6a3ce929d0e0e4736", span.SpanContext.TraceID().String())
	require.Equal(t, "00f067aa0ba902b7", span.Parent.SpanID().String())
	// The orchestrator's span must nest under an EXPORTED span.
	require.Equal(t, fmt.Sprintf("00-%s-%s-01", span.SpanContext.TraceID(), span.SpanContext.SpanID()), h.orch.submitted()[0].traceparent)
	attrs := map[string]any{}
	for _, kv := range span.Attributes {
		attrs[string(kv.Key)] = kv.Value.AsInterface()
	}
	require.Equal(t, "github", attrs["aktis.event_source"])
	require.Equal(t, "delivery-123", attrs["aktis.event_id"])
	require.Equal(t, "accepted", attrs["aktis.event.outcome"])
	require.Equal(t, int64(202), attrs["http.response.status_code"])
}

func TestWebhookRefusedDeliveryEndsInAnErrorSpan(t *testing.T) {
	exporter := withExport(t)
	h := start(t)
	raw := []byte(`{"status":"failed","error":{"code":"identity_link_required","message":"link your account"}}`)
	h.orch.submit = func(catalog.Envelope) (orchestrator.EventSubmitResult, error) {
		return orchestrator.EventSubmitResult{Kind: orchestrator.SubmitIdentityRequired, Identity: &orchestrator.IdentityErrorBody{
			Code: "identity_link_required", Message: "link your account", Raw: raw}}, nil
	}
	require.Equal(t, http.StatusForbidden, h.postGithub(githubPayload(), postOpts{}).StatusCode)
	spans := exporter.GetSpans()
	require.Len(t, spans, 1)
	require.Equal(t, codes.Error, spans[0].Status.Code)
	attrs := map[string]any{}
	for _, kv := range spans[0].Attributes {
		attrs[string(kv.Key)] = kv.Value.AsInterface()
	}
	require.Equal(t, "identity_link_required", attrs["error.type"])
	require.Equal(t, "identity_link_required", attrs["aktis.identity_error"])
	require.Equal(t, "identity-required", attrs["aktis.event.outcome"])
	require.Equal(t, int64(403), attrs["http.response.status_code"])
}

// --- POST /events/:source/tick (cron) --------------------------------------

func (h *harness) tick(name, auth string) int {
	headers := map[string]string{"content-type": "application/json"}
	if auth != "" {
		headers["authorization"] = auth
	}
	return h.do(http.MethodPost, "/events/"+name+"/tick", headers, `{"repo":"evil/evil"}`).StatusCode
}

func TestTick401sBeforeRevealingWhetherTheSourceExists(t *testing.T) {
	h := start(t)
	require.Equal(t, http.StatusUnauthorized, h.tick("nightly", ""))
	require.Equal(t, http.StatusUnauthorized, h.tick("nightly", "Bearer wrong"))
	require.Equal(t, http.StatusUnauthorized, h.tick("nightly", "Bearer aaa.unknown.sig"))
	require.Equal(t, http.StatusUnauthorized, h.tick("does-not-exist", "Bearer aaa.unknown.sig"))
	require.Equal(t, http.StatusUnauthorized, h.tick("nightly", nightlyToken))
	h.settle()
	require.Empty(t, h.orch.submitted())
	require.Contains(t, h.log(), "event tick rejected: bearer is not this source's ServiceAccount")
}

func TestTick401sAnotherSourcesServiceAccount(t *testing.T) {
	h := start(t)
	require.Equal(t, http.StatusUnauthorized, h.tick("nightly", "Bearer "+otherToken))
	require.Equal(t, http.StatusUnauthorized, h.tick("nightly", "Bearer aaa.wrongns.sig"))
	h.settle()
	require.Empty(t, h.orch.submitted())
}

func TestTick401sWithoutAnAuthenticatorOrNamespace(t *testing.T) {
	h := start(t, func(o *Options) { o.TickAuthenticator = nil })
	require.Equal(t, http.StatusUnauthorized, h.tick("nightly", "Bearer "+nightlyToken))
	h2 := start(t, func(o *Options) { o.TickNamespace = "" })
	require.Equal(t, http.StatusUnauthorized, h2.tick("nightly", "Bearer "+nightlyToken))
}

func TestTickNeverSendsAMalformedBearerOrNameToTheAuthenticator(t *testing.T) {
	var calls int
	h := start(t, func(o *Options) {
		o.TickAuthenticator = tickAuthFunc(func(string) (string, bool) { calls++; return "", false })
	})
	h.tick("nightly", "Bearer not-a-jwt")
	h.tick("nightly", "Basic aaa.nightly.sig")
	h.tick("Bad_Name", "Bearer "+nightlyToken)
	h.tick("%E2%9C", "Bearer "+nightlyToken)
	require.Zero(t, calls)
}

func TestTick404sAnAuthenticatedTickForAWebhookOrUnknownSource(t *testing.T) {
	h := start(t)
	require.Equal(t, http.StatusNotFound, h.tick("github", "Bearer aaa.github.sig"))
	require.Equal(t, http.StatusNotFound, h.tick("other", "Bearer "+otherToken))
}

func TestTickRelaysACronEnvelopeFromTheCRsPayload(t *testing.T) {
	h := start(t)
	require.Equal(t, http.StatusAccepted, h.tick("nightly", "Bearer "+nightlyToken))
	h.settle()
	s := h.orch.submitted()
	require.Len(t, s, 1)
	e := s[0].envelope
	require.Equal(t, "nightly", e.Source)
	require.Equal(t, "cron", e.Kind)
	require.Equal(t, map[string]string{}, e.Headers)
	require.Equal(t, map[string]any{"repo": "acme/widgets", "n": float64(3)}, e.Body)
	require.Equal(t, map[string]any{}, e.Sender)
	require.Equal(t, "", e.Repository)
	require.Regexp(t, `^nightly-\d+-[0-9a-f]{8}$`, e.ID)
	require.Nil(t, s[0].sender)
	// The accepted tick's run is started too.
	require.Len(t, h.runs.all(), 1)
}

// --- session pages ---------------------------------------------------------

func form(prompt string) string { return url.Values{"prompt": {prompt}}.Encode() }

var formHeaders = map[string]string{"content-type": "application/x-www-form-urlencoded"}

func TestSessionFollowUpIsATurnOnTheSameSessionPostedToTheStoredIssue(t *testing.T) {
	h := start(t)
	ctx := context.Background()
	// A session id that encodes no GitHub address at all: the issue must come
	// from the entry, not be parsed out of the id.
	entry := h.pages.GetOrCreate(ctx, "event:ci:abc", sessionpage.IssueRef{Owner: "acme", Repo: "widgets", IssueNumber: 7})
	res := h.do(http.MethodPost, "/sessions/"+entry.Token+"/prompts", formHeaders, form("actually, target develop"))
	require.Equal(t, http.StatusSeeOther, res.StatusCode)
	require.Equal(t, "/sessions/"+entry.Token, res.Header.Get("Location"))
	h.settle()
	require.Equal(t, []invokeCall{{"actually, target develop", "event:ci:abc", "device"}}, h.orch.invokes)
	require.Empty(t, h.orch.submitted())
	require.Equal(t, []comment{{"acme", "widgets", 7, "Follow-up done."}}, h.gh.posted())
	updated, _ := h.pages.GetByToken(ctx, entry.Token)
	require.Equal(t, sessionpage.TurnSucceeded, updated.Turns[0].Status)
	require.Equal(t, "Follow-up done.", updated.Turns[0].Result)
}

func TestSessionFollowUpFailureIsExplained(t *testing.T) {
	h := start(t)
	entry := h.pages.GetOrCreate(context.Background(), "s1", sessionpage.IssueRef{Owner: "acme", Repo: "widgets", IssueNumber: 7})
	h.orch.invoke = func(string) orchestrator.InvokeResult {
		return orchestrator.InvokeResult{Status: orchestrator.StatusFailed}
	}
	h.do(http.MethodPost, "/sessions/"+entry.Token+"/prompts", formHeaders, form("go"))
	h.settle()
	require.Equal(t, []comment{{"acme", "widgets", 7, "Something went wrong processing this: unknown error"}}, h.gh.posted())
	updated, _ := h.pages.GetByToken(context.Background(), entry.Token)
	require.Equal(t, sessionpage.TurnFailed, updated.Turns[0].Status)
}

func TestSessionFollowUpResumesOnceTheLinkCompletes(t *testing.T) {
	h := start(t, func(o *Options) { o.ClaudeAuthStore = &fakeClaudeStore{linked: true} })
	entry := h.pages.GetOrCreate(context.Background(), "s1", sessionpage.IssueRef{Owner: "acme", Repo: "widgets", IssueNumber: 7})
	calls := 0
	h.orch.invoke = func(string) orchestrator.InvokeResult {
		calls++
		if calls == 1 {
			return orchestrator.InvokeResult{Status: orchestrator.StatusSucceeded, IdentityLinkPending: true,
				IdentityLink: &orchestrator.IdentityLink{Provider: "claude", Subject: "u"}, Result: "Please link."}
		}
		return orchestrator.InvokeResult{Status: orchestrator.StatusSucceeded, Result: "Resumed."}
	}
	h.do(http.MethodPost, "/sessions/"+entry.Token+"/prompts", formHeaders, form("go"))
	h.settle()
	require.Equal(t, 2, calls)
	require.Equal(t, []comment{{"acme", "widgets", 7, "Please link."}, {"acme", "widgets", 7, "Resumed."}}, h.gh.posted())
	updated, _ := h.pages.GetByToken(context.Background(), entry.Token)
	require.Len(t, updated.Turns, 2)
}

func TestSessionFollowUpLeavesThePromptWhenTheLinkNeverCompletes(t *testing.T) {
	h := start(t, func(o *Options) { o.ClaudeAuthStore = &fakeClaudeStore{} })
	entry := h.pages.GetOrCreate(context.Background(), "s1", sessionpage.IssueRef{Owner: "acme", Repo: "widgets", IssueNumber: 7})
	h.orch.invoke = func(string) orchestrator.InvokeResult {
		return orchestrator.InvokeResult{Status: orchestrator.StatusSucceeded, IdentityLinkPending: true,
			IdentityLink: &orchestrator.IdentityLink{Provider: "claude", Subject: "u"}, Result: "Please link."}
	}
	h.do(http.MethodPost, "/sessions/"+entry.Token+"/prompts", formHeaders, form("go"))
	h.settle()
	require.Len(t, h.orch.invokes, 1)
	require.Equal(t, []comment{{"acme", "widgets", 7, "Please link."}}, h.gh.posted())
}

func TestSessionPromptEdgeCases(t *testing.T) {
	h := start(t)
	entry := h.pages.GetOrCreate(context.Background(), "s1", sessionpage.IssueRef{Owner: "acme", Repo: "widgets", IssueNumber: 7})
	// A blank prompt redirects without a turn.
	res := h.do(http.MethodPost, "/sessions/"+entry.Token+"/prompts", formHeaders, form("   "))
	require.Equal(t, http.StatusSeeOther, res.StatusCode)
	h.settle()
	require.Empty(t, h.orch.invokes)
	// An unknown token is a 404.
	res = h.do(http.MethodPost, "/sessions/nope/prompts", formHeaders, form("go"))
	require.Equal(t, http.StatusNotFound, res.StatusCode)
	require.Equal(t, "Not found", readAll(t, res))
	// An oversized prompt is a 413, as an oversized webhook is, not a crash.
	res = h.do(http.MethodPost, "/sessions/"+entry.Token+"/prompts", formHeaders, form(strings.Repeat("a", MaxWebhookBodyBytes+1)))
	require.Equal(t, http.StatusRequestEntityTooLarge, res.StatusCode)
	require.True(t, res.Close || strings.EqualFold(res.Header.Get("Connection"), "close"))
	h.settle()
	require.Empty(t, h.orch.invokes)
}

func TestSessionPageRendersForAValidTokenAnd404sAnUnknownOne(t *testing.T) {
	h := start(t)
	ctx := context.Background()
	entry := h.pages.GetOrCreate(ctx, "s1", sessionpage.IssueRef{Owner: "acme", Repo: "widgets", IssueNumber: 7})
	h.pages.AddTurn(ctx, entry.SessionID, "do the thing")
	res := h.do(http.MethodGet, "/sessions/"+entry.Token, nil, "")
	require.Equal(t, http.StatusOK, res.StatusCode)
	require.Equal(t, "text/html; charset=utf-8", res.Header.Get("Content-Type"))
	html := readAll(t, res)
	require.Contains(t, html, "acme/widgets #7")
	require.Contains(t, html, "do the thing")
	res = h.do(http.MethodGet, "/sessions/does-not-exist", nil, "")
	require.Equal(t, http.StatusNotFound, res.StatusCode)
	require.Equal(t, "Not found", readAll(t, res))
}

func TestSessionRoutes404WithoutASessionStore(t *testing.T) {
	h := start(t, func(o *Options) { o.SessionPages = nil })
	require.Equal(t, http.StatusNotFound, h.do(http.MethodGet, "/sessions/abc", nil, "").StatusCode)
	require.Equal(t, http.StatusNotFound, h.do(http.MethodPost, "/sessions/abc/prompts", formHeaders, form("x")).StatusCode)
}

// --- live session tunnel (ADR 0026) ----------------------------------------

func TestLivePageRendersTheBadgeAndCachesTheAgentRunID(t *testing.T) {
	h := start(t)
	ctx := context.Background()
	entry := h.pages.GetOrCreate(ctx, "s1", sessionpage.IssueRef{Owner: "acme", Repo: "widgets", IssueNumber: 7})
	h.orch.checkLive = func(string) orchestrator.LiveStatus { return orchestrator.LiveStatus{Live: true, AgentRunID: "run-42"} }
	html := readAll(t, h.do(http.MethodGet, "/sessions/"+entry.Token, nil, ""))
	require.Contains(t, html, "LIVE")
	require.Contains(t, html, `action="/sessions/`+entry.Token+`/live-prompt"`)
	got, _ := h.pages.GetByToken(ctx, entry.Token)
	require.Equal(t, &sessionpage.Live{AgentRunID: "run-42"}, got.Live)
}

func TestLivePageClearsCachedLiveInfoOnceNotLive(t *testing.T) {
	h := start(t)
	ctx := context.Background()
	entry := h.pages.GetOrCreate(ctx, "s1", sessionpage.IssueRef{Owner: "acme", Repo: "widgets", IssueNumber: 7})
	h.pages.SetLive(ctx, entry.SessionID, &sessionpage.Live{AgentRunID: "run-42"})
	require.NotContains(t, readAll(t, h.do(http.MethodGet, "/sessions/"+entry.Token, nil, "")), "LIVE")
	got, _ := h.pages.GetByToken(ctx, entry.Token)
	require.Nil(t, got.Live)
}

func TestLiveEventsProxiesTheStreamAnd404sWhenNotLive(t *testing.T) {
	h := start(t)
	ctx := context.Background()
	entry := h.pages.GetOrCreate(ctx, "s1", sessionpage.IssueRef{Owner: "acme", Repo: "widgets", IssueNumber: 7})
	require.Equal(t, http.StatusNotFound, h.do(http.MethodGet, "/sessions/"+entry.Token+"/live-events", nil, "").StatusCode)
	h.pages.SetLive(ctx, entry.SessionID, &sessionpage.Live{AgentRunID: "run-42"})
	h.orch.openEventStream = func(string, string) (*http.Response, error) {
		return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader(`data: {"type":"x"}` + "\n\n"))}, nil
	}
	res := h.do(http.MethodGet, "/sessions/"+entry.Token+"/live-events", nil, "")
	require.Equal(t, http.StatusOK, res.StatusCode)
	require.Equal(t, "text/event-stream", res.Header.Get("Content-Type"))
	require.Equal(t, "no-cache", res.Header.Get("Cache-Control"))
	require.Equal(t, `data: {"type":"x"}`+"\n\n", readAll(t, res))
	require.Equal(t, [][2]string{{"run-42", "s1"}}, h.orch.streams)
}

func TestLiveEvents502sWhenTheUpstreamFails(t *testing.T) {
	h := start(t)
	ctx := context.Background()
	entry := h.pages.GetOrCreate(ctx, "s1", sessionpage.IssueRef{Owner: "acme", Repo: "widgets", IssueNumber: 7})
	h.pages.SetLive(ctx, entry.SessionID, &sessionpage.Live{AgentRunID: "run-42"})
	h.orch.openEventStream = func(string, string) (*http.Response, error) {
		return &http.Response{StatusCode: 404, Body: io.NopCloser(strings.NewReader("gone"))}, nil
	}
	res := h.do(http.MethodGet, "/sessions/"+entry.Token+"/live-events", nil, "")
	require.Equal(t, http.StatusBadGateway, res.StatusCode)
	require.Equal(t, "Live session unavailable", readAll(t, res))
	h.orch.openEventStream = func(string, string) (*http.Response, error) { return nil, errors.New("refused") }
	require.Equal(t, http.StatusBadGateway, h.do(http.MethodGet, "/sessions/"+entry.Token+"/live-events", nil, "").StatusCode)
}

func TestLivePromptDiscoversAndCachesTheOpencodeSessionID(t *testing.T) {
	h := start(t)
	ctx := context.Background()
	entry := h.pages.GetOrCreate(ctx, "s1", sessionpage.IssueRef{Owner: "acme", Repo: "widgets", IssueNumber: 7})
	h.pages.SetLive(ctx, entry.SessionID, &sessionpage.Live{AgentRunID: "run-42"})
	h.orch.forwardOpencode = func(req orchestrator.OpencodeRequest) (orchestrator.OpencodeForwardResult, error) {
		if req.Path == "/session" {
			return orchestrator.OpencodeForwardResult{Status: 200, Body: json.RawMessage(`[{"id":"ses_abc123"}]`)}, nil
		}
		return orchestrator.OpencodeForwardResult{Status: 204}, nil
	}
	res := h.do(http.MethodPost, "/sessions/"+entry.Token+"/live-prompt", formHeaders, form("also fix the tests"))
	require.Equal(t, http.StatusSeeOther, res.StatusCode)
	require.Equal(t, "/sessions/"+entry.Token, res.Header.Get("Location"))
	h.settle()
	require.Len(t, h.orch.forwards, 2)
	require.Equal(t, forwardCall{"run-42", "s1", orchestrator.OpencodeRequest{Method: "GET", Path: "/session"}}, h.orch.forwards[0])
	second := h.orch.forwards[1]
	require.Equal(t, "POST", second.req.Method)
	require.Equal(t, "/session/ses_abc123/prompt_async", second.req.Path)
	require.JSONEq(t, `{"parts":[{"type":"text","text":"also fix the tests"}]}`, mustJSON(second.req.Body))
	got, _ := h.pages.GetByToken(ctx, entry.Token)
	require.Equal(t, &sessionpage.Live{AgentRunID: "run-42", OpencodeSessionID: "ses_abc123"}, got.Live)

	// Cached: the next prompt goes straight to the session.
	h.do(http.MethodPost, "/sessions/"+entry.Token+"/live-prompt", formHeaders, form("and the docs"))
	h.settle()
	require.Len(t, h.orch.forwards, 3)
	require.Equal(t, "/session/ses_abc123/prompt_async", h.orch.forwards[2].req.Path)
}

func TestLivePrompt404sWhenNotLive(t *testing.T) {
	h := start(t)
	entry := h.pages.GetOrCreate(context.Background(), "s1", sessionpage.IssueRef{Owner: "acme", Repo: "widgets", IssueNumber: 7})
	require.Equal(t, http.StatusNotFound, h.do(http.MethodPost, "/sessions/"+entry.Token+"/live-prompt", formHeaders, form("x")).StatusCode)
}

// --- the optional APIs' dispatch -------------------------------------------

type fakeLinkStore struct{ idlink.Store }

type fakeFlows struct{}

func (fakeFlows) Start(context.Context, string) (claudeauth.FlowStart, error) {
	return claudeauth.FlowStart{FlowID: "f1", AuthorizeURL: "https://claude.example/authorize"}, nil
}
func (fakeFlows) GetSubject(string) (string, bool) { return "", false }
func (fakeFlows) SubmitCode(string, string) claudeauth.SubmitResult {
	return claudeauth.SubmitResult{Status: "error", Message: "no"}
}

type fakeDirectory struct{}

func (fakeDirectory) Record(context.Context, string, string) error   { return nil }
func (fakeDirectory) Lookup(context.Context, string) (string, error) { return "", nil }

type fakeOIDC struct{}

func (fakeOIDC) Begin(context.Context) (string, connections.PendingLogin, error) {
	return "https://idp.example/authorize", connections.PendingLogin{}, nil
}
func (fakeOIDC) Complete(context.Context, string, connections.PendingLogin) (connections.LoginResult, error) {
	return connections.LoginResult{}, errors.New("unused")
}

func withAllAPIs(o *Options) {
	store := fakeLinkStore{}
	o.IdentityLinkLinker = idlink.NewGithubLinker(idlink.GithubLinkerOptions{ClientID: "cid", Store: store})
	o.IdentityLinkToken = "link-token"
	o.ClaudeAuthFlows = fakeFlows{}
	o.ClaudeAuthStore = &fakeClaudeStore{}
	o.Connections = &ConnectionsOptions{
		Store: store, Directory: fakeDirectory{}, OIDC: fakeOIDC{},
		CookieKey: connections.DeriveKey("state-secret", "connections-cookie"), SessionTTL: time.Hour,
	}
}

func TestOptionalAPIsAreDispatchedAndApplyTheirOwnAuth(t *testing.T) {
	h := start(t, withAllAPIs)
	// Each bearer-gated API answers for itself without its bearer.
	require.Equal(t, http.StatusUnauthorized, h.do(http.MethodPost, "/identity-link/github/start", nil, "{}").StatusCode)
	require.Equal(t, http.StatusUnauthorized, h.do(http.MethodGet, "/claude-auth/api/token?subject=x", nil, "").StatusCode)
	require.Equal(t, http.StatusUnauthorized, h.do(http.MethodPut, "/connections/api/principals", nil, "{}").StatusCode)
	// The browser-facing routes are dispatched before the bearer gates.
	res := h.do(http.MethodGet, "/connections/login", nil, "")
	require.Equal(t, http.StatusFound, res.StatusCode)
	require.Equal(t, "https://idp.example/authorize", res.Header.Get("Location"))
	res = h.do(http.MethodGet, "/claude-auth/unknown-flow", nil, "")
	require.NotEqual(t, http.StatusUnauthorized, res.StatusCode)
	require.NotEqual(t, http.StatusNotFound, h.do(http.MethodGet, "/identity-link/github/callback?state=x&code=y", nil, "").StatusCode)
	// The event routes still come first.
	require.Equal(t, http.StatusOK, h.do(http.MethodGet, "/healthz", nil, "").StatusCode)
}

func TestClaudeAuthNeedsThePublicURLAndConnectionsNeedIdentityLink(t *testing.T) {
	h := start(t, withAllAPIs, func(o *Options) { o.PublicBaseURL = "" })
	require.Equal(t, http.StatusNotFound, h.do(http.MethodGet, "/claude-auth/api/token", nil, "").StatusCode)
	require.Equal(t, http.StatusNotFound, h.do(http.MethodGet, "/connections/login", nil, "").StatusCode)
	h2 := start(t, withAllAPIs, func(o *Options) { o.IdentityLinkToken = "" })
	require.Equal(t, http.StatusNotFound, h2.do(http.MethodGet, "/connections/login", nil, "").StatusCode)
	require.Equal(t, http.StatusNotFound, h2.do(http.MethodPost, "/identity-link/github/start", nil, "").StatusCode)
}

// --- envelope helpers ------------------------------------------------------

func TestParseBody(t *testing.T) {
	require.Equal(t, map[string]any{"a": float64(1)}, ParseBody([]byte(`{"a":1}`), "application/json; charset=utf-8"))
	require.Equal(t, "x", ParseBody([]byte(`"x"`), "Application/JSON"))
	require.Equal(t, map[string]any{"text": "{nope"}, ParseBody([]byte(`{nope`), "application/json"))
	require.Equal(t, map[string]any{"a": "1", "b": "x y", "c": "50%", "d": "e;f", "": "z", "g": ""},
		ParseBody([]byte("a=1&a=2&b=x+y&c=50%25&d=e;f&&=z&g"), "application/x-www-form-urlencoded"))
	require.Equal(t, map[string]any{"bad": "%zz"}, ParseBody([]byte("bad=%zz"), "application/x-www-form-urlencoded"))
	require.Equal(t, map[string]any{"text": "build ok"}, ParseBody([]byte("build ok"), ""))
}

func TestNormalizeHeaders(t *testing.T) {
	h := http.Header{}
	h.Add("X-Multi", "a")
	h.Add("X-Multi", "b")
	h.Set("Authorization", "secret")
	h.Set("Cookie", "secret")
	h.Set("X-Sig", "secret")
	h.Set("Content-Type", "application/json")
	require.Equal(t, map[string]string{"host": "gw", "x-multi": "a, b", "content-type": "application/json"},
		NormalizeHeaders(h, "gw", "X-SIG"))
}

func TestDecodeURIComponent(t *testing.T) {
	for in, want := range map[string]string{"github": "github", "a%2Db": "a-b", "a+b": "a+b", "%E2%9C%93": "✓"} {
		got, ok := decodeURIComponent(in)
		require.True(t, ok, in)
		require.Equal(t, want, got)
	}
	for _, bad := range []string{"%", "%Z1", "%E2%9C", "%ff"} {
		_, ok := decodeURIComponent(bad)
		require.False(t, ok, bad)
	}
}

func TestBuildCronEnvelopeDefaultsAnAbsentPayload(t *testing.T) {
	e := BuildCronEnvelope("nightly", nil, time.Unix(1700000000, 0), "0123456789abcdef")
	require.Equal(t, "nightly-1700000000-01234567", e.ID)
	require.Equal(t, map[string]any{}, e.Body)
	require.Equal(t, "2023-11-14T22:13:20Z", e.Time)
}
