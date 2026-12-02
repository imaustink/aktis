package runs

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/aktisai/orchestrator/engines/temporal/internal/catalog"
	"github.com/aktisai/orchestrator/engines/temporal/internal/integrationgw/orchestrator"
)

// queueHoldTimeout (docs/adr/0055 §2).
func TestQueueHoldTimeoutOutlastsAHeldPublishThenARunDoingTheSame(t *testing.T) {
	s := DefaultRunSettings
	// The old fixed 9 hours was shorter than one 24-hour publish window.
	require.Greater(t, QueueHoldTimeout(s), 2*(ms(s.PublishRetryWindowMs)+PublishRetryMax)+10*ms(s.TurnTimeoutMs)+time.Hour)
	require.Greater(t, QueueHoldTimeout(s), 48*time.Hour)
}

func TestQueueHoldTimeoutGrowsWithEverySettingALiveHolderCanSpend(t *testing.T) {
	base := QueueHoldTimeout(DefaultRunSettings)
	longer := func(mod func(*RunSettings)) time.Duration {
		s := DefaultRunSettings
		mod(&s)
		return QueueHoldTimeout(s)
	}
	require.Equal(t, base+2*time.Hour, longer(func(s *RunSettings) { s.PublishRetryWindowMs += time.Hour.Milliseconds() }))
	require.Greater(t, longer(func(s *RunSettings) { s.TurnTimeoutMs++ }), base)
	require.Greater(t, longer(func(s *RunSettings) { s.LinkWaitTimeoutMs++ }), base)
}

func TestParseChain(t *testing.T) {
	base := map[string]any{"id": "c-1", "depth": 2, "counts": map[string]any{"a": 1}, "origin": map[string]any{"login": "alice", "repository": "acme/widgets"}}
	with := func(k string, v any) map[string]any {
		out := map[string]any{}
		for kk, vv := range base {
			out[kk] = vv
		}
		out[k] = v
		return out
	}
	want := &RunChain{ID: "c-1", Depth: 2, Counts: map[string]int{"a": 1}, Origin: &ChainOrigin{Login: "alice", Repository: "acme/widgets"}}

	t.Run("reads a chain without segments as before (absent, i.e. 0)", func(t *testing.T) {
		require.Equal(t, want, ParseChain(base))
	})
	t.Run("carries a valid segment count", func(t *testing.T) {
		require.Equal(t, 0, ParseChain(with("segments", 0)).Segments)
		require.Equal(t, 3, ParseChain(with("segments", 3)).Segments)
	})
	t.Run("reads decoded JSON and the struct it was written from alike", func(t *testing.T) {
		var decoded any
		require.NoError(t, json.Unmarshal([]byte(`{"id":"c-1","depth":2,"counts":{"a":1},"origin":{"login":"alice","repository":"acme/widgets"}}`), &decoded))
		require.Equal(t, want, ParseChain(decoded))
		require.Equal(t, want, ParseChain(*want))
	})
	for name, segments := range map[string]any{"-1": -1, "1.5": 1.5, `"2"`: "2", "null": nil, "{}": map[string]any{}, "2^53": float64(1 << 53)} {
		t.Run("treats segments "+name+" as an unreadable chain", func(t *testing.T) {
			require.Nil(t, ParseChain(with("segments", segments)))
		})
	}
	for name, chain := range map[string]any{
		"no id":           with("id", ""),
		"negative depth":  with("depth", -1),
		"array counts":    with("counts", []any{1}),
		"fraction count":  with("counts", map[string]any{"a": 0.5}),
		"origin no login": with("origin", map[string]any{"repository": "acme/widgets"}),
		"origin no repo":  with("origin", map[string]any{"login": "alice"}),
		"bad account id":  with("origin", map[string]any{"login": "alice", "repository": "r", "accountId": 7}),
		"not an object":   []any{},
		"nil":             nil,
	} {
		t.Run("rejects "+name, func(t *testing.T) { require.Nil(t, ParseChain(chain)) })
	}
}

func TestChainOf(t *testing.T) {
	webhook := catalog.Envelope{Kind: "webhook", ID: "delivery-123", Repository: "acme/widgets"}
	require.Equal(t, &RunChain{ID: "delivery-123", Counts: map[string]int{},
		Origin: &ChainOrigin{Login: "alice", AccountID: "42", Repository: "acme/widgets"}},
		ChainOf(webhook, &orchestrator.SenderClaims{Login: "alice", AccountID: "42"}))
	// A sourceless sender (cron) starts a chain with no origin, which cannot emit.
	require.Nil(t, ChainOf(webhook, nil).Origin)

	run := catalog.Envelope{Kind: "run", Body: map[string]any{"chain": map[string]any{"id": "x", "depth": 3, "counts": map[string]any{}}}}
	require.Equal(t, 3, ChainOf(run, nil).Depth)
	require.Nil(t, ChainOf(catalog.Envelope{Kind: "run", Body: "nope"}, nil))
}

func TestPositiveIntAndActorLoginAndRefKey(t *testing.T) {
	for in, want := range map[string]int{"7": 7, " 12 ": 12, "9007199254740991": 1<<53 - 1} {
		n, ok := PositiveInt(in)
		require.True(t, ok, in)
		require.Equal(t, want, n)
	}
	for _, in := range []string{"", "0", "-1", "1.5", "07", "none", "9007199254740992"} {
		_, ok := PositiveInt(in)
		require.False(t, ok, in)
	}
	require.Equal(t, "k5s-bot[bot]", ActorLogin("app/k5s-bot"))
	require.Equal(t, "octocat", ActorLogin("octocat"))
	require.Equal(t, "acme/widgets#7", RefKey(IssueRef{"Acme", "Widgets", 7}))
}

func TestReplyTargetOf(t *testing.T) {
	trigger := func(gh *catalog.RenderedGitHubReply) orchestrator.AcceptedTrigger {
		return orchestrator.AcceptedTrigger{Name: "t", Reply: &catalog.RenderedReply{GitHub: gh}}
	}
	target, problem := ReplyTargetOf(trigger(&catalog.RenderedGitHubReply{
		Repository: "acme/widgets", IssueNumber: 7, Ack: "hi", AddLabels: []string{"a", "", "  "}, Assignees: []string{""},
	}))
	require.Empty(t, problem)
	require.Equal(t, &GithubReplyTarget{Owner: "acme", Repo: "widgets", IssueNumber: 7, Ack: "hi", AddLabels: []string{"a"}}, target)

	target, problem = ReplyTargetOf(trigger(&catalog.RenderedGitHubReply{Repository: "not a repo", IssueNumber: 7}))
	require.Nil(t, target)
	require.Equal(t, `trigger t: reply.github ignored (repository "not a repo" / issueNumber 7 unusable)`, problem)
	target, problem = ReplyTargetOf(trigger(&catalog.RenderedGitHubReply{Repository: "acme/widgets", IssueNumber: 0}))
	require.Nil(t, target)
	require.NotEmpty(t, problem)

	target, problem = ReplyTargetOf(orchestrator.AcceptedTrigger{Name: "t"})
	require.Nil(t, target)
	require.Empty(t, problem)
}

func TestWorkflowIDs(t *testing.T) {
	require.Equal(t, "q/event-run:inv-1", EventRunID("q", "inv-1"))
	require.Equal(t, "q/held-run-event:inv-1", HeldRunEventID("q", "inv-1"))
	require.Equal(t, "q/run-queue:coord:acme/widgets", RunQueueID("q", "coord:acme/widgets"))
	require.Equal(t, "q/conflict-sweep:pr-conflicts", ConflictSweepID("q", "pr-conflicts"))
	// The subject is URI-encoded into the id.
	require.Equal(t, "q/claude-credential-refresh:github%3Aa%2Fb%20c", ClaudeCredentialRefreshID("q", "github:a/b c"))
	require.Equal(t, "q/claude-credential-sweep", ClaudeCredentialSweepID("q"))
}

// The workflows' JSON payloads keep the TypeScript gateway's shapes.
func TestPayloadShapes(t *testing.T) {
	in := HeldRunEventInput{
		HoldPlan:  HoldPlan{WaitFor: &IssueRef{"acme", "widgets", 5}, ParkedOn: &IssueRef{"acme", "widgets", 7}, Blocked: true},
		Completed: CompletedRun{Finished: FinishedRun{Status: "succeeded"}},
		Settings:  DefaultRunSettings,
	}
	b, err := json.Marshal(in)
	require.NoError(t, err)
	var got map[string]any
	require.NoError(t, json.Unmarshal(b, &got))
	require.Equal(t, map[string]any{"owner": "acme", "repo": "widgets", "number": float64(5)}, got["waitFor"])
	require.Equal(t, true, got["blocked"])
	require.Contains(t, got, "completed")
	settings := got["settings"].(map[string]any)
	require.Equal(t, float64(300000), settings["heldEventCheckMs"])
	require.Equal(t, float64(900000), settings["queueClaimGraceMs"])
}

func TestNewRunSettings(t *testing.T) {
	second := 10 * time.Millisecond
	s := NewRunSettings(15*time.Minute, 10*time.Minute, &second, nil)
	require.Equal(t, (25 * time.Minute).Milliseconds(), s.TurnTimeoutMs)
	require.Equal(t, (20 * time.Minute).Milliseconds(), s.LinkWaitTimeoutMs)
	require.Equal(t, int64(1000), s.HeldEventCheckMs, "at least a second")
	require.Equal(t, DefaultRunSettings.ChecksPollMs, s.ChecksPollMs)
}
