package sessionpage

import (
	"strings"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.temporal.io/sdk/converter"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/workflow"
)

func pageEnv(t *testing.T) *testsuite.TestWorkflowEnvironment {
	t.Helper()
	var s testsuite.WorkflowTestSuite
	env := s.NewTestWorkflowEnvironment()
	RegisterWorkflow(env)
	return env
}

func addTurn(t *testing.T, env *testsuite.TestWorkflowEnvironment, request string, got *AddTurnResult) {
	t.Helper()
	env.UpdateWorkflow(AddTurnUpdate, "", &testsuite.TestUpdateCallback{
		OnReject:   func(err error) { t.Errorf("add turn rejected: %v", err) },
		OnAccept:   func() {},
		OnComplete: func(r any, err error) { require.NoError(t, err); *got = r.(AddTurnResult) },
	}, AddTurnRequest{Request: request})
}

func queryPage(t *testing.T, env *testsuite.TestWorkflowEnvironment) PageState {
	t.Helper()
	v, err := env.QueryWorkflow(PageQuery)
	require.NoError(t, err)
	var s PageState
	require.NoError(t, v.Get(&s))
	return s
}

func TestPageAddsAndCompletesTurns(t *testing.T) {
	env := pageEnv(t)
	var added AddTurnResult
	env.RegisterDelayedCallback(func() { addTurn(t, env, "do it", &added) }, time.Minute)
	env.RegisterDelayedCallback(func() {
		env.SignalWorkflow(CompleteTurnSignal, CompleteTurnRequest{TurnIndex: 0, Outcome: Outcome{Status: TurnSucceeded, Result: "done"}})
	}, 2*time.Minute)
	var mid PageState
	env.RegisterDelayedCallback(func() { mid = queryPage(t, env) }, 3*time.Minute)
	env.ExecuteWorkflow(PageWorkflow, PageInput{SessionID: "s", Issue: widgets, Secret: "x"})

	require.True(t, env.IsWorkflowCompleted())
	require.NoError(t, env.GetWorkflowError(), "an idle page ends without error")
	assert.Equal(t, 0, added.TurnIndex)
	require.Len(t, mid.Turns, 1)
	assert.Equal(t, TurnSucceeded, mid.Turns[0].Status)
	assert.Equal(t, "done", mid.Turns[0].Result)
	assert.NotEmpty(t, mid.Turns[0].CompletedAt)
	assert.Equal(t, "x", mid.Secret)
}

func TestPageExpiresAfterIdling(t *testing.T) {
	env := pageEnv(t)
	start := env.Now()
	env.RegisterDelayedCallback(func() { env.SignalWorkflow(TouchSignal, nil) }, 10*24*time.Hour)
	env.ExecuteWorkflow(PageWorkflow, PageInput{SessionID: "s", Issue: widgets, Secret: "x"})
	require.True(t, env.IsWorkflowCompleted())
	require.NoError(t, env.GetWorkflowError())
	assert.Equal(t, 40*24*time.Hour, env.Now().Sub(start).Round(time.Hour), "a write resets the 30 idle days")
}

func TestPageKeepsTheLatestTurnsNumberedFromTheFirst(t *testing.T) {
	env := pageEnv(t)
	var last AddTurnResult
	for i := 0; i < MaxTurns+3; i++ {
		env.RegisterDelayedCallback(func() { addTurn(t, env, "turn", &last) }, time.Duration(i+1)*time.Second)
	}
	env.RegisterDelayedCallback(func() {
		// Dropped, and out of range: no-ops.
		env.SignalWorkflow(CompleteTurnSignal, CompleteTurnRequest{TurnIndex: 0, Outcome: Outcome{Status: TurnFailed, Error: "late"}})
		env.SignalWorkflow(CompleteTurnSignal, CompleteTurnRequest{TurnIndex: MaxTurns + 3, Outcome: Outcome{Status: TurnFailed, Error: "x"}})
		env.SignalWorkflow(CompleteTurnSignal, CompleteTurnRequest{TurnIndex: MaxTurns + 2, Outcome: Outcome{Status: TurnSucceeded, Result: "ok"}})
	}, time.Hour)
	var page PageState
	env.RegisterDelayedCallback(func() { page = queryPage(t, env) }, 2*time.Hour)
	env.ExecuteWorkflow(PageWorkflow, PageInput{SessionID: "s", Issue: widgets, Secret: "x"})

	require.NoError(t, env.GetWorkflowError())
	assert.Equal(t, MaxTurns+2, last.TurnIndex)
	assert.Len(t, page.Turns, MaxTurns)
	assert.Equal(t, 3, page.FirstTurn)
	assert.Equal(t, TurnSucceeded, page.Turns[MaxTurns-1].Status)
	for _, turn := range page.Turns[:MaxTurns-1] {
		assert.Equal(t, TurnPending, turn.Status)
	}
	assert.Contains(t, Render(entryOf(page)), `<p class="turn-index">#4</p>`, "numbered from the session's first turn")
}

func TestPageContinuesAsNewWithItsState(t *testing.T) {
	defer func(n int) { pageContinueAsNewTurns = n }(pageContinueAsNewTurns)
	pageContinueAsNewTurns = 2
	env := pageEnv(t)
	var r AddTurnResult
	env.RegisterDelayedCallback(func() { addTurn(t, env, "one", &r) }, time.Second)
	env.RegisterDelayedCallback(func() { addTurn(t, env, "two", &r) }, 2*time.Second)
	env.ExecuteWorkflow(PageWorkflow, PageInput{SessionID: "s", Issue: widgets, Secret: "x"})

	var can *workflow.ContinueAsNewError
	require.ErrorAs(t, env.GetWorkflowError(), &can)
	var next PageInput
	require.NoError(t, converter.GetDefaultDataConverter().FromPayloads(can.Input, &next))
	assert.Equal(t, "x", next.Secret)
	assert.Equal(t, widgets, next.Issue)
	require.Len(t, next.Turns, 2)
	assert.Equal(t, "two", next.Turns[1].Request)
}

func TestPageNeedsASecret(t *testing.T) {
	env := pageEnv(t)
	env.ExecuteWorkflow(PageWorkflow, PageInput{SessionID: "s"})
	require.Error(t, env.GetWorkflowError())
}

func TestClipCutsOnARuneBoundary(t *testing.T) {
	assert.Equal(t, "short", clip("short"))
	long := strings.Repeat("é", MaxFieldBytes) // 2 bytes each
	got := clip(long)
	assert.True(t, utf8.ValidString(got))
	assert.True(t, strings.HasSuffix(got, "(truncated)"))
	assert.LessOrEqual(t, len(got), MaxFieldBytes+len("\n\n… (truncated)"))
}

func TestTokensNameTheirSession(t *testing.T) {
	tok := TokenFor("github:acme/widgets#1", "secret")
	assert.Equal(t, "Z2l0aHViOmFjbWUvd2lkZ2V0cyMx.secret", tok)
}
