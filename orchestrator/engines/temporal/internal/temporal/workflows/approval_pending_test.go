package workflows

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/workflow"

	"github.com/aktisai/orchestrator/engines/temporal/internal/approval"
)

type pendingApprovalResult struct {
	Decision approval.Decision
	Pending  []string
	Asked    int
}

// pendingApprovalWorkflow lets the turns already buffered on the prompt
// channel arrive before it asks, the way they do while a bridged agent's
// earlier tool runs.
func pendingApprovalWorkflow(ctx workflow.Context) (pendingApprovalResult, error) {
	if err := workflow.Sleep(ctx, time.Minute); err != nil {
		return pendingApprovalResult{}, err
	}
	var res pendingApprovalResult
	prompts := workflow.GetSignalChannel(ctx, AgentPromptSignal)
	up := func(AgentUp) { res.Asked++ }
	pending := func(p AgentPrompt) { res.Pending = append(res.Pending, p.Message) }
	res.Decision = requestAgentApproval(ctx, up, prompts, pending, "deploy", time.Hour)
	return res, nil
}

// A turn sent before the approval question went up is not an answer to it:
// it is handed on, and only a later turn decides.
func TestRequestAgentApprovalIgnoresTurnsSentBeforeTheQuestion(t *testing.T) {
	var s testsuite.WorkflowTestSuite
	env := s.NewTestWorkflowEnvironment()
	env.RegisterWorkflow(pendingApprovalWorkflow)
	env.RegisterDelayedCallback(func() {
		env.SignalWorkflow(AgentPromptSignal, AgentPrompt{Message: "yes"})
		env.SignalWorkflow(AgentPromptSignal, AgentPrompt{Message: "ok, go ahead"})
	}, time.Second)
	env.RegisterDelayedCallback(func() {
		env.SignalWorkflow(AgentPromptSignal, AgentPrompt{Message: "deny"})
	}, 2*time.Minute)

	env.ExecuteWorkflow(pendingApprovalWorkflow)
	require.True(t, env.IsWorkflowCompleted())
	require.NoError(t, env.GetWorkflowError())
	var res pendingApprovalResult
	require.NoError(t, env.GetWorkflowResult(&res))
	require.Equal(t, approval.DecisionDenied, res.Decision)
	require.Equal(t, []string{"yes", "ok, go ahead"}, res.Pending)
	require.Equal(t, 1, res.Asked)
}
