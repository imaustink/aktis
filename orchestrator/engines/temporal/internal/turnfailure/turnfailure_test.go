package turnfailure

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/workflow"

	"github.com/aktisai/orchestrator/engines/temporal/internal/llm"
)

// runFailingStep runs a workflow whose one activity fails with activityErr,
// wrapped the way runAgentTurn wraps the planner's failure, and returns the
// workflow's error: the same chain a real turn failure has, retries included.
func runFailingStep(t *testing.T, activityErr error) (error, int) {
	t.Helper()
	var suite testsuite.WorkflowTestSuite
	env := suite.NewTestWorkflowEnvironment()
	attempts := 0
	planAction := func(context.Context) error {
		attempts++
		return activityErr
	}
	env.RegisterActivityWithOptions(planAction, activity.RegisterOptions{Name: "PlanAction"})
	env.RegisterWorkflowWithOptions(func(ctx workflow.Context) error {
		ctx = workflow.WithActivityOptions(ctx, workflow.ActivityOptions{
			StartToCloseTimeout: time.Minute,
			RetryPolicy:         &temporal.RetryPolicy{MaximumAttempts: 3, InitialInterval: time.Millisecond},
		})
		if err := workflow.ExecuteActivity(ctx, "PlanAction").Get(ctx, nil); err != nil {
			return fmt.Errorf("action planner: %w", err)
		}
		return nil
	}, workflow.RegisterOptions{Name: "turn"})
	env.ExecuteWorkflow("turn")
	require.True(t, env.IsWorkflowCompleted())
	return env.GetWorkflowError(), attempts
}

func TestAnUnusableAnswerIsNamedAndNotRetried(t *testing.T) {
	for _, c := range []struct {
		name string
		err  error
		want string
	}{
		{"cut off", fmt.Errorf("structured completion (plan_action): %w (12 characters received)", llm.ErrIncomplete), MessageCutOff},
		{"refused", fmt.Errorf("structured completion (plan_action): %w: no", llm.ErrRefused), MessageRefused},
		{"filtered", fmt.Errorf("structured completion (plan_action): %w", llm.ErrFiltered), MessageFiltered},
		{"empty", fmt.Errorf("structured completion (plan_action): %w", llm.ErrEmpty), MessageEmpty},
	} {
		t.Run(c.name, func(t *testing.T) {
			err, attempts := runFailingStep(t, FromLLM(c.err))
			require.Error(t, err)
			assert.Equal(t, 1, attempts, "an unusable answer must not be retried")
			assert.Equal(t, c.want, Message(err))
		})
	}
}

// The session's own failure: "decode planned action: unexpected end of JSON
// input", retried, then shown raw with the worker's pod name.
func TestAnyOtherStepFailureGetsThePlainMessage(t *testing.T) {
	err, attempts := runFailingStep(t, fmt.Errorf("decode planned action: %w", errors.New("unexpected end of JSON input")))
	require.Error(t, err)
	assert.Equal(t, 3, attempts, "an ordinary error keeps its retries")
	assert.Contains(t, err.Error(), "PlanAction", "the raw chain still names the step, for the log")
	assert.Equal(t, MessageGeneric, Message(err))
}

func TestAWorkflowsOwnErrorKeepsItsText(t *testing.T) {
	err := fmt.Errorf("forced agent %s does not exist or is not visible to this caller", "coder")
	assert.Equal(t, err.Error(), Message(err))
	assert.Equal(t, "", Message(nil))
}

// The real path: a workflow's own wrapped error crosses Temporal and must not
// bring Temporal's "(type: wrapError, retryable: true): <cause>" suffix along.
func TestAWorkflowsOwnWrappedErrorKeepsOnlyItsText(t *testing.T) {
	var suite testsuite.WorkflowTestSuite
	env := suite.NewTestWorkflowEnvironment()
	env.RegisterWorkflowWithOptions(func(workflow.Context) error {
		return fmt.Errorf("extract target repository for %s: %w", "coder", errors.New("caller has no identity"))
	}, workflow.RegisterOptions{Name: "turn"})
	env.ExecuteWorkflow("turn")
	require.True(t, env.IsWorkflowCompleted())
	err := env.GetWorkflowError()
	require.Error(t, err)
	assert.Equal(t, "extract target repository for coder: caller has no identity", Message(err))
}

func TestFromLLMLeavesOtherErrorsAlone(t *testing.T) {
	plain := errors.New("structured request: connection refused")
	assert.Same(t, plain, FromLLM(plain))
}
