package activities_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/aktisai/orchestrator/engines/temporal/internal/catalog"
	"github.com/aktisai/orchestrator/engines/temporal/internal/llm"
	"github.com/aktisai/orchestrator/engines/temporal/internal/temporal/activities"
)

// erroringLLM answers every structured completion with err.
type erroringLLM struct{ err error }

func (e erroringLLM) Complete(context.Context, []llm.Message) (string, error) { return "", e.err }

func (e erroringLLM) CompleteJSON(context.Context, []llm.Message, llm.ResponseSchema) (json.RawMessage, error) {
	return nil, e.err
}

var unusableAnswers = []error{llm.ErrIncomplete, llm.ErrRefused, llm.ErrFiltered, llm.ErrEmpty}

// An unusable answer used to reach these callers as undecodable JSON, and each
// took its documented default. It must still, through the worker's
// NonRetryableAnswers wrapper, rather than failing the turn.
func TestAnUnusableAnswerTakesEachGatesDefault(t *testing.T) {
	ctx := context.Background()
	for _, sentinel := range unusableAnswers {
		t.Run(sentinel.Error(), func(t *testing.T) {
			err := fmt.Errorf("structured completion (x): %w", sentinel)
			a := &activities.AgentLoopActivities{
				LLM:                activities.NonRetryableAnswers(erroringLLM{err}),
				DefaultGitHubOwner: "acme",
			}

			repo, gotErr := a.ExtractTargetRepository(ctx, activities.ExtractTargetRepositoryInput{Request: "fix the api repo"})
			require.NoError(t, gotErr)
			require.Empty(t, repo)

			needs, gotErr := a.CheckNeedsCapability(ctx, "hi")
			require.NoError(t, gotErr)
			require.True(t, needs, "ambiguity defaults to the capability path")

			fits, gotErr := a.CheckSkillFit(ctx, activities.CheckSkillFitInput{Request: "hi"})
			require.NoError(t, gotErr)
			require.False(t, fits)

			fits, gotErr = a.CheckToolFit(ctx, activities.CheckToolFitInput{Request: "hi"})
			require.NoError(t, gotErr)
			require.False(t, fits)

			skill, gotErr := a.SelectSkill(ctx, activities.SelectSkillInput{
				Request: "hi", Candidates: []catalog.SkillDescriptor{{ID: "s"}},
			})
			require.NoError(t, gotErr)
			require.Empty(t, skill)

			choice, gotErr := a.SelectDelegate(ctx, activities.SelectDelegateInput{Request: "hi"})
			require.NoError(t, gotErr)
			require.Equal(t, activities.DelegateChoice{}, choice)

			composed, gotErr := a.ComposeResponse(ctx, activities.ComposeResponseInput{Request: "hi"})
			require.NoError(t, gotErr)
			require.Equal(t, activities.ComposedResponse{}, composed)
		})
	}
}

// The planners have no default to fall back to, so they keep the typed error.
func TestAnUnusableAnswerStillFailsThePlanners(t *testing.T) {
	ctx := context.Background()
	a := &activities.AgentLoopActivities{LLM: activities.NonRetryableAnswers(erroringLLM{llm.ErrRefused})}

	_, err := a.PlanAction(ctx, activities.PlanActionInput{Request: "hi"})
	require.ErrorIs(t, err, llm.ErrRefused)

	a.Models = staticModels{a.LLM}
	_, err = a.PlanAgentAction(ctx, activities.PlanAgentActionInput{Goal: "hi", Model: &catalog.ModelRef{Provider: "openai", Model: "m"}})
	require.ErrorIs(t, err, llm.ErrRefused)
}

// A transport failure is not an answer; it must still surface so Temporal retries it.
func TestATransportErrorStillFailsTheGates(t *testing.T) {
	ctx := context.Background()
	transport := errors.New("structured request: connection reset")
	a := &activities.AgentLoopActivities{LLM: activities.NonRetryableAnswers(erroringLLM{transport})}

	_, err := a.ExtractTargetRepository(ctx, activities.ExtractTargetRepositoryInput{Request: "fix the api repo"})
	require.ErrorIs(t, err, transport)

	_, err = a.CheckNeedsCapability(ctx, "hi")
	require.ErrorIs(t, err, transport)

	_, err = a.SelectDelegate(ctx, activities.SelectDelegateInput{Request: "hi"})
	require.ErrorIs(t, err, transport)
}
