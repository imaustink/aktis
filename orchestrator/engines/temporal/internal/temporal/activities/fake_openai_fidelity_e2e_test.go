package activities_test

import (
	"context"
	"math"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"sigs.k8s.io/yaml"

	"github.com/aktisai/orchestrator/engines/temporal/internal/callertools"
	"github.com/aktisai/orchestrator/engines/temporal/internal/catalog"
	"github.com/aktisai/orchestrator/engines/temporal/internal/llm"
	"github.com/aktisai/orchestrator/engines/temporal/internal/temporal/activities"
)

// The fake OpenAI (e2e/fakes/openai), driven by the REAL activities.
// e2e/specs/fake-openai-fidelity.e2e.ts starts the fake from its own files and
// runs these with FAKE_OPENAI_ORIGIN set, requiring each to PASS; everywhere
// else they skip.
//
// The fake reads the prompts these activities build. A prompt reworded here
// that the fake can no longer parse would otherwise surface as a cluster spec
// timing out on a turn that "went nowhere"; here it fails in seconds, naming
// the activity. The directive cases read the fixture skills out of the
// manifests the cluster applies, so they hold the fixtures to the fake too.

func fakeOpenAI(t *testing.T) *activities.AgentLoopActivities {
	t.Helper()
	origin := os.Getenv("FAKE_OPENAI_ORIGIN")
	if origin == "" {
		t.Skip("run by e2e/specs/fake-openai-fidelity.e2e.ts (FAKE_OPENAI_ORIGIN)")
	}
	return &activities.AgentLoopActivities{
		LLM:                activities.NonRetryableAnswers(llm.New(strings.TrimRight(origin, "/")+"/v1", "e2e-fake-openai", "gpt-4o-2024-08-06")),
		DefaultGitHubOwner: "e2e-org",
	}
}

// fixtureSkill is a Skill's markdown, out of an e2e manifest by name.
func fixtureSkill(t *testing.T, file, name string) string {
	t.Helper()
	raw, err := os.ReadFile(filepath.Join("..", "..", "..", "..", "..", "..", "e2e", "manifests", file))
	require.NoError(t, err)
	for _, doc := range strings.Split(string(raw), "\n---\n") {
		var obj struct {
			Metadata struct{ Name string }     `json:"metadata"`
			Spec     struct{ Markdown string } `json:"spec"`
		}
		require.NoError(t, yaml.Unmarshal([]byte(doc), &obj))
		if obj.Metadata.Name == name {
			return obj.Spec.Markdown
		}
	}
	t.Fatalf("no Skill %q in e2e/manifests/%s", name, file)
	return ""
}

var (
	kbSkill   = catalog.SkillDescriptor{ID: "knowledge-base-search", Description: "Search a knowledge base (Confluence, Slack, Drive) and answer from what it holds, citing sources."}
	sweAgent  = catalog.AgentDescriptor{ID: "claude-code-swe-agent", Description: "Writes and changes code in a GitHub repository: fixes bugs, opens pull requests."}
	fetchTool = catalog.ToolDescriptor{ID: "web-fetch", Description: "Fetch a public web page by URL and return its text."}
)

func TestE2EFakeOpenAIGates(t *testing.T) {
	a := fakeOpenAI(t)
	ctx := context.Background()

	needs, err := a.CheckNeedsCapability(ctx, "hello!")
	require.NoError(t, err)
	require.False(t, needs, "small talk needs no capability")
	needs, err = a.CheckNeedsCapability(ctx, "Using the Alpha knowledge base, what does the runbook say about rolling back?")
	require.NoError(t, err)
	require.True(t, needs)

	fits, err := a.CheckToolFit(ctx, activities.CheckToolFitInput{Request: "fetch https://example.com/ and summarise the page", Tool: fetchTool})
	require.NoError(t, err)
	require.True(t, fits)
	fits, err = a.CheckToolFit(ctx, activities.CheckToolFitInput{Request: "write me a recipe for banana bread", Tool: fetchTool})
	require.NoError(t, err)
	require.False(t, fits, "word overlap alone is not a fit")

	fits, err = a.CheckSkillFit(ctx, activities.CheckSkillFitInput{Request: "and what does the knowledge base say about incidents?", Skill: kbSkill})
	require.NoError(t, err)
	require.True(t, fits)
	fits, err = a.CheckSkillFit(ctx, activities.CheckSkillFitInput{Request: "open a pull request fixing the flaky test", Skill: kbSkill})
	require.NoError(t, err)
	require.False(t, fits)
}

func TestE2EFakeOpenAISelection(t *testing.T) {
	a := fakeOpenAI(t)
	ctx := context.Background()
	candidates := activities.SelectDelegateInput{
		Skills: []catalog.SkillDescriptor{kbSkill},
		Agents: []catalog.AgentDescriptor{sweAgent},
		Tools:  []catalog.ToolDescriptor{fetchTool},
	}

	for _, tc := range []struct {
		request string
		want    activities.DelegateChoice
	}{
		{"Using the Alpha knowledge base, what does the runbook say about rolling back a deploy?", activities.DelegateChoice{Kind: "skill", ID: kbSkill.ID}},
		{"Ask claude-code-swe-agent to fix the failing test in e2e-org/e2e-repo", activities.DelegateChoice{Kind: "agent", ID: sweAgent.ID}},
		{"fetch the page at https://example.com/", activities.DelegateChoice{Kind: "tool", ID: fetchTool.ID}},
		{"what's a good name for a cat?", activities.DelegateChoice{}},
	} {
		in := candidates
		in.Request = tc.request
		got, err := a.SelectDelegate(ctx, in)
		require.NoError(t, err)
		require.Equal(t, tc.want, got, tc.request)
	}

	id, err := a.SelectSkill(ctx, activities.SelectSkillInput{Request: "search the knowledge base for the runbook", Candidates: []catalog.SkillDescriptor{kbSkill}})
	require.NoError(t, err)
	require.Equal(t, kbSkill.ID, id)
}

func TestE2EFakeOpenAIRepository(t *testing.T) {
	a := fakeOpenAI(t)
	ctx := context.Background()
	for request, want := range map[string]string{
		"please fix the bug in the e2e-repo repository":          "e2e-org/e2e-repo",
		"open a PR against e2e-org/e2e-private":                  "e2e-org/e2e-private",
		"fix the failing test":                                   "",
		"update gitops/aktis/values.yaml with the new image tag": "",
	} {
		got, err := a.ExtractTargetRepository(ctx, activities.ExtractTargetRepositoryInput{Request: request})
		require.NoError(t, err)
		require.Equal(t, want, got, request)
	}
}

func TestE2EFakeOpenAIPlanning(t *testing.T) {
	a := fakeOpenAI(t)
	ctx := context.Background()
	search := catalog.ToolDescriptor{ID: "kb-search", Description: "Search the knowledge base.", Input: "a search query"}
	request := "what does the runbook say about rolling back a deploy?"

	// A skill's first step runs its tool, with the request as a plain input.
	plan, err := a.PlanAction(ctx, activities.PlanActionInput{Request: request, SkillMarkdown: "Search, then answer citing sources.", Tools: []catalog.ToolDescriptor{search}})
	require.NoError(t, err)
	require.Equal(t, "call_tool", plan.Action)
	require.Equal(t, search.ID, plan.ToolID)
	require.Equal(t, request, plan.ToolInput)

	// After it, the answer carries what the tool returned.
	passage := "To roll back, redeploy the previous image tag."
	plan, err = a.PlanAction(ctx, activities.PlanActionInput{
		Request: request, SkillMarkdown: "Search, then answer citing sources.", Tools: []catalog.ToolDescriptor{search},
		History: []activities.ActionRecord{{ToolID: search.ID, Input: request, Succeeded: true, Result: "[1] Runbook\n" + passage}},
	})
	require.NoError(t, err)
	require.Equal(t, "respond", plan.Action)
	require.Contains(t, plan.Response, passage)

	// RespondOnly pins the action; the answer still carries the result.
	plan, err = a.PlanAction(ctx, activities.PlanActionInput{
		Request: request, Tools: []catalog.ToolDescriptor{search}, RespondOnly: true,
		History: []activities.ActionRecord{{ToolID: search.ID, Input: request, Succeeded: true, Result: passage}},
	})
	require.NoError(t, err)
	require.Equal(t, "respond", plan.Action)
	require.Contains(t, plan.Response, passage)

	composed, err := a.ComposeResponse(ctx, activities.ComposeResponseInput{Request: request, Result: passage})
	require.NoError(t, err)
	require.Equal(t, activities.ComposedResponse{}, composed)
}

func TestE2EFakeOpenAIFixtureDirectives(t *testing.T) {
	a := fakeOpenAI(t)
	ctx := context.Background()
	battery := callertools.Descriptor{
		Name:           "get_device_battery",
		Description:    "Read the current battery percentage of an e2e-widget fleet device by serial number.",
		ParametersJSON: `{"type":"object","properties":{"serial":{"type":"string"}},"required":["serial"]}`,
	}
	request := "What is the battery level of e2e-widget fleet device SN-4417?"

	telemetry := fixtureSkill(t, "caller-tool-skills.yaml", "e2e-caller-tool-telemetry")
	plan, err := a.PlanAction(ctx, activities.PlanActionInput{Request: request, SkillMarkdown: telemetry, CallerTools: []callertools.Descriptor{battery}})
	require.NoError(t, err)
	require.Equal(t, "call_tool", plan.Action)
	require.Equal(t, callertools.ID(battery.Name), plan.ToolID)
	require.JSONEq(t, `{"serial":"SN-4417"}`, plan.ToolInput)

	plan, err = a.PlanAction(ctx, activities.PlanActionInput{
		Request: request, SkillMarkdown: telemetry, CallerTools: []callertools.Descriptor{battery},
		History: []activities.ActionRecord{{ToolID: callertools.ID(battery.Name), Input: `{"serial":"SN-4417"}`, Succeeded: true, Result: "37"}},
	})
	require.NoError(t, err)
	require.Equal(t, "respond", plan.Action)
	require.Contains(t, plan.Response, "37")

	// The refusing twin is never offered the tool, and says so in its own words.
	refused := fixtureSkill(t, "caller-tool-skills.yaml", "e2e-caller-tool-refused")
	plan, err = a.PlanAction(ctx, activities.PlanActionInput{Request: "Read the sealed diagnostic counters for e2e-sealed rack chassis SN-4417.", SkillMarkdown: refused})
	require.NoError(t, err)
	require.Equal(t, "respond", plan.Action)
	require.Equal(t, "SEALED_RACK_NO_TOOL", plan.Response)

	receipt := fixtureSkill(t, "event-trigger-skill.yaml", "e2e-ci-failure-skill")
	plan, err = a.PlanAction(ctx, activities.PlanActionInput{Request: "CI job \"e2e-ci-abc123\" failed on e2e-org/e2e-repo (branch main).\nRun: https://ci.example.invalid/runs/1", SkillMarkdown: receipt})
	require.NoError(t, err)
	require.Equal(t, "respond", plan.Action)
	require.Equal(t, "E2E-CI-SKILL-RECEIPT job=e2e-ci-abc123", plan.Response)
}

func TestE2EFakeOpenAIEmbeddings(t *testing.T) {
	fakeOpenAI(t)
	e := llm.NewEmbedder(strings.TrimRight(os.Getenv("FAKE_OPENAI_ORIGIN"), "/")+"/v1", "e2e-fake-openai", "")
	vectors, err := e.Embed(context.Background(), []string{
		"what does the runbook say about rolling back a deploy?",
		"To roll back a deploy, redeploy the previous image tag from the release branch.",
		"Team lunch is on Friday.",
	})
	require.NoError(t, err)
	require.Len(t, vectors, 3)
	for _, v := range vectors {
		require.Len(t, v, llm.DefaultEmbedDims, "the width the engine's collections are created with")
	}
	require.Greater(t, cosine(vectors[0], vectors[1]), cosine(vectors[0], vectors[2])+0.2, "real semantics: the passage that answers outranks the one that does not")
}

func cosine(a, b []float32) float64 {
	var dot, na, nb float64
	for i := range a {
		dot += float64(a[i]) * float64(b[i])
		na += float64(a[i]) * float64(a[i])
		nb += float64(b[i]) * float64(b[i])
	}
	return dot / (math.Sqrt(na) * math.Sqrt(nb))
}
