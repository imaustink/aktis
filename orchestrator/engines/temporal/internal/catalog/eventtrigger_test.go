package catalog_test

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	dynamicfake "k8s.io/client-go/dynamic/fake"

	"github.com/aktisai/orchestrator/engines/temporal/internal/catalog"
)

func triggerCR(name string, spec map[string]any, ready string) *unstructured.Unstructured {
	obj := map[string]any{
		"apiVersion": "core.aktis.ai/v1alpha2",
		"kind":       "EventTrigger",
		"metadata":   map[string]any{"name": name, "namespace": "ns", "generation": int64(1)},
		"spec":       spec,
	}
	if ready != "" {
		obj["status"] = map[string]any{"conditions": []any{
			map[string]any{"type": "Ready", "status": ready, "observedGeneration": int64(1)},
		}}
	}
	return &unstructured.Unstructured{Object: obj}
}

func prEnvelope() catalog.Envelope {
	return catalog.Envelope{
		Source: "github", Kind: "webhook", ID: "d-1",
		Headers: map[string]string{"x-github-event": "pull_request"},
		Body: map[string]any{
			"action":       "labeled",
			"label":        map[string]any{"name": "ai-review"},
			"pull_request": map[string]any{"number": float64(42)},
			"repository":   map[string]any{"full_name": "acme/widgets"},
		},
		Repository: "acme/widgets",
	}
}

func TestDecodeEventTrigger(t *testing.T) {
	d, err := catalog.DecodeEventTrigger(triggerCR("review", map[string]any{
		"sourceRef": "github",
		"priority":  int64(5),
		"match":     map[string]any{"cel": `body.label.name == "ai-review"`},
		"params":    map[string]any{"number": "body.pull_request.number"},
		"target":    map[string]any{"agentRef": "swe", "readOnly": true, "promptTemplate": "Review #{{number}}"},
	}, "True"))
	require.NoError(t, err)
	require.NoError(t, d.Invalid())
	require.True(t, d.Ready)
	require.Equal(t, int32(5), d.Spec.Priority)
	require.True(t, d.Spec.Target.ReadOnly)

	m, err := catalog.MatchEventTriggers([]*catalog.EventTriggerDescriptor{d}, prEnvelope(), "")
	require.NoError(t, err)
	require.NotNil(t, m)
	require.Equal(t, "Review #42", m.Prompt)
	require.Equal(t, map[string]string{"number": "42"}, m.StringParams)
}

// Ready is core-controller's verdict that the target refs resolve. An
// unreconciled or NotReady trigger must not dispatch — fail closed.
func TestEventTriggerRequiresReady(t *testing.T) {
	spec := map[string]any{"target": map[string]any{"orchestrator": map[string]any{}, "promptTemplate": "x"}}
	for _, ready := range []string{"", "False", "Unknown"} {
		d, err := catalog.DecodeEventTrigger(triggerCR("t", spec, ready))
		require.NoError(t, err)
		m, err := catalog.MatchEventTriggers([]*catalog.EventTriggerDescriptor{d}, prEnvelope(), "")
		require.NoError(t, err)
		require.Nil(t, m, "Ready=%q must not match", ready)
	}
}

// An edit bumps metadata.generation and leaves the previous spec's Ready
// condition in place until the controller re-checks; that stale True must not
// dispatch the new, unchecked spec.
func TestEventTriggerStaleReadyDoesNotMatch(t *testing.T) {
	spec := map[string]any{"target": map[string]any{"orchestrator": map[string]any{}, "promptTemplate": "x"}}
	cr := triggerCR("t", spec, "True")
	cr.SetGeneration(2)
	d, err := catalog.DecodeEventTrigger(cr)
	require.NoError(t, err)
	require.False(t, d.Ready)
	m, err := catalog.MatchEventTriggers([]*catalog.EventTriggerDescriptor{d}, prEnvelope(), "")
	require.NoError(t, err)
	require.Nil(t, m)

	// Once the controller has reconciled generation 2, it matches again.
	conditions := cr.Object["status"].(map[string]any)["conditions"].([]any)
	conditions[0].(map[string]any)["observedGeneration"] = int64(2)
	d, err = catalog.DecodeEventTrigger(cr)
	require.NoError(t, err)
	require.True(t, d.Ready)
}

func TestEventTriggerInvalidTargetsNeverMatch(t *testing.T) {
	for name, target := range map[string]catalog.EventTriggerTarget{
		"two targets":         {SkillRef: "s", AgentRef: "a", PromptTemplate: "x"},
		"no target":           {PromptTemplate: "x"},
		"no prompt for skill": {SkillRef: "s"},
		// docs/adr/0055
		"unknown outcome":         {AgentRef: "a", PromptTemplate: "x", ReadOnly: true, Outcome: "approve"},
		"outcome on writable run": {AgentRef: "a", PromptTemplate: "x", Outcome: "coordination"},
		"outcome on a skill":      {SkillRef: "s", PromptTemplate: "x", ReadOnly: true, Outcome: "verdict"},
	} {
		d := catalog.NewEventTriggerDescriptor(name, catalog.EventTriggerSpec{Target: target}, true)
		require.Error(t, d.Invalid(), name)
		m, err := catalog.MatchEventTriggers([]*catalog.EventTriggerDescriptor{d}, prEnvelope(), "")
		require.NoError(t, err)
		require.Nil(t, m, name)
	}

	// A match that is statically not bool is a compile error (§3), so the
	// trigger is never Ready; a dyn one is only judged at runtime.
	nonBool := catalog.NewEventTriggerDescriptor("t", catalog.EventTriggerSpec{
		Match:  catalog.EventTriggerMatch{CEL: "size(headers)"},
		Target: catalog.EventTriggerTarget{Orchestrator: &struct{}{}, PromptTemplate: "x"},
	}, true)
	require.ErrorContains(t, nonBool.Invalid(), "want bool")
	dynMatch := catalog.NewEventTriggerDescriptor("t", catalog.EventTriggerSpec{
		Match:  catalog.EventTriggerMatch{CEL: "body.action"},
		Target: catalog.EventTriggerTarget{Orchestrator: &struct{}{}, PromptTemplate: "x"},
	}, true)
	require.NoError(t, dynMatch.Invalid())
	m, err := catalog.MatchEventTriggers([]*catalog.EventTriggerDescriptor{dynMatch}, prEnvelope(), "")
	require.NoError(t, err)
	require.Nil(t, m, "a runtime non-bool is a non-match")

	// A toolRef needs no prompt: its params are the input.
	d := catalog.NewEventTriggerDescriptor("tool", catalog.EventTriggerSpec{Target: catalog.EventTriggerTarget{ToolRef: "t"}}, true)
	require.NoError(t, d.Invalid())
}

func TestEventTriggerToolInput(t *testing.T) {
	match := func(params map[string]string) string {
		d := catalog.NewEventTriggerDescriptor("t", catalog.EventTriggerSpec{
			Params: params,
			Target: catalog.EventTriggerTarget{ToolRef: "tool"},
		}, true)
		m, err := catalog.MatchEventTriggers([]*catalog.EventTriggerDescriptor{d}, prEnvelope(), "")
		require.NoError(t, err)
		require.NotNil(t, m)
		return m.ToolInput
	}
	require.Equal(t, "{}", match(nil))
	require.Equal(t, "acme/widgets", match(map[string]string{"input": "body.repository.full_name"}))
	require.Equal(t, `{"input":"acme/widgets","n":42}`,
		match(map[string]string{"input": "body.repository.full_name", "n": "body.pull_request.number"}))
}

func TestEventTriggerReplyIssueNumberMustBeANumber(t *testing.T) {
	d := catalog.NewEventTriggerDescriptor("t", catalog.EventTriggerSpec{
		Target: catalog.EventTriggerTarget{Orchestrator: &struct{}{}, PromptTemplate: "x"},
		Reply: &catalog.EventTriggerReply{GitHub: &catalog.EventGitHubReply{
			Repository: "acme/widgets", IssueNumber: "{{numbr}}", // typo: left verbatim
		}},
	}, true)
	_, err := catalog.MatchEventTriggers([]*catalog.EventTriggerDescriptor{d}, prEnvelope(), "")
	var matchErr *catalog.MatchError
	require.ErrorAs(t, err, &matchErr)
	require.Equal(t, "t", matchErr.Trigger)
}

func TestFormatJSNumber(t *testing.T) {
	for in, want := range map[float64]string{
		12.75:     "12.75",
		0.1:       "0.1",
		5:         "5",
		-3.5:      "-3.5",
		1e6:       "1000000",
		1e21:      "1e+21",
		1.5e21:    "1.5e+21",
		1e-6:      "0.000001",
		1e-7:      "1e-7",
		123.456e5: "12345600",
		-1.25e-9:  "-1.25e-9",
	} {
		require.Equal(t, want, catalog.FormatJSNumber(in), "%v", in)
	}
}

func TestRunEventTriggerWatchKeepsTheRegistryCurrent(t *testing.T) {
	scheme := runtime.NewScheme()
	client := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(scheme,
		map[schema.GroupVersionResource]string{catalog.EventTriggerGVR: "EventTriggerList"},
	)
	triggers := client.Resource(catalog.EventTriggerGVR).Namespace("ns")

	review := map[string]any{
		"match":  map[string]any{"cel": `body.label.name == "ai-review"`},
		"target": map[string]any{"agentRef": "swe", "promptTemplate": "Review"},
	}
	_, err := triggers.Create(context.Background(), triggerCR("review", review, "True"), metav1.CreateOptions{})
	require.NoError(t, err)

	reg := catalog.NewEventTriggerRegistry()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- catalog.RunEventTriggerWatch(ctx, client, "ns", reg) }()

	matches := func() bool {
		m, err := reg.Match(prEnvelope(), "")
		return err == nil && m != nil
	}
	require.Eventually(t, matches, 5*time.Second, 10*time.Millisecond)

	// An edit that breaks the CEL must REPLACE the working version, not leave
	// it dispatching: the trigger stops matching.
	broken := map[string]any{
		"match":  map[string]any{"cel": `body.label.name ==`},
		"target": map[string]any{"agentRef": "swe", "promptTemplate": "Review"},
	}
	_, err = triggers.Update(context.Background(), triggerCR("review", broken, "True"), metav1.UpdateOptions{})
	require.NoError(t, err)
	require.Eventually(t, func() bool { return !matches() }, 5*time.Second, 10*time.Millisecond)
	require.Equal(t, 1, reg.Len(), "the broken trigger is held, as a never-matching entry")

	require.NoError(t, triggers.Delete(context.Background(), "review", metav1.DeleteOptions{}))
	require.Eventually(t, func() bool { return reg.Len() == 0 }, 5*time.Second, 10*time.Millisecond)

	cancel()
	require.NoError(t, <-done)
}

// docs/adr/0052 §3: target.none decodes from the CR, needs no prompt, is a
// target of its own (exclusive with the other four) and carries no run mode.
func TestEventTriggerTargetNone(t *testing.T) {
	d, err := catalog.DecodeEventTrigger(triggerCR("factory-done", map[string]any{
		"match":      map[string]any{"cel": `kind == "run"`},
		"target":     map[string]any{"none": map[string]any{}},
		"onComplete": map[string]any{"emitTo": "runs"},
	}, "True"))
	require.NoError(t, err)
	require.NoError(t, d.Invalid())
	require.Equal(t, catalog.TargetNone, d.Spec.Target.Kind())
	require.Equal(t, "runs", d.Spec.OnComplete.EmitTo)

	run := catalog.Envelope{Source: "runs", Kind: "run", ID: "r-1", Body: map[string]any{}}
	m, err := catalog.MatchEventTriggers([]*catalog.EventTriggerDescriptor{d}, run, "")
	require.NoError(t, err)
	require.NotNil(t, m, "a run-kind envelope matches like any other")
	require.Equal(t, "", m.Prompt)

	for name, target := range map[string]catalog.EventTriggerTarget{
		"none + agentRef":       {None: &struct{}{}, AgentRef: "swe"},
		"none + orchestrator":   {None: &struct{}{}, Orchestrator: &struct{}{}},
		"none + readOnly":       {None: &struct{}{}, ReadOnly: true},
		"none + identity":       {None: &struct{}{}, Identity: "agent"},
		"none + promptTemplate": {None: &struct{}{}, PromptTemplate: "x"},
	} {
		bad := catalog.NewEventTriggerDescriptor(name, catalog.EventTriggerSpec{Target: target}, true)
		require.Error(t, bad.Invalid(), name)
	}

	for want, target := range map[string]catalog.EventTriggerTarget{
		catalog.TargetOrchestrator: {Orchestrator: &struct{}{}},
		catalog.TargetSkill:        {SkillRef: "s"},
		catalog.TargetAgent:        {AgentRef: "a"},
		catalog.TargetTool:         {ToolRef: "t"},
	} {
		require.Equal(t, want, target.Kind())
	}
}

// docs/adr/0052 §3: addLabels / assignees render like removeLabel; entries
// that render empty are dropped, and an all-empty list is omitted.
func TestEventTriggerReplyAddLabelsAndAssignees(t *testing.T) {
	render := func(addLabels, assignees []string) *catalog.RenderedGitHubReply {
		d := catalog.NewEventTriggerDescriptor("t", catalog.EventTriggerSpec{
			Params: map[string]string{"repo": "body.repository.full_name", "number": "body.pull_request.number", "empty": `""`},
			Target: catalog.EventTriggerTarget{None: &struct{}{}},
			Reply: &catalog.EventTriggerReply{GitHub: &catalog.EventGitHubReply{
				Repository: "{{repo}}", IssueNumber: "{{number}}", AddLabels: addLabels, Assignees: assignees,
			}},
		}, true)
		require.NoError(t, d.Invalid())
		m, err := catalog.MatchEventTriggers([]*catalog.EventTriggerDescriptor{d}, prEnvelope(), "")
		require.NoError(t, err)
		require.NotNil(t, m)
		return m.Reply.GitHub
	}

	g := render([]string{"factory-review", "pr-{{number}}", "{{empty}}"}, []string{"{{empty}}", "octo"})
	require.Equal(t, []string{"factory-review", "pr-42"}, g.AddLabels)
	require.Equal(t, []string{"octo"}, g.Assignees)

	g = render([]string{"{{empty}}"}, nil)
	require.Nil(t, g.AddLabels)
	require.Nil(t, g.Assignees)
	raw, err := json.Marshal(g)
	require.NoError(t, err)
	require.NotContains(t, string(raw), "addLabels")
	require.NotContains(t, string(raw), "assignees")
}

// docs/adr/0049: same rule as the CRD's admission CEL and @aktis/event-triggers.
func TestAnIdentityOverrideOnAToolTriggerIsInvalid(t *testing.T) {
	bad := catalog.NewEventTriggerDescriptor("t", catalog.EventTriggerSpec{
		Target: catalog.EventTriggerTarget{ToolRef: "http-get", Identity: "agent"},
	}, true)
	require.Error(t, bad.Invalid())
	ok := catalog.NewEventTriggerDescriptor("a", catalog.EventTriggerSpec{
		Target: catalog.EventTriggerTarget{AgentRef: "swe", PromptTemplate: "p", Identity: "agent"},
	}, true)
	require.NoError(t, ok.Invalid())
}

// docs/adr/0055 §2-3: the new onComplete fields decode from the CR.
func TestEventTriggerOnCompleteWaitAndSerializeDecode(t *testing.T) {
	d, err := catalog.DecodeEventTrigger(triggerCR("factory-park", map[string]any{
		"match":  map[string]any{"cel": `kind == "run"`},
		"params": map[string]any{"repository": "body.params.repository", "waitFor": "body.outcome.coordination.number"},
		"target": map[string]any{"none": map[string]any{}},
		"onComplete": map[string]any{
			"emitTo":          "runs",
			"waitUntilClosed": map[string]any{"repositoryParam": "repository", "numberParam": "waitFor"},
			"serialize":       map[string]any{"group": "factory-coordinate", "keyParam": "repository"},
		},
	}, "True"))
	require.NoError(t, err)
	require.NoError(t, d.Invalid())
	oc := d.Spec.OnComplete
	require.NotNil(t, oc.WaitUntilClosed)
	require.Equal(t, "repository", oc.WaitUntilClosed.RepositoryParam)
	require.Equal(t, "waitFor", oc.WaitUntilClosed.NumberParam)
	require.NotNil(t, oc.Serialize)
	require.Equal(t, "factory-coordinate", oc.Serialize.Group)
	require.Equal(t, "repository", oc.Serialize.KeyParam)
}

// onComplete.newSegment decodes from the CR and is echoed as-is.
func TestEventTriggerOnCompleteNewSegmentDecode(t *testing.T) {
	d, err := catalog.DecodeEventTrigger(triggerCR("factory-next-phase", map[string]any{
		"match":      map[string]any{"cel": `kind == "run"`},
		"target":     map[string]any{"none": map[string]any{}},
		"onComplete": map[string]any{"emitTo": "runs", "newSegment": true},
	}, "True"))
	require.NoError(t, err)
	require.NoError(t, d.Invalid())
	require.True(t, d.Spec.OnComplete.NewSegment)
	raw, err := json.Marshal(d.Spec.OnComplete)
	require.NoError(t, err)
	require.JSONEq(t, `{"emitTo":"runs","newSegment":true}`, string(raw))
}

// onComplete.waitForChecks decodes from the CR, is echoed as-is, and a
// timeout outside 1-360 minutes or a missing param makes the trigger invalid.
func TestEventTriggerOnCompleteWaitForChecks(t *testing.T) {
	decode := func(waitForChecks map[string]any) *catalog.EventTriggerDescriptor {
		d, err := catalog.DecodeEventTrigger(triggerCR("factory-checks", map[string]any{
			"match":      map[string]any{"cel": `kind == "run"`},
			"params":     map[string]any{"repository": "body.params.repository", "number": "body.outcome.pullRequest.number"},
			"target":     map[string]any{"none": map[string]any{}},
			"onComplete": map[string]any{"emitTo": "runs", "waitForChecks": waitForChecks},
		}, "True"))
		require.NoError(t, err)
		return d
	}

	d := decode(map[string]any{"repositoryParam": "repository", "numberParam": "number", "timeoutMinutes": int64(30)})
	require.NoError(t, d.Invalid())
	c := d.Spec.OnComplete.WaitForChecks
	require.NotNil(t, c)
	require.Equal(t, "repository", c.RepositoryParam)
	require.Equal(t, "number", c.NumberParam)
	require.NotNil(t, c.TimeoutMinutes)
	require.Equal(t, 30, *c.TimeoutMinutes)
	raw, err := json.Marshal(d.Spec.OnComplete)
	require.NoError(t, err)
	require.JSONEq(t, `{"emitTo":"runs","waitForChecks":{"repositoryParam":"repository","numberParam":"number","timeoutMinutes":30}}`, string(raw))

	// Unset: the gateway's default applies, and nothing is echoed for it.
	d = decode(map[string]any{"repositoryParam": "repository", "numberParam": "number"})
	require.NoError(t, d.Invalid())
	require.Nil(t, d.Spec.OnComplete.WaitForChecks.TimeoutMinutes)
	raw, err = json.Marshal(d.Spec.OnComplete)
	require.NoError(t, err)
	require.JSONEq(t, `{"emitTo":"runs","waitForChecks":{"repositoryParam":"repository","numberParam":"number"}}`, string(raw))

	for _, bound := range []int64{1, 360} {
		require.NoError(t, decode(map[string]any{"repositoryParam": "repository", "numberParam": "number", "timeoutMinutes": bound}).Invalid())
	}
	for _, bad := range []int64{0, -5, 361} {
		err := decode(map[string]any{"repositoryParam": "repository", "numberParam": "number", "timeoutMinutes": bad}).Invalid()
		require.ErrorContains(t, err, "timeoutMinutes must be 1-360")
	}
	require.ErrorContains(t, decode(map[string]any{"repositoryParam": "repository"}).Invalid(), "repositoryParam and numberParam are required")
}

// docs/adr/0055 §1: a conflict-kind envelope matches like any other.
func TestEventTriggerMatchesConflictKind(t *testing.T) {
	d, err := catalog.DecodeEventTrigger(triggerCR("factory-resync", map[string]any{
		"match":  map[string]any{"cel": `kind == "conflict" && body.pullRequest.number == 12`},
		"params": map[string]any{"number": "body.pullRequest.number"},
		"target": map[string]any{"none": map[string]any{}},
	}, "True"))
	require.NoError(t, err)
	require.NoError(t, d.Invalid())
	env := catalog.Envelope{Source: "pr-conflicts", Kind: "conflict", ID: "c-1", Body: map[string]any{"pullRequest": map[string]any{"number": int64(12)}}}
	m, err := catalog.MatchEventTriggers([]*catalog.EventTriggerDescriptor{d}, env, "")
	require.NoError(t, err)
	require.NotNil(t, m)
	require.Equal(t, "12", m.StringParams["number"])
}

// docs/adr/0055: a read-only agent target may name its outcome.
func TestEventTriggerOutcomeOnAReadOnlyAgent(t *testing.T) {
	for _, o := range []string{catalog.OutcomeVerdict, catalog.OutcomeCoordination, catalog.OutcomePlan} {
		d := catalog.NewEventTriggerDescriptor("c", catalog.EventTriggerSpec{Target: catalog.EventTriggerTarget{
			AgentRef: "a", PromptTemplate: "x", ReadOnly: true, Outcome: o,
		}}, true)
		require.NoError(t, d.Invalid(), o)
	}
}

// The plan outcome (phased work) is read-only like the others.
func TestEventTriggerPlanOutcomeRequiresReadOnly(t *testing.T) {
	d := catalog.NewEventTriggerDescriptor("c", catalog.EventTriggerSpec{Target: catalog.EventTriggerTarget{
		AgentRef: "a", PromptTemplate: "x", Outcome: catalog.OutcomePlan,
	}}, true)
	require.ErrorContains(t, d.Invalid(), "outcome requires agentRef and readOnly")
}
