package catalog

import (
	"encoding/json"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"sigs.k8s.io/yaml"
)

// The example EventTriggers (examples/event-triggers) compile, and the
// software factory's routing (docs/adr/0052, docs/adr/0055) sends every run
// completion to exactly the step it should. The production copies in
// orchestrator/charts/aktis/values-production.yaml mirror these.
//
// Ported from @aktis/event-triggers' examples.test.ts: this is the one CEL
// evaluator (docs/adr/0056), so this is where the routing is proven.

func exampleTriggers(t *testing.T) []*EventTriggerDescriptor {
	t.Helper()
	_, file, _, _ := runtime.Caller(0)
	dir := filepath.Join(filepath.Dir(file), "..", "..", "..", "..", "..", "examples", "event-triggers")
	entries, err := os.ReadDir(dir)
	require.NoError(t, err)
	var out []*EventTriggerDescriptor
	for _, entry := range entries {
		name := entry.Name()
		if !strings.HasPrefix(name, "eventtrigger-") || !strings.HasSuffix(name, ".yaml") {
			continue
		}
		raw, err := os.ReadFile(filepath.Join(dir, name))
		require.NoError(t, err)
		obj := &unstructured.Unstructured{}
		require.NoError(t, yaml.Unmarshal(raw, &obj.Object), name)
		var spec EventTriggerSpec
		require.NoError(t, decodeSpec(obj, &spec), name)
		// Ready: these are the specs as written; readiness is core-controller's
		// call and not what this proves.
		out = append(out, NewEventTriggerDescriptor(obj.GetName(), spec, true))
	}
	return out
}

// routed is the winning trigger and its string params, or "ignored".
type routed struct {
	trigger string
	params  map[string]string
}

func route(t *testing.T, triggers []*EventTriggerDescriptor, envelopeJSON string) routed {
	t.Helper()
	var e Envelope
	require.NoError(t, json.Unmarshal([]byte(envelopeJSON), &e))
	m, err := MatchEventTriggers(triggers, e, "s")
	require.NoError(t, err)
	if m == nil {
		return routed{trigger: "ignored"}
	}
	return routed{trigger: m.Trigger.Name, params: m.StringParams}
}

// matchingTriggers is every trigger whose match accepts the event, not only
// route()'s winner: complements must never overlap.
func matchingTriggers(t *testing.T, triggers []*EventTriggerDescriptor, envelopeJSON string) []string {
	t.Helper()
	var e Envelope
	require.NoError(t, json.Unmarshal([]byte(envelopeJSON), &e))
	var names []string
	for _, d := range triggers {
		m, err := MatchEventTriggers([]*EventTriggerDescriptor{d}, e, "s")
		require.NoError(t, err)
		if m != nil {
			names = append(names, d.Name)
		}
	}
	return names
}

func runEvent(t *testing.T, trigger string, outcome map[string]any, status string, counts map[string]int, params map[string]string) string {
	t.Helper()
	if status == "" {
		status = "succeeded"
	}
	if counts == nil {
		counts = map[string]int{}
	}
	if params == nil {
		params = map[string]string{"repository": "acme/widgets", "number": "7", "title": "Add widgets"}
	}
	b, err := json.Marshal(map[string]any{
		"source": "runs", "kind": "run", "id": "e", "time": "2026-11-23T00:00:00Z", "headers": map[string]any{},
		"sender": map[string]any{"login": "alice", "isBot": false}, "repository": "acme/widgets",
		"body": map[string]any{
			"trigger": trigger, "status": status, "params": params, "outcome": outcome,
			"chain": map[string]any{"id": "c", "depth": 1, "counts": counts},
		},
	})
	require.NoError(t, err)
	return string(b)
}

// withChecks attaches the gateway's waitForChecks result (docs/adr/0062) to a
// run event; state "" leaves body.checks out, as for unreadable params.
func withChecks(t *testing.T, envelopeJSON, state string) string {
	t.Helper()
	if state == "" {
		return envelopeJSON
	}
	var e map[string]any
	require.NoError(t, json.Unmarshal([]byte(envelopeJSON), &e))
	e["body"].(map[string]any)["checks"] = map[string]any{"state": state, "headSha": "abc", "failing": []string{}, "pending": []string{}}
	b, err := json.Marshal(e)
	require.NoError(t, err)
	return string(b)
}

// afterChecks routes a ready review, which must go to factory-checks, and then
// that step's completion with the given checks state.
func afterChecks(t *testing.T, triggers []*EventTriggerDescriptor, reviewTrigger string, counts map[string]int, params map[string]string, state string) routed {
	t.Helper()
	held := route(t, triggers, runEvent(t, reviewTrigger, map[string]any{"verdict": "ready"}, "", counts, params))
	require.Equal(t, "factory-checks", held.trigger, "a ready review waits for its checks")
	next := map[string]int{}
	for k, v := range counts {
		next[k] = v
	}
	next["factory-checks"]++
	return route(t, triggers, withChecks(t, runEvent(t, "factory-checks", map[string]any{}, "", next, held.params), state))
}

func TestExampleEventTriggersAllCompile(t *testing.T) {
	triggers := exampleTriggers(t)
	require.Greater(t, len(triggers), 10)
	for _, d := range triggers {
		require.NoError(t, d.Invalid(), d.Name)
	}
}

func TestFactoryCoordinationRouting(t *testing.T) {
	triggers := exampleTriggers(t)

	t.Run("ai-triage on an issue goes to factory-intake, not straight to triage", func(t *testing.T) {
		got := route(t, triggers, `{"source":"github","kind":"webhook","id":"d","time":"t","headers":{"x-github-event":"issues"},
			"sender":{"login":"alice","isBot":false},"repository":"acme/widgets",
			"body":{"action":"labeled","label":{"name":"ai-triage"},"issue":{"number":7,"title":"Add widgets","body":""},"repository":{"full_name":"acme/widgets"}}}`)
		require.Equal(t, routed{trigger: "factory-intake", params: map[string]string{"repository": "acme/widgets", "number": "7", "title": "Add widgets"}}, got)
	})

	t.Run("an intake completion is planned first", func(t *testing.T) {
		got := route(t, triggers, runEvent(t, "factory-intake", map[string]any{}, "", nil, nil))
		require.Equal(t, routed{trigger: "factory-plan", params: map[string]string{"repository": "acme/widgets", "number": "7", "title": "Add widgets"}}, got)
	})

	for _, from := range []string{"factory-plan", "factory-park"} {
		t.Run("a "+from+" completion is coordinated", func(t *testing.T) {
			require.Equal(t, "factory-coordinate", route(t, triggers, runEvent(t, from, map[string]any{}, "", nil, nil)).trigger)
		})
	}

	// The gateway's onComplete.inFlight read (docs/adr/0055 §3): an empty
	// board skips the coordinator; a busy or unknown one does not.
	withInFlight := func(t *testing.T, envelopeJSON string, inFlight map[string]any) string {
		t.Helper()
		var e map[string]any
		require.NoError(t, json.Unmarshal([]byte(envelopeJSON), &e))
		e["body"].(map[string]any)["inFlight"] = inFlight
		b, err := json.Marshal(e)
		require.NoError(t, err)
		return string(b)
	}
	t.Run("a plan completion onto an empty board skips the coordinator", func(t *testing.T) {
		got := route(t, triggers, withInFlight(t, runEvent(t, "factory-plan", map[string]any{}, "", nil, nil),
			map[string]any{"pullRequests": []int{}, "issues": []int{}}))
		require.Equal(t, "factory-triage", got.trigger)
		require.Equal(t, map[string]string{
			"repository": "acme/widgets", "number": "7", "closesIssue": "7", "title": "Add widgets",
			"phases": "1", "phase": "1", "issue": "7", "stack": "", "draft": "false",
		}, got.params)
	})
	for name, board := range map[string]map[string]any{
		"an open pull request":    {"pullRequests": []int{12}, "issues": []int{}},
		"another in-flight issue": {"pullRequests": []int{}, "issues": []int{9}},
	} {
		t.Run("a plan completion with "+name+" is coordinated", func(t *testing.T) {
			got := route(t, triggers, withInFlight(t, runEvent(t, "factory-plan", map[string]any{}, "", nil, nil), board))
			require.Equal(t, "factory-coordinate", got.trigger)
		})
	}
	t.Run("a park completion is coordinated even onto an empty board", func(t *testing.T) {
		got := route(t, triggers, withInFlight(t, runEvent(t, "factory-park", map[string]any{}, "", nil, nil),
			map[string]any{"pullRequests": []int{}, "issues": []int{}}))
		require.Equal(t, "factory-coordinate", got.trigger)
	})

	toTriage := []struct {
		name    string
		outcome map[string]any
		counts  map[string]int
		status  string
	}{
		{"proceed", map[string]any{"coordination": map[string]any{"decision": "proceed"}}, nil, "succeeded"},
		{"no decision", map[string]any{"coordination": map[string]any{"decision": "none"}}, nil, "succeeded"},
		{"no outcome at all", map[string]any{}, nil, "succeeded"},
		{"a failed coordinator", map[string]any{"coordination": map[string]any{"decision": "wait", "number": 5}}, nil, "failed"},
		{"a wait on itself", map[string]any{"coordination": map[string]any{"decision": "wait", "number": 7}}, nil, "succeeded"},
		{"a wait past 5 waits", map[string]any{"coordination": map[string]any{"decision": "wait", "number": 5}}, map[string]int{"factory-park": 5}, "succeeded"},
		{"a stack on itself", map[string]any{"coordination": map[string]any{"decision": "stack", "number": 7}}, nil, "succeeded"},
	}
	for _, c := range toTriage {
		t.Run(c.name+" -> factory-triage", func(t *testing.T) {
			require.Equal(t, "factory-triage", route(t, triggers, runEvent(t, "factory-coordinate", c.outcome, c.status, c.counts, nil)).trigger)
		})
	}

	t.Run("wait <N> -> factory-park, carrying N as waitFor", func(t *testing.T) {
		got := route(t, triggers, runEvent(t, "factory-coordinate",
			map[string]any{"coordination": map[string]any{"decision": "wait", "number": 5}}, "", map[string]int{"factory-park": 4}, nil))
		require.Equal(t, "factory-park", got.trigger)
		require.Equal(t, "5", got.params["waitFor"])
		require.Equal(t, "7", got.params["number"])
		require.Equal(t, "acme/widgets", got.params["repository"])
	})

	t.Run("stack <N> -> factory-triage-stacked, carrying N as stackOn", func(t *testing.T) {
		got := route(t, triggers, runEvent(t, "factory-coordinate",
			map[string]any{"coordination": map[string]any{"decision": "stack", "number": 12}}, "", nil, nil))
		require.Equal(t, "factory-triage-stacked", got.trigger)
		require.Equal(t, "12", got.params["stackOn"])
		require.Equal(t, "7", got.params["closesIssue"])
	})

	for _, from := range []string{"factory-triage", "factory-triage-stacked"} {
		t.Run("a "+from+" run that opened a PR is reviewed", func(t *testing.T) {
			got := route(t, triggers, runEvent(t, from,
				map[string]any{"pullRequest": map[string]any{"number": 12, "url": "u"}, "madeNewCommits": true}, "", nil, nil))
			require.Equal(t, "factory-review", got.trigger)
			require.Equal(t, "12", got.params["number"])
		})
	}
}

// A ready review waits for the PR's checks (docs/adr/0062); factory-fix,
// factory-phase and factory-handoff partition the outcome.
func TestFactoryChecksRouting(t *testing.T) {
	triggers := exampleTriggers(t)
	pr := map[string]string{"repository": "acme/widgets", "number": "12"}
	phase1 := map[string]string{"repository": "acme/widgets", "number": "12", "issue": "7", "phase": "1", "phases": "3", "stack": ""}

	t.Run("a ready review waits for its checks, carrying where it came from", func(t *testing.T) {
		got := route(t, triggers, runEvent(t, "factory-review", map[string]any{"verdict": "ready"}, "", nil, phase1))
		require.Equal(t, "factory-checks", got.trigger)
		require.Equal(t, "factory-review", got.params["origin"])
		require.Equal(t, "12", got.params["number"])
		require.Equal(t, "1", got.params["phase"])
		require.Equal(t, "7", got.params["issue"])
	})

	t.Run("a failed review run doesn't wait for checks", func(t *testing.T) {
		got := route(t, triggers, runEvent(t, "factory-review", map[string]any{"verdict": "ready"}, "failed", nil, pr))
		require.Equal(t, "factory-handoff", got.trigger)
	})

	for state, why := range map[string]string{
		"passing": "ready to merge and its checks pass",
		"none":    "it has no checks",
		"":        "its checks could not be read",
		"unknown": "its checks could not be read",
		"pending": "still running when the wait timed out",
		"closed":  "closed while waiting for its checks",
	} {
		t.Run("checks "+state+" on an unphased PR hand off", func(t *testing.T) {
			got := afterChecks(t, triggers, "factory-review", nil, pr, state)
			require.Equal(t, "factory-handoff", got.trigger)
			require.Equal(t, "12", got.params["number"])
			require.Contains(t, got.params["reason"], why)
		})
	}

	t.Run("failing checks go to a fix run, which knows why it runs", func(t *testing.T) {
		got := afterChecks(t, triggers, "factory-review", map[string]int{"factory-fix": 1}, pr, "failing")
		require.Equal(t, "factory-fix", got.trigger)
		require.Equal(t, "12", got.params["number"])
		require.Equal(t, "false", got.params["draft"])
	})

	t.Run("failing checks on a phase keep it a draft and carry the phase", func(t *testing.T) {
		got := afterChecks(t, triggers, "factory-review", nil, phase1, "failing")
		require.Equal(t, "factory-fix", got.trigger)
		require.Equal(t, "true", got.params["draft"])
		require.Equal(t, "1", got.params["phase"])
		require.Equal(t, "7", got.params["issue"])
	})

	t.Run("failing checks with the fix rounds used up hand off", func(t *testing.T) {
		got := afterChecks(t, triggers, "factory-review", map[string]int{"factory-fix": 2}, pr, "failing")
		require.Equal(t, "factory-handoff", got.trigger)
		require.Contains(t, got.params["reason"], "checks are failing and the automated fix rounds are used up")
	})

	t.Run("a phase whose checks fail doesn't start the next phase", func(t *testing.T) {
		got := afterChecks(t, triggers, "factory-review", map[string]int{"factory-fix": 2}, phase1, "failing")
		require.Equal(t, "factory-handoff", got.trigger)
	})

	t.Run("a phase whose checks are still running doesn't start the next phase", func(t *testing.T) {
		got := afterChecks(t, triggers, "factory-review", nil, phase1, "pending")
		require.Equal(t, "factory-handoff", got.trigger)
		require.Contains(t, got.params["reason"], "still running")
	})

	for _, state := range []string{"", "unknown"} {
		t.Run("a phase whose checks could not be read ("+state+") doesn't start the next phase", func(t *testing.T) {
			got := afterChecks(t, triggers, "factory-review", nil, phase1, state)
			require.Equal(t, "factory-handoff", got.trigger)
			require.Contains(t, got.params["reason"], "its checks could not be read")
			// route() picks one winner by name; factory-phase must not match at all.
			held := route(t, triggers, runEvent(t, "factory-review", map[string]any{"verdict": "ready"}, "", nil, phase1))
			ev := withChecks(t, runEvent(t, "factory-checks", map[string]any{}, "", map[string]int{"factory-checks": 1}, held.params), state)
			require.Equal(t, []string{"factory-handoff"}, matchingTriggers(t, triggers, ev))
		})
	}

	t.Run("the last phase whose checks could not be read is not reported done", func(t *testing.T) {
		last := map[string]string{"repository": "acme/widgets", "number": "14", "issue": "7", "phase": "3", "phases": "3", "stack": "12,13"}
		got := afterChecks(t, triggers, "factory-review", nil, last, "unknown")
		require.Equal(t, "factory-handoff", got.trigger)
		require.Contains(t, got.params["reason"], "its checks could not be read")
	})

	t.Run("ai-review: a same-repo PR's failing checks are fixed, a fork's are handed off", func(t *testing.T) {
		same := map[string]string{"repository": "acme/widgets", "number": "12", "headRepository": "acme/widgets"}
		require.Equal(t, "factory-fix", afterChecks(t, triggers, "github-pr-review", nil, same, "failing").trigger)

		fork := map[string]string{"repository": "acme/widgets", "number": "12", "headRepository": "mallory/widgets"}
		got := afterChecks(t, triggers, "github-pr-review", nil, fork, "failing")
		require.Equal(t, "factory-handoff", got.trigger)
		require.Contains(t, got.params["reason"], "not in this repository")

		deleted := map[string]string{"repository": "acme/widgets", "number": "12", "headRepository": ""}
		require.Equal(t, "factory-handoff", afterChecks(t, triggers, "github-pr-review", nil, deleted, "failing").trigger)
	})

	t.Run("a fix after failing checks is re-reviewed", func(t *testing.T) {
		fixed := map[string]string{"repository": "acme/widgets", "number": "12", "draft": "false"}
		got := route(t, triggers, runEvent(t, "factory-fix", map[string]any{"madeNewCommits": true}, "", map[string]int{"factory-fix": 1, "factory-review": 1, "factory-checks": 1}, fixed))
		require.Equal(t, "factory-review", got.trigger)
	})
}

func TestConflictResyncRouting(t *testing.T) {
	triggers := exampleTriggers(t)

	t.Run("a conflict event goes to factory-resync on that PR", func(t *testing.T) {
		got := route(t, triggers, `{"source":"pr-conflicts","kind":"conflict","id":"e","time":"t","headers":{},
			"sender":{"login":"alice","isBot":false},"repository":"acme/widgets",
			"body":{"pullRequest":{"number":12,"url":"u","title":"Add widgets","baseRef":"main","baseSha":"b","headRef":"f","headSha":"h"}}}`)
		require.Equal(t, routed{trigger: "factory-resync", params: map[string]string{
			"repository": "acme/widgets", "number": "12", "title": "Add widgets", "baseRef": "main",
		}}, got)
	})

	resynced := func(outcome map[string]any, status string) string {
		return runEvent(t, "factory-resync", outcome, status, nil,
			map[string]string{"repository": "acme/widgets", "number": "12", "title": "T", "baseRef": "main"})
	}

	t.Run("a resync that pushed is re-reviewed", func(t *testing.T) {
		got := route(t, triggers, resynced(map[string]any{"madeNewCommits": true}, ""))
		require.Equal(t, "factory-review", got.trigger)
		require.Equal(t, "12", got.params["number"])
	})

	for _, c := range []struct {
		name, status, why string
		outcome           map[string]any
	}{
		{"pushed nothing", "succeeded", "pushed no changes", map[string]any{"madeNewCommits": false}},
		{"failed", "failed", "did not succeed", map[string]any{}},
	} {
		t.Run("a resync that "+c.name+" is handed off", func(t *testing.T) {
			got := route(t, triggers, resynced(c.outcome, c.status))
			require.Equal(t, "factory-handoff", got.trigger)
			require.Equal(t, "12", got.params["number"])
			require.Equal(t, "alice", got.params["assignee"])
			require.Contains(t, got.params["reason"], c.why)
		})
	}
}

// Phased work (docs/adr/0061): the planner's phase count reaches phase 1,
// travels through the review/fix loop, and a ready review of a phase that
// isn't the last starts the next one, stacked on it. factory-fix,
// factory-phase and factory-handoff must still partition review completions.
func TestFactoryPhasedRouting(t *testing.T) {
	triggers := exampleTriggers(t)
	plan := func(k int) map[string]any { return map[string]any{"plan": map[string]any{"phases": k}} }
	emptyBoard := func(t *testing.T, envelopeJSON string) string {
		t.Helper()
		var e map[string]any
		require.NoError(t, json.Unmarshal([]byte(envelopeJSON), &e))
		e["body"].(map[string]any)["inFlight"] = map[string]any{"pullRequests": []int{}, "issues": []int{}}
		b, err := json.Marshal(e)
		require.NoError(t, err)
		return string(b)
	}
	issue := map[string]string{"repository": "acme/widgets", "number": "7", "title": "Add widgets"}
	with := func(base map[string]string, kv ...string) map[string]string {
		out := map[string]string{}
		for k, v := range base {
			out[k] = v
		}
		for i := 0; i+1 < len(kv); i += 2 {
			out[kv[i]] = kv[i+1]
		}
		return out
	}
	// A factory-review run's params on phase `phase` of `phases`, PR `pr`.
	reviewed := func(pr, phase, phases, stack string) map[string]string {
		return map[string]string{"repository": "acme/widgets", "number": pr, "issue": "7", "phase": phase, "phases": phases, "stack": stack}
	}
	ready := map[string]any{"verdict": "ready"}
	changes := map[string]any{"verdict": "changes-requested"}

	t.Run("a 3-phase plan onto an empty board starts phase 1 as a draft that doesn't close the issue", func(t *testing.T) {
		got := route(t, triggers, emptyBoard(t, runEvent(t, "factory-plan", plan(3), "", nil, issue)))
		require.Equal(t, "factory-triage", got.trigger)
		require.Equal(t, with(issue, "phases", "3", "phase", "1", "issue", "7", "stack", "", "closesIssue", "", "draft", "true"), got.params)
	})

	t.Run("a failed planner falls back to one phase", func(t *testing.T) {
		got := route(t, triggers, emptyBoard(t, runEvent(t, "factory-plan", map[string]any{}, "failed", nil, issue)))
		require.Equal(t, "factory-triage", got.trigger)
		require.Equal(t, "1", got.params["phases"])
		require.Equal(t, "7", got.params["closesIssue"])
		require.Equal(t, "false", got.params["draft"])
	})

	t.Run("the phase count survives coordination, a wait, and a stack decision", func(t *testing.T) {
		coord := route(t, triggers, runEvent(t, "factory-plan", plan(3), "", nil, issue))
		require.Equal(t, "factory-coordinate", coord.trigger)
		require.Equal(t, "3", coord.params["phases"])

		park := route(t, triggers, runEvent(t, "factory-coordinate",
			map[string]any{"coordination": map[string]any{"decision": "wait", "number": 5}}, "", nil, coord.params))
		require.Equal(t, "factory-park", park.trigger)
		require.Equal(t, "3", park.params["phases"])
		require.Equal(t, "3", route(t, triggers, runEvent(t, "factory-park", map[string]any{}, "", nil, park.params)).params["phases"])

		stacked := route(t, triggers, runEvent(t, "factory-coordinate",
			map[string]any{"coordination": map[string]any{"decision": "stack", "number": 12}}, "", nil, coord.params))
		require.Equal(t, "factory-triage-stacked", stacked.trigger)
		require.Equal(t, with(issue, "stackOn", "12", "phases", "3", "phase", "1", "issue", "7", "stack", "", "closesIssue", "", "draft", "true"), stacked.params)
	})

	t.Run("phase 1's PR is reviewed against its phase", func(t *testing.T) {
		triaged := with(issue, "phases", "3", "phase", "1", "issue", "7", "stack", "", "closesIssue", "", "draft", "true")
		got := route(t, triggers, runEvent(t, "factory-triage",
			map[string]any{"pullRequest": map[string]any{"number": 12, "url": "u"}, "madeNewCommits": true}, "", nil, triaged))
		require.Equal(t, "factory-review", got.trigger)
		require.Equal(t, "12", got.params["number"])
		require.Equal(t, "1", got.params["phase"])
		require.Equal(t, "3", got.params["phases"])
		require.Equal(t, "7", got.params["issue"])
		require.Contains(t, got.params["phaseNote"], "phase 1 of 3 of the plan posted on issue #7")
	})

	t.Run("an unphased review has no phase note", func(t *testing.T) {
		got := route(t, triggers, runEvent(t, "factory-triage",
			map[string]any{"pullRequest": map[string]any{"number": 12, "url": "u"}, "madeNewCommits": true}, "", nil, nil))
		require.Equal(t, "factory-review", got.trigger)
		require.Equal(t, "", got.params["phaseNote"])
	})

	t.Run("a ready phase 1 of 3 starts phase 2, stacked on it", func(t *testing.T) {
		got := afterChecks(t, triggers, "factory-review", map[string]int{"factory-review": 1}, reviewed("12", "1", "3", ""), "passing")
		require.Equal(t, routed{trigger: "factory-phase", params: map[string]string{
			"repository": "acme/widgets", "number": "7", "issue": "7", "phase": "2", "phases": "3",
			"stackOn": "12", "stack": "12", "closesIssue": "", "draft": "true",
			"fixBase": "0", "reviewBase": "1",
		}}, got)
	})

	t.Run("a ready phase 2 of 3 starts the last phase, which closes the issue and isn't a draft", func(t *testing.T) {
		got := afterChecks(t, triggers, "factory-review", map[string]int{"factory-phase": 1}, reviewed("13", "2", "3", "12"), "passing")
		require.Equal(t, "factory-phase", got.trigger)
		require.Equal(t, "3", got.params["phase"])
		require.Equal(t, "12,13", got.params["stack"])
		require.Equal(t, "13", got.params["stackOn"])
		require.Equal(t, "7", got.params["closesIssue"])
		require.Equal(t, "false", got.params["draft"])
	})

	t.Run("a phase run that opened a PR is reviewed, carrying its phase", func(t *testing.T) {
		phased := map[string]string{"repository": "acme/widgets", "number": "7", "issue": "7", "phase": "2", "phases": "3",
			"stackOn": "12", "stack": "12", "closesIssue": "", "draft": "true"}
		got := route(t, triggers, runEvent(t, "factory-phase",
			map[string]any{"pullRequest": map[string]any{"number": 13, "url": "u"}, "madeNewCommits": true}, "", map[string]int{"factory-phase": 1}, phased))
		require.Equal(t, "factory-review", got.trigger)
		require.Equal(t, "13", got.params["number"])
		require.Equal(t, "2", got.params["phase"])
		require.Equal(t, "12", got.params["stack"])
	})

	for name, status := range map[string]string{"failed": "failed", "opened no PR": "succeeded"} {
		t.Run("a phase run that "+name+" is handed off on the issue", func(t *testing.T) {
			phased := map[string]string{"repository": "acme/widgets", "number": "7", "issue": "7", "phase": "2", "phases": "3", "stack": "12"}
			got := route(t, triggers, runEvent(t, "factory-phase", map[string]any{"madeNewCommits": false}, status, map[string]int{"factory-phase": 1}, phased))
			require.Equal(t, "factory-handoff", got.trigger)
			require.Equal(t, "7", got.params["number"])
			require.Contains(t, got.params["reason"], "phase 2 of 3 did not open a pull request")
		})
	}

	t.Run("a ready last phase is handed off as the finished stack", func(t *testing.T) {
		got := afterChecks(t, triggers, "factory-review", map[string]int{"factory-phase": 2}, reviewed("14", "3", "3", "12,13"), "passing")
		require.Equal(t, "factory-handoff", got.trigger)
		require.Equal(t, "14", got.params["number"])
		require.Contains(t, got.params["reason"], "all 3 phases are done")
	})

	t.Run("each phase gets its own fixes", func(t *testing.T) {
		// Phase 2, after phase 1 used both of its fixes: still fixable.
		phase2 := with(reviewed("13", "2", "3", "12"), "fixBase", "2", "reviewBase", "3")
		got := route(t, triggers, runEvent(t, "factory-review", changes, "", map[string]int{"factory-phase": 1, "factory-fix": 2, "factory-review": 4}, phase2))
		require.Equal(t, "factory-fix", got.trigger)
		require.Equal(t, "2", got.params["phase"])
		require.Equal(t, "12", got.params["stack"])
		require.Equal(t, "true", got.params["draft"])
		// Out of fixes in phase 2: handed off, and the later phases don't start.
		got = route(t, triggers, runEvent(t, "factory-review", changes, "", map[string]int{"factory-phase": 1, "factory-fix": 4, "factory-review": 6}, phase2))
		require.Equal(t, "factory-handoff", got.trigger)
		require.Contains(t, got.params["reason"], "phase 2 of 3 reached the limit of 3 automated review rounds")
	})

	t.Run("a fix on the last phase doesn't make it a draft; an unphased fix neither", func(t *testing.T) {
		got := route(t, triggers, runEvent(t, "factory-review", changes, "", map[string]int{"factory-phase": 2}, reviewed("14", "3", "3", "12,13")))
		require.Equal(t, "factory-fix", got.trigger)
		require.Equal(t, "false", got.params["draft"])
		got = route(t, triggers, runEvent(t, "factory-review", changes, "", nil, map[string]string{"repository": "acme/widgets", "number": "12"}))
		require.Equal(t, "factory-fix", got.trigger)
		require.Equal(t, "false", got.params["draft"])
		require.Equal(t, "", got.params["phase"])
	})

	t.Run("a fix on a phase is re-reviewed with its phase", func(t *testing.T) {
		fixed := with(reviewed("13", "2", "3", "12"), "draft", "true", "fixBase", "1", "reviewBase", "3")
		got := route(t, triggers, runEvent(t, "factory-fix", map[string]any{"madeNewCommits": true}, "", map[string]int{"factory-phase": 1, "factory-review": 4}, fixed))
		require.Equal(t, "factory-review", got.trigger)
		require.Equal(t, "2", got.params["phase"])
		require.Equal(t, "12", got.params["stack"])
	})

	for name, params := range map[string]map[string]string{
		"an unphased PR":                 {"repository": "acme/widgets", "number": "12"},
		"a one-phase plan":               reviewed("12", "1", "1", ""),
		"a malformed phase":              reviewed("12", "x", "3", ""),
		"a phase past the planned count": reviewed("12", "4", "3", "12"),
		"a missing issue":                {"repository": "acme/widgets", "number": "12", "phase": "1", "phases": "3", "stack": ""},
	} {
		t.Run("a ready review of "+name+" is handed off, not phased", func(t *testing.T) {
			got := afterChecks(t, triggers, "factory-review", nil, params, "passing")
			require.Equal(t, "factory-handoff", got.trigger)
		})
	}

	t.Run("a phase doesn't inherit an earlier phase's unused fixes", func(t *testing.T) {
		// Phases 1 and 2 were each ready on their first review, so phase 3
		// starts after 0 fixes and 2 reviews: it still gets only 2 fixes.
		phase3 := with(reviewed("14", "3", "3", "12,13"), "fixBase", "0", "reviewBase", "2")
		got := route(t, triggers, runEvent(t, "factory-review", changes, "", map[string]int{"factory-phase": 2, "factory-fix": 1, "factory-review": 4}, phase3))
		require.Equal(t, "factory-fix", got.trigger)
		require.Equal(t, "0", got.params["fixBase"])
		require.Equal(t, "2", got.params["reviewBase"])
		got = route(t, triggers, runEvent(t, "factory-review", changes, "", map[string]int{"factory-phase": 2, "factory-fix": 2, "factory-review": 5}, phase3))
		require.Equal(t, "factory-handoff", got.trigger)
		require.Contains(t, got.params["reason"], "phase 3 of 3 reached the limit of 3 automated review rounds")
	})

	t.Run("a phase run that ends on the PR it stacks on is handed off, not reviewed", func(t *testing.T) {
		phased := map[string]string{"repository": "acme/widgets", "number": "7", "issue": "7", "phase": "2", "phases": "3",
			"stackOn": "12", "stack": "12", "closesIssue": "", "draft": "true", "fixBase": "0", "reviewBase": "1"}
		got := route(t, triggers, runEvent(t, "factory-phase",
			map[string]any{"pullRequest": map[string]any{"number": 12, "url": "u"}, "madeNewCommits": true}, "", map[string]int{"factory-phase": 1}, phased))
		require.Equal(t, "factory-handoff", got.trigger)
		require.Equal(t, "7", got.params["number"])
		require.Contains(t, got.params["reason"], "phase 2 of 3 ended on #12, the previous phase's pull request")
	})

	// Drive whole chains through the routing, building each completion the
	// way the gateway does (counts include the finished run; factory-phase's
	// newSegment restarts the depth at 1), and check that every loop ends in
	// factory-handoff -- never at RUN_EVENT_MAX_DEPTH (12 by default), which
	// drops the chain with no owner.
	const maxDepth = 12
	simulate := func(t *testing.T, fixesBeforeReady map[string]int) (last routed, perPhase map[string]map[string]int, deepest int) {
		t.Helper()
		counts := map[string]int{"factory-intake": 1, "factory-plan": 1, "factory-triage": 1, "factory-review": 1}
		params := reviewed("12", "1", fmt.Sprint(len(fixesBeforeReady)), "")
		trigger, depth, nextPR := "factory-review", 4, 13
		perPhase = map[string]map[string]int{"1": {"factory-review": 1}}
		verdict := func(phase string) map[string]any {
			if perPhase[phase]["factory-fix"] < fixesBeforeReady[phase] {
				return changes
			}
			return ready
		}
		outcome := verdict("1")
		for range 100 {
			ev := runEvent(t, trigger, outcome, "", counts, params)
			if trigger == "factory-checks" {
				ev = withChecks(t, ev, "passing")
			}
			got := route(t, triggers, ev)
			require.NotEqual(t, "ignored", got.trigger, "a %s completion went nowhere", trigger)
			counts = maps.Clone(counts)
			counts[got.trigger]++
			if got.trigger == "factory-phase" {
				depth = 1
			} else {
				depth++
			}
			deepest = max(deepest, depth)
			if got.trigger == "factory-handoff" {
				return got, perPhase, deepest
			}
			trigger, params = got.trigger, got.params
			if perPhase[params["phase"]] == nil {
				perPhase[params["phase"]] = map[string]int{}
			}
			perPhase[params["phase"]][trigger]++
			switch trigger {
			case "factory-phase":
				outcome = map[string]any{"pullRequest": map[string]any{"number": nextPR, "url": "u"}, "madeNewCommits": true}
				nextPR++
			case "factory-fix":
				outcome = map[string]any{"madeNewCommits": true}
			case "factory-review":
				outcome = verdict(params["phase"])
			case "factory-checks":
				outcome = map[string]any{}
			}
		}
		t.Fatal("the chain never handed off")
		return
	}

	t.Run("phase 3 still hands off after its own 2 fixes when phases 1 and 2 were ready at once", func(t *testing.T) {
		last, perPhase, deepest := simulate(t, map[string]int{"1": 0, "2": 0, "3": 99})
		require.Contains(t, last.params["reason"], "phase 3 of 3 reached the limit of 3 automated review rounds")
		require.Equal(t, map[string]int{"factory-phase": 1, "factory-review": 3, "factory-fix": 2}, perPhase["3"])
		require.LessOrEqual(t, deepest, maxDepth)
	})

	t.Run("every phase segment stays inside the depth cap, even when each phase uses its whole budget", func(t *testing.T) {
		last, perPhase, deepest := simulate(t, map[string]int{"1": 2, "2": 2, "3": 2, "4": 2, "5": 2})
		require.Contains(t, last.params["reason"], "all 5 phases are done")
		for _, k := range []string{"2", "3", "4", "5"} {
			require.Equal(t, map[string]int{"factory-phase": 1, "factory-review": 3, "factory-fix": 2, "factory-checks": 1}, perPhase[k], "phase %s", k)
		}
		require.LessOrEqual(t, deepest, maxDepth)
	})

	t.Run("no more than 5 phases run, whatever the params say", func(t *testing.T) {
		got := afterChecks(t, triggers, "factory-review", map[string]int{"factory-phase": 4}, reviewed("16", "4", "5", "12,13,14"), "passing")
		require.Equal(t, "factory-handoff", got.trigger)
	})
}
