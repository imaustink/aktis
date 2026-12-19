package workflows_test

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.temporal.io/sdk/workflow"

	"github.com/aktisai/orchestrator/engines/temporal/internal/agentrun"
	"github.com/aktisai/orchestrator/engines/temporal/internal/approval"
	"github.com/aktisai/orchestrator/engines/temporal/internal/authz"
	"github.com/aktisai/orchestrator/engines/temporal/internal/catalog"
	"github.com/aktisai/orchestrator/engines/temporal/internal/temporal/activities"
	"github.com/aktisai/orchestrator/engines/temporal/internal/temporal/workflows"
	"github.com/aktisai/orchestrator/engines/temporal/internal/toolrun"
)

func bridgedAgent() catalog.AgentDescriptor {
	return catalog.AgentDescriptor{
		ID:          "claude-code-swe-agent",
		Description: "makes code changes on request",
		Revision:    "claude-code-swe-agent-0123456789",
		Runtime:     catalog.RuntimeClaudeCode,
	}
}

// deliverUp plays the agent's part once its AgentRun exists, rescheduling in
// virtual time until it does. Routed to the CHILD workflow, exactly as the
// gateway routes by the workflow id in the run's callback URL.
func (le *loopEnv) deliverUp(msg agentrun.UpMessage, at time.Duration) {
	var attempt func()
	attempt = func() {
		if len(le.agentRunLaunches) == 0 {
			le.env.RegisterDelayedCallback(attempt, 100*time.Millisecond)
			return
		}
		launch := le.agentRunLaunches[0]
		msg.AgentRunID = launch.RunID
		_ = le.env.SignalWorkflowByID(launch.WorkflowID, agentrun.UpSignalPrefix+launch.RunID, msg)
	}
	le.env.RegisterDelayedCallback(attempt, at)
}

// readOutbox reads the run's outbox at `at`, exactly as the gateway's down
// poll does, into le.agentOutbox. The run must still be going then.
func (le *loopEnv) readOutbox(t *testing.T, at time.Duration) {
	le.env.RegisterDelayedCallback(func() {
		require.NotEmpty(t, le.agentRunLaunches, "no run to read")
		launch := le.agentRunLaunches[0]
		value, err := le.env.QueryWorkflowByID(launch.WorkflowID, agentrun.DownQuery, 0)
		require.NoError(t, err)
		var msgs []agentrun.DownMessage
		require.NoError(t, value.Get(&msgs))
		le.agentOutbox = msgs
	}, at)
}

// legacyNATS makes the run replay as one started before docs/adr/0064.
func (le *loopEnv) legacyNATS() {
	le.env.OnGetVersion("agent-http-channel", workflow.DefaultVersion, 1).Return(workflow.DefaultVersion)
}

// runBridgedTurnWithOutcome drives one bridged-agent turn to a final reply
// carrying outcome, and returns the turn's result. forced picks a
// trigger-style forced agentRef turn over a chat turn that delegated.
func runBridgedTurnWithOutcome(t *testing.T, forced bool, outcome string) workflows.TurnResult {
	t.Helper()
	le := newLoopEnv(t)
	agent := bridgedAgent()
	le.agents = []catalog.AgentDescriptor{agent}
	le.resolvedAgent = &agent
	le.delegate = activities.DelegateChoice{Kind: activities.DelegateAgent, ID: agent.ID}

	in := workflows.TurnInput{Message: "Review acme/widgets#42", Caller: activities.Caller{Subject: "svc:gw", Roles: []string{"agent"}}}
	if forced {
		in.ForcedAgentID = agent.ID
		in.TriggerName = "factory-review"
	}
	var result workflows.TurnResult
	le.sendTurnInput(t, "turn-1", in, &result, time.Millisecond)
	le.deliverUp(agentrun.UpMessage{Seq: 1, Type: agentrun.UpReady, ContractVersion: agentrun.ContractVersion}, time.Second)
	reply := agentrun.UpMessage{Seq: 2, Type: agentrun.UpReply, Final: true, Message: "Reviewed.", Result: []byte(`"tok"`)}
	if outcome != "" {
		reply.Outcome = []byte(outcome)
	}
	le.deliverUp(reply, 2*time.Second)

	le.env.ExecuteWorkflow(workflows.ConversationWorkflowName, (*workflows.ConversationState)(nil))
	require.True(t, le.env.IsWorkflowCompleted())
	require.NoError(t, le.env.GetWorkflowError())
	require.Equal(t, "Reviewed.", result.Reply, "the reply is unaffected by the outcome, valid or not")
	return result
}

// docs/adr/0052 §2: a forced agentRef turn's final-reply outcome reaches the
// turn result (and from there the /invoke poll), compacted.
func TestBridgedAgentOutcomeReachesAForcedTurnsResult(t *testing.T) {
	result := runBridgedTurnWithOutcome(t, true, `{ "pullRequest": {"number": 12, "url": "https://x"}, "madeNewCommits": false, "verdict": "ready" }`)
	require.Equal(t, "agent-routed", result.Meta.Path)
	require.Equal(t, `{"pullRequest":{"number":12,"url":"https://x"},"madeNewCommits":false,"verdict":"ready"}`, string(result.Meta.Outcome))
}

// Only a forced agentRef turn reports an outcome: a chat turn that happened
// to delegate keeps its response exactly as it was.
func TestBridgedAgentOutcomeStaysOffAChatTurn(t *testing.T) {
	result := runBridgedTurnWithOutcome(t, false, `{"madeNewCommits":true}`)
	require.Equal(t, "agent", result.Meta.Path)
	require.Empty(t, result.Meta.Outcome)
}

// A non-object or oversized outcome is dropped before it reaches the parent;
// the reply still lands.
func TestBridgedAgentDropsAnInvalidOutcome(t *testing.T) {
	for name, outcome := range map[string]string{
		"array":     `[1,2]`,
		"string":    `"ready"`,
		"null":      `null`,
		"oversized": `{"pad":"` + strings.Repeat("x", agentrun.MaxOutcomeBytes) + `"}`,
	} {
		t.Run(name, func(t *testing.T) {
			result := runBridgedTurnWithOutcome(t, true, outcome)
			require.Empty(t, result.Meta.Outcome)
		})
	}
}

// An unmodified upstream pod agent, launched as the AgentRun it always was,
// speaking the protocol it always spoke — with a workflow holding the durable
// half of the conversation instead of a pod that a deploy can take out.
func TestBridgedAgentRunsToAFinalReply(t *testing.T) {
	le := newLoopEnv(t)
	agent := bridgedAgent()
	le.agents = []catalog.AgentDescriptor{agent}
	le.delegate = activities.DelegateChoice{Kind: activities.DelegateAgent, ID: agent.ID}

	var result workflows.TurnResult
	le.sendTurn(t, "turn-1", "add retry logic to the fetcher", &result, time.Millisecond)

	le.deliverUp(agentrun.UpMessage{Seq: 1, Type: agentrun.UpReady, ContractVersion: agentrun.ContractVersion}, time.Second)
	le.deliverUp(agentrun.UpMessage{Seq: 2, Type: agentrun.UpProgress, Stage: "clone", Message: "cloning the repo"}, 2*time.Second)
	le.deliverUp(agentrun.UpMessage{
		Seq: 3, Type: agentrun.UpReply, Final: true, Message: "Opened PR #42 with exponential backoff.",
	}, 3*time.Second)

	le.env.ExecuteWorkflow(workflows.ConversationWorkflowName, (*workflows.ConversationState)(nil))
	require.True(t, le.env.IsWorkflowCompleted())
	require.NoError(t, le.env.GetWorkflowError())

	require.Equal(t, "Opened PR #42 with exponential backoff.", result.Reply)
	require.Equal(t, "agent", result.Meta.Path)

	// One AgentRun, named so that the CR, the protocol's agent_run_id and the
	// NATS subjects all agree.
	require.Len(t, le.agentRunLaunches, 1)
	require.Equal(t, "claude-code-swe-agent", le.agentRunLaunches[0].AgentRef)
	require.Equal(t, "add retry logic to the fetcher", le.agentRunLaunches[0].Goal)
	// A prefix, not the full id: newAgentRunName truncates it to keep
	// "agentrun-<agentId>-<uuid>" within Kubernetes' 63-byte label limit, and
	// "claude-code-swe-agent" is already long enough that the full form (67
	// bytes) doesn't fit — see agentrun_name_test.go for the exact bound.
	require.Contains(t, le.agentRunLaunches[0].RunID, "claude-code-swe")
	require.LessOrEqual(t, len(le.agentRunLaunches[0].RunID), 63)

	// Narration reached the user.
	require.Contains(t, result.Meta.Narration, "clone: cloning the repo")

	// No ToolRun: the agent's own tools are its image's business.
	require.Empty(t, le.launches)
}

// issue #396: the Secrets the pre-flight created for this launch (the Claude
// write-back grant) reach the AgentRun launch, which makes the run own them.
// The run-credentials Secret is referenced, not owned: it is shared by every
// launch of this agent for this caller.
func TestBridgedAgentLaunchCarriesOwnedSecrets(t *testing.T) {
	le := newLoopEnv(t)
	agent := bridgedAgent()
	le.agents = []catalog.AgentDescriptor{agent}
	le.delegate = activities.DelegateChoice{Kind: activities.DelegateAgent, ID: agent.ID}
	le.authorizeVerdict = func() authz.Verdict {
		return authz.Verdict{
			Kind: authz.KindAuthorized, SecretName: "run-creds-abc", EnvVarNames: []string{"CLAUDE_WRITEBACK_TOKEN"},
			OwnedSecretNames: []string{"claude-writeback-grant-1"},
		}
	}

	var result workflows.TurnResult
	le.sendTurn(t, "turn-1", "add retry logic to the fetcher", &result, time.Millisecond)
	le.deliverUp(agentrun.UpMessage{Seq: 1, Type: agentrun.UpReady, ContractVersion: agentrun.ContractVersion}, time.Second)
	le.deliverUp(agentrun.UpMessage{Seq: 2, Type: agentrun.UpReply, Final: true, Message: "done"}, 2*time.Second)

	le.env.ExecuteWorkflow(workflows.ConversationWorkflowName, (*workflows.ConversationState)(nil))
	require.True(t, le.env.IsWorkflowCompleted())
	require.NoError(t, le.env.GetWorkflowError())

	require.Len(t, le.agentRunLaunches, 1)
	require.Equal(t, []string{"claude-writeback-grant-1"}, le.agentRunLaunches[0].OwnedSecretNames)
	require.Equal(t, "run-creds-abc", le.agentRunLaunches[0].CredentialSecretName)
}

// HITL has no dedicated message pair: a question IS a non-final reply, and the
// answer arrives as the next prompt. Deliberately, because a human may answer
// across chat turns and no reply timeout can apply.
func TestBridgedAgentQuestionSpansTurns(t *testing.T) {
	le := newLoopEnv(t)
	agent := bridgedAgent()
	le.agents = []catalog.AgentDescriptor{agent}
	le.delegate = activities.DelegateChoice{Kind: activities.DelegateAgent, ID: agent.ID}

	var first, second workflows.TurnResult
	le.sendTurn(t, "turn-1", "fix the flaky test", &first, time.Millisecond)

	le.deliverUp(agentrun.UpMessage{Seq: 1, Type: agentrun.UpReady, ContractVersion: agentrun.ContractVersion}, time.Second)
	le.deliverUp(agentrun.UpMessage{
		Seq: 2, Type: agentrun.UpReply, Final: false, Message: "Should I skip it or fix the race?",
	}, 2*time.Second)

	// The human answers on the NEXT chat turn; the agent is still running.
	le.sendTurn(t, "turn-2", "fix the race", &second, 4*time.Second)
	le.readOutbox(t, 5*time.Second)
	le.deliverUp(agentrun.UpMessage{
		Seq: 3, Type: agentrun.UpReply, Final: true, Message: "Fixed the race; PR #43.",
	}, 6*time.Second)

	le.env.ExecuteWorkflow(workflows.ConversationWorkflowName, (*workflows.ConversationState)(nil))
	require.True(t, le.env.IsWorkflowCompleted())
	require.NoError(t, le.env.GetWorkflowError())

	require.Equal(t, "Should I skip it or fix the race?", first.Reply)
	require.Equal(t, "Fixed the race; PR #43.", second.Reply)
	require.Equal(t, "agent-continued", second.Meta.Path)

	// One AgentRun for the whole episode — the answer went down as a prompt
	// rather than starting a second run.
	// The outbox starts with the config and the goal (docs/adr/0065 §3).
	require.Len(t, le.agentRunLaunches, 1)
	require.Len(t, le.agentOutbox, 3)
	answer := le.agentOutbox[2]
	require.Equal(t, agentrun.DownPrompt, answer.Type)
	require.Equal(t, "fix the race", answer.Message)
	require.Equal(t, 3, answer.Seq)
	require.Equal(t, le.agentRunLaunches[0].RunID, answer.AgentRunID)
	require.Empty(t, le.agentDownMessages, "no NATS activity")
}

// A second turn can arrive while the FIRST turn's own handleAgentUp call is
// still parked waiting — e.g. turn 1's own client vanished mid-poll (a
// rollout), but the durable workflow keeps running and stays blocked on the
// episode's up-signal channel regardless. Turn 2 sees the episode still
// active and re-attaches, calling handleAgentUp a SECOND time on the SAME
// channel. Without ConversationState.AgentListenGeneration's mutual
// exclusion, both calls compete for the episode's one and only final reply,
// and there is no guarantee the later call (the only one anyone is still
// listening to) is the one that wins — the earlier, effectively abandoned
// call could just as easily grab it, permanently starving the newer one.
func TestConcurrentReattachDoesNotLoseTheReplyToAStaleListener(t *testing.T) {
	le := newLoopEnv(t)
	agent := bridgedAgent()
	le.agents = []catalog.AgentDescriptor{agent}
	le.delegate = activities.DelegateChoice{Kind: activities.DelegateAgent, ID: agent.ID}

	var first, second workflows.TurnResult
	le.sendTurn(t, "turn-1", "start the task", &first, time.Millisecond)
	le.deliverUp(agentrun.UpMessage{Seq: 1, Type: agentrun.UpReady, ContractVersion: agentrun.ContractVersion}, time.Second)
	// Nothing else is ever delivered for turn 1's OWN handleAgentUp call —
	// it stays parked, exactly as if its caller (an old orchestrator pod)
	// were gone and nobody were reading its result anymore.

	// Turn 2 arrives while turn 1 is still waiting: same episode, still
	// active, so it re-attaches rather than starting a second run.
	le.sendTurn(t, "turn-2", "any update?", &second, 2*time.Second)

	// The episode's one and only final reply, delivered once BOTH calls are
	// parked listening on it.
	le.deliverUp(agentrun.UpMessage{
		Seq: 2, Type: agentrun.UpReply, Final: true, Message: "Done: opened PR #7.",
	}, 3*time.Second)

	le.env.ExecuteWorkflow(workflows.ConversationWorkflowName, (*workflows.ConversationState)(nil))
	require.True(t, le.env.IsWorkflowCompleted())
	require.NoError(t, le.env.GetWorkflowError())

	// Turn 2 is the only turn anyone could still be listening to the result
	// of — it must be the one that actually gets the reply.
	require.Equal(t, "Done: opened PR #7.", second.Reply)
	require.Equal(t, "agent-continued", second.Meta.Path)

	// Turn 1 was superseded before the reply ever arrived; it must resolve
	// to something else entirely, never the answer meant for turn 2.
	require.Equal(t, "A newer message is already being processed for this conversation.", first.Reply)

	// One AgentRun for the whole episode — turn 2 re-attached rather than
	// starting a second one.
	require.Len(t, le.agentRunLaunches, 1)
}

// A pod agent calling a Tool from its own toolRefs (ADR 0028) over the
// tool_call/tool_result pair. The dispatch is the ordinary one.
func TestBridgedAgentToolCall(t *testing.T) {
	le := newLoopEnv(t)
	agent := bridgedAgent()
	agent.Tools = []catalog.AgentTool{{Name: "kubectl-readonly", Kind: catalog.ToolKindTool, Target: "kubectl-readonly", Execution: "job"}}
	le.agents = []catalog.AgentDescriptor{agent}
	le.delegate = activities.DelegateChoice{Kind: activities.DelegateAgent, ID: agent.ID}
	le.agentTools = []catalog.ToolDescriptor{kubectlTool()}

	var result workflows.TurnResult
	le.sendTurn(t, "turn-1", "why is the deploy stuck?", &result, time.Millisecond)

	le.deliverUp(agentrun.UpMessage{Seq: 1, Type: agentrun.UpReady, ContractVersion: agentrun.ContractVersion}, time.Second)
	le.deliverUp(agentrun.UpMessage{
		Seq: 2, Type: agentrun.UpToolCall, CallID: "call_1",
		Tool: "kubectl-readonly", Input: "get pods -n prod",
	}, 2*time.Second)
	le.env.RegisterDelayedCallback(func() { le.signalToolSuccess(0, `"pod-a CrashLoopBackOff"`) }, 3*time.Second)
	le.readOutbox(t, 4*time.Second)
	le.deliverUp(agentrun.UpMessage{
		Seq: 3, Type: agentrun.UpReply, Final: true, Message: "A pod is crash-looping.",
	}, 5*time.Second)

	le.env.ExecuteWorkflow(workflows.ConversationWorkflowName, (*workflows.ConversationState)(nil))
	require.True(t, le.env.IsWorkflowCompleted())
	require.NoError(t, le.env.GetWorkflowError())

	require.Equal(t, "A pod is crash-looping.", result.Reply)
	require.Len(t, le.launches, 1)
	require.Equal(t, "kubectl-readonly", le.launches[0].ToolRef)

	// The result went back down on the correlated callId, as a JSON string.
	var answered bool
	for _, down := range le.agentOutbox {
		if down.Type == agentrun.DownToolResult && down.CallID == "call_1" {
			answered = true
			require.True(t, *down.OK)
			require.JSONEq(t, `"pod-a CrashLoopBackOff"`, string(down.Result))
		}
	}
	require.True(t, answered, "the agent must get its tool_result")
}

// A tool the operator never declared is refused on the wire rather than run.
// The CRD-level check upstream performs on toolRefs is a static-config sanity
// check; this is the boundary.
func TestBridgedAgentToolCallRefusesAnUndeclaredTool(t *testing.T) {
	le := newLoopEnv(t)
	agent := bridgedAgent() // declares no toolRefs
	le.agents = []catalog.AgentDescriptor{agent}
	le.delegate = activities.DelegateChoice{Kind: activities.DelegateAgent, ID: agent.ID}

	var result workflows.TurnResult
	le.sendTurn(t, "turn-1", "do the thing", &result, time.Millisecond)

	le.deliverUp(agentrun.UpMessage{Seq: 1, Type: agentrun.UpReady, ContractVersion: agentrun.ContractVersion}, time.Second)
	le.deliverUp(agentrun.UpMessage{
		Seq: 2, Type: agentrun.UpToolCall, CallID: "call_1",
		Tool: "kubectl-readonly", Input: "delete everything",
	}, 2*time.Second)
	le.readOutbox(t, 2500*time.Millisecond)
	le.deliverUp(agentrun.UpMessage{
		Seq: 3, Type: agentrun.UpReply, Final: true, Message: "I couldn't do that.",
	}, 3*time.Second)

	le.env.ExecuteWorkflow(workflows.ConversationWorkflowName, (*workflows.ConversationState)(nil))
	require.True(t, le.env.IsWorkflowCompleted())
	require.NoError(t, le.env.GetWorkflowError())

	require.Empty(t, le.launches, "an undeclared tool is never launched")

	var refused bool
	for _, down := range le.agentOutbox {
		if down.Type == agentrun.DownToolResult && down.CallID == "call_1" {
			refused = true
			require.False(t, *down.OK)
			require.Contains(t, down.Error, "not available")
		}
	}
	require.True(t, refused, "the agent gets a clean refusal, not silence")
}

// The Remote Control URL claude-code-swe-agent reports mid-episode (a
// `Stage: "remote-control-url"` progress message) must reach the caller as a
// first-class field, not just as buried narration text -- see
// TurnMeta.RemoteControlUrl.
func TestBridgedAgentSurfacesRemoteControlUrl(t *testing.T) {
	le := newLoopEnv(t)
	agent := bridgedAgent()
	le.agents = []catalog.AgentDescriptor{agent}
	le.delegate = activities.DelegateChoice{Kind: activities.DelegateAgent, ID: agent.ID}

	var result workflows.TurnResult
	le.sendTurn(t, "turn-1", "add retry logic to the fetcher", &result, time.Millisecond)

	le.deliverUp(agentrun.UpMessage{Seq: 1, Type: agentrun.UpReady, ContractVersion: agentrun.ContractVersion}, time.Second)
	le.deliverUp(agentrun.UpMessage{
		Seq: 2, Type: agentrun.UpProgress, Stage: "remote-control-url",
		Message: "https://claude.ai/code/session_01YB",
	}, 2*time.Second)
	le.deliverUp(agentrun.UpMessage{
		Seq: 3, Type: agentrun.UpReply, Final: true, Message: "Opened PR #42 with exponential backoff.",
	}, 3*time.Second)

	le.env.ExecuteWorkflow(workflows.ConversationWorkflowName, (*workflows.ConversationState)(nil))
	require.True(t, le.env.IsWorkflowCompleted())
	require.NoError(t, le.env.GetWorkflowError())

	require.Equal(t, "https://claude.ai/code/session_01YB", result.Meta.RemoteControlUrl)
}

// A follow-up prompt to an already-registered episode doesn't re-emit the URL
// (the bridge only reports it once), so the conversation must carry the
// earlier turn's value forward rather than losing it on turn 2.
func TestBridgedAgentCarriesRemoteControlUrlAcrossTurns(t *testing.T) {
	le := newLoopEnv(t)
	agent := bridgedAgent()
	le.agents = []catalog.AgentDescriptor{agent}
	le.delegate = activities.DelegateChoice{Kind: activities.DelegateAgent, ID: agent.ID}

	var first, second workflows.TurnResult
	le.sendTurn(t, "turn-1", "fix the flaky test", &first, time.Millisecond)

	le.deliverUp(agentrun.UpMessage{Seq: 1, Type: agentrun.UpReady, ContractVersion: agentrun.ContractVersion}, time.Second)
	le.deliverUp(agentrun.UpMessage{
		Seq: 2, Type: agentrun.UpProgress, Stage: "remote-control-url",
		Message: "https://claude.ai/code/session_01YB",
	}, 2*time.Second)
	le.deliverUp(agentrun.UpMessage{
		Seq: 3, Type: agentrun.UpReply, Final: false, Message: "Should I skip it or fix the race?",
	}, 3*time.Second)

	le.sendTurn(t, "turn-2", "fix the race", &second, 4*time.Second)
	le.deliverUp(agentrun.UpMessage{
		Seq: 4, Type: agentrun.UpReply, Final: true, Message: "Fixed the race; PR #43.",
	}, 6*time.Second)

	le.env.ExecuteWorkflow(workflows.ConversationWorkflowName, (*workflows.ConversationState)(nil))
	require.True(t, le.env.IsWorkflowCompleted())
	require.NoError(t, le.env.GetWorkflowError())

	require.Equal(t, "https://claude.ai/code/session_01YB", first.Meta.RemoteControlUrl)
	require.Equal(t, "https://claude.ai/code/session_01YB", second.Meta.RemoteControlUrl)
}

// A pod that never becomes ready is an infrastructure problem — an image pull
// failure, a crash loop — and must surface in minutes rather than waiting out
// the full idle window.
func TestBridgedAgentNeverReadyFailsFast(t *testing.T) {
	le := newLoopEnv(t)
	agent := bridgedAgent()
	le.agents = []catalog.AgentDescriptor{agent}
	le.delegate = activities.DelegateChoice{Kind: activities.DelegateAgent, ID: agent.ID}

	var result workflows.TurnResult
	le.sendTurn(t, "turn-1", "do some work", &result, time.Millisecond)
	// Nothing is ever delivered.

	le.env.ExecuteWorkflow(workflows.ConversationWorkflowName, (*workflows.ConversationState)(nil))
	require.True(t, le.env.IsWorkflowCompleted())
	require.NoError(t, le.env.GetWorkflowError())

	require.Contains(t, result.Reply, "never became ready")

	// And deleted, so the pod is not left running. (A cancel is queued too,
	// but the workflow ends with it, and a polling agent then gets 410 --
	// which its runtime treats as cancel -- either way.)
	require.Len(t, le.agentRunStops, 1)
}

// The ready window is the agent's, not the pod's: a pod still pulling its
// image when the window ends gets more time, and once it starts the agent
// still gets a full window. On a fresh node the agent image took 5m23s to
// pull, and the run was given up on 47s before its container started; the
// agent then did its review with nobody listening.
func TestBridgedAgentReadyWaitExcludesPodStartup(t *testing.T) {
	le := newLoopEnv(t)
	agent := bridgedAgent()
	le.agents = []catalog.AgentDescriptor{agent}
	le.delegate = activities.DelegateChoice{Kind: activities.DelegateAgent, ID: agent.ID}

	// The pod starts 9 minutes in: still Pending at the 5-minute check,
	// started by the 10-minute one. The agent says ready 4 minutes after
	// that check -- more than a window after launch, within one after start.
	var start time.Time
	le.agentRunStatus = func() toolrun.Status {
		if le.env.Now().Sub(start) < 9*time.Minute {
			return toolrun.Status{Phase: "Running", Starting: true}
		}
		return toolrun.Status{Phase: "Running"}
	}
	le.env.RegisterDelayedCallback(func() { start = le.env.Now() }, 0)

	var result workflows.TurnResult
	le.sendTurn(t, "turn-1", "do some work", &result, time.Millisecond)
	le.deliverUp(agentrun.UpMessage{Seq: 1, Type: agentrun.UpReady, ContractVersion: agentrun.ContractVersion}, 14*time.Minute)
	le.deliverUp(agentrun.UpMessage{Seq: 2, Type: agentrun.UpReply, Final: true, Message: "Done."}, 14*time.Minute+time.Second)

	le.env.ExecuteWorkflow(workflows.ConversationWorkflowName, (*workflows.ConversationState)(nil))
	require.True(t, le.env.IsWorkflowCompleted())
	require.NoError(t, le.env.GetWorkflowError())
	require.Equal(t, "Done.", result.Reply)
	require.Empty(t, le.agentRunStops)
}

// A pod that never starts is still bounded: the startup cap ends the wait,
// and the run is deleted so it cannot start later and act unobserved.
func TestBridgedAgentPodThatNeverStartsIsBounded(t *testing.T) {
	le := newLoopEnv(t)
	agent := bridgedAgent()
	le.agents = []catalog.AgentDescriptor{agent}
	le.delegate = activities.DelegateChoice{Kind: activities.DelegateAgent, ID: agent.ID}
	le.agentRunStatus = func() toolrun.Status { return toolrun.Status{Phase: "Running", Starting: true} }

	var result workflows.TurnResult
	le.sendTurn(t, "turn-1", "do some work", &result, time.Millisecond)

	le.env.ExecuteWorkflow(workflows.ConversationWorkflowName, (*workflows.ConversationState)(nil))
	require.True(t, le.env.IsWorkflowCompleted())
	require.NoError(t, le.env.GetWorkflowError())
	require.Contains(t, result.Reply, "never became ready within 20m")
	require.Len(t, le.agentRunStops, 1)
}

// A run whose pod already ended is not deleted: its CR is the record of why.
func TestBridgedAgentDoesNotDeleteAFinishedRun(t *testing.T) {
	le := newLoopEnv(t)
	agent := bridgedAgent()
	le.agents = []catalog.AgentDescriptor{agent}
	le.delegate = activities.DelegateChoice{Kind: activities.DelegateAgent, ID: agent.ID}
	le.agentRunStatus = func() toolrun.Status { return toolrun.Status{Phase: "Failed", Message: "BackoffLimitExceeded"} }

	var result workflows.TurnResult
	le.sendTurn(t, "turn-1", "do some work", &result, time.Millisecond)

	le.env.ExecuteWorkflow(workflows.ConversationWorkflowName, (*workflows.ConversationState)(nil))
	require.True(t, le.env.IsWorkflowCompleted())
	require.Contains(t, result.Reply, "never became ready")
	require.Contains(t, result.Reply, "BackoffLimitExceeded")
	require.Empty(t, le.agentRunStops)
}

// The retired TS engine's nats-agent-channel.ts bounded silence from a bridged agent by
// AGENT_IDLE_TIMEOUT_SECONDS (config.ts, overridable per deployment) and
// reports "went silent for <N>ms" verbatim in that wording. Go hardcoded 30
// minutes with no way to override it and reported a %s-formatted Duration
// ("30m0s") instead of milliseconds — caught by e2e/specs/resilience.e2e.ts
// asserting on that exact wording against a deliberately short configured
// window.
func TestBridgedAgentIdleTimeoutIsConfigurableAndReportsMilliseconds(t *testing.T) {
	original := workflows.BridgedIdleTimeout
	workflows.BridgedIdleTimeout = 30 * time.Second
	t.Cleanup(func() { workflows.BridgedIdleTimeout = original })

	le := newLoopEnv(t)
	agent := bridgedAgent()
	le.agents = []catalog.AgentDescriptor{agent}
	le.delegate = activities.DelegateChoice{Kind: activities.DelegateAgent, ID: agent.ID}

	var result workflows.TurnResult
	le.sendTurn(t, "turn-1", "do some work", &result, time.Millisecond)
	le.deliverUp(agentrun.UpMessage{Seq: 1, Type: agentrun.UpReady, ContractVersion: agentrun.ContractVersion}, time.Second)
	// Ready, then nothing — silence past the configured window, never a
	// terminal reply.

	le.env.ExecuteWorkflow(workflows.ConversationWorkflowName, (*workflows.ConversationState)(nil))
	require.True(t, le.env.IsWorkflowCompleted())
	require.NoError(t, le.env.GetWorkflowError())

	require.Contains(t, result.Reply, "went silent for 30000ms")
}

// The re-attach tests below cover a run started before docs/adr/0064, which
// replays the NATS path: over HTTP there is nothing to re-attach
// (TestBridgedAgentOverHTTPNeverReattaches).
//
// aktis#392's fix run: the engine worker rolled 40s after launching the agent,
// the replacement worker had no subscription to the run's messages, and the
// agent's heartbeats went nowhere until "went silent for 600000ms". A quiet
// minute now re-attaches the bridge, so messages that resume after it (the
// agent's next heartbeat) finish the turn.
func TestBridgedAgentReattachesWhenQuiet(t *testing.T) {
	le := newLoopEnv(t)
	le.legacyNATS()
	agent := bridgedAgent()
	le.agents = []catalog.AgentDescriptor{agent}
	le.delegate = activities.DelegateChoice{Kind: activities.DelegateAgent, ID: agent.ID}

	var result workflows.TurnResult
	le.sendTurn(t, "turn-1", "do some work", &result, time.Millisecond)
	le.deliverUp(agentrun.UpMessage{Seq: 1, Type: agentrun.UpReady, ContractVersion: agentrun.ContractVersion}, time.Second)
	// Lost to the rollout: nothing for over two minutes, then the agent is
	// heard again and finishes.
	le.deliverUp(agentrun.UpMessage{Seq: 2, Type: agentrun.UpReply, Message: "pushed the fix", Final: true}, 150*time.Second)

	le.env.ExecuteWorkflow(workflows.ConversationWorkflowName, (*workflows.ConversationState)(nil))
	require.True(t, le.env.IsWorkflowCompleted())
	require.NoError(t, le.env.GetWorkflowError())
	require.Contains(t, result.Reply, "pushed the fix")
	require.Len(t, le.agentRunAttaches, 1, "re-attached after the first quiet minute")
	require.Equal(t, le.agentRunLaunches[0].RunID, le.agentRunAttaches[0])
}

// An agent that heartbeats is never re-attached: the quiet clock restarts on
// every message.
func TestBridgedAgentThatHeartbeatsIsNotReattached(t *testing.T) {
	le := newLoopEnv(t)
	le.legacyNATS()
	agent := bridgedAgent()
	le.agents = []catalog.AgentDescriptor{agent}
	le.delegate = activities.DelegateChoice{Kind: activities.DelegateAgent, ID: agent.ID}

	var result workflows.TurnResult
	le.sendTurn(t, "turn-1", "do some work", &result, time.Millisecond)
	le.deliverUp(agentrun.UpMessage{Seq: 1, Type: agentrun.UpReady, ContractVersion: agentrun.ContractVersion}, time.Second)
	for i := 1; i <= 10; i++ {
		le.deliverUp(agentrun.UpMessage{Seq: 1 + i, Type: agentrun.UpProgress, Message: "still working"}, time.Duration(i)*20*time.Second)
	}
	le.deliverUp(agentrun.UpMessage{Seq: 20, Type: agentrun.UpReply, Message: "done", Final: true}, 210*time.Second)

	le.env.ExecuteWorkflow(workflows.ConversationWorkflowName, (*workflows.ConversationState)(nil))
	require.True(t, le.env.IsWorkflowCompleted())
	require.Contains(t, result.Reply, "done")
	require.Empty(t, le.agentRunAttaches)
}

// Re-attaching doesn't stretch the silence bound: an agent that stays quiet
// still times out after the whole window, re-attached with backoff until then
// (at 1m, 3m and 7m of the 10m window).
func TestBridgedAgentStillTimesOutAfterReattaching(t *testing.T) {
	le := newLoopEnv(t)
	le.legacyNATS()
	agent := bridgedAgent()
	le.agents = []catalog.AgentDescriptor{agent}
	le.delegate = activities.DelegateChoice{Kind: activities.DelegateAgent, ID: agent.ID}

	var result workflows.TurnResult
	le.sendTurn(t, "turn-1", "do some work", &result, time.Millisecond)
	le.deliverUp(agentrun.UpMessage{Seq: 1, Type: agentrun.UpReady, ContractVersion: agentrun.ContractVersion}, time.Second)

	le.env.ExecuteWorkflow(workflows.ConversationWorkflowName, (*workflows.ConversationState)(nil))
	require.True(t, le.env.IsWorkflowCompleted())
	require.Contains(t, result.Reply, "went silent for 600000ms")
	require.Len(t, le.agentRunAttaches, 3)
}

// The backoff starts over once the agent is heard again: quiet 1m (attach),
// 2m more (attach), a heartbeat, then quiet 1m (attach) before the reply.
func TestBridgedAgentReattachBackoffResetsWhenHeard(t *testing.T) {
	le := newLoopEnv(t)
	le.legacyNATS()
	agent := bridgedAgent()
	le.agents = []catalog.AgentDescriptor{agent}
	le.delegate = activities.DelegateChoice{Kind: activities.DelegateAgent, ID: agent.ID}

	var result workflows.TurnResult
	le.sendTurn(t, "turn-1", "do some work", &result, time.Millisecond)
	le.deliverUp(agentrun.UpMessage{Seq: 1, Type: agentrun.UpReady, ContractVersion: agentrun.ContractVersion}, time.Second)
	le.deliverUp(agentrun.UpMessage{Seq: 2, Type: agentrun.UpProgress, Message: "back"}, 200*time.Second)
	le.deliverUp(agentrun.UpMessage{Seq: 3, Type: agentrun.UpReply, Message: "done", Final: true}, 300*time.Second)

	le.env.ExecuteWorkflow(workflows.ConversationWorkflowName, (*workflows.ConversationState)(nil))
	require.True(t, le.env.IsWorkflowCompleted())
	require.Contains(t, result.Reply, "done")
	require.Len(t, le.agentRunAttaches, 3)
}

// A large AGENT_IDLE_TIMEOUT_SECONDS doesn't mean a re-attach every quiet
// minute: after 1m, 2m and 4m they come every 5m, so 50 minutes of silence
// writes 11 of them into history, not 49 (a day: 289, not 1,439).
func TestBridgedAgentReattachBacksOffUnderALongIdleTimeout(t *testing.T) {
	original := workflows.BridgedIdleTimeout
	workflows.BridgedIdleTimeout = 50 * time.Minute
	t.Cleanup(func() { workflows.BridgedIdleTimeout = original })

	le := newLoopEnv(t)
	le.legacyNATS()
	agent := bridgedAgent()
	le.agents = []catalog.AgentDescriptor{agent}
	le.delegate = activities.DelegateChoice{Kind: activities.DelegateAgent, ID: agent.ID}

	var result workflows.TurnResult
	le.sendTurn(t, "turn-1", "do some work", &result, time.Millisecond)
	le.deliverUp(agentrun.UpMessage{Seq: 1, Type: agentrun.UpReady, ContractVersion: agentrun.ContractVersion}, time.Second)

	le.env.ExecuteWorkflow(workflows.ConversationWorkflowName, (*workflows.ConversationState)(nil))
	require.True(t, le.env.IsWorkflowCompleted())
	require.Contains(t, result.Reply, "went silent for 3000000ms")
	require.Len(t, le.agentRunAttaches, 11)
}

// registerAgentRunActivities fakes the pod-agent activity surface, the
// pre-0064 NATS stubs included.
func registerAgentRunActivities(le *loopEnv) {
	reg := func(name string, fn any) {
		le.env.RegisterActivityWithOptions(fn, registerOpts(name))
	}
	reg(activities.LaunchAgentRunActivityName, func(_ context.Context, in activities.LaunchAgentRunInput) (activities.LaunchedAgentRun, error) {
		le.agentRunLaunches = append(le.agentRunLaunches, in)
		return activities.LaunchedAgentRun{Traceparent: le.agentRunTraceparent}, nil
	})
	reg(activities.RecordAgentRunTraceName, func(_ context.Context, t agentrun.RunTrace) error {
		le.agentRunTraces = append(le.agentRunTraces, t)
		return nil
	})
	reg(activities.SendAgentDownActivityName, func(_ context.Context, in activities.AgentDownInput) error {
		le.agentDownMessages = append(le.agentDownMessages, in)
		return nil
	})
	reg(activities.GetAgentRunPhaseActivityName, func(context.Context, string) (toolrun.Status, error) {
		if le.agentRunStatus != nil {
			return le.agentRunStatus(), nil
		}
		return toolrun.Status{Phase: "Running"}, nil
	})
	reg(activities.DetachAgentRunActivityName, func(context.Context, string) error { return nil })
	reg(activities.AttachAgentRunActivityName, func(_ context.Context, runID string) error {
		le.agentRunAttaches = append(le.agentRunAttaches, runID)
		return nil
	})
	reg(activities.StopAgentRunActivityName, func(_ context.Context, runID string) error {
		le.agentRunStops = append(le.agentRunStops, runID)
		return nil
	})
}

// A trigger-forced turn whose agent fails FAILS, like a forced tool's: the
// run's outcome is what the factory chains on (aktis#363's review ended "the
// reviewer did not record a verdict" when its agent had never started). A
// chat turn that delegated still answers with the failure as text
// (TestBridgedAgentNeverReadyFailsFast).
func TestForcedBridgedAgentFailureFailsTheTurn(t *testing.T) {
	le := newLoopEnv(t)
	agent := bridgedAgent()
	le.agents = []catalog.AgentDescriptor{agent}
	le.resolvedAgent = &agent

	in := workflows.TurnInput{
		Message:       "Review acme/widgets#42",
		Caller:        activities.Caller{Subject: "svc:gw", Roles: []string{"agent"}},
		ForcedAgentID: agent.ID,
		TriggerName:   "factory-review",
	}
	var failure error
	le.sendTurnExpectingFailure(t, "turn-1", in, &failure, time.Millisecond)
	le.deliverUp(agentrun.UpMessage{Seq: 1, Type: agentrun.UpReady, ContractVersion: agentrun.ContractVersion}, time.Second)
	le.deliverUp(agentrun.UpMessage{Seq: 2, Type: agentrun.UpFailed, Code: "boom", Message: "it broke"}, 2*time.Second)

	le.env.ExecuteWorkflow(workflows.ConversationWorkflowName, (*workflows.ConversationState)(nil))
	require.True(t, le.env.IsWorkflowCompleted())
	require.NoError(t, le.env.GetWorkflowError())
	require.Error(t, failure)
	require.Contains(t, failure.Error(), "it broke")
}

// A trigger-forced agent whose Claude login died mid-run (the runtime's
// claude_remote_auth_expired) does not fail the turn: the pre-flight runs again
// with that provider marked expired, which drops the dead login and starts a
// new link, and the turn parks link-required. integration-gateway keys on that
// path to post the prompt on the issue/PR and re-submit the event once the
// human links (prod, 2026-12-19: an ai-review "succeeded" with the proxy's 502
// as its review and nobody was asked to link again).
func TestForcedBridgedAgentAuthExpiryAsksForALinkInsteadOfFailing(t *testing.T) {
	le := newLoopEnv(t)
	agent := bridgedAgent()
	agent.IdentityProviders = []string{"claude-remote"}
	le.agents = []catalog.AgentDescriptor{agent}
	le.resolvedAgent = &agent

	anchor := &authz.PendingLink{
		AgentID:   agent.ID,
		Provider:  "claude-remote",
		Subject:   "github:octocat",
		ExpiresAt: time.Now().Add(time.Hour).UnixMilli(),
		LinkText:  "[link your Claude account](https://aktis.example/connections/link?need=claude-remote)",
	}
	calls := 0
	le.authorizeVerdict = func() authz.Verdict {
		calls++
		if calls == 1 {
			return authz.Verdict{Kind: authz.KindAuthorized}
		}
		return authz.Verdict{Kind: authz.KindLinkRequired, Message: "To continue, please " + anchor.LinkText + ".", Pending: anchor}
	}

	in := workflows.TurnInput{
		Message:       "Review acme/widgets#42",
		Caller:        activities.Caller{Subject: "svc:gw", Roles: []string{"agent"}},
		ForcedAgentID: agent.ID,
		TriggerName:   "ai-review",
		ReadOnly:      true,
	}
	var result workflows.TurnResult
	le.sendTurnInput(t, "turn-1", in, &result, time.Millisecond)
	le.deliverUp(agentrun.UpMessage{Seq: 1, Type: agentrun.UpReady, ContractVersion: agentrun.ContractVersion}, time.Second)
	le.deliverUp(agentrun.UpMessage{Seq: 2, Type: agentrun.UpFailed, Code: "claude_remote_auth_expired", Message: "Claude Code's credentials look expired or invalid: Please run /login"}, 2*time.Second)

	le.env.ExecuteWorkflow(workflows.ConversationWorkflowName, (*workflows.ConversationState)(nil))
	require.True(t, le.env.IsWorkflowCompleted())
	require.NoError(t, le.env.GetWorkflowError())

	require.Equal(t, "link-required", result.Meta.Path)
	require.Contains(t, result.Reply, "link your Claude account")
	require.Len(t, le.authorizeInputs, 2)
	require.Empty(t, le.authorizeInputs[0].ExpiredProviders)
	require.Equal(t, []string{"claude-remote"}, le.authorizeInputs[1].ExpiredProviders,
		"the second pre-flight must drop the login the run reported dead, or it would hand the same one back")
	require.True(t, le.authorizeInputs[1].ReadOnly, "the re-authorization keeps the turn read-only")
	require.Equal(t, &workflows.IdentityLinkRef{Provider: "claude-remote", Subject: "github:octocat"}, result.Meta.IdentityLink,
		"what integration-gateway waits on before it re-submits the event")
}

// Any other failure code fails the forced turn as before, with no second
// pre-flight: only the agent's own structured code asks for a link.
func TestForcedBridgedAgentOtherFailureDoesNotAskForALink(t *testing.T) {
	le := newLoopEnv(t)
	agent := bridgedAgent()
	agent.IdentityProviders = []string{"claude-remote"}
	le.agents = []catalog.AgentDescriptor{agent}
	le.resolvedAgent = &agent

	in := workflows.TurnInput{
		Message:       "Review acme/widgets#42",
		Caller:        activities.Caller{Subject: "svc:gw", Roles: []string{"agent"}},
		ForcedAgentID: agent.ID,
		TriggerName:   "ai-review",
	}
	var failure error
	le.sendTurnExpectingFailure(t, "turn-1", in, &failure, time.Millisecond)
	le.deliverUp(agentrun.UpMessage{Seq: 1, Type: agentrun.UpReady, ContractVersion: agentrun.ContractVersion}, time.Second)
	le.deliverUp(agentrun.UpMessage{Seq: 2, Type: agentrun.UpFailed, Code: "agent_error", Message: "API Error: 502 login expired"}, 2*time.Second)

	le.env.ExecuteWorkflow(workflows.ConversationWorkflowName, (*workflows.ConversationState)(nil))
	require.True(t, le.env.IsWorkflowCompleted())
	require.NoError(t, le.env.GetWorkflowError())
	require.Error(t, failure)
	require.Len(t, le.authorizeInputs, 1)
}

// A conversation that recorded such a turn before the change replays it as it
// ran: the failure is the turn's reply, not its error.
func TestForcedBridgedAgentFailureBeforeTheChangeIsAReply(t *testing.T) {
	le := newLoopEnv(t)
	le.env.OnGetVersion("forced-agent-fail-fails", workflow.DefaultVersion, 1).Return(workflow.DefaultVersion)
	agent := bridgedAgent()
	le.agents = []catalog.AgentDescriptor{agent}
	le.resolvedAgent = &agent

	in := workflows.TurnInput{
		Message:       "Review acme/widgets#42",
		Caller:        activities.Caller{Subject: "svc:gw", Roles: []string{"agent"}},
		ForcedAgentID: agent.ID,
		TriggerName:   "factory-review",
	}
	var result workflows.TurnResult
	le.sendTurnInput(t, "turn-1", in, &result, time.Millisecond)
	le.deliverUp(agentrun.UpMessage{Seq: 1, Type: agentrun.UpReady, ContractVersion: agentrun.ContractVersion}, time.Second)
	le.deliverUp(agentrun.UpMessage{Seq: 2, Type: agentrun.UpFailed, Code: "boom", Message: "it broke"}, 2*time.Second)

	le.env.ExecuteWorkflow(workflows.ConversationWorkflowName, (*workflows.ConversationState)(nil))
	require.True(t, le.env.IsWorkflowCompleted())
	require.NoError(t, le.env.GetWorkflowError())
	require.Contains(t, result.Reply, "it broke")
}

// Over HTTP any gateway replica carries any message, so a quiet agent is just
// quiet: no re-attach, and the silence bound is the whole window on one timer.
func TestBridgedAgentOverHTTPNeverReattaches(t *testing.T) {
	le := newLoopEnv(t)
	agent := bridgedAgent()
	le.agents = []catalog.AgentDescriptor{agent}
	le.delegate = activities.DelegateChoice{Kind: activities.DelegateAgent, ID: agent.ID}

	var result workflows.TurnResult
	le.sendTurn(t, "turn-1", "do some work", &result, time.Millisecond)
	le.deliverUp(agentrun.UpMessage{Seq: 1, Type: agentrun.UpReady, ContractVersion: agentrun.ContractVersion}, time.Second)
	le.deliverUp(agentrun.UpMessage{Seq: 2, Type: agentrun.UpReply, Message: "pushed the fix", Final: true}, 150*time.Second)

	le.env.ExecuteWorkflow(workflows.ConversationWorkflowName, (*workflows.ConversationState)(nil))
	require.True(t, le.env.IsWorkflowCompleted())
	require.NoError(t, le.env.GetWorkflowError())
	require.Contains(t, result.Reply, "pushed the fix")
	require.Empty(t, le.agentRunAttaches)
	require.Empty(t, le.agentDownMessages)
}

// docs/adr/0064 §3: an agent that lost the gateway's answer re-sends, so any
// message can arrive twice. A repeated tool_call must not run the tool twice.
func TestBridgedAgentActsOnARepeatedMessageOnce(t *testing.T) {
	le := newLoopEnv(t)
	agent := bridgedAgent()
	agent.Tools = []catalog.AgentTool{{Name: "kubectl-readonly", Kind: catalog.ToolKindTool, Target: "kubectl-readonly", Execution: "job"}}
	le.agents = []catalog.AgentDescriptor{agent}
	le.delegate = activities.DelegateChoice{Kind: activities.DelegateAgent, ID: agent.ID}
	le.agentTools = []catalog.ToolDescriptor{kubectlTool()}

	var result workflows.TurnResult
	le.sendTurn(t, "turn-1", "why is the deploy stuck?", &result, time.Millisecond)
	le.deliverUp(agentrun.UpMessage{Seq: 1, Type: agentrun.UpReady, ContractVersion: agentrun.ContractVersion}, time.Second)
	call := agentrun.UpMessage{Seq: 2, Type: agentrun.UpToolCall, CallID: "call_1", Tool: "kubectl-readonly", Input: "get pods"}
	le.deliverUp(call, 2*time.Second)
	le.deliverUp(call, 2500*time.Millisecond)
	le.env.RegisterDelayedCallback(func() { le.signalToolSuccess(0, `"ok"`) }, 3*time.Second)
	le.readOutbox(t, 4*time.Second)
	le.deliverUp(agentrun.UpMessage{Seq: 3, Type: agentrun.UpReply, Final: true, Message: "Fine."}, 5*time.Second)

	le.env.ExecuteWorkflow(workflows.ConversationWorkflowName, (*workflows.ConversationState)(nil))
	require.True(t, le.env.IsWorkflowCompleted())
	require.NoError(t, le.env.GetWorkflowError())
	require.Equal(t, "Fine.", result.Reply)
	require.Len(t, le.launches, 1, "the tool ran once")
	require.Len(t, le.agentOutbox, 3, "config, goal, one tool_result")
	require.Equal(t, agentrun.DownToolResult, le.agentOutbox[2].Type)
}

// The outbox numbers its messages from 1 and keeps them all, so a poll that
// lost its answer simply asks again for what follows the seq it has.
func TestBridgedAgentOutboxIsOrderedAndComplete(t *testing.T) {
	le := newLoopEnv(t)
	agent := bridgedAgent()
	le.agents = []catalog.AgentDescriptor{agent}
	le.delegate = activities.DelegateChoice{Kind: activities.DelegateAgent, ID: agent.ID}

	var first, second, third workflows.TurnResult
	le.sendTurn(t, "turn-1", "start", &first, time.Millisecond)
	le.deliverUp(agentrun.UpMessage{Seq: 1, Type: agentrun.UpReady, ContractVersion: agentrun.ContractVersion}, time.Second)
	le.deliverUp(agentrun.UpMessage{Seq: 2, Type: agentrun.UpReply, Message: "Which repo?"}, 2*time.Second)
	le.sendTurn(t, "turn-2", "acme/widgets", &second, 3*time.Second)
	le.deliverUp(agentrun.UpMessage{Seq: 3, Type: agentrun.UpReply, Message: "Which branch?"}, 4*time.Second)
	le.sendTurn(t, "turn-3", "main", &third, 5*time.Second)
	le.readOutbox(t, 6*time.Second)
	le.deliverUp(agentrun.UpMessage{Seq: 4, Type: agentrun.UpReply, Final: true, Message: "Done."}, 7*time.Second)

	le.env.ExecuteWorkflow(workflows.ConversationWorkflowName, (*workflows.ConversationState)(nil))
	require.True(t, le.env.IsWorkflowCompleted())
	require.NoError(t, le.env.GetWorkflowError())
	require.Equal(t, "Done.", third.Reply)
	require.Len(t, le.agentOutbox, 4)
	var seqs []int
	for _, m := range le.agentOutbox {
		seqs = append(seqs, m.Seq)
	}
	require.Equal(t, []int{1, 2, 3, 4}, seqs)
	require.Equal(t, agentrun.DownConfig, le.agentOutbox[0].Type)
	require.Equal(t, "start", le.agentOutbox[1].Message)
	require.Equal(t, "acme/widgets", le.agentOutbox[2].Message)
	require.Equal(t, "main", le.agentOutbox[3].Message)
}

// docs/adr/0065 §3: on the first ready the run gets its config, built from
// the Agent and the run, and then the goal as the first prompt. A second
// ready sends neither again.
func TestBridgedAgentSendsConfigThenGoalOnReady(t *testing.T) {
	le := newLoopEnv(t)
	agent := bridgedAgent()
	agent.SystemPrompt = "You fix flaky tests."
	agent.Model = &catalog.ModelRef{Provider: "anthropic", Model: "claude-sonnet-4-5"}
	agent.MaxIterations = 30
	agent.OutputSchema = []byte(`{"type":"object"}`)
	agent.RuntimeOptions = []byte(`{"workflow":"swe","github":{"appSlug":"my-app"}}`)
	agent.Skills = []catalog.AgentSkill{{Name: "triage", Path: "/etc/aktis/skills/triage"}}
	agent.Tools = []catalog.AgentTool{
		{Name: "kubectl-readonly", Kind: catalog.ToolKindTool, Target: "kubectl-readonly", Execution: "job", Approval: "always", Description: "read the cluster"},
		{Name: "signoz__query", Kind: catalog.ToolKindMCPServer, Target: "signoz", RemoteName: "query", Approval: "never", InputSchema: []byte(`{"type":"object"}`)},
	}
	le.agents = []catalog.AgentDescriptor{agent}
	le.delegate = activities.DelegateChoice{Kind: activities.DelegateAgent, ID: agent.ID}

	var result workflows.TurnResult
	le.sendTurn(t, "turn-1", "fix the flaky test", &result, time.Millisecond)
	le.deliverUp(agentrun.UpMessage{Seq: 1, Type: agentrun.UpReady, ContractVersion: agentrun.ContractVersion}, time.Second)
	le.deliverUp(agentrun.UpMessage{Seq: 2, Type: agentrun.UpReady, ContractVersion: agentrun.ContractVersion}, 1500*time.Millisecond)
	le.readOutbox(t, 2*time.Second)
	le.deliverUp(agentrun.UpMessage{Seq: 3, Type: agentrun.UpReply, Final: true, Message: "Fixed."}, 3*time.Second)

	le.env.ExecuteWorkflow(workflows.ConversationWorkflowName, (*workflows.ConversationState)(nil))
	require.True(t, le.env.IsWorkflowCompleted())
	require.NoError(t, le.env.GetWorkflowError())
	require.Equal(t, "Fixed.", result.Reply)

	require.Len(t, le.agentOutbox, 2)
	require.Equal(t, agentrun.DownConfig, le.agentOutbox[0].Type)
	cfg := le.agentOutbox[0].Config
	require.NotNil(t, cfg)
	require.Equal(t, uint32(agentrun.ContractVersion), cfg.Version)
	require.Equal(t, "You fix flaky tests.", cfg.SystemPrompt)
	require.Equal(t, "anthropic", cfg.Model.Provider)
	require.Equal(t, "claude-sonnet-4-5", cfg.Model.Model)
	require.Equal(t, uint32(30), cfg.MaxIterations)
	require.JSONEq(t, `{"type":"object"}`, string(cfg.OutputSchema))
	require.JSONEq(t, `{"workflow":"swe","github":{"appSlug":"my-app"}}`, string(cfg.RuntimeOptions))
	require.Equal(t, []agentrun.SkillConfig{{Name: "triage", Path: "/etc/aktis/skills/triage"}}, cfg.Skills)
	require.Len(t, cfg.Tools, 2)
	require.Equal(t, "kubectl-readonly", cfg.Tools[0].Name)
	require.Equal(t, "read the cluster", cfg.Tools[0].Description)
	require.True(t, cfg.Tools[0].RequireApproval, "the revision's effective approval")
	require.Equal(t, "signoz__query", cfg.Tools[1].Name, "MCP tools carry their <server>__<tool> name")
	require.False(t, cfg.Tools[1].RequireApproval)
	require.Equal(t, "claude-code-swe-agent-0123456789", le.agentRunLaunches[0].RevisionRef, "the run is of the serving revision")
	require.False(t, cfg.CaptureContent)

	require.Equal(t, agentrun.DownPrompt, le.agentOutbox[1].Type)
	require.Equal(t, "fix the flaky test", le.agentOutbox[1].Message)
}

// docs/adr/0065 §3: a runtime that declares no contract version (or an old
// one) fails the run instead of waiting for a goal it would expect in env.
func TestBridgedAgentRefusesAnOldRuntime(t *testing.T) {
	le := newLoopEnv(t)
	agent := bridgedAgent()
	le.agents = []catalog.AgentDescriptor{agent}
	le.delegate = activities.DelegateChoice{Kind: activities.DelegateAgent, ID: agent.ID}

	var result workflows.TurnResult
	le.sendTurn(t, "turn-1", "fix the flaky test", &result, time.Millisecond)
	le.deliverUp(agentrun.UpMessage{Seq: 1, Type: agentrun.UpReady}, time.Second)

	le.env.ExecuteWorkflow(workflows.ConversationWorkflowName, (*workflows.ConversationState)(nil))
	require.True(t, le.env.IsWorkflowCompleted())
	require.NoError(t, le.env.GetWorkflowError())
	require.Contains(t, result.Reply, "runtime contract version 0")
	require.Len(t, le.agentRunStops, 1, "the run is stopped")
}

// A config the contract refuses fails the run with config_error and stops
// its AgentRun: the agent would otherwise wait for a config that never comes,
// until the Job deadline.
func TestBridgedAgentConfigErrorStopsTheRun(t *testing.T) {
	le := newLoopEnv(t)
	agent := bridgedAgent()
	agent.Skills = []catalog.AgentSkill{{}} // a skill with no name violates the contract
	le.agents = []catalog.AgentDescriptor{agent}
	le.delegate = activities.DelegateChoice{Kind: activities.DelegateAgent, ID: agent.ID}

	var result workflows.TurnResult
	le.sendTurn(t, "turn-1", "fix the flaky test", &result, time.Millisecond)
	le.deliverUp(agentrun.UpMessage{Seq: 1, Type: agentrun.UpReady, ContractVersion: agentrun.ContractVersion}, time.Second)

	le.env.ExecuteWorkflow(workflows.ConversationWorkflowName, (*workflows.ConversationState)(nil))
	require.True(t, le.env.IsWorkflowCompleted())
	require.NoError(t, le.env.GetWorkflowError())
	require.Contains(t, result.Reply, "config_error")
	require.Empty(t, le.agentOutbox, "neither the config nor the goal went down")
	require.Len(t, le.agentRunStops, 1, "the run is stopped")
}

// A run started before docs/adr/0065 replays without the config: its goal
// was in the pod's env, and nothing followed ready.
func TestBridgedAgentStartedBeforeContractV2SendsNoConfig(t *testing.T) {
	le := newLoopEnv(t)
	le.env.OnGetVersion("agent-runtime-contract-v2", workflow.DefaultVersion, 1).Return(workflow.DefaultVersion)
	agent := bridgedAgent()
	le.agents = []catalog.AgentDescriptor{agent}
	le.delegate = activities.DelegateChoice{Kind: activities.DelegateAgent, ID: agent.ID}

	var first, second workflows.TurnResult
	le.sendTurn(t, "turn-1", "start", &first, time.Millisecond)
	le.deliverUp(agentrun.UpMessage{Seq: 1, Type: agentrun.UpReady}, time.Second)
	le.deliverUp(agentrun.UpMessage{Seq: 2, Type: agentrun.UpReply, Message: "Which repo?"}, 2*time.Second)
	le.sendTurn(t, "turn-2", "acme/widgets", &second, 3*time.Second)
	le.readOutbox(t, 4*time.Second)
	le.deliverUp(agentrun.UpMessage{Seq: 3, Type: agentrun.UpReply, Final: true, Message: "Done."}, 5*time.Second)

	le.env.ExecuteWorkflow(workflows.ConversationWorkflowName, (*workflows.ConversationState)(nil))
	require.True(t, le.env.IsWorkflowCompleted())
	require.NoError(t, le.env.GetWorkflowError())
	require.Equal(t, "Done.", second.Reply)
	require.Len(t, le.agentOutbox, 1)
	require.Equal(t, "acme/widgets", le.agentOutbox[0].Message)
}

// docs/adr/0050 §3b: once the run is over its trace record goes to the
// recording activity, parented to the launch and carrying no message text.
func TestBridgedAgentRecordsItsTraceWhenTheRunEnds(t *testing.T) {
	le := newLoopEnv(t)
	le.agentRunTraceparent = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"
	agent := bridgedAgent()
	le.agents = []catalog.AgentDescriptor{agent}
	le.delegate = activities.DelegateChoice{Kind: activities.DelegateAgent, ID: agent.ID}

	var result workflows.TurnResult
	le.sendTurn(t, "turn-1", "do it", &result, time.Millisecond)
	le.deliverUp(agentrun.UpMessage{Seq: 1, Type: agentrun.UpReady, ContractVersion: agentrun.ContractVersion}, time.Second)
	le.deliverUp(agentrun.UpMessage{Seq: 2, Type: agentrun.UpProgress, Stage: "clone", Message: "cloning"}, 2*time.Second)
	le.deliverUp(agentrun.UpMessage{Seq: 3, Type: agentrun.UpReply, Final: true, Message: "done"}, 3*time.Second)

	le.env.ExecuteWorkflow(workflows.ConversationWorkflowName, (*workflows.ConversationState)(nil))
	require.True(t, le.env.IsWorkflowCompleted())
	require.NoError(t, le.env.GetWorkflowError())
	require.Len(t, le.agentRunTraces, 1)
	trace := le.agentRunTraces[0]
	require.Equal(t, le.agentRunTraceparent, trace.Parent)
	require.Equal(t, le.agentRunLaunches[0].RunID, trace.RunID)
	require.Equal(t, agent.ID, trace.AgentRef)
	require.False(t, trace.End.Before(trace.Start))
	require.Len(t, trace.Events, 2)
	require.Equal(t, "clone", trace.Events[0].Stage)
}

// An untraced launch records nothing.
func TestBridgedAgentWithoutATraceRecordsNothing(t *testing.T) {
	le := newLoopEnv(t)
	agent := bridgedAgent()
	le.agents = []catalog.AgentDescriptor{agent}
	le.delegate = activities.DelegateChoice{Kind: activities.DelegateAgent, ID: agent.ID}

	var result workflows.TurnResult
	le.sendTurn(t, "turn-1", "do it", &result, time.Millisecond)
	le.deliverUp(agentrun.UpMessage{Seq: 1, Type: agentrun.UpReady, ContractVersion: agentrun.ContractVersion}, time.Second)
	le.deliverUp(agentrun.UpMessage{Seq: 2, Type: agentrun.UpReply, Final: true, Message: "done"}, 2*time.Second)

	le.env.ExecuteWorkflow(workflows.ConversationWorkflowName, (*workflows.ConversationState)(nil))
	require.True(t, le.env.IsWorkflowCompleted())
	require.Empty(t, le.agentRunTraces)
}

// A run started before docs/adr/0064 replays the NATS path: its down-message
// goes to the (now stubbed) activity, never to an outbox.
func TestBridgedAgentStartedBeforeTheChangeKeepsTheNATSPath(t *testing.T) {
	le := newLoopEnv(t)
	le.legacyNATS()
	agent := bridgedAgent()
	le.agents = []catalog.AgentDescriptor{agent}
	le.delegate = activities.DelegateChoice{Kind: activities.DelegateAgent, ID: agent.ID}

	var first, second workflows.TurnResult
	le.sendTurn(t, "turn-1", "fix the flaky test", &first, time.Millisecond)
	le.deliverUp(agentrun.UpMessage{Seq: 1, Type: agentrun.UpReady, ContractVersion: agentrun.ContractVersion}, time.Second)
	le.deliverUp(agentrun.UpMessage{Seq: 2, Type: agentrun.UpReply, Message: "Skip or fix?"}, 2*time.Second)
	le.sendTurn(t, "turn-2", "fix", &second, 4*time.Second)
	le.deliverUp(agentrun.UpMessage{Seq: 3, Type: agentrun.UpReply, Final: true, Message: "Fixed."}, 6*time.Second)

	le.env.ExecuteWorkflow(workflows.ConversationWorkflowName, (*workflows.ConversationState)(nil))
	require.True(t, le.env.IsWorkflowCompleted())
	require.NoError(t, le.env.GetWorkflowError())
	require.Equal(t, "Fixed.", second.Reply)
	require.Contains(t, le.agentDownMessages, activities.AgentDownInput{
		RunID: le.agentRunLaunches[0].RunID, Type: agentrun.DownPrompt, Message: "fix",
	})
	require.Empty(t, le.agentRunTraces)
}

// --- v1alpha2: the revision's tool list, the caller's access, approvals ---

func gatedBridgedAgent() catalog.AgentDescriptor {
	agent := bridgedAgent()
	agent.Tools = []catalog.AgentTool{{
		Name: "kubectl-readonly", Kind: catalog.ToolKindTool, Target: "kubectl-readonly", Execution: "job", Approval: "always",
	}}
	return agent
}

// toolResult finds the tool_result the agent got for callID.
func toolResult(t *testing.T, outbox []agentrun.DownMessage, callID string) agentrun.DownMessage {
	t.Helper()
	for _, down := range outbox {
		if down.Type == agentrun.DownToolResult && down.CallID == callID {
			return down
		}
	}
	require.FailNow(t, "no tool_result for "+callID)
	return agentrun.DownMessage{}
}

// A tool_call naming a tool outside the revision's list (or one the caller's
// access filtered out) is answered ok=false and never runs.
func TestBridgedAgentRefusesAToolOutsideItsRevision(t *testing.T) {
	le := newLoopEnv(t)
	agent := gatedBridgedAgent() // kubectl-readonly only
	le.agents = []catalog.AgentDescriptor{agent}
	le.delegate = activities.DelegateChoice{Kind: activities.DelegateAgent, ID: agent.ID}

	var result workflows.TurnResult
	le.sendTurn(t, "turn-1", "wipe the cluster", &result, time.Millisecond)
	le.deliverUp(agentrun.UpMessage{Seq: 1, Type: agentrun.UpReady, ContractVersion: agentrun.ContractVersion}, time.Second)
	le.deliverUp(agentrun.UpMessage{Seq: 2, Type: agentrun.UpToolCall, CallID: "c1", Tool: "kubectl-admin", Input: "delete ns prod"}, 2*time.Second)
	le.readOutbox(t, 3*time.Second)
	le.deliverUp(agentrun.UpMessage{Seq: 3, Type: agentrun.UpReply, Final: true, Message: "Not allowed."}, 4*time.Second)

	le.env.ExecuteWorkflow(workflows.ConversationWorkflowName, (*workflows.ConversationState)(nil))
	require.True(t, le.env.IsWorkflowCompleted())
	require.NoError(t, le.env.GetWorkflowError())
	require.Empty(t, le.launches)
	res := toolResult(t, le.agentOutbox, "c1")
	require.False(t, *res.OK)
	require.Contains(t, res.Error, "not available to this agent")
	require.Len(t, le.resolveAgentToolsInputs, 1)
	require.Equal(t, "user:1", le.resolveAgentToolsInputs[0].Caller.Subject, "the revision's tools are narrowed to this caller")
}

// A tool whose effective approval is "always" pauses the run for a human:
// the turn's reply is the approval prompt, and the next turn's "approve" runs
// the tool and answers the agent's tool_call.
func TestBridgedAgentToolCallWaitsForApproval(t *testing.T) {
	le := newLoopEnv(t)
	agent := gatedBridgedAgent()
	le.agents = []catalog.AgentDescriptor{agent}
	le.delegate = activities.DelegateChoice{Kind: activities.DelegateAgent, ID: agent.ID}

	var paused, resumed workflows.TurnResult
	le.sendTurn(t, "turn-1", "why is the deploy stuck?", &paused, time.Millisecond)
	le.deliverUp(agentrun.UpMessage{Seq: 1, Type: agentrun.UpReady, ContractVersion: agentrun.ContractVersion}, time.Second)
	le.deliverUp(agentrun.UpMessage{Seq: 2, Type: agentrun.UpToolCall, CallID: "c1", Tool: "kubectl-readonly", Input: "get pods"}, 2*time.Second)
	le.sendTurn(t, "turn-2", "approve", &resumed, 3*time.Second)
	le.env.RegisterDelayedCallback(func() { le.signalToolSuccess(0, `"pod-a Running"`) }, 4*time.Second)
	le.readOutbox(t, 5*time.Second)
	le.deliverUp(agentrun.UpMessage{Seq: 3, Type: agentrun.UpReply, Final: true, Message: "All running."}, 6*time.Second)

	le.env.ExecuteWorkflow(workflows.ConversationWorkflowName, (*workflows.ConversationState)(nil))
	require.True(t, le.env.IsWorkflowCompleted())
	require.NoError(t, le.env.GetWorkflowError())
	require.Equal(t, approval.Prompt("kubectl-readonly"), paused.Reply)
	require.Equal(t, "All running.", resumed.Reply)
	require.Len(t, le.launches, 1, "run once, after approval")
	res := toolResult(t, le.agentOutbox, "c1")
	require.True(t, *res.OK)
	for _, down := range le.agentOutbox {
		require.NotEqual(t, "approve", down.Message, "the approval answer is the engine's, not a prompt for the agent")
	}
}

// "deny" answers the tool_call ok=false; the tool never runs and the run
// goes on.
func TestBridgedAgentDeniedToolCallAnswersNotOK(t *testing.T) {
	le := newLoopEnv(t)
	agent := gatedBridgedAgent()
	le.agents = []catalog.AgentDescriptor{agent}
	le.delegate = activities.DelegateChoice{Kind: activities.DelegateAgent, ID: agent.ID}

	var paused, resumed workflows.TurnResult
	le.sendTurn(t, "turn-1", "why is the deploy stuck?", &paused, time.Millisecond)
	le.deliverUp(agentrun.UpMessage{Seq: 1, Type: agentrun.UpReady, ContractVersion: agentrun.ContractVersion}, time.Second)
	le.deliverUp(agentrun.UpMessage{Seq: 2, Type: agentrun.UpToolCall, CallID: "c1", Tool: "kubectl-readonly", Input: "get pods"}, 2*time.Second)
	le.sendTurn(t, "turn-2", "deny", &resumed, 3*time.Second)
	le.readOutbox(t, 4*time.Second)
	le.deliverUp(agentrun.UpMessage{Seq: 3, Type: agentrun.UpReply, Final: true, Message: "OK, stopped."}, 5*time.Second)

	le.env.ExecuteWorkflow(workflows.ConversationWorkflowName, (*workflows.ConversationState)(nil))
	require.True(t, le.env.IsWorkflowCompleted())
	require.NoError(t, le.env.GetWorkflowError())
	require.Empty(t, le.launches)
	res := toolResult(t, le.agentOutbox, "c1")
	require.False(t, *res.OK)
	require.Contains(t, res.Error, approval.DeniedCode)
	require.Equal(t, "OK, stopped.", resumed.Reply)
}

// deliverUpTo is deliverUp for the index-th AgentRun of the conversation.
func (le *loopEnv) deliverUpTo(index int, msg agentrun.UpMessage, at time.Duration) {
	var attempt func()
	attempt = func() {
		if len(le.agentRunLaunches) <= index {
			le.env.RegisterDelayedCallback(attempt, 100*time.Millisecond)
			return
		}
		launch := le.agentRunLaunches[index]
		msg.AgentRunID = launch.RunID
		_ = le.env.SignalWorkflowByID(launch.WorkflowID, agentrun.UpSignalPrefix+launch.RunID, msg)
	}
	le.env.RegisterDelayedCallback(attempt, at)
}

// A continuation works in the repository its previous episode reported, so
// that one is what the read gate checks and the run is scoped to -- not one
// extracted from the follow-up's text, which may name none (or another).
func TestAContinuationIsPinnedToTheRepositoryItsPreviousEpisodeReported(t *testing.T) {
	le := newLoopEnv(t)
	agent := bridgedAgent()
	agent.IdentityProviders = []string{"github", "claude"}
	le.agents = []catalog.AgentDescriptor{agent}
	le.resolvedAgent = &agent
	le.delegate = activities.DelegateChoice{Kind: activities.DelegateAgent, ID: agent.ID}
	le.extractedRepo = "someone-else/elsewhere"

	alice := activities.Caller{Subject: "openwebui:alice", Roles: []string{"cook"}, PerUser: true}
	var first, second workflows.TurnResult
	le.sendTurnAs(t, "turn-1", "start a widgets service", alice, "", &first, time.Millisecond)
	le.deliverUpTo(0, agentrun.UpMessage{Seq: 1, Type: agentrun.UpReady, ContractVersion: agentrun.ContractVersion}, time.Second)
	le.deliverUpTo(0, agentrun.UpMessage{
		Seq: 2, Type: agentrun.UpReply, Final: true, Message: "Opened a PR.",
		Result: []byte(`"repo=acme/widgets branch=b pr=1 session=s"`), Outcome: []byte(`{"repository":"acme/widgets","madeNewCommits":true}`),
	}, 2*time.Second)
	le.sendTurnAs(t, "turn-2", "also fix the tests, see someone-else/elsewhere", alice, "", &second, 10*time.Second)
	le.deliverUpTo(1, agentrun.UpMessage{Seq: 1, Type: agentrun.UpReady, ContractVersion: agentrun.ContractVersion}, 11*time.Second)
	le.deliverUpTo(1, agentrun.UpMessage{Seq: 2, Type: agentrun.UpReply, Final: true, Message: "Fixed."}, 12*time.Second)

	le.env.ExecuteWorkflow(workflows.ConversationWorkflowName, (*workflows.ConversationState)(nil))
	require.True(t, le.env.IsWorkflowCompleted())
	require.NoError(t, le.env.GetWorkflowError())

	require.Equal(t, "Fixed.", second.Reply)
	require.Len(t, le.authorizeInputs, 2)
	require.Equal(t, "someone-else/elsewhere", le.authorizeInputs[0].TargetRepository, "a fresh episode still extracts")
	require.Equal(t, "acme/widgets", le.authorizeInputs[1].TargetRepository, "the continuation is pinned")
	require.Len(t, le.extractInputs, 1, "nothing is extracted for the continuation")
}
