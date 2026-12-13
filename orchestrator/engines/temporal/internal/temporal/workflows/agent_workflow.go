package workflows

import (
	"encoding/json"
	"fmt"
	"time"

	"github.com/google/uuid"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"

	"github.com/aktisai/orchestrator/engines/temporal/internal/approval"
	"github.com/aktisai/orchestrator/engines/temporal/internal/audit"
	"github.com/aktisai/orchestrator/engines/temporal/internal/catalog"
	"github.com/aktisai/orchestrator/engines/temporal/internal/continuation"
	"github.com/aktisai/orchestrator/engines/temporal/internal/temporal/activities"
)

// AgentWorkflow replaces an AgentRun pod and its bidirectional agent
// channel: a sub-agent is a child workflow, and the up/down protocol
// (ready/progress/reply/failed ↔ prompt) becomes parent↔child signals.
// Human-in-the-loop is a durable signal wait — no pod idles on a human.
const (
	AgentWorkflowName = "AgentWorkflow"

	// AgentUpSignalPrefix + <child workflow id> is the channel a child sends
	// its up-messages on, delivered to the parent workflow.
	AgentUpSignalPrefix = "agent-up::"

	// AgentPromptSignal delivers the user's answer (or next instruction)
	// down to a running agent workflow.
	AgentPromptSignal = "agent-prompt"
)

const (
	// maxAgentDepth caps recursive delegation (conversation → agent →
	// agent…), closing Aktis ADR 0001's open question.
	maxAgentDepth = 3

	defaultAgentMaxIterations = 8

	// agentEpisodeTimeout bounds a parent's wait on a child episode
	// (upstream's 1h AgentRun await, kept). It is also the hard backstop under
	// the graceful approval timeout below.
	agentEpisodeTimeout = time.Hour

	// defaultApprovalTimeout bounds how long an agent waits for a human to
	// approve one of its tool calls (ADR 0003) before degrading gracefully. A
	// template may override it via approvalTimeoutSeconds. Kept well under
	// agentEpisodeTimeout so the graceful path fires before the hard backstop.
	defaultApprovalTimeout = 15 * time.Minute
)

// AgentUp is one child→parent message.
type AgentUp struct {
	Progress bool   `json:"progress,omitempty"` // narration only, keep waiting
	Final    bool   `json:"final,omitempty"`    // episode over; Message is the answer
	Failed   bool   `json:"failed,omitempty"`
	Message  string `json:"message"`
	Result   string `json:"result,omitempty"` // opaque agent continuation token
	Code     string `json:"code,omitempty"`
	// Outcome is a bridged agent's runner-produced outcome object (docs/adr/
	// 0052 §2), already checked by agentrun.ValidOutcome. Only ever set on a
	// Final message; never confused with Result, the continuation token.
	Outcome json.RawMessage `json:"outcome,omitempty"`
}

// AgentPrompt is one parent→child message (the HITL answer).
type AgentPrompt struct {
	Message string `json:"message"`
}

type AgentWorkflowInput struct {
	Agent            catalog.AgentDescriptor `json:"agent"`
	Goal             string                  `json:"goal"`
	Caller           activities.Caller       `json:"caller"`
	ParentWorkflowID string                  `json:"parentWorkflowId"`
	Depth            int                     `json:"depth"`

	// Credentials references the Secret the parent's authorization pre-flight
	// wrote for this run. The gate itself already ran in the parent — a child
	// never re-decides authorization, it only carries the reference to the
	// Jobs it launches.
	//
	// BridgedAgentWorkflow attaches it to its AgentRun. The builtin
	// AgentWorkflow has no pod of its own to inject into: for it, an Agent's
	// identityProviders act purely as a launch gate, and the tools it calls
	// carry their own (ADR 0032).
	Credentials credentials `json:"credentials,omitempty"`

	// ReadOnly and Params are the launching turn's (ADR 0048), inherited by
	// everything this episode launches — its AgentRun, its step/tool Jobs,
	// and any sub-agent it delegates to. A child can never be less
	// restricted than the turn that started it.
	ReadOnly bool              `json:"readOnly,omitempty"`
	Params   map[string]string `json:"params,omitempty"`

	// Outcome is the trigger's target.outcome (docs/adr/0055), set only on
	// the episode a trigger forced; it becomes AgentRun.spec.outcome. Not
	// inherited by sub-agents: the outcome is the forced agent's to report.
	Outcome string `json:"outcome,omitempty"`

	// Launch is the parent pre-flight's audit view of this launch (docs/adr/
	// 0049 §3): the identity mode the run was given and who launched it. A
	// pod-backed episode stamps it on its AgentRun. Empty for a nested
	// sub-agent or an agent-backed tool, which no Authorize decision covers:
	// their runs carry no identity mode and the agent infers its own, as
	// before 0049.
	Launch audit.Launch `json:"launch,omitempty"`
}

// AgentWorkflow runs one agent episode. It reports everything to the parent
// via up-signals and completes after sending a final (or failed) one.
func AgentWorkflow(ctx workflow.Context, in AgentWorkflowInput) error {
	logger := workflow.GetLogger(ctx)
	selfID := workflow.GetInfo(ctx).WorkflowExecution.ID

	up := func(u AgentUp) {
		if err := workflow.SignalExternalWorkflow(ctx, in.ParentWorkflowID, "", AgentUpSignalPrefix+selfID, u).Get(ctx, nil); err != nil {
			logger.Warn("up-signal to parent failed", "parent", in.ParentWorkflowID, "error", err)
		}
	}
	fail := func(code, message string) error {
		up(AgentUp{Failed: true, Code: code, Message: message})
		return fmt.Errorf("%s: %s", code, message)
	}

	actx := workflow.WithActivityOptions(ctx, workflow.ActivityOptions{
		StartToCloseTimeout: 2 * time.Minute,
		RetryPolicy:         &temporal.RetryPolicy{MaximumAttempts: 3},
	})

	// The agent's working set, all from its revision (docs/adr/0065 §2): the
	// system prompt with every skill's markdown under it, and the tool
	// manifest narrowed to what this caller may have called.
	prompt := in.Agent.SystemPrompt
	for _, sk := range in.Agent.Skills {
		if sk.Markdown != "" {
			prompt += "\n\n" + sk.Markdown
		}
	}
	tools := resolveAgentTools(ctx, actx, in)

	// The revision's sub-agents, each resolved under the caller's CURRENT
	// roles from its own serving revision, gated by depth. One the caller
	// cannot see (or with no serving revision) is simply not offered.
	var delegable []catalog.AgentDescriptor
	if in.Depth < maxAgentDepth {
		for _, sub := range in.Agent.SubAgents {
			if sub.Name == in.Agent.ID {
				continue // never self-delegation
			}
			var ag *catalog.AgentDescriptor
			if err := workflow.ExecuteActivity(actx, activities.ResolveAgentActivityName, activities.ResolveAgentInput{
				Caller:  in.Caller,
				AgentID: sub.Name,
			}).Get(ctx, &ag); err != nil || ag == nil {
				continue
			}
			if sub.Description != "" {
				ag.Description = sub.Description
			}
			delegable = append(delegable, *ag)
		}
	}

	goal := in.Goal
	toolContinuations := map[string]string{}
	var history []activities.ActionRecord
	prompts := workflow.GetSignalChannel(ctx, AgentPromptSignal)

	maxIterations := int(in.Agent.MaxIterations)
	if maxIterations <= 0 {
		maxIterations = defaultAgentMaxIterations
	}

	for iteration := 0; iteration < maxIterations; iteration++ {
		var plan activities.PlannedAgentAction
		if err := workflow.ExecuteActivity(actx, activities.PlanAgentActionActivityName, activities.PlanAgentActionInput{
			Goal:         goal,
			SystemPrompt: prompt,
			Tools:        tools,
			Agents:       delegable,
			History:      history,
			Model:        in.Agent.Model,
		}).Get(ctx, &plan); err != nil {
			return fail("planner_error", err.Error())
		}

		switch plan.Action {
		case activities.AgentActionFinish:
			up(AgentUp{Final: true, Message: plan.Message})
			return nil

		case activities.AgentActionAskUser:
			// The whole point: a durable wait on a human, no pod running.
			up(AgentUp{Message: plan.Question})
			var answer AgentPrompt
			prompts.Receive(ctx, &answer)
			history = append(history, activities.ActionRecord{
				ToolID: "ask_user", Input: plan.Question, Succeeded: true, Result: answer.Message,
			})

		case activities.AgentActionCallTool:
			tool := findToolByID(plan.ToolID, tools)
			if tool == nil {
				history = append(history, activities.ActionRecord{
					ToolID: plan.ToolID, Input: plan.ToolInput,
					Error: "tool not available to this agent",
				})
				continue
			}

			// Approval gate (ADR 0003, 0065 §3.4), mirroring the parent loop.
			// Here the human wait is in-workflow (prompts.Receive), exactly like
			// ask_user: the question bubbles to the parent as an AgentUp and the
			// answer returns as the next AgentPrompt. The revision's approval is
			// already the effective one. The wait is bounded by the agent's
			// approvalTimeout so a never-answered approval degrades gracefully (a
			// failed action the agent reasons over) instead of pinning the
			// episode until the 1h backstop.
			if toolNeedsApproval(*tool) {
				// A turn that arrived before this question is something the
				// user said, not an answer to it: the planner sees it next step.
				noteTurn := func(p AgentPrompt) {
					history = append(history, activities.ActionRecord{
						ToolID: "user_message", Succeeded: true, Result: p.Message,
					})
				}
				if d := requestAgentApproval(ctx, up, prompts, noteTurn, plan.ToolID, agentApprovalTimeout(in.Agent)); d != approval.DecisionApproved {
					history = append(history, activities.ActionRecord{
						ToolID: plan.ToolID, Input: plan.ToolInput, Error: approvalRefusal(d),
					})
					continue
				}
			}

			toolInput := plan.ToolInput
			if token := toolContinuations[plan.ToolID]; token != "" {
				toolInput = continuation.Prepend(token, toolInput)
			}
			up(AgentUp{Progress: true, Message: "Running " + plan.ToolID + "…"})
			outcome, err := callAgentTool(ctx, actx, in, *tool, toolInput,
				func(line string) { up(AgentUp{Progress: true, Message: line}) })
			if err != nil {
				return fail("tool_launch_error", err.Error())
			}
			record := activities.ActionRecord{ToolID: plan.ToolID, Input: plan.ToolInput, Succeeded: outcome.Succeeded}
			if outcome.Succeeded {
				token, stripped := continuation.Extract(outcome.Result)
				if token != "" {
					toolContinuations[plan.ToolID] = token
				}
				record.Result = stripped
			} else {
				record.Error = outcomeError(outcome)
			}
			history = append(history, record)

		case activities.AgentActionDelegate:
			sub := findAgent(plan.AgentID, delegable)
			if sub == nil {
				history = append(history, activities.ActionRecord{
					ToolID: "delegate:" + plan.AgentID, Input: plan.Goal,
					Error: "agent not delegable (unknown, invisible, or depth cap)",
				})
				continue
			}
			up(AgentUp{Progress: true, Message: "Delegating to " + sub.ID + "…"})
			result, err := superviseChildAgent(ctx, *sub, plan.Goal, in.Caller, in.Depth+1, in.ReadOnly, in.Params,
				func(line string) { up(AgentUp{Progress: true, Message: line}) },
				func(question string) string {
					// Bubble the sub-agent's question all the way to the
					// human, then relay the answer back down.
					up(AgentUp{Message: question})
					var answer AgentPrompt
					prompts.Receive(ctx, &answer)
					return answer.Message
				},
			)
			record := activities.ActionRecord{ToolID: "delegate:" + sub.ID, Input: plan.Goal}
			if err != nil {
				record.Error = err.Error()
			} else {
				record.Succeeded = true
				record.Result = result
			}
			history = append(history, record)
		}
	}

	up(AgentUp{Final: true, Message: bestEffortSummary(history)})
	return nil
}

// superviseChildAgent starts a child AgentWorkflow and pumps its up-signals:
// progress → onProgress, question → onQuestion (returns the answer to relay
// down), final/failed → return. Used by AgentWorkflow for recursion; the
// conversation workflow has its own non-blocking variant.
func superviseChildAgent(
	ctx workflow.Context,
	agent catalog.AgentDescriptor,
	goal string,
	caller activities.Caller,
	depth int,
	readOnly bool,
	params map[string]string,
	onProgress func(string),
	onQuestion func(string) string,
) (string, error) {
	childID, err := newChildAgentID(ctx, agent.ID)
	if err != nil {
		return "", err
	}
	cctx := workflow.WithChildOptions(ctx, workflow.ChildWorkflowOptions{
		WorkflowID: childID,
	})
	child := workflow.ExecuteChildWorkflow(cctx, agentWorkflowNameFor(agent), AgentWorkflowInput{
		Agent:            agent,
		Goal:             goal,
		Caller:           caller,
		ParentWorkflowID: workflow.GetInfo(ctx).WorkflowExecution.ID,
		Depth:            depth,
		ReadOnly:         readOnly,
		Params:           params,
	})
	if err := child.GetChildWorkflowExecution().Get(ctx, nil); err != nil {
		return "", fmt.Errorf("start child agent %s: %w", agent.ID, err)
	}

	upCh := workflow.GetSignalChannel(ctx, AgentUpSignalPrefix+childID)
	timerCtx, cancelTimer := workflow.WithCancel(ctx)
	defer cancelTimer()
	timer := workflow.NewTimer(timerCtx, agentEpisodeTimeout)

	for {
		var (
			u        AgentUp
			received bool
			timedOut bool
		)
		selector := workflow.NewSelector(ctx)
		selector.AddReceive(upCh, func(c workflow.ReceiveChannel, _ bool) {
			c.Receive(ctx, &u)
			received = true
		})
		selector.AddFuture(timer, func(workflow.Future) { timedOut = true })
		selector.Select(ctx)

		if timedOut {
			return "", fmt.Errorf("agent %s timed out after %s", agent.ID, agentEpisodeTimeout)
		}
		if !received {
			continue
		}
		switch {
		case u.Failed:
			return "", fmt.Errorf("agent %s failed (%s): %s", agent.ID, u.Code, u.Message)
		case u.Final:
			return u.Message, nil
		case u.Progress:
			if onProgress != nil {
				onProgress(u.Message)
			}
		default: // question
			answer := onQuestion(u.Message)
			if err := workflow.SignalExternalWorkflow(ctx, childID, "", AgentPromptSignal, AgentPrompt{Message: answer}).Get(ctx, nil); err != nil {
				return "", fmt.Errorf("relay answer to agent %s: %w", agent.ID, err)
			}
		}
	}
}

// agentWorkflowNameFor picks the workflow from the agent's runtime type
// (AgentRuntime.spec.type, docs/adr/0065 §1). Both speak the same
// parent-facing up/down signal protocol, so a conversation cannot tell them
// apart:
//
//   - builtin                  → AgentWorkflow, the in-engine loop (no pod)
//   - claudeCode, opencode, byo → BridgedAgentWorkflow, an AgentRun driven
//     over runtime contract v2
//
// A descriptor with no runtime was recorded before v1alpha2, in the history
// of a turn being replayed: it starts what that turn started then, from the
// retired annotations' fields, so the replay matches. Such a child is not
// started again; only its workflow type is compared.
func agentWorkflowNameFor(agent catalog.AgentDescriptor) string {
	switch {
	case agent.Runtime == catalog.RuntimeBuiltin:
		return AgentWorkflowName
	case agent.PodRuntime():
		return BridgedAgentWorkflowName
	case agent.LegacyStepToolRef != "":
		return legacyPodAgentWorkflowName
	case agent.LegacyBridged:
		return BridgedAgentWorkflowName
	default:
		return AgentWorkflowName
	}
}

// legacyPodAgentWorkflowName was the checkpoint-resume step-tool workflow,
// removed with v1alpha2 (no agent used it). Kept only so agentWorkflowNameFor
// can name it when replaying a turn that started one.
const legacyPodAgentWorkflowName = "PodAgentWorkflow"

func newChildAgentID(ctx workflow.Context, agentID string) (string, error) {
	var id string
	err := workflow.SideEffect(ctx, func(workflow.Context) any {
		return "agent-" + agentID + "-" + uuid.NewString()
	}).Get(&id)
	return id, err
}

// findToolByID resolves the planner's chosen id against the agent's own
// working set. Nil means the planner named something it was not offered.
func findToolByID(toolID string, tools []catalog.ToolDescriptor) *catalog.ToolDescriptor {
	for i := range tools {
		if tools[i].ID == toolID {
			return &tools[i]
		}
	}
	return nil
}

func findAgent(id string, agents []catalog.AgentDescriptor) *catalog.AgentDescriptor {
	for i := range agents {
		if agents[i].ID == id {
			return &agents[i]
		}
	}
	return nil
}

// findToolDescriptor resolves a bare-tool id the delegate selector chose
// against the fit-checked candidates offered to it (ADR 0037); a nil return
// means the selector named an id that wasn't among them.
func findToolDescriptor(id string, tools []catalog.ToolDescriptor) *catalog.ToolDescriptor {
	for i := range tools {
		if tools[i].ID == id {
			return &tools[i]
		}
	}
	return nil
}

func bestEffortSummary(history []activities.ActionRecord) string {
	for i := len(history) - 1; i >= 0; i-- {
		if history[i].Succeeded && history[i].Result != "" {
			return "I ran out of steps; the last useful result was:\n\n" + history[i].Result
		}
	}
	return "I couldn't complete the goal within my step budget."
}
