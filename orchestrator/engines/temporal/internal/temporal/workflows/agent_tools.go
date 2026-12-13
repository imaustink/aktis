package workflows

import (
	"time"

	"go.temporal.io/sdk/workflow"

	"github.com/aktisai/orchestrator/engines/temporal/internal/approval"
	"github.com/aktisai/orchestrator/engines/temporal/internal/catalog"
	"github.com/aktisai/orchestrator/engines/temporal/internal/messaging"
	"github.com/aktisai/orchestrator/engines/temporal/internal/temporal/activities"
)

// resolveAgentTools is the episode's callable set: the revision's tool
// manifest (in.Agent.Tools) narrowed to the entries the caller's access
// admits, each ready to dispatch (docs/adr/0065 §3.3). Every call either loop
// makes is looked up here first, so a tool outside the revision, or one this
// caller may not have called, is refused. A failed read leaves the agent with
// no tools rather than failing the episode.
func resolveAgentTools(ctx, actx workflow.Context, in AgentWorkflowInput) []catalog.ToolDescriptor {
	if len(in.Agent.Tools) == 0 {
		return nil
	}
	var tools []catalog.ToolDescriptor
	if err := workflow.ExecuteActivity(actx, activities.ResolveAgentToolsActivityName, activities.ResolveAgentToolsInput{
		AgentID: in.Agent.ID,
		Tools:   in.Agent.Tools,
		Caller:  in.Caller,
	}).Get(ctx, &tools); err != nil {
		workflow.GetLogger(ctx).Warn("could not resolve the agent's tools; its tool calls will be refused",
			"agentId", in.Agent.ID, "error", err)
		return nil
	}
	return tools
}

// toolNeedsApproval is the revision's effective approval for a tool
// (AgentTool.Approval, already the strictest of the target's policy, the
// template's default and every binding's).
func toolNeedsApproval(tool catalog.ToolDescriptor) bool {
	return approval.RequiresHuman(approval.Resolve(tool.Approval, ""))
}

// approvalRefusal is the failed-call text for an approval that did not come.
func approvalRefusal(d approval.Decision) string {
	if d == approval.DecisionTimeout {
		return approval.TimeoutCode + ": " + approval.TimeoutMessage
	}
	return approval.DeniedCode + ": " + approval.DeniedMessage
}

// callAgentTool runs one tool for an agent episode, builtin or bridged, by
// the tool's kind: an MCP tool through the mcp-broker, a local Tool in its
// executor sidecar, a job Tool as a ToolRun. A Tool that declares identity
// providers is credential-gated first (ADR 0032 §5) whoever asked for it.
// Approval is the caller's job, before this. Tool failures and refusals are
// outcomes; only a launch problem is an error.
func callAgentTool(ctx, actx workflow.Context, in AgentWorkflowInput, tool catalog.ToolDescriptor, input string, onProgress func(string)) (ToolOutcome, error) {
	if tool.MCPExec != nil {
		if in.ReadOnly {
			// See readOnlyMCPRefusal: nothing can tell an MCP read from a write.
			return ToolOutcome{ErrorMessage: readOnlyMCPRefusal(tool.ID)}, nil
		}
		var out activities.RunMCPToolOutput
		if err := workflow.ExecuteActivity(actx, activities.RunMCPToolActivityName, activities.RunMCPToolInput{
			Caller:    in.Caller,
			Tool:      tool,
			Arguments: input,
		}).Get(ctx, &out); err != nil {
			return ToolOutcome{}, err
		}
		if out.Succeeded {
			return ToolOutcome{Succeeded: true, Result: out.Result}, nil
		}
		return ToolOutcome{ErrorMessage: out.Result}, nil
	}

	creds, refusal := toolCredentials(ctx, actx, TurnInput{Caller: in.Caller, ReadOnly: in.ReadOnly}, tool)
	if refusal != "" {
		return ToolOutcome{ErrorMessage: refusal}, nil
	}
	if tool.LocalExec != nil {
		return runLocalTool(ctx, tool, input)
	}
	return runTool(ctx, RunToolParams{
		ToolRef:              tool.ID,
		Args:                 []string{input},
		CredentialSecretName: creds.SecretName,
		CredentialEnvVars:    creds.EnvVars,
		ReadOnly:             in.ReadOnly,
		OnProgress: func(e messaging.Event) {
			if onProgress == nil {
				return
			}
			line := e.Message
			if e.Stage != "" {
				line = e.Stage + ": " + line
			}
			onProgress(line)
		},
	})
}

// outcomeError is a failed outcome as text: "code: message", or the message
// alone for a refusal that has no code.
func outcomeError(o ToolOutcome) string {
	if o.ErrorCode == "" {
		return o.ErrorMessage
	}
	return o.ErrorCode + ": " + o.ErrorMessage
}

// agentApprovalTimeout resolves how long this agent's tool-approval waits before
// timing out gracefully: the revision's approvalTimeoutSeconds, else the default.
func agentApprovalTimeout(agent catalog.AgentDescriptor) time.Duration {
	if agent.ApprovalTimeoutSeconds > 0 {
		return time.Duration(agent.ApprovalTimeoutSeconds) * time.Second
	}
	return defaultApprovalTimeout
}
