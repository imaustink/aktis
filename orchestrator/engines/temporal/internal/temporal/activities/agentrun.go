package activities

import (
	"context"
	"fmt"
	"strings"

	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/temporal"

	"github.com/aktisai/orchestrator/engines/temporal/internal/agentrun"
	"github.com/aktisai/orchestrator/engines/temporal/internal/audit"
	"github.com/aktisai/orchestrator/engines/temporal/internal/toolrun"
)

const (
	LaunchAgentRunActivityName   = "LaunchAgentRun"
	GetAgentRunPhaseActivityName = "GetAgentRunPhase"
	SendAgentDownActivityName    = "SendAgentDown"
	DetachAgentRunActivityName   = "DetachAgentRun"
	StopAgentRunActivityName     = "StopAgentRun"
	AttachAgentRunActivityName   = "AttachAgentRun"
	RecordAgentRunTraceName      = "RecordAgentRunTrace"
)

// errNATSRemoved is what a down-message to a run started before docs/adr/0064
// gets: that run's agent speaks NATS, and there is no NATS any more.
var errNATSRemoved = temporal.NewNonRetryableApplicationError(
	"the NATS agent channel was removed (docs/adr/0064); this run started before the upgrade and cannot be reached",
	"nats_removed", nil)

type LaunchAgentRunInput struct {
	// RunID names the AgentRun CR and is the protocol's agent_run_id. The
	// workflow generates it once (SideEffect) so activity retries stay
	// idempotent.
	RunID    string `json:"runId"`
	AgentRef string `json:"agentRef"`
	// RevisionRef is the AgentRevision the run starts on (docs/adr/0065 §2):
	// the serving revision the workflow's agent descriptor was read from.
	RevisionRef    string `json:"revisionRef"`
	Goal           string `json:"goal"`
	WorkflowID     string `json:"workflowId"`
	TimeoutSeconds int32  `json:"timeoutSeconds,omitempty"`

	// Credentials reference the Secret the authorization pre-flight wrote. A
	// name and key names only — see internal/authz on event history.
	CredentialSecretName string   `json:"credentialSecretName,omitempty"`
	CredentialEnvVars    []string `json:"credentialEnvVars,omitempty"`
	// OwnedSecretNames are Secrets the pre-flight created for this launch
	// (authz.Verdict.OwnedSecretNames) that the AgentRun takes ownership of.
	OwnedSecretNames []string `json:"ownedSecretNames,omitempty"`

	// ReadOnly / Params become AgentRun.spec.readOnly / spec.params (ADR
	// 0048): turn properties set by the matched EventTrigger.
	ReadOnly bool              `json:"readOnly,omitempty"`
	Params   map[string]string `json:"params,omitempty"`
	// Outcome becomes AgentRun.spec.outcome (docs/adr/0055).
	Outcome string `json:"outcome,omitempty"`

	// Launch is the pre-flight's audit view of this launch (docs/adr/0049):
	// it becomes spec.identityMode + spec.launch, and the agent-launch audit
	// line. Zero for a launch no Authorize decision covered.
	Launch audit.Launch `json:"launch,omitempty"`

	// ContentEligible says the workflow found nothing that forbids recording
	// this run's text (docs/adr/0050 §5): the Agent opted in, it acts as
	// itself, and it reaches no caller-credentialed tool. The deployment
	// ceiling still applies here, in the activity.
	ContentEligible bool `json:"contentEligible,omitempty"`
}

// LaunchedAgentRun is what LaunchAgentRun reports back.
type LaunchedAgentRun struct {
	// Traceparent is the launching activity's span (docs/adr/0050 §3b), so
	// the run's agent_run span can hang off it when it is recorded at the end.
	// Empty when the launch was not traced.
	Traceparent string `json:"traceparent,omitempty"`
	// ContentCapture is what the run was given after the deployment ceiling
	// (docs/adr/0050 §5): "content" or "metadata". The workflow puts it in
	// the run's `config` (docs/adr/0065 §3); the ceiling is worker config,
	// so only an activity may read it.
	ContentCapture string `json:"contentCapture,omitempty"`
}

// AgentDownInput is the input of the retired SendAgentDown activity, kept so
// histories of runs started before docs/adr/0064 still decode. The bridged
// workflow also uses it to describe the down-messages it puts in its outbox.
type AgentDownInput struct {
	RunID string `json:"runId"`
	Type  string `json:"type"`

	Message string `json:"message,omitempty"` // prompt
	Reason  string `json:"reason,omitempty"`  // cancel

	// tool_result
	CallID string `json:"callId,omitempty"`
	OK     bool   `json:"ok,omitempty"`
	Result string `json:"result,omitempty"`
	Error  string `json:"error,omitempty"`

	// config (docs/adr/0065 §3). Only ever built in workflow code for the
	// HTTP outbox; never sent through the retired activity.
	Config *agentrun.RunConfig `json:"config,omitempty"`
}

// AgentRunActivities launch pod agents. Messages to and from a running agent
// carry no activity: the agent posts up-messages to the gateway, which signals
// the workflow, and long-polls the workflow's outbox (docs/adr/0064 §3).
type AgentRunActivities struct {
	Launcher agentrun.Launcher
	// CallbackBaseURL is the gateway's callback listener as reachable from Job
	// pods. The run's callback URL is also its channel: the agent posts to
	// <callback>/up and polls <callback>/down.
	CallbackBaseURL string
	// ContentCeiling is the deployment's trace content ceiling (docs/adr/0050
	// §5): only "content" lets an eligible run record text. Read once from
	// AGENT_TRACE_CONTENT_CEILING at startup, never in workflow code.
	ContentCeiling string
	// OTLPEndpoint is the collector agent runs export to (docs/adr/0050 §3c):
	// this worker's own OTEL_EXPORTER_OTLP_ENDPOINT. Empty: runs export
	// nothing.
	OTLPEndpoint string
}

func (a *AgentRunActivities) LaunchAgentRun(ctx context.Context, in LaunchAgentRunInput) (LaunchedAgentRun, error) {
	if in.RunID == "" || in.WorkflowID == "" {
		return LaunchedAgentRun{}, fmt.Errorf("launch requires runId and workflowId")
	}

	var secretEnv []toolrun.SecretEnvVar
	for _, name := range in.CredentialEnvVars {
		if in.CredentialSecretName == "" {
			return LaunchedAgentRun{}, fmt.Errorf("launch %s: credential env vars named without a secret", in.RunID)
		}
		secretEnv = append(secretEnv, toolrun.SecretEnvVar{
			Name:      name,
			SecretRef: toolrun.SecretKeySelector{Name: in.CredentialSecretName, Key: name},
		})
	}

	capture := contentCapture(a.ContentCeiling, in.ContentEligible)
	err := a.Launcher.Launch(ctx, agentrun.LaunchSpec{
		Name:        in.RunID,
		AgentRef:    in.AgentRef,
		RevisionRef: in.RevisionRef,
		Goal:        in.Goal,
		WorkflowID:  in.WorkflowID,
		CallbackURL: fmt.Sprintf("%s/callback/%s/%s",
			strings.TrimRight(a.CallbackBaseURL, "/"), in.WorkflowID, in.RunID),
		TimeoutSeconds: in.TimeoutSeconds,
		SecretEnv:      secretEnv,
		ReadOnly:       in.ReadOnly,
		Params:         in.Params,
		Outcome:        in.Outcome,
		Launch:         in.Launch,
		ContentCapture: capture,
		OTLPEndpoint:   a.OTLPEndpoint,

		OwnedSecretNames: in.OwnedSecretNames,
	})
	if err != nil {
		return LaunchedAgentRun{}, err
	}
	if in.Launch.DecisionID != "" {
		annotateIdentity(ctx, in.Launch, in.WorkflowID)
		// Joined to its agent-authorization record by decisionId. A retry
		// after a successful create can repeat this line; both copies are
		// identical and name the same agentRun.
		audit.Emit(audit.Record{
			Kind:         audit.KindLaunch,
			Agent:        in.AgentRef,
			AgentRun:     in.RunID,
			Outcome:      "launched",
			Conversation: workflowIDFromContext(ctx),
			Launch:       in.Launch,
		})
	}
	// The run's agent_run span is recorded under this activity's span (the
	// Temporal interceptor's) once the run is over, so a pod agent's tool
	// calls land in the turn's trace (docs/adr/0050 §3b).
	return LaunchedAgentRun{Traceparent: agentrun.Traceparent(ctx), ContentCapture: capture}, nil
}

func (a *AgentRunActivities) GetAgentRunPhase(ctx context.Context, runID string) (toolrun.Status, error) {
	return a.Launcher.GetStatus(ctx, runID)
}

// SendAgentDown, AttachAgentRun and DetachAgentRun drove the NATS bridge.
// They stay registered for runs started before docs/adr/0064, whose histories
// still schedule them: such a run's agent speaks NATS and cannot be reached, so
// the down-message fails (non-retryably) and the other two do nothing. The run
// then ends through its ordinary silence timeout, which stops the AgentRun.
// Delete them one release after 0064.
func (a *AgentRunActivities) SendAgentDown(context.Context, AgentDownInput) error {
	return errNATSRemoved
}

// AttachAgentRun: see SendAgentDown.
func (a *AgentRunActivities) AttachAgentRun(context.Context, string) error { return nil }

// DetachAgentRun: see SendAgentDown.
func (a *AgentRunActivities) DetachAgentRun(context.Context, string) error { return nil }

// RecordAgentRunTrace turns a finished run's trace record into spans
// (docs/adr/0050 §3b). Best-effort, like all telemetry: it cannot fail.
func (a *AgentRunActivities) RecordAgentRunTrace(_ context.Context, t agentrun.RunTrace) error {
	agentrun.RecordRunTrace(t)
	return nil
}

// StopAgentRun deletes a run the workflow gave up on, pod included.
func (a *AgentRunActivities) StopAgentRun(ctx context.Context, runID string) error {
	return a.Launcher.Stop(ctx, runID)
}

// workflowIDFromContext reads the calling workflow's id, which is where a
// re-attach has to point. Empty outside an activity context (tests).
func workflowIDFromContext(ctx context.Context) string {
	if !activity.IsActivity(ctx) {
		return ""
	}
	return activity.GetInfo(ctx).WorkflowExecution.ID
}

// contentCapture applies the deployment ceiling to a run the workflow found
// eligible (docs/adr/0050 §5). The platform can only tighten: an unset or
// unknown ceiling is metadata.
func contentCapture(ceiling string, eligible bool) string {
	if eligible && ceiling == "content" {
		return "content"
	}
	return "metadata"
}
