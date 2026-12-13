package workflows

import (
	"encoding/json"
	"fmt"
	"time"

	"github.com/google/uuid"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"

	"github.com/aktisai/orchestrator/engines/temporal/internal/agentrun"
	"github.com/aktisai/orchestrator/engines/temporal/internal/approval"
	"github.com/aktisai/orchestrator/engines/temporal/internal/catalog"
	"github.com/aktisai/orchestrator/engines/temporal/internal/temporal/activities"
	"github.com/aktisai/orchestrator/engines/temporal/internal/toolrun"
)

// BridgedAgentWorkflow drives a pod agent: any Agent whose runtime type is
// claudeCode, opencode or byo (docs/adr/0065 §1, §4). It launches an AgentRun
// of the Agent's serving revision and speaks runtime contract v2 with it: the
// revision's config down after `ready`, the goal as the first prompt, and
// every tool_call checked against the revision and the caller, gated on
// approval, and run here. The wait lives here, not in a pod that a deploy can
// take out from under it.
//
// The carrier is HTTP on the engine gateway's callback listener (docs/adr/
// 0064 §3). The agent POSTs each up-message, which the gateway delivers here as
// a signal on agentrun.UpSignalPrefix+runID. Down-messages are appended to an
// outbox in this workflow's own state and served by the agentrun.DownQuery
// query, which the gateway polls on the agent's behalf. No process but this
// workflow holds anything about the run, so any gateway replica can carry any
// message and nothing has to re-attach after a rollout.
//
// Runs started before 0064 replay the NATS path (see the "agent-http-channel"
// version below) against stub activities, and end through the silence timeout.
//
// The other execution style is the builtin AgentWorkflow. Both speak the
// same parent-facing up/down signal protocol, so a conversation cannot tell
// them apart.
const BridgedAgentWorkflowName = "BridgedAgentWorkflow"

const (
	// bridgedRunTimeoutSeconds bounds the AgentRun Job. Coding agents are slow.
	bridgedRunTimeoutSeconds = 3600

	// bridgedReadyTimeout bounds the wait for the agent's `ready`.
	//
	// A pod that never becomes ready is an infrastructure problem, not a slow
	// agent: image pull failure, a crash loop, a missing credential. Bounding it
	// separately means those surface in a minute rather than an hour.
	//
	// It is the agent's window, not the pod's: while the pod is still starting
	// (scheduling, image pulls, init containers) the wait goes on, up to
	// bridgedStartupTimeout, and the agent still gets a full window once its
	// pod has started. On a fresh node the agent image alone took 5m23s to
	// pull, and the run was given up on 47s before its container started.
	bridgedReadyTimeout = 5 * time.Minute

	// bridgedStartupTimeout bounds the whole wait for `ready`, pod start
	// included.
	bridgedStartupTimeout = 20 * time.Minute

	// defaultBridgedIdleTimeout is BridgedIdleTimeout's value until overridden.
	// Matches agent-orchestrator's own AGENT_IDLE_TIMEOUT_SECONDS default
	// — the two must agree, since a bridged agent's Job speaks the same
	// protocol regardless of which is driving the episode.
	defaultBridgedIdleTimeout = 10 * time.Minute

	// bridgedReattachInterval and bridgedMaxReattachInterval apply only to a
	// run started before docs/adr/0064, replaying the NATS path.
	//
	// bridgedReattachInterval is how long an agent may be quiet before the
	// workflow re-attaches its bridge (AttachAgentRun). The subscription that
	// carries the agent's messages lives in one worker process; after a
	// rollout the replacement worker has none, and a working agent's
	// heartbeats (every 20s) go nowhere. Re-attaching on a quiet minute
	// reconnects it long before BridgedIdleTimeout, and never runs for an
	// agent that is heartbeating.
	bridgedReattachInterval = time.Minute
	// bridgedMaxReattachInterval caps the backoff between re-attaches in one
	// quiet window (1m, 2m, 4m, then every 5m). Each re-attach writes a timer
	// and an activity into history, so with a large AGENT_IDLE_TIMEOUT_SECONDS
	// a fixed one-minute interval would grow a silent agent's history by
	// about 1,440 re-attaches a day; backing off keeps it near 290.
	bridgedMaxReattachInterval = 5 * time.Minute
)

// BridgedIdleTimeout bounds silence from a READY bridged agent. Upstream
// bounds a remote-control turn by silence rather than a stopwatch for the
// same reason: a working agent heartbeats, so quiet is diagnostic where
// elapsed time is not.
//
// A package-level var, not a const: cmd/worker/main.go overrides it from
// AGENT_IDLE_TIMEOUT_SECONDS once at process startup, before the worker
// starts polling for tasks. That single assignment happens-before any
// workflow task this process ever executes, so it never varies within an
// open workflow's history and introduces no non-determinism risk — the
// same discipline every other configured (as opposed to hardcoded) engine
// setting in cmd/worker/main.go already follows.
var BridgedIdleTimeout = defaultBridgedIdleTimeout

// BridgedAgentWorkflow runs one episode against a pod agent.
func BridgedAgentWorkflow(ctx workflow.Context, in AgentWorkflowInput) error {
	logger := workflow.GetLogger(ctx)
	selfID := workflow.GetInfo(ctx).WorkflowExecution.ID

	// docs/adr/0064: the agent talks to this workflow over HTTP. A run started
	// before that replays the NATS path, whose activities are now stubs.
	httpChannel := workflow.GetVersion(ctx, "agent-http-channel", workflow.DefaultVersion, 1) == 1
	// docs/adr/0065 §3: runtime contract v2. The pod's env carries only
	// bootstrap values; on the agent's first `ready` this workflow sends one
	// `config` and then the goal as the first `prompt`. A run started before
	// replays as it ran: the goal was in the pod's env and nothing followed
	// `ready`.
	contractV2 := httpChannel &&
		workflow.GetVersion(ctx, "agent-runtime-contract-v2", workflow.DefaultVersion, 1) == 1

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
		StartToCloseTimeout: 30 * time.Second,
		RetryPolicy:         &temporal.RetryPolicy{MaximumAttempts: 3},
	})

	// The revision's tool manifest, narrowed to what this caller may have
	// called, resolved once: the run's config offers exactly these, and a
	// tool_call for anything else is refused (docs/adr/0065 §3.3).
	declared := resolveAgentTools(ctx, actx, in)

	var runID string
	if err := workflow.SideEffect(ctx, func(workflow.Context) any {
		// Also the protocol's agent_run_id.
		return newAgentRunName(in.Agent.ID)
	}).Get(&runID); err != nil {
		return fail("id_error", err.Error())
	}

	launchedAt := workflow.Now(ctx)
	launch := workflow.ExecuteActivity(actx, activities.LaunchAgentRunActivityName, activities.LaunchAgentRunInput{
		RunID:                runID,
		AgentRef:             in.Agent.ID,
		RevisionRef:          in.Agent.Revision,
		Goal:                 in.Goal,
		WorkflowID:           selfID,
		TimeoutSeconds:       bridgedRunTimeoutSeconds,
		CredentialSecretName: in.Credentials.SecretName,
		CredentialEnvVars:    in.Credentials.EnvVars,
		OwnedSecretNames:     in.Credentials.OwnedSecretNames,
		ReadOnly:             in.ReadOnly,
		Params:               in.Params,
		Outcome:              in.Outcome,
		Launch:               in.Launch,
		ContentEligible:      contentEligible(in.Agent, in.Launch.IdentityMode, declared),
	})
	var launched activities.LaunchedAgentRun
	if !httpChannel {
		// The NATS path recorded no result; decode nothing.
		launch = workflowFutureNoResult{launch}
	}
	if err := launch.Get(ctx, &launched); err != nil {
		return fail("launch_error", err.Error())
	}

	// The run's trace (docs/adr/0050 §3b), recorded as spans once it is over
	// however this episode ends. Metadata only; see agentrun.RunTrace.
	trace := agentrun.RunTrace{RunID: runID, AgentRef: in.Agent.ID, Parent: launched.Traceparent, Start: launchedAt}
	defer func() {
		dctx, _ := workflow.NewDisconnectedContext(ctx)
		dctx = workflow.WithActivityOptions(dctx, workflow.ActivityOptions{
			StartToCloseTimeout: 15 * time.Second,
		})
		if !httpChannel {
			_ = workflow.ExecuteActivity(dctx, activities.DetachAgentRunActivityName, runID).Get(dctx, nil)
			return
		}
		if trace.Parent == "" {
			return
		}
		trace.End = workflow.Now(ctx)
		dctx = workflow.WithActivityOptions(dctx, workflow.ActivityOptions{
			StartToCloseTimeout: 15 * time.Second,
			RetryPolicy:         &temporal.RetryPolicy{MaximumAttempts: 1},
		})
		_ = workflow.ExecuteActivity(dctx, activities.RecordAgentRunTraceName, trace).Get(dctx, nil)
	}()

	upCh := workflow.GetSignalChannel(ctx, agentrun.UpSignalPrefix+runID)
	prompts := workflow.GetSignalChannel(ctx, AgentPromptSignal)

	// The outbox: every down-message this run has been sent, in seq order,
	// served to the gateway's long poll by agentrun.DownQuery. The agent asks
	// for what follows the highest seq it has, so a lost response is simply
	// asked for again. Never trimmed: a run sends a handful of prompts and tool
	// results, and the workflow ends with the run.
	var outbox []agentrun.DownMessage
	if httpChannel {
		if err := workflow.SetQueryHandler(ctx, agentrun.DownQuery, func(after int) ([]agentrun.DownMessage, error) {
			return outboxAfter(outbox, after), nil
		}); err != nil {
			return fail("setup_error", err.Error())
		}
	}

	send := func(d activities.AgentDownInput) error {
		if !httpChannel {
			d.RunID = runID
			return workflow.ExecuteActivity(actx, activities.SendAgentDownActivityName, d).Get(ctx, nil)
		}
		msg, err := downMessage(runID, len(outbox)+1, workflow.Now(ctx), d)
		if err != nil {
			return err
		}
		outbox = append(outbox, msg)
		if d.Type == agentrun.DownToolResult {
			trace.ToolAnswered(d.CallID, d.OK, workflow.Now(ctx))
		}
		return nil
	}

	ready := false
	// Whether the config and goal went down (contract v2): once, on the
	// first ready, even if the agent says ready again.
	configured := false
	// Whether the previous ready check found the pod still starting. Set, it
	// buys one more window even if the pod has started since, so an agent
	// whose pod started just before a check is not judged on seconds.
	wasStarting := false
	// Concluding messages can arrive more than once on the wire (ADR 0033's
	// re-offers reuse their seq), so the terminal decision is idempotent.
	handledSeq := map[int]bool{}
	// Over HTTP any up-message can arrive twice: an agent that lost the
	// gateway's answer retries it. A repeated tool_call would run the tool
	// twice, so every seq is acted on once (docs/adr/0064 §3).
	seenSeq := map[int]bool{}
	// The NATS path only: re-attach the bridge while the agent is quiet.
	// Versioned: a run started before that change waits the whole timeout on
	// one timer, as it did then.
	reattach := false
	if !httpChannel {
		reattach = workflow.GetVersion(ctx, "bridged-reattach-when-quiet", workflow.DefaultVersion, 1) == 1
	}
	quietSince := workflow.Now(ctx)
	// Re-attaches made since quietSince; sets the backoff before the next one.
	reattaches := 0

	for {
		timeout := BridgedIdleTimeout
		if !ready {
			timeout = bridgedReadyTimeout
		}
		wait := timeout
		if reattach {
			wait = timeout - workflow.Now(ctx).Sub(quietSince)
			if interval := reattachInterval(reattaches); wait > interval {
				wait = interval
			}
			if wait < time.Millisecond {
				wait = time.Millisecond
			}
		}

		var msg agentrun.UpMessage
		var received, timedOut bool
		timerCtx, cancelTimer := workflow.WithCancel(ctx)
		timer := workflow.NewTimer(timerCtx, wait)

		selector := workflow.NewSelector(ctx)
		selector.AddReceive(upCh, func(c workflow.ReceiveChannel, _ bool) {
			c.Receive(ctx, &msg)
			received = true
		})
		selector.AddFuture(timer, func(workflow.Future) { timedOut = true })
		// A follow-up user turn arriving mid-episode goes straight down as the
		// next prompt — the agent is still running and holding its session.
		selector.AddReceive(prompts, func(c workflow.ReceiveChannel, _ bool) {
			var answer AgentPrompt
			c.Receive(ctx, &answer)
			if err := send(activities.AgentDownInput{Type: agentrun.DownPrompt, Message: answer.Message}); err != nil {
				logger.Warn("could not deliver prompt to agent", "runId", runID, "error", err)
			}
		})
		selector.Select(ctx)
		cancelTimer()

		if !timedOut {
			quietSince = workflow.Now(ctx)
			reattaches = 0
		}
		if timedOut && reattach && workflow.Now(ctx).Sub(quietSince) < timeout {
			// Quiet, but not for the whole window yet: make sure this worker is
			// listening (it may have replaced the one that launched the run).
			if err := workflow.ExecuteActivity(actx, activities.AttachAgentRunActivityName, runID).Get(ctx, nil); err != nil {
				logger.Warn("could not re-attach to the agent run", "runId", runID, "error", err)
			}
			reattaches++
			continue
		}

		if timedOut {
			// The CR's mirrored Job phase is the crash backstop, exactly as for
			// a tool: silence plus a terminal phase means the pod is gone, not
			// that the agent is thinking.
			var status toolrun.Status
			_ = workflow.ExecuteActivity(actx, activities.GetAgentRunPhaseActivityName, runID).Get(ctx, &status)
			if !ready && (status.Starting || wasStarting) && workflow.Now(ctx).Sub(launchedAt) < bridgedStartupTimeout {
				wasStarting = status.Starting
				quietSince = workflow.Now(ctx)
				reattaches = 0
				continue
			}
			_ = send(activities.AgentDownInput{Type: agentrun.DownCancel, Reason: "timed out"})
			// The cancel only reaches an agent already listening. One whose pod
			// starts after this would do its whole task with nobody attached,
			// so a run still going is deleted too.
			if workflow.GetVersion(ctx, "bridged-stop-on-give-up", workflow.DefaultVersion, 1) == 1 &&
				status.Phase != "Succeeded" && status.Phase != "Failed" {
				if err := workflow.ExecuteActivity(actx, activities.StopAgentRunActivityName, runID).Get(ctx, nil); err != nil {
					logger.Warn("could not stop the agent run", "runId", runID, "error", err)
				}
			}
			if !ready {
				return fail("not_ready", fmt.Sprintf("agent %s never became ready within %s (AgentRun: %v)",
					in.Agent.ID, workflow.Now(ctx).Sub(launchedAt).Round(time.Second), statusText(status)))
			}
			// Milliseconds, matching the retired TS engine's wording
			// exactly ("went silent for <N>ms") — the comment a human reads is
			// the only place this is observable (the gateway renders whatever
			// the workflow returns), so the wording is load-bearing, not
			// cosmetic.
			return fail("timeout", fmt.Sprintf("agent %s went silent for %dms (AgentRun: %v)",
				in.Agent.ID, BridgedIdleTimeout.Milliseconds(), statusText(status)))
		}
		if !received {
			continue
		}
		if httpChannel {
			if seenSeq[msg.Seq] {
				continue
			}
			seenSeq[msg.Seq] = true
			trace.Observe(msg, workflow.Now(ctx))
		}

		switch msg.Type {
		case agentrun.UpReady:
			if contractV2 && !configured {
				configured = true
				// Stops the AgentRun when the run cannot start: its pod would
				// otherwise sit waiting until the Job deadline.
				stopRun := func() {
					if err := workflow.ExecuteActivity(actx, activities.StopAgentRunActivityName, runID).Get(ctx, nil); err != nil {
						logger.Warn("could not stop the agent run", "runId", runID, "error", err)
					}
				}
				if msg.ContractVersion < agentrun.ContractVersion {
					// A runtime that reads the AKTIS_* bootstrap env but
					// declares no (or an older) contract version. A runtime
					// older still never gets here: it needs the legacy
					// callback/goal env the controller no longer sets, so its
					// pod exits at start-up and the run fails not_ready.
					_ = send(activities.AgentDownInput{Type: agentrun.DownCancel, Reason: "unsupported contract version"})
					stopRun()
					return fail("contract_version", fmt.Sprintf(
						"agent %s implements runtime contract version %d; this engine needs %d or later (docs/adr/0065): rebuild its image on a current @aktis/agent-runtime",
						in.Agent.ID, msg.ContractVersion, agentrun.ContractVersion))
				}
				cfg := runConfig(in, declared, launched.ContentCapture == "content")
				for _, d := range []activities.AgentDownInput{
					{Type: agentrun.DownConfig, Config: &cfg},
					{Type: agentrun.DownPrompt, Message: in.Goal},
				} {
					if err := send(d); err != nil {
						// The agent would wait for a config or goal that never comes.
						stopRun()
						return fail("config_error", err.Error())
					}
				}
			}
			ready = true

		case agentrun.UpProgress, agentrun.UpWarning:
			line := msg.Message
			if msg.Stage != "" {
				line = msg.Stage + ": " + line
			}
			up(AgentUp{Progress: true, Message: line})

		case agentrun.UpToolCall:
			// A tool from the revision's manifest (docs/adr/0065 §3.3). This
			// workflow checks it, asks for approval when the revision says so,
			// runs it and answers on the correlated callId.
			handleBridgedToolCall(ctx, actx, in, declared, runID, msg, send, up, prompts)

		case agentrun.UpReply:
			if handledSeq[msg.Seq] {
				continue // a re-offer we already acted on
			}
			handledSeq[msg.Seq] = true
			if msg.Final {
				// Validated here, the first workflow to hold it, so a malformed
				// or oversized outcome never reaches the parent's history, the
				// turn result or a run-completion event. Dropping it costs only
				// the outcome: the reply itself is still the answer.
				outcome, err := agentrun.ValidOutcome(msg.Outcome)
				if err != nil {
					logger.Warn("dropping the agent's reply outcome", "runId", runID, "error", err)
					outcome = nil
				}
				up(AgentUp{Final: true, Message: msg.Message, Result: msg.ResultText(), Outcome: outcome})
				return nil
			}
			// A non-final reply is a question. HITL has no dedicated message
			// pair: the question IS a reply, and the answer arrives as the next
			// prompt — deliberately, because a human may answer across chat
			// turns and no reply timeout can apply. Reported up so the parent
			// ends the turn with it; the next prompt signal continues.
			up(AgentUp{Message: msg.Message})

		case agentrun.UpFailed:
			if handledSeq[msg.Seq] {
				continue
			}
			handledSeq[msg.Seq] = true
			return fail(msg.Code, msg.Message)

		default:
			// The contract admits no other type; DecodeUp would have refused
			// one. A run started before docs/adr/0065 may replay a retired
			// live-tunnel message from its history, which was ignored then too.
			logger.Debug("ignoring up-message", "type", msg.Type)
		}
	}
}

// downMessage builds the outbox entry for one down-message.
func downMessage(runID string, seq int, now time.Time, d activities.AgentDownInput) (agentrun.DownMessage, error) {
	msg := agentrun.DownMessage{
		AgentRunID: runID,
		Seq:        seq,
		TS:         now.UTC().Format(time.RFC3339Nano),
		Type:       d.Type,
	}
	switch d.Type {
	case agentrun.DownPrompt:
		msg.Message = d.Message
	case agentrun.DownCancel:
		msg.Reason = d.Reason
	case agentrun.DownToolResult:
		ok := d.OK
		msg.CallID, msg.OK, msg.Error = d.CallID, &ok, d.Error
		if ok {
			// The wire carries the result as a JSON value; a tool's result is
			// text, so it travels as a JSON string.
			encoded, err := json.Marshal(d.Result)
			if err != nil {
				return agentrun.DownMessage{}, err
			}
			msg.Result = encoded
		}
	case agentrun.DownConfig:
		msg.Config = d.Config
		// Checked against the contract here, where a violation can fail the
		// run, rather than first at the gateway, which could only refuse the
		// agent's every poll. EncodeDown is pure, so this is replay-safe.
		if _, err := agentrun.EncodeDown(msg); err != nil {
			return agentrun.DownMessage{}, err
		}
	default:
		return agentrun.DownMessage{}, fmt.Errorf("unsupported down-message type %q", d.Type)
	}
	return msg, nil
}

// runConfig compiles the run's `config` (docs/adr/0065 §3) from the Agent's
// serving revision, as its descriptor carries it, the tools this run may call
// (the revision's manifest narrowed to the caller), and the run's own
// settings. Pure, so it is deterministic on replay.
//
// captureContent is the launch's decision after the deployment ceiling
// (LaunchedAgentRun.ContentCapture), formerly AGENT_TRACE_CONTENT.
func runConfig(in AgentWorkflowInput, declared []catalog.ToolDescriptor, captureContent bool) agentrun.RunConfig {
	cfg := agentrun.RunConfig{
		Version:      agentrun.ContractVersion,
		SystemPrompt: in.Agent.SystemPrompt,
		OutputSchema: in.Agent.OutputSchema,
		// Passed through untouched: the runtime documents what it reads
		// (docs/adr/0065 §4).
		RuntimeOptions: in.Agent.RuntimeOptions,
		ReadOnly:       in.ReadOnly,
		Params:         in.Params,
		Outcome:        in.Outcome,
		// Empty for a launch no Authorize decision covered (a nested
		// sub-agent): the agent infers its own mode, as before docs/adr/0049.
		IdentityMode:   in.Launch.IdentityMode,
		CaptureContent: captureContent,
	}
	if m := in.Agent.Model; m != nil {
		// No credential: the pod gets a placeholder from the egress proxy
		// (docs/adr/0065 §5), never the key.
		cfg.Model = &agentrun.ModelConfig{Provider: m.Provider, Model: m.Model, Endpoint: m.Endpoint}
	}
	if in.Agent.MaxIterations > 0 {
		cfg.MaxIterations = uint32(in.Agent.MaxIterations)
	}
	for _, t := range declared {
		cfg.Tools = append(cfg.Tools, agentrun.ToolConfig{
			// The name the runtime sends back as tool_call.tool: the Tool's
			// name, or "<server>__<tool>" for an MCP tool.
			Name:            t.ID,
			Description:     t.Description,
			Input:           t.Input,
			InputSchema:     t.InputSchema,
			RequireApproval: toolNeedsApproval(t),
		})
	}
	for _, sk := range in.Agent.Skills {
		// Where core-controller mounts the revision's skills (its
		// SkillsMountDir/<name>; the revision records the path).
		cfg.Skills = append(cfg.Skills, agentrun.SkillConfig{Name: sk.Name, Path: sk.Path})
	}
	return cfg
}

// outboxAfter is every outbox message whose seq is above after. Seqs start at
// 1 and the outbox is in seq order, so this is a suffix.
func outboxAfter(outbox []agentrun.DownMessage, after int) []agentrun.DownMessage {
	if after < 0 {
		after = 0
	}
	if after >= len(outbox) {
		return []agentrun.DownMessage{}
	}
	return append([]agentrun.DownMessage{}, outbox[after:]...)
}

// workflowFutureNoResult reads a future whose history recorded no result: a
// pre-0064 LaunchAgentRun returned only an error.
type workflowFutureNoResult struct{ workflow.Future }

func (f workflowFutureNoResult) Get(ctx workflow.Context, _ any) error {
	return f.Future.Get(ctx, nil)
}

// reattachInterval is the quiet time before the next re-attach, after n
// re-attaches in the current quiet window: bridgedReattachInterval doubled
// each time, capped at bridgedMaxReattachInterval.
func reattachInterval(n int) time.Duration {
	d := bridgedReattachInterval
	for i := 0; i < n && d < bridgedMaxReattachInterval; i++ {
		d *= 2
	}
	if d > bridgedMaxReattachInterval {
		d = bridgedMaxReattachInterval
	}
	return d
}

// k8sNameMaxBytes is the RFC 1123 label-value limit. This run name becomes a
// k8s AgentRun/Job name AND, via core-controller's reconciler (which uses it
// directly as the Job name), the API server's auto-added `job-name` label —
// so it must fit the LABEL limit (63 bytes), the stricter of the two, even
// though a bare resource name alone could run to 253.
const k8sNameMaxBytes = 63

// newAgentRunName builds this run's k8s-facing name (also the protocol's
// agent_run_id), truncating the agent ID —
// never the uuid — when the natural "agentrun-<agentId>-<uuid>" form would
// exceed k8sNameMaxBytes.
//
// This is not a hypothetical: "agentrun-" (9) + "claude-code-swe-agent" (21)
// + "-" (1) + a uuid.NewString() (36) is 67 bytes, already over the limit
// with today's actual agent ID -- core-controller's reconciler then rejects
// the Job it tries to create with "must be no more than 63 bytes" and the run
// never progresses past a bare AgentRun CR, retrying forever. e2e coverage
// missed this because its stand-in agent ("stub-agent", 10 chars) happens to
// fit; nothing this short-sightedly assumes a length bound in production.
func newAgentRunName(agentID string) string {
	suffix := uuid.NewString()
	name := "agentrun-" + agentID + "-" + suffix
	if len(name) <= k8sNameMaxBytes {
		return name
	}
	// Shorten the agent ID portion only -- the uuid is what makes this
	// unique, and truncating IT would reintroduce the collision risk the
	// full form exists to avoid.
	budget := k8sNameMaxBytes - len("agentrun-") - len("-") - len(suffix)
	if budget < 0 {
		budget = 0
	}
	if budget > len(agentID) {
		budget = len(agentID)
	}
	return "agentrun-" + agentID[:budget] + "-" + suffix
}

// handleBridgedToolCall runs a tool on a pod agent's behalf and answers the
// correlated callId (docs/adr/0065 §3.3, §3.4). In order:
//
//  1. The tool must be in declared: the revision's manifest narrowed to the
//     caller's access. Anything else is refused. The runtime's own manifest
//     is not the authorization boundary; this is.
//  2. A tool the revision marks for approval pauses for a human, as a
//     question up to the parent, and runs only once approved. A denial, or no
//     answer within the agent's approval timeout, answers ok=false and the
//     tool never runs. The runtime is never trusted to have asked.
//  3. The tool runs by its kind (callAgentTool), behind the same identity
//     gate as any other caller's.
func handleBridgedToolCall(
	ctx workflow.Context,
	actx workflow.Context,
	in AgentWorkflowInput,
	declared []catalog.ToolDescriptor,
	runID string,
	msg agentrun.UpMessage,
	send func(activities.AgentDownInput) error,
	up func(AgentUp),
	prompts workflow.ReceiveChannel,
) {
	answer := func(ok bool, result, errText string) {
		if err := send(activities.AgentDownInput{
			Type: agentrun.DownToolResult, CallID: msg.CallID,
			OK: ok, Result: result, Error: errText,
		}); err != nil {
			workflow.GetLogger(ctx).Warn("could not deliver tool_result",
				"runId", runID, "callId", msg.CallID, "error", err)
		}
	}

	tool := findToolByID(msg.Tool, declared)
	if tool == nil {
		answer(false, "", fmt.Sprintf("tool %q is not available to this agent", msg.Tool))
		return
	}

	if toolNeedsApproval(*tool) {
		// A turn that arrived before this question goes down to the agent as
		// the next prompt, as it would have from the main loop.
		deliver := func(p AgentPrompt) {
			if err := send(activities.AgentDownInput{Type: agentrun.DownPrompt, Message: p.Message}); err != nil {
				workflow.GetLogger(ctx).Warn("could not deliver prompt to agent", "runId", runID, "error", err)
			}
		}
		if d := requestAgentApproval(ctx, up, prompts, deliver, msg.Tool, agentApprovalTimeout(in.Agent)); d != approval.DecisionApproved {
			answer(false, "", approvalRefusal(d))
			return
		}
	}

	up(AgentUp{Progress: true, Message: "Running " + msg.Tool + "…"})
	outcome, err := callAgentTool(ctx, actx, in, *tool, msg.Input, nil)
	switch {
	case err != nil:
		answer(false, "", err.Error())
	case outcome.Succeeded:
		answer(true, outcome.Result, "")
	default:
		answer(false, "", outcomeError(outcome))
	}
}

// statusText renders a run's status for a failure message in the same form
// the untyped map printed before (map[jobName:... phase:...]), which humans
// read on GitHub and the e2e specs match on.
func statusText(s toolrun.Status) map[string]any {
	out := map[string]any{}
	if s.Phase != "" {
		out["phase"] = s.Phase
	}
	if s.Message != "" {
		out["message"] = s.Message
	}
	if s.JobName != "" {
		out["jobName"] = s.JobName
	}
	return out
}
