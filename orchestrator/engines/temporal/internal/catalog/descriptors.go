// Package catalog decodes Aktis's catalog custom resources
// (core.aktis.ai/v1alpha2: Tool, Skill, MCPServer, and each Agent's serving
// AgentRevision) into the descriptors this system indexes and retrieves.
// Launch details (image, env, resources) stay with core-controller — a ToolRun
// only needs the tool's name, an AgentRun its revision — so descriptors carry
// catalog metadata plus what a workflow needs to check and dispatch a call.
package catalog

import (
	"encoding/json"

	"k8s.io/apimachinery/pkg/runtime/schema"

	"github.com/aktisai/orchestrator/engines/temporal/internal/access"
)

const (
	Group   = "core.aktis.ai"
	Version = "v1alpha2"
)

var (
	ToolGVR          = schema.GroupVersionResource{Group: Group, Version: Version, Resource: "tools"}
	SkillGVR         = schema.GroupVersionResource{Group: Group, Version: Version, Resource: "skills"}
	AgentGVR         = schema.GroupVersionResource{Group: Group, Version: Version, Resource: "agents"}
	AgentRevisionGVR = schema.GroupVersionResource{Group: Group, Version: Version, Resource: "agentrevisions"}
	MCPServerGVR     = schema.GroupVersionResource{Group: Group, Version: Version, Resource: "mcpservers"}
)

// AgentRuntime types (AgentRuntime.spec.type, docs/adr/0065 §1). The type,
// copied into each AgentRevision, picks the workflow an agent runs on.
const (
	// RuntimeBuiltin is the engine-hosted loop (AgentWorkflow): no pod.
	RuntimeBuiltin = "builtin"
	// RuntimeClaudeCode, RuntimeOpencode and RuntimeBYO are pod runtimes
	// driven over runtime contract v2 (BridgedAgentWorkflow).
	RuntimeClaudeCode = "claudeCode"
	RuntimeOpencode   = "opencode"
	RuntimeBYO        = "byo"
)

type ToolDescriptor struct {
	ID           string   `json:"id"` // CR name; doubles as ToolRun spec.toolRef
	Description  string   `json:"description"`
	Input        string   `json:"input,omitempty"`
	Output       string   `json:"output,omitempty"`
	AllowedRoles []string `json:"allowedRoles"`
	Tier         string   `json:"tier,omitempty"`

	// AllowedPrincipals privately scopes this resource to specific callers
	// on top of AllowedRoles (ADR 0060). Empty means public.
	AllowedPrincipals []string `json:"allowedPrincipals,omitempty"`

	// Approval is the tool-approval policy (ADR 0003): "never" (or empty) runs
	// silently, "always" pauses the turn for human approval, "auto" consults an
	// optional evaluator (deferred — behaves as "always" until configured).
	// Resolved against the governing agent's ApprovalDefault most-specific-wins;
	// see workflows.resolveApproval.
	Approval string `json:"approval,omitempty"`

	// InputSchema is the tool's JSON Schema (Tool.spec.inputSchema, or an MCP
	// tool's discovered schema), when it has one.
	InputSchema json.RawMessage `json:"inputSchema,omitempty"`

	// AgentRef marks an agent offered as a tool: a Skill's subAgents, adapted
	// by the workflow (adaptAgentAsTool). No Tool CR sets it: v1alpha2 removed
	// the agent-backed Tool (docs/adr/0065).
	AgentRef string `json:"agentRef,omitempty"`

	// Hidden keeps a tool REFERENCEABLE by id (a Skill's bindings, an
	// MCPServer tool marked hidden) but out of semantic retrieval (ADR 0008).
	// Tools leave it false; a knowledge base's scoped tools and hidden MCP
	// tools set it.
	Hidden bool `json:"hidden,omitempty"`

	// IdentityProviders names the external identities the caller must have
	// linked before this Tool may be launched (upstream ADR 0032 §2). Only
	// meaningful for a container Tool — an agent-backed Tool carries it on
	// the wrapped Agent CR instead. The resolved token rides the launch as
	// ToolRunSpec.secretEnv rather than being baked into the Tool template.
	IdentityProviders []string `json:"identityProviders,omitempty"`

	// DefaultIdentity is whose credential a call presents on the resource
	// providers above: "" or "delegated" for the caller's linked one,
	// "agent" for each provider's IdentityProvider.spec.agentCredential
	// (docs/adr/0049 step 5). Container Tools and MCP tools only.
	DefaultIdentity string `json:"defaultIdentity,omitempty"`

	// LocalExec, when set, means this descriptor came from a Tool of kind
	// local (ADR 0014; formerly the LocalTool kind): it is never launched as a
	// k8s Job, but dispatched in-pod to the matching per-language executor
	// sidecar.
	LocalExec *LocalExecSpec `json:"localExec,omitempty"`

	// KnowledgeBaseExec, when set, means this descriptor was DERIVED from a
	// KnowledgeBase (ADR 0039) rather than authored as a CR. Like LocalExec it
	// selects a dispatch path — here, retrieval in-process rather than any kind
	// of launch — and carries what that path needs.
	KnowledgeBaseExec *KnowledgeBaseExecSpec `json:"knowledgeBaseExec,omitempty"`

	// MCPExec, when set, means this descriptor is one tool an MCPServer
	// exposes (ADR 0045, 0065): the tool is proxied to a Model Context Protocol server through
	// the mcp-broker rather than launched. Like LocalExec/AgentRef it is the
	// marker that selects a dispatch path — here, one tools/call relayed through
	// the broker under the caller's own delegated token. The engine never speaks
	// MCP.
	MCPExec *MCPExecSpec `json:"mcpExec,omitempty"`
}

// MCPExecSpec is what a call to one MCP server tool needs (ADR 0045, 0065):
// which MCPServer to reach and which remote tool to call. The broker holds the MCP
// session; this carries only what the proxy call needs. The caller's delegated
// token is resolved from ToolDescriptor.IdentityProviders at dispatch and never
// rides this descriptor.
type MCPExecSpec struct {
	ServerRef      string `json:"serverRef"`
	RemoteToolName string `json:"remoteToolName"`
	InputSchema    string `json:"inputSchema,omitempty"`
}

// KnowledgeBaseExecMember is one member connection, as the search path needs it.
type KnowledgeBaseExecMember struct {
	ID    string `json:"id"`
	Label string `json:"label"`
	// Collection this member's chunks live in; empty until its Connection has
	// been reconciled, which makes it unsearchable rather than an error.
	Collection string `json:"collection"`
	// AllowedRoles decides whether this caller may consult the member at all —
	// the source-level filter that runs before any query and produces the
	// withheld count (ADR 0039 §4).
	AllowedRoles []string `json:"allowedRoles"`
	// AllowedPrincipals is the member Corpus's private scope (ADR 0060),
	// checked alongside AllowedRoles. Empty means public.
	AllowedPrincipals []string `json:"allowedPrincipals,omitempty"`
	// Granularity is the unit this member's provider authorizes at, so probes
	// can be deduplicated per connection where that is the real access unit
	// (ADR 0040).
	Granularity string `json:"granularity,omitempty"`
	// IdentityProviders whose delegated credential a probe needs. Empty means
	// this member cannot serve a caller whose access differs from the ingestion
	// credential's.
	IdentityProviders []string `json:"identityProviders,omitempty"`
}

// KnowledgeBaseExecSpec is everything the search/fetch path needs, carried on
// the generated tool rather than looked up again at call time.
//
// The tool descriptor is already the contract between indexing and execution,
// and it is already resolved by the selected skill's tools — so putting the
// membership here means the executing side needs no second source of truth that
// could disagree with the one the planner was offered.
type KnowledgeBaseExecSpec struct {
	KnowledgeBaseID string `json:"knowledgeBaseId"`
	DisplayName     string `json:"displayName,omitempty"`
	// Operation is "search" or "fetch".
	Operation string                    `json:"operation"`
	Members   []KnowledgeBaseExecMember `json:"members"`
	// DisclosePartialVisibility carries the knowledge base's own setting
	// through to the renderer.
	DisclosePartialVisibility bool `json:"disclosePartialVisibility"`
}

// SecretEnvRef names a tool process environment variable whose value comes
// from a Secret key, resolved by the engine (which holds the k8s identity)
// before the request ever reaches a sidecar (which deliberately has none).
type SecretEnvRef struct {
	Name       string `json:"name"`
	SecretName string `json:"secretName"`
	SecretKey  string `json:"secretKey"`
}

// LocalExecSpec mirrors a local Tool's spec.local (core-controller api/v1alpha2
// LocalToolPackage, ADR 0014) plus its timeoutSeconds: packaged code fetched by and run
// inside a per-language executor sidecar, over a pod-local unix socket,
// instead of a k8s Job.
type LocalExecSpec struct {
	Runtime        string            `json:"runtime"`
	Package        string            `json:"package,omitempty"`
	Version        string            `json:"version,omitempty"`
	Entry          string            `json:"entry,omitempty"`
	SourceURL      string            `json:"sourceUrl,omitempty"`
	Checksum       string            `json:"checksum,omitempty"`
	Env            map[string]string `json:"env,omitempty"`
	SecretEnv      []SecretEnvRef    `json:"secretEnv,omitempty"`
	Network        bool              `json:"network,omitempty"`
	TimeoutSeconds int32             `json:"timeoutSeconds,omitempty"`
}

// ModelRef is an agent's model as its revision resolved it (ModelConfig,
// docs/adr/0065 §1): the only place a model is named. Credential fields are
// references, never values; the builtin loop reads the Secret per call.
type ModelRef struct {
	// Provider is anthropic, openai or openai-compatible.
	Provider string `json:"provider"`
	Model    string `json:"model"`
	// Endpoint is the API base URL, when not the provider's default.
	Endpoint string `json:"endpoint,omitempty"`
	// Namespace is the ModelConfig's, where its credential Secret lives.
	Namespace string `json:"namespace,omitempty"`
	// SecretName/SecretKey: the credential's Secret key (secretKeyRef).
	SecretName string `json:"secretName,omitempty"`
	SecretKey  string `json:"secretKey,omitempty"`
	// IdentityProvider: a per-caller credential instead of a Secret.
	IdentityProvider string `json:"identityProvider,omitempty"`
}

// UnmarshalJSON also accepts a bare model id, which is how a pre-v1alpha2
// descriptor (Agent spec.model) recorded it: a conversation replaying such a
// turn, or a legacy record still in the catalog, must keep decoding. The
// legacy form names no provider, so the builtin runtime refuses it as
// misconfigured rather than guessing one.
func (m *ModelRef) UnmarshalJSON(data []byte) error {
	var id string
	if err := json.Unmarshal(data, &id); err == nil {
		*m = ModelRef{Model: id}
		return nil
	}
	type plain ModelRef
	return json.Unmarshal(data, (*plain)(m))
}

// Tool binding kinds (ToolBinding.toolRef.kind, AgentRevision tools[].kind).
const (
	ToolKindTool      = "Tool"
	ToolKindMCPServer = "MCPServer"
)

// ToolExecutionAgent is AgentTool.Execution for an agent-backed Tool.
const ToolExecutionAgent = "agent"

// AgentTool is one entry of a revision's tool manifest (AgentRevision
// spec.tools): a tool the agent may call, with its effective approval and
// access already worked out by core-controller.
type AgentTool struct {
	// Name is what the agent calls it: the Tool's name, or
	// "<server>__<tool>" for an MCP tool.
	Name string `json:"name"`
	// Kind is Tool or MCPServer.
	Kind string `json:"kind"`
	// Target and TargetNamespace name the Tool or MCPServer.
	Target          string `json:"target"`
	TargetNamespace string `json:"targetNamespace,omitempty"`
	// Execution is a Tool's kind: job, local or agent. Empty for MCP.
	Execution string `json:"execution,omitempty"`
	// RemoteName is the MCP tool's name on its server.
	RemoteName  string          `json:"remoteName,omitempty"`
	Description string          `json:"description,omitempty"`
	Input       string          `json:"input,omitempty"`
	InputSchema json.RawMessage `json:"inputSchema,omitempty"`
	// Approval is the effective policy (never, auto, always).
	Approval          string   `json:"approval,omitempty"`
	AllowedRoles      []string `json:"allowedRoles"`
	AllowedPrincipals []string `json:"allowedPrincipals,omitempty"`
	Tier              string   `json:"tier,omitempty"`
	IdentityProviders []string `json:"identityProviders,omitempty"`
	DefaultIdentity   string   `json:"defaultIdentity,omitempty"`
	// GrantedBy is "template" or "skill:<namespace>/<name>".
	GrantedBy string `json:"grantedBy,omitempty"`
}

// Audience is who may call this tool through the agent.
func (t AgentTool) Audience() access.Audience {
	return access.Of(t.AllowedRoles, t.AllowedPrincipals)
}

// Descriptor is the tool as the dispatch paths take it. A job Tool runs as a
// ToolRun of its target; an MCP tool through the mcp-broker. A local Tool's
// package is not in the revision: the caller fills LocalExec from the Tool
// (activities.ResolveAgentTools).
func (t AgentTool) Descriptor() ToolDescriptor {
	d := ToolDescriptor{
		ID:                t.Name,
		Description:       t.Description,
		Input:             t.Input,
		InputSchema:       t.InputSchema,
		AllowedRoles:      t.AllowedRoles,
		AllowedPrincipals: t.AllowedPrincipals,
		Tier:              t.Tier,
		Approval:          t.Approval,
		IdentityProviders: t.IdentityProviders,
		DefaultIdentity:   t.DefaultIdentity,
	}
	if t.Kind == ToolKindMCPServer {
		d.MCPExec = &MCPExecSpec{ServerRef: t.Target, RemoteToolName: t.RemoteName, InputSchema: string(t.InputSchema)}
	}
	return d
}

// AgentSkill is one skill of a revision (AgentRevision spec.skills).
type AgentSkill struct {
	Name        string `json:"name"`
	Description string `json:"description,omitempty"`
	// Markdown is the text of a markdown or markdownFrom skill; the builtin
	// loop folds it into the system prompt.
	Markdown string `json:"markdown,omitempty"`
	// Path is the skill's directory in an agent pod (under SkillsDir), where
	// core-controller mounts the revision's skills.
	Path string `json:"path"`
}

// AgentSubAgent is an Agent this one may delegate to (AgentRevision
// spec.subAgents). It runs from its own serving revision at call time.
type AgentSubAgent struct {
	Name        string `json:"name"`
	Description string `json:"description,omitempty"`
}

// SkillsDir is where core-controller mounts a revision's skills in its run
// pod, one directory per skill (core-controller api/v1alpha2 SkillsMountDir,
// docs/adr/0065 §3.5).
const SkillsDir = "/etc/aktis/skills"

// AgentDescriptor is an Agent as its serving AgentRevision compiled it
// (docs/adr/0065 §2). An Agent with no Ready serving revision has no
// descriptor: it is neither offered nor launchable.
type AgentDescriptor struct {
	ID           string   `json:"id"`
	Description  string   `json:"description"`
	Input        string   `json:"input,omitempty"`
	Output       string   `json:"output,omitempty"`
	AllowedRoles []string `json:"allowedRoles"`
	Tier         string   `json:"tier,omitempty"`

	// AllowedPrincipals privately scopes this resource to specific callers
	// on top of AllowedRoles (ADR 0060). Empty means public.
	AllowedPrincipals []string `json:"allowedPrincipals,omitempty"`

	// Revision is the AgentRevision this descriptor was read from: the one a
	// new run of this agent starts on (AgentRun.spec.revisionRef).
	Revision string `json:"revision,omitempty"`

	// Runtime is the revision's runtime type (RuntimeBuiltin, ...). It picks
	// the workflow: builtin runs in-engine, every other type is a pod.
	Runtime string `json:"runtime,omitempty"`

	// ApprovalTimeoutSeconds bounds how long this agent's tool calls wait for a
	// human approval decision before degrading gracefully (ADR 0003). Zero means
	// the engine default (15m).
	ApprovalTimeoutSeconds int32 `json:"approvalTimeoutSeconds,omitempty"`

	OrchestratorPrompt string          `json:"orchestratorPrompt,omitempty"`
	SystemPrompt       string          `json:"systemPrompt,omitempty"`
	Model              *ModelRef       `json:"model,omitempty"`
	OutputSchema       json.RawMessage `json:"outputSchema,omitempty"`
	MaxIterations      int32           `json:"maxIterations,omitempty"`
	IdentityProviders  []string        `json:"identityProviders,omitempty"`

	// RuntimeOptions is the revision's free-form runtimeOptions object
	// (docs/adr/0065 §4), passed through to the pod's run config untouched.
	RuntimeOptions json.RawMessage `json:"runtimeOptions,omitempty"`

	// DefaultIdentity / AllowedIdentities are the Agent's identity mode
	// declarations (docs/adr/0049): which identity its runs act as on their
	// resource providers, and which modes an EventTrigger may override to.
	// Raw strings; authz.ResolveMode validates them, so a value the CRD
	// would have rejected is still refused rather than trusted.
	DefaultIdentity   string   `json:"defaultIdentity,omitempty"`
	AllowedIdentities []string `json:"allowedIdentities,omitempty"`

	// ContentCapture is the Agent's trace opt-in (observability.capture,
	// docs/adr/0050 §5): "content" asks for prompt/output text on its runs'
	// traces, up to the deployment ceiling. Anything else is metadata.
	ContentCapture string `json:"contentCapture,omitempty"`

	// Tools is the revision's tool manifest: every tool this agent may call,
	// with effective approval and access. A call is checked against it, and
	// against the caller's access to the entry, every time.
	Tools []AgentTool `json:"tools,omitempty"`

	// Skills are the revision's skills.
	Skills []AgentSkill `json:"skills,omitempty"`

	// SubAgents are the agents this one may delegate to.
	SubAgents []AgentSubAgent `json:"subAgents,omitempty"`

	// LegacyStepToolRef and LegacyBridged are the v1alpha1 annotations as
	// descriptors recorded them in workflow history before v1alpha2. Never
	// set now; read only so a conversation replaying a turn from before the
	// cutover starts the same child workflow type it did then.
	LegacyStepToolRef string `json:"stepToolRef,omitempty"`
	LegacyBridged     bool   `json:"bridged,omitempty"`
}

// PodRuntime reports whether the agent runs in a pod (an AgentRun).
func (a AgentDescriptor) PodRuntime() bool {
	switch a.Runtime {
	case RuntimeClaudeCode, RuntimeOpencode, RuntimeBYO:
		return true
	}
	return false
}

type SkillDescriptor struct {
	ID          string `json:"id"`
	Description string `json:"description"`
	Input       string `json:"input,omitempty"`
	Output      string `json:"output,omitempty"`
	Markdown    string `json:"markdown"`
	// ToolIDs are the tools the skill binds, by descriptor id: a Tool's name,
	// or "<server>__<tool>" for an MCP tool. A binding of a whole MCPServer
	// is expanded into its exposed tools when the skill is derived.
	ToolIDs []string `json:"toolIds,omitempty"`
	// ToolServers are MCPServers the skill binds without naming tools: every
	// tool they expose. Expanded into ToolIDs by DeriveSkillAccess.
	ToolServers []string `json:"toolServers,omitempty"`
	// ToolApprovals are the bindings' own approvals (ToolBinding.approval and
	// requireApproval), by tool id. They only tighten the tool's own.
	ToolApprovals map[string]string `json:"toolApprovals,omitempty"`
	AgentIDs      []string          `json:"agentIds,omitempty"`

	// AllowedPrincipals is the skill's OWN private scope as authored
	// (ADR 0060). Not used for visibility directly: DeriveSkillAccess folds
	// it into EffectivePrivate/EffectivePrincipals with its refs' scopes.
	AllowedPrincipals []string `json:"allowedPrincipals,omitempty"`

	// AllowCallerTools controls whether tools the CONSUMER supplied in the
	// request body (upstream ADR 0035) may be offered to the planner
	// alongside this skill's own tools. A pointer because **nil means
	// allowed** — the default that matches the OpenAI wire contract is "the
	// tools I sent are usable", and a plain bool's zero value would silently
	// mean "refuse" on every existing Skill CR. Not an authorization
	// boundary: it keeps an authored skill's tool loop predictable, nothing
	// more (the caller both supplies and executes a caller tool).
	AllowCallerTools *bool `json:"allowCallerTools,omitempty"`

	// Derived at index time (ADR 0011): the intersection of every referenced
	// tool's/agent's allowedRoles. Unrestricted=true (no refs) means visible
	// to any resolved identity; otherwise empty EffectiveRoles means visible
	// to no one (dangling ref or disjoint roles — fail closed).
	EffectiveRoles []string `json:"effectiveRoles,omitempty"`
	Unrestricted   bool     `json:"unrestricted,omitempty"`

	// Derived at index time (ADR 0060): the skill's own AllowedPrincipals
	// intersected with those of every referenced tool/agent that is itself
	// private. EffectivePrivate with empty EffectivePrincipals means visible
	// to no one; !EffectivePrivate means public on this axis.
	EffectivePrivate    bool     `json:"effectivePrivate,omitempty"`
	EffectivePrincipals []string `json:"effectivePrincipals,omitempty"`
}

// Audience is who may retrieve this tool.
func (t ToolDescriptor) Audience() access.Audience {
	return access.Of(t.AllowedRoles, t.AllowedPrincipals)
}

// Audience is who may retrieve this agent.
func (a AgentDescriptor) Audience() access.Audience {
	return access.Of(a.AllowedRoles, a.AllowedPrincipals)
}

// Audience is who may retrieve this skill, from its DERIVED access fields.
// Only meaningful after DeriveSkillAccess / DeriveKnowledgeBaseSkill.
func (s SkillDescriptor) Audience() access.Audience {
	return access.Audience{
		Roles:        s.EffectiveRoles,
		Unrestricted: s.Unrestricted,
		Private:      s.EffectivePrivate,
		Principals:   s.EffectivePrincipals,
	}
}

// EmbeddingText is what gets vectorized for retrieval, mirroring
// Aktis's "description + Input/Output" composition.
func (t ToolDescriptor) EmbeddingText() string {
	return embeddingText(t.Description, t.Input, t.Output)
}
func (a AgentDescriptor) EmbeddingText() string {
	return embeddingText(a.Description, a.Input, a.Output)
}
func (s SkillDescriptor) EmbeddingText() string {
	return embeddingText(s.Description, s.Input, s.Output)
}

func embeddingText(description, input, output string) string {
	text := description
	if input != "" {
		text += "\n\nInput: " + input
	}
	if output != "" {
		text += "\nOutput: " + output
	}
	return text
}
