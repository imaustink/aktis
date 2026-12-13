/*
Copyright 2026.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package v1alpha2

import (
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
)

// ToolKind is the kind a tool binding points at.
// +kubebuilder:validation:Enum=Tool;MCPServer
type ToolKind string

const (
	ToolKindTool      ToolKind = "Tool"
	ToolKindMCPServer ToolKind = "MCPServer"
)

// ToolRef is a typed reference to a Tool or an MCPServer.
type ToolRef struct {
	// +required
	Kind ToolKind `json:"kind"`
	// +required
	// +kubebuilder:validation:MinLength=1
	Name string `json:"name"`
	// namespace of the target; empty means the referrer's. Needs the
	// target's allowedNamespaces to admit the referrer.
	// +optional
	Namespace string `json:"namespace,omitempty"`
}

// ToolBinding grants a Tool, or some or all of an MCPServer's tools.
//
//	tools:
//	  - toolRef: { kind: Tool, name: web-fetch }
//	  - toolRef: { kind: MCPServer, name: signoz }
//	    tools: [query_logs, query_traces]   # subset; omitted = every tool the server exposes
//	    requireApproval: [query_traces]     # per MCP tool
//
// A binding can only tighten approval, never loosen it: the effective
// approval of each tool is the stricter of the target's own policy, the
// binding's `approval`, and (for a tool named in requireApproval) "always".
// +kubebuilder:validation:XValidation:rule="self.toolRef.kind == 'MCPServer' || (!has(self.tools) && !has(self.requireApproval))",message="tools and requireApproval are only for an MCPServer binding; set approval for a Tool"
// +kubebuilder:validation:XValidation:rule="!has(self.tools) || !has(self.requireApproval) || self.requireApproval.all(t, t in self.tools)",message="every requireApproval entry must also be listed in tools"
type ToolBinding struct {
	// +required
	ToolRef ToolRef `json:"toolRef"`

	// tools, for an MCPServer, is the subset of its tools (names as the
	// server reports them) to bind. Omitted means every tool the server
	// exposes to this caller. A name the server does not expose is reported
	// on the Agent (ResolvedRefs=False, ToolNotExposed).
	// +optional
	// +listType=set
	// +kubebuilder:validation:MaxItems=128
	// +kubebuilder:validation:items:MaxLength=128
	Tools []string `json:"tools,omitempty"`

	// requireApproval, for an MCPServer, names tools whose every call needs
	// a human's approval.
	// +optional
	// +listType=set
	// +kubebuilder:validation:MaxItems=128
	// +kubebuilder:validation:items:MaxLength=128
	RequireApproval []string `json:"requireApproval,omitempty"`

	// approval applies to every tool this binding grants.
	// +optional
	Approval Approval `json:"approval,omitempty"`
}

// SkillBinding grants a Skill in the referrer's namespace. Skill refs are
// same-namespace only (docs/adr/0065 §1).
type SkillBinding struct {
	// +required
	SkillRef LocalObjectReference `json:"skillRef"`
}

// SubAgentBinding lets an agent delegate to another Agent (in the same
// namespace), which runs as its own AgentRun from its own serving revision.
type SubAgentBinding struct {
	// +required
	AgentRef LocalObjectReference `json:"agentRef"`

	// description overrides the sub-agent's own catalog description for this
	// parent: when to delegate to it.
	// +optional
	Description string `json:"description,omitempty"`
}

// SystemPromptSource is where a system prompt is read from.
type SystemPromptSource struct {
	// configMapKeyRef is a ConfigMap key in the template's namespace (for an
	// inline template, the Agent's).
	// +required
	ConfigMapKeyRef ConfigMapKeySelector `json:"configMapKeyRef"`
}

// AgentTemplateSpec is what an agent does, portable across runtimes
// (docs/adr/0065 §1): description and input, prompt, model, tools, skills
// and sub-agents. An Agent pairs one with an AgentRuntime, inline or by ref.
// +kubebuilder:validation:XValidation:rule="!(has(self.systemPrompt) && has(self.systemPromptFrom))",message="set at most one of systemPrompt or systemPromptFrom"
type AgentTemplateSpec struct {
	// description is fed to the orchestrator's embedder for retrieval and is
	// the description a parent model sees when it may delegate here.
	// +required
	// +kubebuilder:validation:MinLength=1
	Description string `json:"description"`

	// input describes, in plain language, what a caller passes.
	// +optional
	Input string `json:"input,omitempty"`

	// orchestratorPrompt is guidance for the PARENT planner on when and how
	// to use this agent (what to pass, how to read its replies). It never
	// reaches the agent's own loop. Trusted, catalog-authored.
	// +optional
	OrchestratorPrompt string `json:"orchestratorPrompt,omitempty"`

	// A template has no output (outputSchema replaces it), no access fields
	// (set on the Agent) and no approval (set by approvalDefault and the
	// bindings), so there is one source for each setting (docs/adr/0065 §1).

	// systemPrompt is the agent's own system prompt (appended to the
	// runtime's, if it has one).
	// +optional
	SystemPrompt string `json:"systemPrompt,omitempty"`

	// systemPromptFrom reads the system prompt from a ConfigMap key. The
	// text is copied into each AgentRevision, so a ConfigMap edit recompiles
	// the Agent.
	// +optional
	SystemPromptFrom *SystemPromptSource `json:"systemPromptFrom,omitempty"`

	// modelConfigRef names the ModelConfig. Omitted means the runtime's
	// default model; the builtin runtime requires one.
	// +optional
	ModelConfigRef *ObjectReference `json:"modelConfigRef,omitempty"`

	// outputSchema is a JSON Schema the final reply's result must satisfy.
	// +optional
	// +kubebuilder:pruning:PreserveUnknownFields
	// +kubebuilder:validation:Schemaless
	// +kubebuilder:validation:Type=object
	OutputSchema *runtime.RawExtension `json:"outputSchema,omitempty"`

	// maxIterations bounds the agent's own loop.
	// +optional
	// +kubebuilder:validation:Minimum=1
	MaxIterations int32 `json:"maxIterations,omitempty"`

	// runtimeOptions is a free-form object passed through to the runtime as
	// the run config's `runtimeOptions` (docs/adr/0065 §4). aktis does not
	// interpret it; each runtime documents the keys it reads. The generic
	// claudeCode and opencode runtimes read `workflow`, which selects a
	// built-in workflow: absent or "task" (a generic task loop) or "swe"
	// (clone, implement, open a pull request; see framework/swe).
	// +optional
	// +kubebuilder:pruning:PreserveUnknownFields
	// +kubebuilder:validation:Schemaless
	// +kubebuilder:validation:Type=object
	RuntimeOptions *runtime.RawExtension `json:"runtimeOptions,omitempty"`

	// approvalDefault is the approval for bound tools that set none of
	// their own (most specific wins). Empty means "never".
	// +optional
	ApprovalDefault Approval `json:"approvalDefault,omitempty"`

	// approvalTimeoutSeconds bounds how long a call waits for a human; a
	// timed-out approval becomes a failed tool result. Zero is the engine's
	// default (15 minutes).
	// +optional
	// +kubebuilder:validation:Minimum=1
	ApprovalTimeoutSeconds int32 `json:"approvalTimeoutSeconds,omitempty"`

	// tools are the Tools and MCP server tools the agent may call.
	// +optional
	// +kubebuilder:validation:MaxItems=128
	Tools []ToolBinding `json:"tools,omitempty"`

	// skills are the Skills the agent gets: their markdown, files, and the
	// tools and sub-agents they bind.
	// +optional
	// +kubebuilder:validation:MaxItems=64
	Skills []SkillBinding `json:"skills,omitempty"`

	// subAgents are the Agents this one may delegate to.
	// +optional
	// +kubebuilder:validation:MaxItems=64
	SubAgents []SubAgentBinding `json:"subAgents,omitempty"`
}

// +kubebuilder:object:root=true
// +kubebuilder:storageversion

// AgentTemplate is what an agent does, shared by any number of Agents
// (docs/adr/0065 §1). It has no status: reference resolution is reported on
// each Agent using it, where the namespace and runtime are known.
type AgentTemplate struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitzero"`

	// +required
	Spec AgentTemplateSpec `json:"spec"`
}

// +kubebuilder:object:root=true

// AgentTemplateList contains a list of AgentTemplate.
type AgentTemplateList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitzero"`
	Items           []AgentTemplate `json:"items"`
}

func init() {
	SchemeBuilder.Register(&AgentTemplate{}, &AgentTemplateList{})
}
